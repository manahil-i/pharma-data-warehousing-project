"""Phase 2 – publish the data mart to Power BI.

Power BI Desktop has a built-in PostgreSQL connector, but no built-in DuckDB connector.
So after every pipeline run we copy the star schema from DuckDB into a PostgreSQL schema
called `bi`. Power BI reads `bi`, and its Refresh button always gets the latest data.

The whole copy runs in ONE transaction: Power BI sees either the old tables or the new
tables, never a half-copied table.

Run by hand:  docker compose exec airflow-scheduler python -m sdi.publish_bi
"""
import os
import tempfile
import time

from .db import mart, pg

# table -> filter. The 'Unknown' placeholder rows (key -1) are left out, so Power BI
# slicers do not show an 'Unknown' choice. The calendar runs from 1 January of the first
# sales year to the end of the last month that has sales (date_key is YYYYMMDD, so
# YYYYMM31 covers the whole last month). Then "this year vs last year" compares the same months.
TABLES = {
    "dim_date": "date_key BETWEEN (SELECT MIN(date_key) // 10000 * 10000 + 101 FROM fact_sales) "
                "AND (SELECT MAX(date_key) // 100 * 100 + 31 FROM fact_sales)",
    "dim_medicine": "medicine_key > 0",
    "dim_pharmacy": "pharmacy_key > 0",
    "dim_hospital": "hospital_key > 0",
    "dim_location": "location_key > 0",
    "dim_warehouse": "warehouse_key > 0",
    "fact_sales": "TRUE",
    "fact_demand": "TRUE",
    "agg_inventory_plan": "TRUE",      # inventory plan per hospital and medicine (Power BI page 5)
    "agg_kpi_alerts": "TRUE",          # KPI alerts with likely cause and recommended action (Action center)
}


def pg_type(duck_type):
    """Translate a DuckDB column type into a PostgreSQL column type."""
    t = duck_type.upper()
    if t == "VARCHAR":
        return "TEXT"
    if t == "TINYINT":
        return "SMALLINT"
    if t == "DOUBLE":
        return "DOUBLE PRECISION"
    return t          # INTEGER, SMALLINT, BIGINT, DATE, DECIMAL(p,s) are the same in both


def publish_bi():
    t0 = time.perf_counter()
    tmp = tempfile.mkdtemp()
    counts = {}

    # 1) export every table from DuckDB to a CSV file (read-only: the mart cannot be changed)
    with mart(read_only=True) as con:
        columns = {}
        for table, where in TABLES.items():
            columns[table] = con.execute(
                "SELECT column_name, data_type FROM duckdb_columns() "
                "WHERE table_name = ? ORDER BY column_index", [table]).fetchall()
            path = os.path.join(tmp, table + ".csv")
            con.execute(f"COPY (SELECT * FROM {table} WHERE {where}) TO '{path}' (HEADER false)")
        info = con.execute("""
            SELECT now()::TIMESTAMP                                   AS published_at,
                   (SELECT MAX(d.date) FROM fact_sales f JOIN dim_date d USING (date_key))  AS sales_up_to,
                   (SELECT MAX(d.date) FROM fact_demand f JOIN dim_date d USING (date_key)) AS demand_up_to,
                   (SELECT COUNT(*) FROM fact_sales)                  AS fact_sales_rows,
                   (SELECT COUNT(*) FROM fact_demand)                 AS fact_demand_rows""").fetchone()

    # 2) replace the tables in PostgreSQL schema bi (one transaction)
    with pg() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS bi")
        for table, cols in columns.items():
            col_sql = ", ".join(f"{name} {pg_type(dtype)}" for name, dtype in cols)
            cur.execute(f"DROP TABLE IF EXISTS bi.{table}")
            cur.execute(f"CREATE TABLE bi.{table} ({col_sql})")
            with open(os.path.join(tmp, table + ".csv"), encoding="utf-8") as f:
                cur.copy_expert(f"COPY bi.{table} FROM STDIN WITH (FORMAT csv)", f)
            cur.execute(f"SELECT COUNT(*) FROM bi.{table}")
            counts[table] = cur.fetchone()[0]

        # one-row table that tells the dashboard how fresh the data is
        cur.execute("DROP TABLE IF EXISTS bi.refresh_info")
        cur.execute("""CREATE TABLE bi.refresh_info (published_at TIMESTAMP, sales_up_to DATE,
                       demand_up_to DATE, fact_sales_rows INTEGER, fact_demand_rows INTEGER)""")
        cur.execute("INSERT INTO bi.refresh_info VALUES (%s, %s, %s, %s, %s)", info)

    for f in os.listdir(tmp):
        os.remove(os.path.join(tmp, f))
    os.rmdir(tmp)
    print(f"[publish to Power BI] {time.perf_counter() - t0:.1f}s:", counts)
    return counts


if __name__ == "__main__":
    publish_bi()
