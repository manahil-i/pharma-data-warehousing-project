"""Publish the Enterprise 360 model to Power BI (PostgreSQL schema bi_ent).

Power BI reads ONE fact (fact_inventory_360) and its three conformed dimensions (date, warehouse, medicine),
so every slicer on the dashboard (dates, warehouse, storage type) filters every visual.
The copy runs in ONE transaction: Power BI sees either the old tables or the new ones.

Run by hand:  docker compose exec airflow-scheduler python -m ent.publish_bi
"""
import os
import tempfile
import time

from tcc.publish_bi import pg_type
from . import config
from .db import ent, pg

S = config.BI_SCHEMA

# The calendar runs from 1 January of the first year to the enterprise "as of" day, so the date slider in
# Power BI always ends exactly where the data ends (it grows by itself after every refresh).
TABLES = {
    "dim_date": "date_key BETWEEN (SELECT MIN(date_key) // 10000 * 10000 + 101 FROM fact_inventory_360) "
                "AND (SELECT MAX(date_key) FROM fact_inventory_360)",
    "dim_warehouse": "warehouse_key > 0",
    "dim_medicine": "medicine_key > 0",
    "fact_inventory_360": "warehouse_key > 0 AND medicine_key > 0",
}


def publish_bi():
    t0, tmp, counts = time.perf_counter(), tempfile.mkdtemp(), {}
    with ent(read_only=True) as con:
        columns = {}
        for table, where in TABLES.items():
            columns[table] = con.execute("SELECT column_name, data_type FROM duckdb_columns() "
                                         "WHERE table_name = ? AND database_name = current_database() "
                                         "ORDER BY column_index", [table]).fetchall()
            con.execute(f"COPY (SELECT * FROM {table} WHERE {where}) TO '{os.path.join(tmp, table + '.csv')}' "
                        "(HEADER false)")
        info = con.execute("""
            SELECT now()::TIMESTAMP AS published_at,
                   (SELECT MAX(d.date) FROM fact_inventory_360 f JOIN dim_date d USING (date_key)) AS as_of_date,
                   (SELECT MAX(d.date) FROM fact_sales_daily f JOIN dim_date d USING (date_key))  AS sales_up_to,
                   (SELECT MAX(d.date) FROM fact_inventory_daily f JOIN dim_date d USING (date_key)) AS stock_up_to,
                   (SELECT MAX(d.date) FROM fact_cold_chain_daily f JOIN dim_date d USING (date_key)) AS sensors_up_to,
                   (SELECT COUNT(*) FROM fact_inventory_360) AS fact_rows""").fetchone()

    with pg() as conn, conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {S}")
        for table, cols in columns.items():
            cur.execute(f"DROP TABLE IF EXISTS {S}.{table}")
            cur.execute(f"CREATE TABLE {S}.{table} ({', '.join(f'{n} {pg_type(t)}' for n, t in cols)})")
            with open(os.path.join(tmp, table + ".csv"), encoding="utf-8") as f:
                cur.copy_expert(f"COPY {S}.{table} FROM STDIN WITH (FORMAT csv)", f)
            cur.execute(f"SELECT COUNT(*) FROM {S}.{table}")
            counts[table] = cur.fetchone()[0]
        cur.execute(f"DROP TABLE IF EXISTS {S}.refresh_info")
        cur.execute(f"""CREATE TABLE {S}.refresh_info (published_at TIMESTAMP, as_of_date DATE, sales_up_to DATE,
                        stock_up_to DATE, sensors_up_to DATE, fact_rows INTEGER)""")
        cur.execute(f"INSERT INTO {S}.refresh_info VALUES (%s, %s, %s, %s, %s, %s)", info)

    for f in os.listdir(tmp):
        os.remove(os.path.join(tmp, f))
    os.rmdir(tmp)
    secs = time.perf_counter() - t0
    try:
        from .build_enterprise import log_step
        log_step("publish_to_powerbi", {f"{S}.{t}": n for t, n in counts.items()}, t0)
    except Exception as e:                          # logging must never break the publish
        print("(not logged:", e, ")")
    print(f"[publish to Power BI] {secs:.1f}s:", counts)
    return counts


if __name__ == "__main__":
    publish_bi()
