"""Publish the IER data mart to Power BI (same method as Phase 1).

Power BI Desktop cannot read DuckDB, so after every pipeline run the star schema and the summary
tables are copied from DuckDB into the PostgreSQL schema `bi_ier`. Power BI reads `bi_ier`.
The copy runs in ONE transaction: Power BI sees either the old tables or the new ones.

Run by hand:  docker compose exec airflow-scheduler python -m ier.publish_bi
"""
import os
import tempfile
import time

from sdi.publish_bi import pg_type as sdi_pg_type
from . import config
from .db import mart, pg

S = config.BI_SCHEMA


def pg_type(duck_type):
    """DuckDB type -> PostgreSQL type (SUM of INTEGER gives HUGEINT in DuckDB = BIGINT here)."""
    return "BIGINT" if duck_type.upper() == "HUGEINT" else sdi_pg_type(duck_type)


# table -> filter. 'Unknown' (-1) rows are left out so slicers have no 'Unknown' choice.
# The calendar runs from 1 January of the first year to the end of the last month that appears in EITHER fact
# (snapshot day, or dispatch / promised / delivery date). Otherwise deliveries after the last stock day have no
# calendar row and Power BI shows a "(Blank)" year in the slicer.
TABLES = {
    "dim_date": "date_key BETWEEN (SELECT MIN(k) // 10000 * 10000 + 101 FROM fact_dates) "
                "AND (SELECT MAX(k) // 100 * 100 + 31 FROM fact_dates)",
    "dim_medicine": "medicine_key > 0",
    "dim_warehouse": "warehouse_key > 0",
    "dim_batch": "batch_key > 0",
    "fact_inventory_snapshot": "TRUE",
    "fact_replenishment": "TRUE",
    "agg_stock_position": "TRUE",      # replenishment list (Power BI Replenishment page)
    "agg_expiry_lots": "TRUE",         # near-expiry lots (Expiry & FEFO page)
}


def publish_bi():
    t0, tmp, counts = time.perf_counter(), tempfile.mkdtemp(), {}
    with mart(read_only=True) as con:
        con.execute("""CREATE OR REPLACE TEMP VIEW fact_dates AS
                       SELECT date_key AS k FROM fact_inventory_snapshot WHERE date_key > 0
                       UNION ALL SELECT delivery_date_key FROM fact_replenishment WHERE delivery_date_key > 0
                       UNION ALL SELECT dispatch_date_key FROM fact_replenishment WHERE dispatch_date_key > 0
                       UNION ALL SELECT promised_date_key FROM fact_replenishment WHERE promised_date_key > 0""")
        columns = {}
        for table, where in TABLES.items():
            columns[table] = con.execute("SELECT column_name, data_type FROM duckdb_columns() "
                                         "WHERE table_name = ? ORDER BY column_index", [table]).fetchall()
            con.execute(f"COPY (SELECT * FROM {table} WHERE {where}) TO '{os.path.join(tmp, table + '.csv')}' (HEADER false)")
        info = con.execute("""
            SELECT now()::TIMESTAMP AS published_at,
                   (SELECT MAX(d.date) FROM fact_inventory_snapshot f JOIN dim_date d USING (date_key)) AS stock_up_to,
                   (SELECT MAX(d.date) FROM fact_replenishment f JOIN dim_date d ON d.date_key = f.delivery_date_key)
                                                                                                    AS deliveries_up_to,
                   (SELECT COUNT(*) FROM fact_inventory_snapshot) AS snapshot_rows,
                   (SELECT COUNT(*) FROM fact_replenishment)      AS replenishment_rows""").fetchone()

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
        cur.execute(f"""CREATE TABLE {S}.refresh_info (published_at TIMESTAMP, stock_up_to DATE, deliveries_up_to DATE,
                        snapshot_rows INTEGER, replenishment_rows INTEGER)""")
        cur.execute(f"INSERT INTO {S}.refresh_info VALUES (%s, %s, %s, %s, %s)", info)

    for f in os.listdir(tmp):
        os.remove(os.path.join(tmp, f))
    os.rmdir(tmp)
    print(f"[publish to Power BI] {time.perf_counter() - t0:.1f}s:", counts)
    return counts


if __name__ == "__main__":
    publish_bi()
