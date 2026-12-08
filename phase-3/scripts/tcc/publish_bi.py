"""Publish the TCC data mart to Power BI (same method as Phase 1 and 2).

Power BI Desktop cannot read DuckDB, so after every pipeline run the ONE fact table and its dimensions are
copied from DuckDB into the PostgreSQL schema `bi_tcc`. Power BI reads `bi_tcc`.
Only the fact and the dimensions are published (no summary tables), so every Power BI slicer filters every visual.
The copy runs in ONE transaction: Power BI sees either the old tables or the new ones.

Run by hand:  docker compose exec airflow-scheduler python -m tcc.publish_bi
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


# table -> filter. 'Unknown' (-1) rows are left out so slicers have no 'Unknown' choice; member 0 ('Not in transit')
# stays, because warehouse-room readings point to it.
# The calendar runs from 1 January of the first year to the LAST DAY WITH A READING, so the date-range slicer in
# Power BI always ends exactly where the data ends (it grows by itself after every refresh).
TABLES = {
    "dim_date": "date_key BETWEEN (SELECT MIN(date_key) // 10000 * 10000 + 101 FROM fact_cold_chain_reading) "
                "AND (SELECT MAX(date_key) FROM fact_cold_chain_reading)",
    "dim_time": "TRUE",
    "dim_medicine": "medicine_key >= 0",
    "dim_warehouse": "warehouse_key > 0",
    "dim_device": "device_key > 0",
    "dim_vehicle": "vehicle_key >= 0",
    "dim_shipment": "shipment_key >= 0",
    "dim_reading_profile": "TRUE",
    "fact_cold_chain_reading": "TRUE",
}


def publish_bi():
    t0, tmp, counts = time.perf_counter(), tempfile.mkdtemp(), {}
    with mart(read_only=True) as con:
        columns = {}
        for table, where in TABLES.items():
            columns[table] = con.execute("SELECT column_name, data_type FROM duckdb_columns() "
                                         "WHERE table_name = ? ORDER BY column_index", [table]).fetchall()
            con.execute(f"COPY (SELECT * FROM {table} WHERE {where}) TO '{os.path.join(tmp, table + '.csv')}' (HEADER false)")
        info = con.execute("""
            SELECT now()::TIMESTAMP AS published_at,
                   (SELECT MAX(event_ts) FROM fact_cold_chain_reading) AS readings_up_to,
                   (SELECT COUNT(*) FROM fact_cold_chain_reading) AS readings,
                   (SELECT COUNT(*) FROM dim_shipment WHERE shipment_key > 0) AS shipments,
                   (SELECT COUNT(*) FROM dim_device WHERE device_key > 0) AS devices""").fetchone()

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
        cur.execute(f"""CREATE TABLE {S}.refresh_info (published_at TIMESTAMP, readings_up_to TIMESTAMP,
                        readings INTEGER, shipments INTEGER, devices INTEGER)""")
        cur.execute(f"INSERT INTO {S}.refresh_info VALUES (%s, %s, %s, %s, %s)", info)

    for f in os.listdir(tmp):
        os.remove(os.path.join(tmp, f))
    os.rmdir(tmp)
    print(f"[publish to Power BI] {time.perf_counter() - t0:.1f}s:", counts)
    return counts


if __name__ == "__main__":
    publish_bi()
