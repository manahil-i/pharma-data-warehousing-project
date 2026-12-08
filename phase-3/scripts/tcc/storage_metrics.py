"""TCC storage metrics: rows, MB and date coverage per table (feeds the TCC Grafana storage dashboard)."""
import os
import datetime as dt

from . import config
from .db import mart, pg

STAGING = {  # staging table -> (source domain, date column)
    "tcc_master_data": ("01 Master data", "effective_from_date"),
    "tcc_delivery": ("03 Deliveries", "actual_delivery_date"),
    "tcc_warehouse": ("04 Warehouse snapshots", "snapshot_date"),
    "tcc_iot": ("07 IoT sensor readings", "LEFT(event_timestamp_utc, 10)"),
}
MART = {  # mart table -> (source domain, date-key column)
    "fact_cold_chain_reading": ("07 IoT sensor readings", "date_key"),
    "dim_date": ("Calendar", "date_key"), "dim_time": ("Calendar", None),
    "dim_medicine": ("01 Master data", None), "dim_warehouse": ("04 Warehouse snapshots", None),
    "dim_shipment": ("03 Deliveries", None), "dim_vehicle": ("03 Deliveries", None),
    "dim_device": ("07 IoT sensor readings", None), "dim_reading_profile": ("07 IoT sensor readings", None),
    "agg_thermal_hourly": ("Summary", "date_key"), "agg_hour_of_day": ("Summary", None), "agg_room_month": ("Summary", None),
    "agg_carrier_month": ("Summary", None), "agg_excursion_events": ("Summary", "start_date_key"),
    "agg_tcc_alerts": ("Summary", None),
}


def key_to_date(k):
    return dt.datetime.strptime(str(k), "%Y%m%d").date() if k else None


def folder_mb(path):
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 1048576 if path.exists() else 0


def collect_storage_metrics():
    now, rows = dt.datetime.now(), []
    with pg() as conn, conn.cursor() as cur:
        for table, (domain, date_col) in STAGING.items():
            cur.execute("SELECT to_regclass(%s)", (f"staging.{table}",))
            if cur.fetchone()[0] is None:
                continue
            cur.execute(f"""SELECT COUNT(*), pg_total_relation_size('staging.{table}') / 1048576.0,
                                   MIN(CASE WHEN staging.is_date({date_col}) THEN ({date_col})::date END),
                                   MAX(CASE WHEN staging.is_date({date_col}) THEN ({date_col})::date END)
                            FROM staging.{table}""")
            n, mb, dmin, dmax = cur.fetchone()
            rows.append(("staging (PostgreSQL)", table, domain, n, round(float(mb), 2), dmin, dmax))
        cur.execute("""SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0) / 1048576.0 FROM pg_class c
                       JOIN pg_namespace n ON n.oid = c.relnamespace
                       WHERE n.nspname = 'staging' AND c.relname LIKE 'tcc\\_%' AND c.relkind = 'r'""")
        rows.append(("staging (PostgreSQL)", "_all_tcc_staging", "All", None, round(float(cur.fetchone()[0]), 2), None, None))

    if config.MART_FILE.exists():
        with mart(read_only=True) as con:
            est = dict(con.execute("SELECT table_name, estimated_size FROM duckdb_tables()").fetchall())
            total_est = sum(v or 0 for v in est.values()) or 1
            file_mb = os.path.getsize(config.MART_FILE) / 1048576
            for table, (domain, date_col) in MART.items():
                if table not in est:
                    continue
                n = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                dmin = dmax = None
                if date_col:
                    lo, hi = con.execute(f"SELECT MIN({date_col}), MAX({date_col}) FROM {table} WHERE {date_col} > 0").fetchone()
                    dmin, dmax = key_to_date(lo), key_to_date(hi)
                rows.append(("mart (DuckDB)", table, domain, n, round(file_mb * (est[table] or 0) / total_est, 2), dmin, dmax))
            rows.append(("mart (DuckDB)", "_whole_file", "All", None, round(file_mb, 2), None, None))
    rows.append(("partitions (Parquet)", "fact_cold_chain_reading by month", "07 IoT sensor readings",
                 sum(1 for p in config.READING_PARQUET.iterdir() if p.is_dir()) if config.READING_PARQUET.exists() else 0,
                 round(folder_mb(config.READING_PARQUET), 2), None, None))

    with pg() as conn, conn.cursor() as cur:
        cur.executemany("""INSERT INTO monitoring.tcc_storage_log (captured_at, layer, table_name, source_domain,
                           row_count, size_mb, min_date, max_date) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                        [(now, *r) for r in rows])
    for r in rows:
        print(f"[storage] {r[0]:<22} {r[1]:<34} rows={r[3]}  {r[4]} MB  {r[5]} .. {r[6]}")
    return len(rows)


if __name__ == "__main__":
    collect_storage_metrics()
