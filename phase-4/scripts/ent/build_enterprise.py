"""Build the Enterprise Fact Constellation (mart/ent_mart.duckdb) from the three data marts.

Steps (each one is a task of the enterprise_master DAG):
  setup_enterprise         -> monitoring tables in PostgreSQL
  build_conformed_dims     -> dim_date, dim_warehouse (SCD2), dim_medicine (SCD2), dim_storage, dim_location
  load_constellation_facts -> fact_sales_daily, fact_hospital_demand_monthly, fact_inventory_daily,
                              fact_inbound_line, fact_cold_chain_daily
  build_inventory_360      -> fact_inventory_360 (drill-across of all facts, for Power BI)
The facts are loaded INCREMENTALLY: a watermark per mart (last load batch ID) tells which days the new mart
batches touched; only those days are deleted and re-inserted, older days are never emptied.
  build_summary_tables     -> small tables for Grafana and the optimised cross-mart queries
Every step writes its row counts and time to monitoring.ent_build_log.
"""
import argparse
import datetime as dt
import os
import re
import time

from . import config
from .db import ent, pg, run_duck_file, run_sql_file

RUN_ID = os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or time.strftime("manual_%Y%m%d_%H%M%S")


def log_step(step, tables, started, status="success", error=None):
    ms = (time.perf_counter() - started) * 1000
    rows = [(RUN_ID, step, t, n, round(ms, 1), status, error) for t, n in (tables or {"-": None}).items()]
    with pg() as conn, conn.cursor() as cur:
        cur.executemany("""INSERT INTO monitoring.ent_build_log (run_id, step, table_name, rows_out, duration_ms,
                           status, error_message) VALUES (%s, %s, %s, %s, %s, %s, %s)""", rows)
    print(f"[ent] {step}: {tables} in {ms / 1000:.1f}s")


def counts(con, tables):
    return {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in tables}


def step(name, sql_file, tables):
    """Run one SQL file on the enterprise file and log it (failures are logged too, then re-raised)."""
    t0 = time.perf_counter()
    try:
        with ent() as con:
            run_duck_file(con, config.SQL_DIR / sql_file)
            result = counts(con, tables)
    except Exception as e:
        log_step(name, None, t0, "failed", str(e)[:500])
        raise
    log_step(name, result, t0)
    return result


# ------------------------------------------------------------------ steps
def setup_enterprise():
    """Create the Phase 4 monitoring tables (safe to run every time)."""
    run_sql_file(config.SQL_DIR / "00_monitoring.sql")


def merge_scd(con, table, key, natural, source_sql):
    """Copy new SCD versions from a mart into the enterprise dimension.
    Existing versions keep their enterprise key (only the end date / current flag / attributes are updated);
    new versions are appended with the next key, so keys never move between runs."""
    con.execute(f"CREATE OR REPLACE TEMP TABLE src AS {source_sql}")
    cols = [c for c in con.execute(f"SELECT * FROM {table} LIMIT 0").fetchdf().columns if c != key]
    sets = ", ".join(f"{c} = s.{c}" for c in cols if c not in (natural, "row_effective_from"))
    con.execute(f"""UPDATE {table} t SET {sets} FROM src s
                    WHERE t.{natural} = s.{natural} AND t.row_effective_from = s.row_effective_from""")
    con.execute(f"""INSERT INTO {table} ({key}, {', '.join(cols)})
                    SELECT (SELECT GREATEST(COALESCE(MAX({key}), 0), 0) FROM {table})
                           + ROW_NUMBER() OVER (ORDER BY s.{natural}, s.row_effective_from), {', '.join('s.' + c for c in cols)}
                    FROM src s
                    WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE t.{natural} = s.{natural}
                                      AND t.row_effective_from = s.row_effective_from)""")


def build_conformed_dims():
    t0 = time.perf_counter()
    with ent() as con:
        run_duck_file(con, config.SQL_DIR / "01_conformed_dims.sql")
        wcols = [c for c in con.execute("SELECT * FROM dim_warehouse LIMIT 0").fetchdf().columns]
        merge_scd(con, "dim_warehouse", "warehouse_key", "warehouse_id",
                  f"SELECT {', '.join(wcols)} FROM ier.dim_warehouse WHERE warehouse_key > 0")
        mcols = [c for c in con.execute("SELECT * FROM ier.dim_medicine LIMIT 0").fetchdf().columns]
        merge_scd(con, "dim_medicine", "medicine_key", "gtin14",
                  f"""SELECT {', '.join('m.' + c for c in mcols)},
                             CASE WHEN m.cold_chain = 'Y' THEN 2 ELSE 1 END AS storage_key,
                             CASE WHEN m.cold_chain = 'Y' THEN 'Cold chain (2–8 °C)'
                                  ELSE 'Room temperature (15–25 °C)' END AS storage_type
                      FROM ier.dim_medicine m WHERE m.medicine_key > 0""")
        result = counts(con, ["dim_date", "dim_warehouse", "dim_medicine", "dim_storage", "dim_location"])
    log_step("build_conformed_dims", result, t0)
    return result


# ------------------------------------------------------------------ incremental load
CONSTELLATION = ["fact_sales_daily", "fact_hospital_demand_monthly", "fact_inventory_daily",
                 "fact_inbound_line", "fact_cold_chain_daily"]
# mart facts that carry load_batch_id, and the date of each row
MART_FACTS = {"sdi": [("sdi.fact_sales", "date_key"), ("sdi.fact_demand", "date_key")],
              "ier": [("ier.fact_inventory_snapshot", "date_key"), ("ier.fact_replenishment", "dispatch_date_key")],
              "tcc": [("tcc.fact_cold_chain_reading", "date_key")]}
FULL = dt.date(2000, 1, 1)
LOOKBACK_DAYS = 120          # 30-day outflow + 90-day "stocked" rule
INBOUND_DAYS = 60            # a truck on the road can send readings for up to 60 days after dispatch

STATE_DDL = """
CREATE TABLE IF NOT EXISTS ent_load_state (mart VARCHAR PRIMARY KEY, last_batch_id BIGINT, updated_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS ent_load_window (window_id INTEGER PRIMARY KEY, start_date DATE, mode VARCHAR,
    created_at TIMESTAMP, facts_done_at TIMESTAMP, fact360_done_at TIMESTAMP);
"""


def key(d):
    return int(d.strftime("%Y%m%d"))


def as_date(k):
    return dt.datetime.strptime(str(int(k)), "%Y%m%d").date()


def blocks(sql_file):
    """Split a SQL file into its '-- @fact <table> | <delete condition>' blocks."""
    text = open(config.SQL_DIR / sql_file, encoding="utf-8").read()
    parts = re.split(r"^-- @fact (\w+) \| (.+)$", text, flags=re.M)
    return [(parts[i], parts[i + 1].strip(), parts[i + 2].strip().rstrip(";")) for i in range(1, len(parts), 3)]


def fill(sql, start):
    return (sql.replace("{start_inbound}", str(key(start - dt.timedelta(days=INBOUND_DAYS))))
               .replace("{start_date}", str(start)).replace("{lookback_date}", str(start - dt.timedelta(days=LOOKBACK_DAYS)))
               .replace("{start}", str(key(start))))


def upsert_days(con, table, condition, select_sql, start):
    """Delete the days from `start` on and insert them again (the first time: create + load everything)."""
    con.execute(f"CREATE TABLE IF NOT EXISTS {table} AS {fill(select_sql, dt.date(9999, 12, 31))}\n")  # empty, right columns
    deleted = con.execute(f"DELETE FROM {table} WHERE {fill(condition, start)}").fetchone()[0]
    inserted = con.execute(f"INSERT INTO {table} {fill(select_sql, start)}\n").fetchone()[0]
    return dict(deleted=deleted, inserted=inserted)


def new_window(con, force=False):
    """First day touched by the mart batches loaded since the last run (minus 1 day for late updates such as the
    'minutes until the next reading' of the previous sensor reading). Full load on the first run / after a reset."""
    con.execute(STATE_DDL)
    state = dict(con.execute("SELECT mart, last_batch_id FROM ent_load_state").fetchall())
    tables_exist = all(con.execute("SELECT COUNT(*) FROM duckdb_tables() WHERE database_name = current_database() "
                                   "AND table_name = ?", [t]).fetchone()[0] for t in CONSTELLATION + ["fact_inventory_360"])
    starts, latest = [], {}
    for mart, facts in MART_FACTS.items():
        wm = state.get(mart, -1)
        latest[mart] = max(con.execute(f"SELECT COALESCE(MAX(load_batch_id), -1) FROM {t}").fetchone()[0] for t, _ in facts)
        if latest[mart] < wm:                     # the mart was reloaded from scratch -> rebuild everything
            force = True
        for t, col in facts:
            k = con.execute(f"SELECT MIN({col}) FROM {t} WHERE load_batch_id > ? AND {col} > 0", [wm]).fetchone()[0]
            if k:
                starts.append(as_date(k) - dt.timedelta(days=1))
    if force or not state or not tables_exist:
        start, mode = FULL, "full"
    else:
        horizon = con.execute("SELECT MAX(date_key) FROM fact_inventory_360").fetchone()[0]
        if horizon:
            starts.append(as_date(horizon) + dt.timedelta(days=1))   # days the 360 fact has not reached yet
        pending = con.execute("SELECT MIN(start_date) FROM ent_load_window WHERE fact360_done_at IS NULL").fetchone()[0]
        if pending:
            starts.append(pending)                                    # a previous run that did not finish
        start, mode = (min(starts), "incremental") if starts else (as_date(horizon) + dt.timedelta(days=1), "incremental")
    wid = con.execute("SELECT COALESCE(MAX(window_id), 0) + 1 FROM ent_load_window").fetchone()[0]
    con.execute("INSERT INTO ent_load_window VALUES (?, ?, ?, now(), NULL, NULL)", [wid, start, mode])
    return wid, start, mode, latest


def load_constellation_facts(force=False):
    t0 = time.perf_counter()
    try:
        with ent() as con:
            con.execute("BEGIN TRANSACTION")       # all five facts move together, or not at all
            wid, start, mode, latest = new_window(con, force)
            result = {"window": f"{mode} from {start}"}
            for table, condition, sql in blocks("02_constellation_facts.sql"):
                result[table] = upsert_days(con, table, condition, sql, start)
            for mart, b in latest.items():         # watermark: everything up to this batch is now in the facts
                con.execute("INSERT OR REPLACE INTO ent_load_state VALUES (?, ?, now())", [mart, b])
            con.execute("UPDATE ent_load_window SET facts_done_at = now() WHERE window_id = ?", [wid])
            con.execute("COMMIT")
            for t in CONSTELLATION:
                result[t]["total"] = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
    except Exception as e:
        log_step("load_constellation_facts", None, t0, "failed", str(e)[:500])
        raise
    log_step("load_constellation_facts", {t: v["total"] for t, v in result.items() if isinstance(v, dict)}, t0)
    print("[ent] constellation window:", result)
    return result


def build_inventory_360():
    t0 = time.perf_counter()
    try:
        with ent() as con:
            con.execute("BEGIN TRANSACTION")
            con.execute(STATE_DDL)
            row = con.execute("""SELECT MIN(start_date) FROM ent_load_window
                                 WHERE facts_done_at IS NOT NULL AND fact360_done_at IS NULL""").fetchone()
            start = row[0] if row and row[0] else FULL
            table, condition, sql = blocks("03_inventory_360.sql")[0]
            r = upsert_days(con, table, condition, sql, start)
            # only the newest day is "latest": switch the flag off on the previous one
            con.execute("""UPDATE fact_inventory_360 SET is_latest_day =
                               CASE WHEN date_key = (SELECT MAX(date_key) FROM fact_inventory_360) THEN 1 ELSE 0 END
                           WHERE is_latest_day = 1 OR date_key = (SELECT MAX(date_key) FROM fact_inventory_360)""")
            con.execute("UPDATE ent_load_window SET fact360_done_at = now() WHERE facts_done_at IS NOT NULL "
                        "AND fact360_done_at IS NULL")
            con.execute("COMMIT")
            r["total"] = con.execute("SELECT COUNT(*) FROM fact_inventory_360").fetchone()[0]
    except Exception as e:
        log_step("build_inventory_360", None, t0, "failed", str(e)[:500])
        raise
    log_step("build_inventory_360", {"fact_inventory_360": r["total"]}, t0)
    print(f"[ent] fact_inventory_360 from {start}: {r}")
    return r


def build_summary_tables():
    return step("build_summary_tables", "04_summary_tables.sql",
                ["agg_ent_month", "agg_ent_latest", "agg_ent_actions", "agg_ent_kpi"])


def build_all():
    setup_enterprise()
    build_conformed_dims()
    load_constellation_facts()
    build_inventory_360()
    build_summary_tables()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Build the enterprise constellation (incremental)")
    ap.add_argument("--full", action="store_true", help="rebuild every day from the marts (e.g. after a reset)")
    a = ap.parse_args()
    setup_enterprise()
    build_conformed_dims()
    load_constellation_facts(force=a.full)
    build_inventory_360()
    build_summary_tables()
