"""Cross-mart dependency checks, conformance checks, freshness, SLA and retry logging for the master DAG.

marts_ready()        sensor: no mart pipeline is running and all three mart files can be opened
marts_changed()      short-circuit: has any mart loaded new data since the last enterprise publish?
check_conformance()  do the three marts agree on dates, warehouses and medicines? (fails the run if not)
record_mart_health() freshness of every mart -> monitoring.ent_mart_health
record_sla()         end-to-end time from the first new file in staging to Power BI -> monitoring.ent_sla
callbacks            sla_miss_callback / on_retry / on_failure / on_success -> monitoring tables
"""
import datetime as dt
import os

import duckdb

from sdi import config as sdi_config
from ier import config as ier_config
from tcc import config as tcc_config
from . import config
from .db import ent, pg, pg_query, run_sql_file

STAGING = {"sdi": list(sdi_config.FILE_TABLES.values()), "ier": list(ier_config.FILE_TABLES.values()),
           "tcc": list(tcc_config.FILE_TABLES.values())}
MAIN_FACT = {"sdi": ("fact_sales", "date_key"), "ier": ("fact_inventory_snapshot", "date_key"),
             "tcc": ("fact_cold_chain_reading", "date_key")}
RUN_ID = lambda: os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or dt.datetime.now().strftime("manual_%Y%m%d_%H%M%S")


# ------------------------------------------------------------------ helpers
def files_waiting(mart):
    folder = config.LANDING[mart]
    return len([p for p in folder.glob("*.csv")]) if folder.exists() else 0


def switch_on_mart_dags():
    """The master can only wait for a mart run if the mart DAG is switched on (not paused)."""
    try:
        from airflow.models import DagModel
    except ImportError:
        return
    for dag_id in config.MART_DAGS.values():
        m = DagModel.get_dagmodel(dag_id)
        if m is not None and m.is_paused:
            m.set_is_paused(False)
            print(f"[master] switched on {dag_id}")


def ensure_monitoring_tables():
    """The ENT monitoring tables must exist even before the first enterprise build (fresh install)."""
    run_sql_file(config.SQL_DIR / "00_monitoring.sql")


def detect_new_files():
    ensure_monitoring_tables()
    switch_on_mart_dags()
    waiting = {mart: files_waiting(mart) for mart in config.MART_DAGS}
    print("[master] files waiting per mart:", waiting)
    return waiting


def running_mart_dags():
    """Mart pipelines that are queued or running right now (only inside Airflow)."""
    try:
        from airflow.models import DagRun
        from airflow.utils.state import DagRunState
    except ImportError:
        return []
    busy = []
    for dag_id in config.MART_DAGS.values():
        if DagRun.find(dag_id=dag_id, state=DagRunState.RUNNING) or DagRun.find(dag_id=dag_id, state=DagRunState.QUEUED):
            busy.append(dag_id)
    return busy


def mart_unlocked(path):
    """True unless a pipeline holds the write lock of the mart file (a mart not built yet is not locked)."""
    if not path.exists():
        return True
    try:
        duckdb.connect(str(path), read_only=True).close()
        return True
    except duckdb.IOException:
        return False


def last_publish_time():
    try:
        rows = pg_query("""SELECT MAX(logged_at) FROM monitoring.ent_build_log
                           WHERE step = 'publish_to_powerbi' AND status = 'success'""")
    except Exception:                    # table not created yet (fresh install)
        return None
    return rows[0][0] if rows else None


def last_load_time(mart):
    try:
        rows = pg_query("SELECT MAX(loaded_at) FROM monitoring.etl_batches WHERE staging_table = ANY(%s) "
                        "AND status = 'loaded'", (STAGING[mart],))
    except Exception:                    # no mart pipeline has run yet
        return None
    return rows[0][0] if rows else None


# ------------------------------------------------------------------ cross-mart dependency sensor
def marts_ready():
    busy = running_mart_dags()
    locked = [m for m, p in config.SOURCE_MARTS.items() if not mart_unlocked(p)]
    if busy or locked:
        print(f"[ready?] not yet – running: {busy or 'none'}, locked / missing mart files: {locked or 'none'}")
        return False
    missing = [m for m, p in config.SOURCE_MARTS.items() if not p.exists()]
    print(f"[ready?] no mart pipeline is running and no mart file is locked"
          f"{' (not built yet: ' + ', '.join(missing) + ')' if missing else ''}")
    return True


def marts_changed(force=False):
    """Skip the enterprise build when no mart loaded anything new since the last publish."""
    missing = [m for m, p in config.SOURCE_MARTS.items() if not p.exists()]
    if missing:                          # the enterprise needs all three marts (fresh install, files not copied yet)
        print(f"[changed?] waiting for the first load of: {', '.join(missing)} – copy the CSV files into the "
              "landing folders; the next master run loads them")
        return False
    if force or not config.MART_FILE.exists():
        return True
    published = last_publish_time()
    if published is None:
        return True
    changed = {m: str(last_load_time(m)) for m in STAGING if (last_load_time(m) or dt.datetime.min) > published}
    print(f"[changed?] last enterprise publish {published}; marts with new loads since then: {changed or 'none'}")
    return bool(changed)


# ------------------------------------------------------------------ conformance
CONFORMANCE = [
    # name, mart, SQL returning the number of bad rows, critical?
    ("calendar identical in all marts", "sdi+tcc",
     """SELECT (SELECT COUNT(*) FROM (SELECT date_key, date, year_month FROM sdi.dim_date EXCEPT
                                       SELECT date_key, date, year_month FROM dim_date))
             + (SELECT COUNT(*) FROM (SELECT date_key, date, year_month FROM tcc.dim_date EXCEPT
                                       SELECT date_key, date, year_month FROM dim_date))""", True),
    ("warehouse IDs known to the enterprise", "sdi+tcc",
     """SELECT COUNT(*) FROM (SELECT warehouse_id FROM sdi.dim_warehouse WHERE warehouse_key > 0 UNION
                              SELECT warehouse_id FROM tcc.dim_warehouse WHERE warehouse_key > 0) x
        WHERE warehouse_id NOT IN (SELECT warehouse_id FROM dim_warehouse)""", True),
    ("GTIN-14 codes known to the enterprise", "sdi+tcc",
     """SELECT COUNT(*) FROM (SELECT gtin14 FROM sdi.dim_medicine WHERE medicine_key > 0 UNION
                              SELECT gtin14 FROM tcc.dim_medicine WHERE medicine_key > 0) x
        WHERE gtin14 NOT IN (SELECT gtin14 FROM dim_medicine)""", True),
    ("medicine name / cold-chain flag agree (SDI vs IER)", "sdi",
     """SELECT COUNT(*) FROM sdi.dim_medicine s JOIN dim_medicine e ON e.gtin14 = s.gtin14 AND e.is_current = 'Y'
        WHERE s.is_current = 'Y' AND (s.med_name <> e.med_name OR s.cold_chain <> e.cold_chain)""", False),
    ("SCD2 versions agree (TCC vs enterprise warehouse)", "tcc",
     """SELECT COUNT(*) FROM (SELECT warehouse_id, row_effective_from, capacity_packs FROM tcc.dim_warehouse
                              WHERE warehouse_key > 0 EXCEPT
                              SELECT warehouse_id, row_effective_from, capacity_packs FROM dim_warehouse)""", False),
    ("SCD2 versions agree (SDI / TCC vs enterprise medicine)", "sdi+tcc",
     """SELECT COUNT(*) FROM (SELECT gtin14, row_effective_from, presc_class FROM sdi.dim_medicine WHERE medicine_key > 0
                              UNION SELECT gtin14, row_effective_from, presc_class FROM tcc.dim_medicine WHERE medicine_key > 0
                              EXCEPT SELECT gtin14, row_effective_from, presc_class FROM dim_medicine)""", True),
    ("sales rows with an unknown enterprise key", "sdi",
     "SELECT COUNT(*) FROM fact_sales_daily WHERE -1 IN (warehouse_key, medicine_key)", True),
    ("stock rows with an unknown enterprise key", "ier",
     "SELECT COUNT(*) FROM fact_inventory_daily WHERE -1 IN (warehouse_key, medicine_key)", True),
    ("room-sensor rows with an unknown enterprise key", "tcc",
     "SELECT COUNT(*) FROM fact_cold_chain_daily WHERE warehouse_key = -1", True),
    ("360 rows with an unknown enterprise key", "ent",
     "SELECT COUNT(*) FROM fact_inventory_360 WHERE -1 IN (warehouse_key, medicine_key)", True),
    # grain checks: every fact has exactly one row per value of its declared grain
    ("grain: fact_sales_daily = day x warehouse x medicine x city x channel", "ent",
     """SELECT COUNT(*) - COUNT(DISTINCT (date_key, warehouse_key, medicine_key, location_key, sales_channel))
        FROM fact_sales_daily""", True),
    ("grain: fact_hospital_demand_monthly = month x warehouse x medicine", "ent",
     "SELECT COUNT(*) - COUNT(DISTINCT (date_key, warehouse_key, medicine_key)) FROM fact_hospital_demand_monthly", True),
    ("grain: fact_inventory_daily = day x warehouse x medicine", "ent",
     "SELECT COUNT(*) - COUNT(DISTINCT (date_key, warehouse_key, medicine_key)) FROM fact_inventory_daily", True),
    ("grain: fact_inbound_line = shipment line", "ent",
     "SELECT COUNT(*) - COUNT(DISTINCT (shipment_id, shipment_line_no)) FROM fact_inbound_line", True),
    ("grain: fact_cold_chain_daily = day x warehouse x storage type", "ent",
     "SELECT COUNT(*) - COUNT(DISTINCT (date_key, warehouse_key, storage_key)) FROM fact_cold_chain_daily", True),
    ("grain: fact_inventory_360 = day x warehouse x medicine", "ent",
     "SELECT COUNT(*) - COUNT(DISTINCT (date_key, warehouse_key, medicine_key)) FROM fact_inventory_360", True),
    # reconciliation: the constellation holds exactly what the marts hold (nothing lost, nothing doubled)
    ("totals: units sold = SDI fact_sales", "sdi",
     "SELECT ABS((SELECT SUM(units_sold) FROM sdi.fact_sales) - (SELECT SUM(units_sold) FROM fact_sales_daily))", True),
    ("totals: closing packs = IER fact_inventory_snapshot", "ier",
     """SELECT ABS((SELECT SUM(closing_qty) FROM ier.fact_inventory_snapshot)
                   - (SELECT SUM(closing_qty) FROM fact_inventory_daily))""", True),
    ("totals: room readings = TCC fact_cold_chain_reading", "tcc",
     """SELECT ABS((SELECT COUNT(*) FROM tcc.fact_cold_chain_reading f JOIN tcc.dim_device d USING (device_key)
                   WHERE d.location_type = 'Warehouse room') - (SELECT SUM(readings) FROM fact_cold_chain_daily))""", True),
    ("days between the most and least up-to-date mart", "all",
     """WITH m AS (SELECT strptime(CAST((SELECT MAX(date_key) FROM ier.fact_inventory_snapshot) AS VARCHAR), '%Y%m%d') AS a,
                          strptime(CAST((SELECT MAX(date_key) FROM sdi.fact_sales) AS VARCHAR), '%Y%m%d') AS b,
                          strptime(CAST((SELECT MAX(date_key) FROM fact_cold_chain_daily) AS VARCHAR), '%Y%m%d') AS c)
        SELECT date_diff('day', LEAST(a, b, c), GREATEST(a, b, c)) FROM m""", False),
]


def check_conformance():
    run_id, rows, failed = RUN_ID(), [], []
    with ent(read_only=True) as con:
        for name, mart, sql, critical in CONFORMANCE:
            try:
                bad = con.execute(sql).fetchone()[0] or 0
                if name.startswith("days between"):
                    status = "pass" if bad <= 7 else "warn"
                    detail = "the enterprise uses the latest day all marts have (no false stock-outs)"
                else:
                    status = "pass" if bad == 0 else ("fail" if critical else "warn")
                    detail = "critical" if critical else "information"
            except Exception as e:
                bad, status, detail = None, "fail" if critical else "warn", str(e)[:300]
            rows.append((run_id, name, mart, bad, status, detail))
            if status == "fail":
                failed.append(name)
            print(f"[conformance] {status:4} {name}: {bad}")
    with pg() as conn, conn.cursor() as cur:
        cur.executemany("""INSERT INTO monitoring.ent_conformance (run_id, check_name, mart, bad_rows, status, detail)
                           VALUES (%s, %s, %s, %s, %s, %s)""", rows)
    if failed:
        raise ValueError(f"conformance failed: {failed}")
    return len(rows)


# ------------------------------------------------------------------ freshness and SLA
def record_mart_health():
    ensure_monitoring_tables()
    run_id, rows = RUN_ID(), []
    for mart, path in config.SOURCE_MARTS.items():
        table, col = MAIN_FACT[mart]
        up_to, n = None, None
        try:
            with duckdb.connect(str(path), read_only=True) as con:
                k, n = con.execute(f"SELECT MAX({col}), COUNT(*) FROM {table}").fetchone()
                up_to = dt.datetime.strptime(str(k), "%Y%m%d").date() if k else None
        except Exception as e:
            print(f"[health] {mart}: {e}")
        loaded = last_load_time(mart)
        mins = round((dt.datetime.now() - loaded).total_seconds() / 60, 1) if loaded else None
        waiting = files_waiting(mart)
        status = "waiting for pipeline" if waiting else ("ok" if up_to else "no data")
        size = round(path.stat().st_size / 1e6, 3) if path.exists() else None
        rows.append((run_id, mart, up_to, loaded, mins, waiting, n, status, size))
        print(f"[health] {mart}: data up to {up_to}, last load {loaded}, {waiting} files waiting, {n} fact rows")
    if config.MART_FILE.exists():        # the enterprise file exists after the first build
        with ent(read_only=True, attach=False) as con:
            k, n = con.execute("SELECT MAX(date_key), COUNT(*) FROM fact_inventory_360").fetchone()
        published = last_publish_time()
        mins = round((dt.datetime.now() - published).total_seconds() / 60, 1) if published else None
        rows.append((run_id, "ent", dt.datetime.strptime(str(k), "%Y%m%d").date() if k else None, published, mins,
                     0, n, "ok", round(config.MART_FILE.stat().st_size / 1e6, 3)))
    with pg() as conn, conn.cursor() as cur:
        cur.executemany("""INSERT INTO monitoring.ent_mart_health (run_id, mart, data_up_to, last_loaded_at,
                           minutes_since_load, files_waiting, fact_rows, status, size_mb)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""", rows)
    return rows


def record_sla(dag_run_id=None):
    """End-to-end latency: the first new file (landing folder) since the previous publish -> this publish."""
    prev = pg_query("SELECT MAX(published_at) FROM monitoring.ent_sla")[0][0]
    published = last_publish_time() or dt.datetime.now()
    # a file dropped by the simulator counts from the moment it landed; other files from when staging read them
    first, n = pg_query("""SELECT MIN(COALESCE(s.written_at, b.ingested_at)), COUNT(*)
                           FROM monitoring.etl_batches b
                           LEFT JOIN (SELECT file_name, MIN(written_at) AS written_at FROM monitoring.ent_simulator_log
                                      GROUP BY 1) s ON s.file_name = b.file_name
                           WHERE b.status = 'loaded' AND b.loaded_at <= %s
                             AND (%s::timestamp IS NULL OR b.loaded_at > %s)""",
                        (published, prev, prev))[0]
    minutes = round((published - first).total_seconds() / 60, 2) if first else None
    met = None if minutes is None else minutes <= config.SLA_MINUTES
    with pg() as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO monitoring.ent_sla (run_id, dag_run_id, first_new_data_at, published_at,
                       end_to_end_minutes, sla_minutes, sla_met, new_batches) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (RUN_ID(), dag_run_id, first, published, minutes, config.SLA_MINUTES, met, n))
    print(f"[SLA] {n} new batches, first arrived {first}, published {published}: {minutes} min "
          f"(target {config.SLA_MINUTES} min) -> {'met' if met else 'MISSED' if met is False else 'n/a'}")
    return minutes


# ------------------------------------------------------------------ Airflow callbacks (retry policy, SLA)
def _event(context, event, message=None):
    ti = context.get("task_instance")
    try:
        with pg() as conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO monitoring.ent_task_events (dag_id, task_id, dag_run_id, try_number, event,
                           duration_sec, message) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                        (ti.dag_id, ti.task_id, ti.run_id, ti.try_number, event,
                         round(ti.duration or 0, 1), (message or str(context.get("exception") or ""))[:500]))
    except Exception as e:                           # a callback must never break the pipeline
        print("(event not logged:", e, ")")


def on_retry(context):
    _event(context, "retry")


def on_failure(context):
    _event(context, "failed")


def on_success(context):
    _event(context, "success")


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Airflow calls this when a task of the master DAG has not finished within its SLA."""
    try:
        with pg() as conn, conn.cursor() as cur:
            for s in slas:
                cur.execute("""INSERT INTO monitoring.ent_sla_misses (dag_id, task_id, logical_date, sla_minutes)
                               VALUES (%s, %s, %s, %s)""", (s.dag_id, s.task_id, s.execution_date, config.TASK_SLA_MINUTES))
    except Exception as e:
        print("(SLA miss not logged:", e, ")")
