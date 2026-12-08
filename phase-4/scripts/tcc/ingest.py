"""TCC ingestion layer: CSV files in data/tcc/landing -> PostgreSQL staging tables (staging.tcc_*).

Same method as Phase 1 and 2 (the helpers are re-used from sdi.ingest):
* Batch mode  : master data (01), deliveries (03) and warehouse snapshots (04) are bulk-copied in one transaction.
* Stream mode : IoT sensor files (07_*) ALWAYS arrive as a stream of micro-batches (1,000 readings each), like
                loggers sending readings over MQTT. Every micro-batch is
                  1. schema-checked (missing ID / device / time -> dropped and logged),
                  2. range-checked: each reading is compared with the range it is allowed to have
                     (room type for warehouse rooms, the medicine's range for shipments) = dynamic range validation;
                     breaches and knocks are written to monitoring.tcc_live_alerts straight away,
                  3. timed (throughput, latency) for the TCC streaming dashboard.
  Each pipeline run streams ONE IoT file, so a refresh arrives month by month (every 2 minutes).
"""
import time
import datetime as dt
from pathlib import Path

import numpy as np
import pandas as pd

from sdi import config as sdi_config
from sdi.ingest import ensure_staging_table, copy_frame, new_batch, move, read_csv, remember_run_files, only_run_files
from . import config
from .db import pg, run_sql_file


def setup_databases():
    """Create schemas, helper functions and the TCC log tables (safe to run every time)."""
    run_sql_file(sdi_config.SQL_DIR / "postgres" / "01_staging_and_monitoring.sql")   # shared helpers
    run_sql_file(config.SQL_DIR / "00_staging_and_monitoring.sql")


def staging_table_for(path):
    for prefix, table in config.FILE_TABLES.items():
        if Path(path).name.lower().startswith(prefix):
            return table
    return None


def is_stream(path):
    return Path(path).name.lower().startswith(config.STREAM_PREFIX)


def landing_files():
    """Known CSV files in data/tcc/landing, sorted (01, 03, 04, 07 ...). A file is only taken when its
    size stays the same for 2 seconds, so a file still being copied is left for the next run."""
    files = [p for p in sorted(config.LANDING.glob("*.csv")) if staging_table_for(p)]
    if not files:
        return []
    sizes = {p: p.stat().st_size for p in files}
    time.sleep(2)
    return [p for p in files if p.exists() and p.stat().st_size == sizes[p] and sizes[p] > 0]


def files_waiting():
    """Airflow file-watcher sensor: True as soon as a known CSV is in data/tcc/landing."""
    files = landing_files()
    if files:
        print("Files waiting:", [f.name for f in files])
    return bool(files)


# ---------------------------------------------------------------- batch ingestion
def ingest_batch_file(path):
    path, table = Path(path), staging_table_for(path)
    started, t0 = dt.datetime.now(), time.perf_counter()
    batch_id, rows_read, status, err = None, 0, "success", None
    try:
        with pg() as conn, conn.cursor() as cur:             # one transaction: all rows or nothing
            for i, df in enumerate(read_csv(path, chunksize=100_000)):
                if i == 0:
                    ensure_staging_table(cur, table, list(df.columns))
                    batch_id = new_batch(cur, path.name, table, "batch")
                df["batch_id"] = batch_id
                copy_frame(cur, table, df)
                rows_read += len(df)
            cur.execute("UPDATE monitoring.etl_batches SET status='ingested', rows_loaded=%s WHERE batch_id=%s",
                        (rows_read, batch_id))
        move(path, config.ARCHIVE)
    except Exception as e:                                   # log the failure, keep the pipeline running
        status, err = "failed", str(e)[:500]
        if path.exists():
            move(path, config.FAILED)
    duration = time.perf_counter() - t0
    with pg() as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO monitoring.tcc_batch_ingestion_log
                       (batch_id, file_name, staging_table, started_at, ended_at, duration_sec, rows_read,
                        rows_loaded, status, error_message) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (batch_id, path.name, table, started, dt.datetime.now(), round(duration, 3), rows_read,
                     rows_read if status == "success" else 0, status, err))
    print(f"[batch] {path.name}: {status}, {rows_read:,} rows in {duration:.1f}s")
    return dict(file=path.name, status=status, rows=rows_read, seconds=round(duration, 2), batch_id=batch_id)


def ingest_batch_files():
    """Airflow task: load every non-IoT file in data/tcc/landing."""
    files = landing_files()
    remember_run_files(config.LANDING, files)      # Phase 4: the stream task only takes files seen here
    results = [ingest_batch_file(p) for p in files if not is_stream(p)]
    print("Batch ingestion summary:", results)
    return results


# ---------------------------------------------------------------- stream ingestion (IoT sensor readings)
KEY_FIELDS = ("sensor_reading_id", "device_id", "event_timestamp_utc")


def schema_problems(df):
    """Reason a row is malformed ('' = row is fine): a key field is missing or the time is not a time."""
    reason = pd.Series("", index=df.index)
    for col in KEY_FIELDS:
        if col not in df.columns:
            reason[:] = f"missing column {col}"
            return reason
        reason = reason.where(df[col].str.strip() != "", reason + f"null {col}; ")
    ok = pd.to_datetime(df["event_timestamp_utc"], format="%Y-%m-%dT%H:%M:%SZ", errors="coerce").notna()
    return reason.where(ok | (df["event_timestamp_utc"] == ""), reason + "bad event_timestamp_utc; ")


def shipment_limits():
    """Allowed range of every shipment = the strictest range of the medicines on board (from the master file).
    {shipment_id: (min C, max C, max humidity %)}"""
    with pg() as conn, conn.cursor() as cur:
        for t in ("tcc_delivery", "tcc_master_data"):
            cur.execute("SELECT to_regclass(%s)", (f"staging.{t}",))
            if cur.fetchone()[0] is None:
                return {}
        cur.execute("""SELECT d.shipment_id, MAX(m.storage_min_temp_c::NUMERIC), MIN(m.storage_max_temp_c::NUMERIC),
                              MIN(m.max_humidity_pct::NUMERIC)
                       FROM staging.tcc_delivery d
                       JOIN (SELECT DISTINCT gtin14, storage_min_temp_c, storage_max_temp_c, max_humidity_pct
                             FROM staging.tcc_master_data WHERE dq_status <> 'rejected'
                               AND staging.is_num(storage_min_temp_c) AND staging.is_num(storage_max_temp_c)) m
                         ON m.gtin14 = d.gtin14
                       WHERE d.dq_status <> 'rejected' GROUP BY 1""")
        return {r[0]: (float(r[1]), float(r[2]), float(r[3])) for r in cur.fetchall()}


def range_check(chunk, ship_limits):
    """Dynamic range validation of one micro-batch. Returns a table of alerts (breaches and knocks)."""
    temp = pd.to_numeric(chunk["temperature_c"], errors="coerce")
    hum = pd.to_numeric(chunk["relative_humidity_pct"], errors="coerce")
    shock = pd.to_numeric(chunk["shock_g"], errors="coerce")
    zone = chunk["storage_zone_id"].fillna("")
    room = np.where(zone.str.contains("COLD"), "COLD", "AMB")
    lo = pd.Series([config.ROOM_LIMITS[r][0] for r in room], index=chunk.index, dtype=float)
    hi = pd.Series([config.ROOM_LIMITS[r][1] for r in room], index=chunk.index, dtype=float)
    hm = pd.Series([config.ROOM_LIMITS[r][2] for r in room], index=chunk.index, dtype=float)
    for idx, sid in chunk["shipment_id"].items():           # shipments: the medicine's range
        if sid and sid in ship_limits:
            lo[idx], hi[idx], hm[idx] = ship_limits[sid]
        elif sid:                                            # unknown shipment: trust the logger's own setting
            lo[idx] = pd.to_numeric(chunk.at[idx, "storage_min_temp_c"], errors="coerce")
            hi[idx] = pd.to_numeric(chunk.at[idx, "storage_max_temp_c"], errors="coerce")
            hm[idx] = pd.to_numeric(chunk.at[idx, "max_humidity_pct"], errors="coerce")
    temp = temp.where(temp.between(-30, 60))               # impossible values = broken probe, not an excursion
    hum = hum.where(hum.between(0, 100))                   # (validation rejects them later)
    excursion = np.maximum(np.maximum(temp - hi, lo - temp), 0)
    where = np.where(zone != "", zone, "Shipment " + chunk["shipment_id"].fillna(""))
    rng = lo.map("{:.0f}".format) + "-" + hi.map("{:.0f}".format) + " C"
    alerts = []
    for idx in chunk.index[(excursion > 0).fillna(False)]:
        alerts.append(("Temperature", "Critical" if excursion[idx] > config.CRITICAL_EXCURSION_C else "Warning",
                       idx, temp[idx], rng[idx]))
    for idx in chunk.index[(hum > hm).fillna(False)]:
        alerts.append(("Humidity", "Warning", idx, hum[idx], f"max {hm[idx]:.0f}%"))
    for idx in chunk.index[(shock >= config.SHOCK_ALERT_G).fillna(False)]:
        alerts.append(("Shock", "Critical" if shock[idx] >= 3.5 else "Warning", idx, shock[idx], f"< {config.SHOCK_ALERT_G} g"))
    rows = [(chunk.at[i, "sensor_reading_id"], chunk.at[i, "device_id"], where[chunk.index.get_loc(i)],
             chunk.at[i, "event_timestamp_utc"].replace("T", " ").rstrip("Z"), kind, sev, float(val), allowed)
            for kind, sev, i, val, allowed in alerts]
    breaches = int(((excursion > 0) | (hum > hm)).fillna(False).sum())
    knocks = int((shock >= config.SHOCK_ALERT_G).fillna(False).sum())
    return rows, breaches, knocks


def ingest_stream_file(path):
    path, table = Path(path), staging_table_for(path)
    df = read_csv(path)
    with pg() as conn, conn.cursor() as cur:
        ensure_staging_table(cur, table, list(df.columns))
        batch_id = new_batch(cur, path.name, table, "stream")
    limits = shipment_limits()
    loaded = dropped = breaches_total = 0
    n = config.STREAM_MICRO_BATCH
    stream_start = time.perf_counter()
    for i, start in enumerate(range(0, len(df), n), 1):
        chunk = df.iloc[start:start + n].copy()
        emitted_at = dt.datetime.now()                        # simulated time the loggers sent this micro-batch
        t0 = time.perf_counter()
        reasons = schema_problems(chunk)
        bad, good = chunk[reasons != ""], chunk[reasons == ""].copy()
        alerts, breaches, knocks = range_check(good, limits) if len(good) else ([], 0, 0)
        good["batch_id"] = batch_id
        with pg() as conn, conn.cursor() as cur:
            if len(good):
                copy_frame(cur, table, good)
            for idx, row in bad.iterrows():                   # malformed / dropped records
                cur.execute("""INSERT INTO monitoring.tcc_stream_rejects (batch_id, micro_batch_no, reason, raw_record)
                               VALUES (%s,%s,%s,%s)""", (batch_id, i, reasons[idx].strip(), row.to_json()))
            if alerts:
                cur.executemany("""INSERT INTO monitoring.tcc_live_alerts (batch_id, sensor_reading_id, device_id,
                                   location, event_time, alert_type, severity, reading, allowed_range)
                                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""", [(batch_id, *a) for a in alerts])
        inserted_at = dt.datetime.now()                       # committed to the database
        secs = max(time.perf_counter() - t0, 1e-6)
        with pg() as conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO monitoring.tcc_stream_ingestion_log (batch_id, file_name, micro_batch_no,
                           events_received, events_loaded, malformed_count, range_breaches, shock_alerts,
                           emitted_at, inserted_at, latency_sec, throughput_eps)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (batch_id, path.name, i, len(chunk), len(good), len(bad), breaches, knocks, emitted_at,
                         inserted_at, round((inserted_at - emitted_at).total_seconds(), 3), round(len(chunk) / secs, 2)))
        loaded += len(good)
        dropped += len(bad)
        breaches_total += breaches
        time.sleep(config.STREAM_PAUSE_SEC)                   # gap between micro-batches = "live" feel
    total = time.perf_counter() - stream_start
    with pg() as conn, conn.cursor() as cur:
        cur.execute("UPDATE monitoring.etl_batches SET status='ingested', rows_loaded=%s WHERE batch_id=%s",
                    (loaded, batch_id))
    move(path, config.ARCHIVE)
    print(f"[stream] {path.name}: {loaded:,} readings loaded, {dropped} malformed dropped, "
          f"{breaches_total} out-of-range readings found, {len(df) / total:.0f} events/sec overall")
    return dict(file=path.name, loaded=loaded, dropped=dropped, out_of_range=breaches_total,
                seconds=round(total, 1), batch_id=batch_id)


def ingest_stream_files():
    """Airflow task: stream the oldest IoT file(s) in data/tcc/landing (one per run, see config)."""
    files = only_run_files(config.LANDING, [p for p in landing_files() if is_stream(p)])[:config.STREAM_FILES_PER_RUN]
    results = [ingest_stream_file(p) for p in files]
    left = len([p for p in config.LANDING.glob("07_*.csv")])
    print("Stream ingestion summary:", results, f"| IoT files still waiting for the next runs: {left}")
    return results
