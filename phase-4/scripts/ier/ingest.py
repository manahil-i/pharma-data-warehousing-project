"""IER ingestion layer: CSV files in data/ier/landing -> PostgreSQL staging tables (staging.ier_*).

Same method as Phase 1 (the helpers are re-used from sdi.ingest):
* Batch mode  : manufacturing (02), deliveries (03), master data (01) and the original warehouse
                file (04) are bulk-copied in one transaction.
* Stream mode : the generated daily warehouse snapshots ('*_stream.csv') arrive in micro-batches,
                like a warehouse system sending its end-of-day counts; each micro-batch is checked and timed.
Every load is logged in the monitoring.ier_* tables that feed the IER Grafana dashboards.
"""
import time
import datetime as dt
from pathlib import Path

import pandas as pd

from sdi import config as sdi_config
from sdi.ingest import ensure_staging_table, copy_frame, new_batch, move, read_csv, remember_run_files, only_run_files
from . import config
from .db import pg, run_sql_file


def setup_databases():
    """Create schemas, helper functions and the IER log tables (safe to run every time)."""
    run_sql_file(sdi_config.SQL_DIR / "postgres" / "01_staging_and_monitoring.sql")   # shared helpers
    run_sql_file(config.SQL_DIR / "00_staging_and_monitoring.sql")


def staging_table_for(path):
    for prefix, table in config.FILE_TABLES.items():
        if Path(path).name.lower().startswith(prefix):
            return table
    return None


def landing_files():
    """Known CSV files in data/ier/landing, sorted (01, 02, 03, 04). A file is only taken when its
    size stays the same for 2 seconds, so a file still being copied is left for the next run."""
    files = [p for p in sorted(config.LANDING.glob("*.csv")) if staging_table_for(p)]
    if not files:
        return []
    sizes = {p: p.stat().st_size for p in files}
    time.sleep(2)
    return [p for p in files if p.exists() and p.stat().st_size == sizes[p] and sizes[p] > 0]


def files_waiting():
    """Airflow file-watcher sensor: True as soon as a known CSV is in data/ier/landing."""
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
        cur.execute("""INSERT INTO monitoring.ier_batch_ingestion_log
                       (batch_id, file_name, staging_table, started_at, ended_at, duration_sec, rows_read,
                        rows_loaded, status, error_message) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (batch_id, path.name, table, started, dt.datetime.now(), round(duration, 3), rows_read,
                     rows_read if status == "success" else 0, status, err))
    print(f"[batch] {path.name}: {status}, {rows_read:,} rows in {duration:.1f}s")
    return dict(file=path.name, status=status, rows=rows_read, seconds=round(duration, 2), batch_id=batch_id)


def ingest_batch_files():
    """Airflow task: load every non-stream file in data/ier/landing."""
    files = landing_files()
    remember_run_files(config.LANDING, files)      # Phase 4: the stream task only takes files seen here
    results = [ingest_batch_file(p) for p in files if config.STREAM_MARKER not in p.name]
    print("Batch ingestion summary:", results)
    return results


# ---------------------------------------------------------------- stream ingestion (daily warehouse snapshots)
KEY_FIELDS = ("inventory_snapshot_id", "warehouse_id", "gtin14", "snapshot_date")


def schema_problems(df):
    """Reason a row is malformed ('' = row is fine): a key field is missing or the date is not a date."""
    reason = pd.Series("", index=df.index)
    for col in KEY_FIELDS:
        if col not in df.columns:
            reason[:] = f"missing column {col}"
            return reason
        reason = reason.where(df[col].str.strip() != "", reason + f"null {col}; ")
    ok = pd.to_datetime(df["snapshot_date"], format="%Y-%m-%d", errors="coerce").notna()
    return reason.where(ok | (df["snapshot_date"] == ""), reason + "bad snapshot_date; ")


def ingest_stream_file(path):
    path, table = Path(path), staging_table_for(path)
    df = read_csv(path)
    with pg() as conn, conn.cursor() as cur:
        ensure_staging_table(cur, table, list(df.columns))
        batch_id = new_batch(cur, path.name, table, "stream")
    loaded = dropped = 0
    n = config.STREAM_MICRO_BATCH
    stream_start = time.perf_counter()
    for i, start in enumerate(range(0, len(df), n), 1):
        chunk = df.iloc[start:start + n].copy()
        emitted_at = dt.datetime.now()                        # simulated event creation time
        t0 = time.perf_counter()
        reasons = schema_problems(chunk)
        bad, good = chunk[reasons != ""], chunk[reasons == ""].copy()
        good["batch_id"] = batch_id
        with pg() as conn, conn.cursor() as cur:
            if len(good):
                copy_frame(cur, table, good)
            for idx, row in bad.iterrows():                   # malformed / dropped records
                cur.execute("""INSERT INTO monitoring.ier_stream_rejects (batch_id, micro_batch_no, reason, raw_record)
                               VALUES (%s,%s,%s,%s)""", (batch_id, i, reasons[idx].strip(), row.to_json()))
        inserted_at = dt.datetime.now()                       # committed to the database
        secs = max(time.perf_counter() - t0, 1e-6)
        with pg() as conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO monitoring.ier_stream_ingestion_log (batch_id, file_name, micro_batch_no,
                           events_received, events_loaded, malformed_count, emitted_at, inserted_at, latency_sec,
                           throughput_eps) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (batch_id, path.name, i, len(chunk), len(good), len(bad), emitted_at, inserted_at,
                         round((inserted_at - emitted_at).total_seconds(), 3), round(len(chunk) / secs, 2)))
        loaded += len(good)
        dropped += len(bad)
        time.sleep(config.STREAM_PAUSE_SEC)                   # gap between micro-batches = "live" feel
    total = time.perf_counter() - stream_start
    with pg() as conn, conn.cursor() as cur:
        cur.execute("UPDATE monitoring.etl_batches SET status='ingested', rows_loaded=%s WHERE batch_id=%s",
                    (loaded, batch_id))
    move(path, config.ARCHIVE)
    print(f"[stream] {path.name}: {loaded:,} loaded, {dropped} malformed dropped, "
          f"{len(df) / total:.0f} events/sec overall")
    return dict(file=path.name, loaded=loaded, dropped=dropped, seconds=round(total, 1), batch_id=batch_id)


def ingest_stream_files():
    """Airflow task: stream every '*_stream*.csv' file in data/ier/landing."""
    files = only_run_files(config.LANDING, [p for p in landing_files() if config.STREAM_MARKER in p.name])
    results = [ingest_stream_file(p) for p in files]
    print("Stream ingestion summary:", results)
    return results
