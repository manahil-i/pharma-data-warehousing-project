"""SDI Ingestion API – the front door of the pipeline.

Other systems (or you, in the demo) send data here; the API checks it and places it in data/landing,
where the Airflow file watcher picks it up. It can also start the generator and the pipeline in Airflow.

Endpoints (try them all in the browser at http://localhost:8000/docs):
    GET  /health                  is the API alive?
    POST /files                   upload a CSV file (e.g. a new month of sales) -> data/landing
    POST /records/{source}        send rows as JSON (source = sales or demand) -> data/landing
    POST /generate/{refresh}      start the data generator in Airflow (refresh 1, 2, ...)
    POST /pipeline/run            start the pipeline in Airflow now (instead of waiting up to 5 minutes)
    GET  /status                  files waiting, last loads, last Airflow runs
    GET  /requests                the last calls made to this API (also shown in Grafana)
Phase 2 (IER): POST /ier/files, /actions/ier/next-refresh, /actions/ier/run-pipeline and /actions/ier/replenish.
Phase 3 (TCC): POST /tcc/files, /actions/tcc/next-refresh, /actions/tcc/run-pipeline,
                      /actions/tcc/hold and /actions/tcc/contact.
Phase 4 (enterprise): /actions/ent/act (Power BI button), /actions/ent/start-simulator, /actions/ent/stop-simulator,
                      /actions/ent/run-master and GET /ent/status.
Every call is logged in monitoring.api_requests.
"""
import csv
import datetime as dt
import os
import shutil
import uuid
from pathlib import Path
from typing import Any, Dict, List

import psycopg2
from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.responses import HTMLResponse

from sdi import config                       # same folders, database settings and file names as the pipeline
from sdi.api_trigger import call, trigger   # small client for the Airflow REST API

app = FastAPI(title="SDI Ingestion API",
              description="Send data into the Sales & Demand Intelligence pipeline and control it.",
              version="1.0")

# columns that must be present for a file to be accepted (per staging table)
REQUIRED = {
    "stg_master_data": ["MedicineID", "GTIN14"],
    "stg_warehouse_data": ["InventorySnapshotID", "WarehouseID", "SnapshotDate"],
    "stg_pharmacy_sales": ["SalesTransactionID", "SalesDate", "GTIN14", "PharmacyID", "QuantitySoldPacks"],
    "stg_hospital_demand": ["HospitalDemandRecordID", "DemandMonth", "HospitalID", "GTIN14"],
}
SOURCES = {"sales": "05_pharmacy_sales_data", "demand": "06_hospital_demand_data"}   # for /records


# ------------------------------------------------------------------ helpers
def log_request(endpoint, file_name=None, rows=None, status="success", message=""):
    """Write one row into monitoring.api_requests (never lets a logging problem break the API)."""
    try:
        with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO monitoring.api_requests (endpoint, file_name, rows_received, status, message)
                           VALUES (%s, %s, %s, %s, %s)""", (endpoint, file_name, rows, status, message[:500]))
    except Exception as e:
        print("could not log request:", e)


def stamp():
    """Time stamp + random part, so two calls in the same second never get the same file name."""
    return dt.datetime.now().strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:6]


def prefix_of(name):
    """'05_Pharmacy_Sales_Data_march.csv' -> '05_pharmacy_sales_data' (or None if unknown)."""
    return next((p for p in config.FILE_TABLES if name.lower().startswith(p)), None)


def publish(tmp_path, final_name):
    """Rename the finished '.part' file into its real name -> only now can the file watcher see it."""
    final = config.LANDING / final_name
    os.replace(tmp_path, final)
    return final


@app.on_event("startup")
def create_log_table():
    try:
        with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS monitoring")
            cur.execute("""CREATE TABLE IF NOT EXISTS monitoring.api_requests (
                               request_id SERIAL PRIMARY KEY, requested_at TIMESTAMP DEFAULT now(),
                               endpoint TEXT, file_name TEXT, rows_received INTEGER, status TEXT, message TEXT)""")
            cur.execute("""CREATE TABLE IF NOT EXISTS monitoring.reorder_requests (
                               request_id SERIAL PRIMARY KEY, requested_at TIMESTAMP DEFAULT now(),
                               gtin14 TEXT, med_name TEXT, hospital_id TEXT, hospital_name TEXT,
                               order_qty INTEGER, stock_status TEXT, status TEXT DEFAULT 'Requested')""")
            cur.execute("""CREATE TABLE IF NOT EXISTS monitoring.action_tasks (
                               task_id SERIAL PRIMARY KEY, created_at TIMESTAMP DEFAULT now(), alert_id TEXT,
                               area TEXT, severity TEXT, title TEXT, likely_cause TEXT, recommended_action TEXT,
                               owner TEXT, due_date DATE, status TEXT DEFAULT 'Open', done_at TIMESTAMP)""")
    except Exception as e:
        print("database not ready yet:", e)


# ------------------------------------------------------------------ endpoints
@app.get("/health")
def health():
    return {"status": "ok", "landing_folder": str(config.LANDING), "time": dt.datetime.now().isoformat()}


@app.post("/files")
def upload_file(file: UploadFile = File(..., description="CSV file whose name starts with 01_, 04_, 05_ or 06_ "
                                                         "(e.g. 05_pharmacy_sales_data_july.csv)"),
                stream: bool = Query(False, description="true = load it as a stream (micro-batches) "
                                                        "instead of one batch")):
    """Upload a CSV file. It is checked, saved into data/landing and loaded by the next pipeline run."""
    name = Path(file.filename or "").name
    prefix = prefix_of(name)
    if not name.lower().endswith(".csv") or prefix is None:
        log_request("/files", name, status="rejected", message="unknown file name")
        raise HTTPException(400, f"File name must end with .csv and start with one of: {list(config.FILE_TABLES)}")

    config.LANDING.mkdir(parents=True, exist_ok=True)
    marker = config.STREAM_MARKER if stream else ""
    final_name = f"{prefix}_api_{stamp()}{marker}.csv"
    tmp = config.LANDING / (final_name + ".part")         # '.part' files are ignored by the pipeline
    with open(tmp, "wb") as out:
        shutil.copyfileobj(file.file, out)                 # works for big files too (streams to disk)

    with open(tmp, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = next(reader, [])
        rows = sum(1 for _ in reader)
    missing = [c for c in REQUIRED[config.FILE_TABLES[prefix]] if c not in header]
    if missing or rows == 0:
        tmp.unlink(missing_ok=True)
        msg = f"missing columns {missing}" if missing else "file has no data rows"
        log_request("/files", name, rows, "rejected", msg)
        raise HTTPException(400, f"File rejected: {msg}")

    publish(tmp, final_name)
    log_request("/files", final_name, rows, "success", "stream" if stream else "batch")
    return {"saved_as": final_name, "rows": rows, "mode": "stream" if stream else "batch",
            "next_step": "The pipeline loads it within 5 minutes, or call POST /pipeline/run to start now."}


@app.post("/records/{source}")
def send_records(source: str, records: List[Dict[str, Any]]):
    """Send rows as JSON, e.g. new sales from shop tills. source = 'sales' (loaded as a stream) or 'demand'.
    Each row uses the same column names as the original CSV file (SalesTransactionID, SalesDate, GTIN14 ...)."""
    if source not in SOURCES:
        raise HTTPException(404, "source must be 'sales' or 'demand'")
    if not records:
        raise HTTPException(400, "send at least one record")
    prefix = SOURCES[source]
    with open(config.SOURCE / f"{prefix}.csv", newline="", encoding="utf-8-sig") as f:
        columns = next(csv.reader(f))                      # same column order as the original file
    unknown = sorted({k for r in records for k in r} - set(columns))
    missing = [c for c in REQUIRED[config.FILE_TABLES[prefix]] if any(c not in r for r in records)]
    if unknown or missing:
        msg = f"unknown columns {unknown}" if unknown else f"every record needs {missing}"
        log_request(f"/records/{source}", None, len(records), "rejected", msg)
        raise HTTPException(400, msg)

    marker = config.STREAM_MARKER if source == "sales" else ""
    final_name = f"{prefix}_api_{stamp()}{marker}.csv"
    tmp = config.LANDING / (final_name + ".part")
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, restval="")
        writer.writeheader()
        writer.writerows(records)
    publish(tmp, final_name)
    log_request(f"/records/{source}", final_name, len(records), "success", "")
    return {"saved_as": final_name, "rows": len(records), "mode": "stream" if marker else "batch"}


@app.post("/generate/{refresh}")
def generate(refresh: int):
    """Start the data generator DAG in Airflow (refresh 1 = Jan-Mar 2026, refresh 2 = Apr-Jun 2026, ...)."""
    if refresh < 1:
        raise HTTPException(400, "refresh must be 1 or higher")
    try:
        run = trigger("sdi_generate_data", {"refresh": refresh})
    except Exception as e:
        log_request(f"/generate/{refresh}", status="failed", message=str(e))
        raise HTTPException(502, f"Airflow could not be reached: {e}")
    log_request(f"/generate/{refresh}", status="success", message=run["dag_run_id"])
    return {"started": "sdi_generate_data", "run_id": run["dag_run_id"], "state": run["state"], "refresh": refresh}


@app.post("/pipeline/run")
def run_pipeline():
    """Start the sdi_pipeline DAG now."""
    try:
        run = trigger("sdi_pipeline")
    except Exception as e:
        log_request("/pipeline/run", status="failed", message=str(e))
        raise HTTPException(502, f"Airflow could not be reached: {e}")
    log_request("/pipeline/run", status="success", message=run["dag_run_id"])
    return {"started": "sdi_pipeline", "run_id": run["dag_run_id"], "state": run["state"]}


@app.get("/status")
def status():
    """Files waiting in data/landing, the last 10 loads and the last Airflow runs."""
    waiting = [{"file": p.name, "mb": round(p.stat().st_size / 1048576, 2)}
               for p in sorted(config.LANDING.glob("*.csv"))]
    loads = []
    try:
        with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
            cur.execute("""SELECT batch_id, file_name, mode, status, rows_loaded, ingested_at
                           FROM monitoring.etl_batches ORDER BY batch_id DESC LIMIT 10""")
            loads = [dict(zip(["batch_id", "file", "mode", "status", "rows", "ingested_at"], r)) for r in cur.fetchall()]
    except Exception:
        pass                                               # no loads yet
    runs = {}
    for dag_id in ("sdi_generate_data", "sdi_pipeline", "ier_generate_data", "ier_pipeline"):
        try:
            data = call("GET", f"/dags/{dag_id}/dagRuns?order_by=-execution_date&limit=3")["dag_runs"]
            runs[dag_id] = [{"run_id": r["dag_run_id"], "state": r["state"]} for r in data]
        except Exception as e:
            runs[dag_id] = f"Airflow not reachable: {e}"
    return {"files_waiting": waiting, "last_loads": loads, "airflow_runs": runs}


@app.get("/requests")
def requests_log(limit: int = 50):
    """The last calls made to this API."""
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        cur.execute("""SELECT request_id, requested_at, endpoint, file_name, rows_received, status, message
                       FROM monitoring.api_requests ORDER BY request_id DESC LIMIT %s""", (limit,))
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

# ------------------------------------------------------------------ action buttons (Phase 2)
# Power BI buttons can only OPEN a web address (Action type "Web URL"), so these are GET endpoints
# that do the work and answer with a short page the user can read and close.
def page(title, text, ok=True):
    colour = "#1E8449" if ok else "#C0392B"
    return HTMLResponse(f"""<html><head><title>{title}</title></head>
        <body style="font-family:Segoe UI,Arial;max-width:640px;margin:60px auto">
        <h2 style="color:{colour}">{title}</h2><p style="font-size:16px">{text}</p>
        <p style="color:#666">You can close this tab and press <b>Refresh</b> in Power BI.</p></body></html>""")


@app.get("/actions/reorder", response_class=HTMLResponse)
def action_reorder(gtin14: str = "", medicine: str = "", hospital_id: str = "", hospital: str = "",
                   qty: float = 0, stock_status: str = ""):
    """Power BI button 'Raise reorder request': saves the selected row in monitoring.reorder_requests."""
    if not gtin14 or not hospital_id:
        log_request("/actions/reorder", status="rejected", message="no row selected")
        return page("Select one row first", "Click exactly one row in the reorder list, then press the button.", ok=False)
    if qty <= 0:
        log_request("/actions/reorder", status="rejected", message=f"{medicine} @ {hospital}: nothing to order")
        return page("Nothing to order", f"{medicine} at {hospital} has enough stock (suggested order is 0).", ok=False)
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO monitoring.reorder_requests
                           (gtin14, med_name, hospital_id, hospital_name, order_qty, stock_status)
                       VALUES (%s, %s, %s, %s, %s, %s) RETURNING request_id""",
                    (gtin14, medicine, hospital_id, hospital, round(qty), stock_status))
        request_id = cur.fetchone()[0]
    log_request("/actions/reorder", rows=round(qty), message=f"#{request_id} {medicine} @ {hospital}")
    return page(f"Reorder request #{request_id} saved",
                f"{round(qty):,} packs of <b>{medicine}</b> for <b>{hospital}</b> ({stock_status}).")


@app.get("/actions/next-refresh", response_class=HTMLResponse)
def action_next_refresh():
    """Power BI button 'Load new data': starts the generator for the next refresh number."""
    done = [int(p.stem[len("refresh"):-len("_stats")]) for p in config.GENERATED.glob("refresh*_stats.json")]
    refresh = max(done, default=0) + 1
    try:
        run = trigger("sdi_generate_data", {"refresh": refresh})
    except Exception as e:
        log_request("/actions/next-refresh", status="failed", message=str(e))
        return page("Airflow could not be reached", str(e), ok=False)
    log_request("/actions/next-refresh", message=f"refresh {refresh}: {run['dag_run_id']}")
    return page(f"Refresh {refresh} started",
                "The generator is writing 3 new months of data. The pipeline loads and publishes it within "
                "about 5 minutes (watch it in Airflow or Grafana).")


@app.get("/actions/run-pipeline", response_class=HTMLResponse)
def action_run_pipeline():
    """Power BI button 'Run pipeline now'."""
    try:
        run = trigger("sdi_pipeline")
    except Exception as e:
        log_request("/actions/run-pipeline", status="failed", message=str(e))
        return page("Airflow could not be reached", str(e), ok=False)
    log_request("/actions/run-pipeline", message=run["dag_run_id"])
    return page("Pipeline started", f"Run <b>{run['dag_run_id']}</b> is on its way. It only loads data if new files "
                                     "are waiting in data/landing.")

DUE_DAYS = {"1 High": 3, "2 Medium": 7, "3 Low": 14}      # how soon a task is due, by alert severity


@app.get("/actions/create-task", response_class=HTMLResponse)
def action_create_task(alert_id: str = ""):
    """Power BI button 'Create task': copies the selected KPI alert into monitoring.action_tasks."""
    if not alert_id:
        log_request("/actions/create-task", status="rejected", message="no alert selected")
        return page("Select one alert first", "Click exactly one alert in the list, then press the button.", ok=False)
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        cur.execute("""SELECT area, severity, title, likely_cause, recommended_action, owner
                       FROM bi.agg_kpi_alerts WHERE alert_id = %s""", (alert_id,))
        alert = cur.fetchone()
        if alert is None:
            log_request("/actions/create-task", status="rejected", message=f"unknown alert {alert_id}")
            return page("Alert not found", "Press Refresh in Power BI and try again.", ok=False)
        cur.execute("SELECT task_id FROM monitoring.action_tasks WHERE alert_id = %s AND status = 'Open'", (alert_id,))
        open_task = cur.fetchone()
        if open_task:
            log_request("/actions/create-task", status="rejected", message=f"task #{open_task[0]} already open")
            return page(f"Task #{open_task[0]} is already open", f"{alert[2]} already has an open task.", ok=False)
        area, severity, title, cause, action, owner = alert
        due = dt.date.today() + dt.timedelta(days=DUE_DAYS.get(severity, 7))
        cur.execute("""INSERT INTO monitoring.action_tasks
                           (alert_id, area, severity, title, likely_cause, recommended_action, owner, due_date)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING task_id""",
                    (alert_id, area, severity, title, cause, action, owner, due))
        task_id = cur.fetchone()[0]
    log_request("/actions/create-task", message=f"#{task_id} {title}")
    return page(f"Task #{task_id} created",
                f"<b>{action}</b><br>Owner: {owner} &middot; due {due:%d %b %Y}<br>Why: {title} ({cause}).")


@app.get("/actions/task-done", response_class=HTMLResponse)
def action_task_done(task_id: int = 0):
    """Power BI button 'Mark task done'."""
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        cur.execute("""UPDATE monitoring.action_tasks SET status = 'Done', done_at = now()
                       WHERE task_id = %s AND status = 'Open' RETURNING title""", (task_id,))
        row = cur.fetchone()
    if row is None:
        log_request("/actions/task-done", status="rejected", message=f"task {task_id} not open")
        return page("Select one open task first", "Click exactly one open task in the task list.", ok=False)
    log_request("/actions/task-done", message=f"#{task_id} done")
    return page(f"Task #{task_id} done", row[0])

@app.get("/actions/no-action", response_class=HTMLResponse)
def action_no_action(area: str = "This KPI"):
    """Power BI KPI button when there is no open problem: nothing to fix."""
    log_request("/actions/no-action", message=area)
    return page(f"{area} is on track", "No alert is open for this selection, so there is nothing to fix right now.")


# ------------------------------------------------------------------ Phase 2: IER (Inventory, Expiry & Replenishment)
# Phase 2 keeps ONE action button: 'Raise replenishment order' (saved in monitoring.ier_replenishment_orders),
# plus the refresh helpers. The IER mart still computes alerts (agg_ier_alerts) for the Phase 4 action center.
from ier import config as ier_config     # noqa: E402  (IER folders and schema)

@app.on_event("startup")
def create_ier_tables():
    try:
        with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
            cur.execute(open(ier_config.SQL_DIR / "00_staging_and_monitoring.sql", encoding="utf-8").read())
    except Exception as e:
        print("database not ready yet:", e)


@app.post("/ier/files")
def ier_upload_file(file: UploadFile = File(..., description="CSV file whose name starts with 01_, 02_, 03_ or 04_"),
                    stream: bool = Query(False, description="true = load it as a stream (micro-batches)")):
    """Upload a CSV file for the IER pipeline. It is saved into data/ier/landing and loaded by the next ier_pipeline run."""
    name = Path(file.filename or "").name
    prefix = next((p for p in ier_config.FILE_TABLES if name.lower().startswith(p)), None)
    if not name.lower().endswith(".csv") or prefix is None:
        log_request("/ier/files", name, status="rejected", message="unknown file name")
        raise HTTPException(400, f"File name must end with .csv and start with one of: {list(ier_config.FILE_TABLES)}")
    ier_config.LANDING.mkdir(parents=True, exist_ok=True)
    final = ier_config.LANDING / f"{prefix}_api_{stamp()}{ier_config.STREAM_MARKER if stream else ''}.csv"
    tmp = final.with_suffix(".part")
    with open(tmp, "wb") as out:
        shutil.copyfileobj(file.file, out)
    with open(tmp, newline="", encoding="utf-8-sig") as f:
        rows = sum(1 for _ in f) - 1
    if rows <= 0:
        tmp.unlink(missing_ok=True)
        log_request("/ier/files", name, 0, "rejected", "file has no data rows")
        raise HTTPException(400, "File rejected: file has no data rows")
    os.replace(tmp, final)
    log_request("/ier/files", final.name, rows, "success", "stream" if stream else "batch")
    return {"saved_as": final.name, "rows": rows, "mode": "stream" if stream else "batch"}


@app.get("/actions/ier/next-refresh", response_class=HTMLResponse)
def ier_next_refresh():
    """IER: start the generator for the next refresh number (1 = Jan-Mar 2026, 2 = Apr-Jun 2026 ...)."""
    done = [int(p.stem[len("refresh"):-len("_stats")]) for p in ier_config.GENERATED.glob("refresh*_stats.json")]
    refresh = max(done, default=0) + 1
    try:
        run = trigger("ier_generate_data", {"refresh": refresh})
    except Exception as e:
        log_request("/actions/ier/next-refresh", status="failed", message=str(e))
        return page("Airflow could not be reached", str(e), ok=False)
    log_request("/actions/ier/next-refresh", message=f"refresh {refresh}: {run['dag_run_id']}")
    return page(f"IER refresh {refresh} started",
                "The generator is writing 3 new months of warehouse snapshots, deliveries and batches. "
                "The ier_pipeline loads and publishes them within about 5 minutes (watch it in Airflow).")


@app.get("/actions/ier/run-pipeline", response_class=HTMLResponse)
def ier_run_pipeline():
    """IER: start the ier_pipeline DAG now (instead of waiting up to 5 minutes)."""
    try:
        run = trigger("ier_pipeline")
    except Exception as e:
        log_request("/actions/ier/run-pipeline", status="failed", message=str(e))
        return page("Airflow could not be reached", str(e), ok=False)
    log_request("/actions/ier/run-pipeline", message=run["dag_run_id"])
    return page("IER pipeline started", f"Run <b>{run['dag_run_id']}</b> is on its way.")


@app.get("/actions/ier/replenish", response_class=HTMLResponse)
def ier_replenish(gtin14: str = "", medicine: str = "", warehouse_id: str = "", warehouse: str = "",
                  qty: float = 0, stock_status: str = ""):
    """IER button 'Raise replenishment order': saves the selected row in monitoring.ier_replenishment_orders."""
    if not gtin14 or not warehouse_id:
        log_request("/actions/ier/replenish", status="rejected", message="no row selected")
        return page("Select one row first", "Click exactly one row in the replenishment list, then press the button.", ok=False)
    if qty <= 0:
        log_request("/actions/ier/replenish", status="rejected", message=f"{medicine} @ {warehouse}: nothing to order")
        return page("Nothing to order", f"{medicine} at {warehouse} has enough stock (suggested order is 0).", ok=False)
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO monitoring.ier_replenishment_orders
                           (gtin14, med_name, warehouse_id, warehouse_name, order_qty, stock_status)
                       VALUES (%s, %s, %s, %s, %s, %s) RETURNING order_id""",
                    (gtin14, medicine, warehouse_id, warehouse, round(qty), stock_status))
        order_id = cur.fetchone()[0]
    log_request("/actions/ier/replenish", rows=round(qty), message=f"#{order_id} {medicine} @ {warehouse}")
    return page(f"Replenishment order #{order_id} saved",
                f"{round(qty):,} packs of <b>{medicine}</b> for <b>{warehouse}</b> ({stock_status}).")


# ------------------------------------------------------------------ Phase 3: TCC (Traceability & Cold Chain)
# Phase 3 has TWO action buttons: 'Place quality hold' (saved in monitoring.tcc_quality_holds)
# and 'Contact carrier' (saved in monitoring.tcc_carrier_contacts),
# plus the refresh helpers. The TCC mart also computes alerts (agg_tcc_alerts) for the Phase 4 action center.
from tcc import config as tcc_config     # noqa: E402  (TCC folders and schema)


@app.on_event("startup")
def create_tcc_tables():
    try:
        with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
            cur.execute(open(tcc_config.SQL_DIR / "00_staging_and_monitoring.sql", encoding="utf-8").read())
    except Exception as e:
        print("database not ready yet:", e)


@app.post("/tcc/files")
def tcc_upload_file(file: UploadFile = File(..., description="CSV file whose name starts with 01_, 03_, 04_ or 07_ "
                                                             "(07_ IoT files are always streamed)")):
    """Upload a CSV file for the TCC pipeline. It is saved into data/tcc/landing and loaded by the next
    tcc_pipeline run (every 2 minutes)."""
    name = Path(file.filename or "").name
    prefix = next((p for p in tcc_config.FILE_TABLES if name.lower().startswith(p)), None)
    if not name.lower().endswith(".csv") or prefix is None:
        log_request("/tcc/files", name, status="rejected", message="unknown file name")
        raise HTTPException(400, f"File name must end with .csv and start with one of: {list(tcc_config.FILE_TABLES)}")
    tcc_config.LANDING.mkdir(parents=True, exist_ok=True)
    final = tcc_config.LANDING / f"{prefix}_api_{stamp()}.csv"
    tmp = final.with_suffix(".part")
    with open(tmp, "wb") as out:
        shutil.copyfileobj(file.file, out)
    with open(tmp, newline="", encoding="utf-8-sig") as f:
        rows = sum(1 for _ in f) - 1
    if rows <= 0:
        tmp.unlink(missing_ok=True)
        log_request("/tcc/files", name, 0, "rejected", "file has no data rows")
        raise HTTPException(400, "File rejected: file has no data rows")
    os.replace(tmp, final)
    mode = "stream" if prefix.startswith(tcc_config.STREAM_PREFIX) else "batch"
    log_request("/tcc/files", final.name, rows, "success", mode)
    return {"saved_as": final.name, "rows": rows, "mode": mode}


@app.get("/actions/tcc/next-refresh", response_class=HTMLResponse)
def tcc_next_refresh():
    """TCC: start the generator for the next refresh number (1 = Jan-Mar 2026, 2 = Apr-Jun 2026 ...)."""
    done = [int(p.stem[len("refresh"):-len("_stats")]) for p in tcc_config.GENERATED.glob("refresh*_stats.json")]
    refresh = max(done, default=0) + 1
    try:
        run = trigger("tcc_generate_data", {"refresh": refresh})
    except Exception as e:
        log_request("/actions/tcc/next-refresh", status="failed", message=str(e))
        return page("Airflow could not be reached", str(e), ok=False)
    log_request("/actions/tcc/next-refresh", message=f"refresh {refresh}: {run['dag_run_id']}")
    return page(f"TCC refresh {refresh} started",
                "The generator is writing 3 new months of sensor readings, deliveries and warehouse snapshots. "
                "The tcc_pipeline (every 2 minutes) streams one month per run – refresh Power BI after each run "
                "to watch the months arrive.")


@app.get("/actions/tcc/run-pipeline", response_class=HTMLResponse)
def tcc_run_pipeline():
    """TCC: start the tcc_pipeline DAG now (instead of waiting up to 2 minutes)."""
    try:
        run = trigger("tcc_pipeline")
    except Exception as e:
        log_request("/actions/tcc/run-pipeline", status="failed", message=str(e))
        return page("Airflow could not be reached", str(e), ok=False)
    log_request("/actions/tcc/run-pipeline", message=run["dag_run_id"])
    return page("TCC pipeline started", f"Run <b>{run['dag_run_id']}</b> is on its way.")


@app.get("/actions/tcc/hold", response_class=HTMLResponse)
def tcc_hold(reading: str = "", device: str = "", location: str = "", warehouse: str = "", shipment: str = "",
             time: str = "", temp: float = 0, allowed: str = ""):
    """TCC button 'Place quality hold': saves the selected excursion in monitoring.tcc_quality_holds."""
    if not reading:
        log_request("/actions/tcc/hold", status="rejected", message="no excursion selected")
        return page("Select one excursion first",
                    "Click exactly one row in the excursion list, then press the button.", ok=False)
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        cur.execute("SELECT hold_id FROM monitoring.tcc_quality_holds WHERE sensor_reading_id = %s", (reading,))
        old = cur.fetchone()
        if old:
            log_request("/actions/tcc/hold", status="rejected", message=f"{reading} already on hold #{old[0]}")
            return page(f"Already on hold (#{old[0]})", f"The excursion at <b>{location}</b> is already on hold.", ok=False)
        cur.execute("""INSERT INTO monitoring.tcc_quality_holds (sensor_reading_id, device_id, location, warehouse_name,
                           shipment_id, event_time, temperature_c, allowed_range)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING hold_id""",
                    (reading, device, location, warehouse, shipment if shipment not in ("", "NONE") else None,
                     time, temp, allowed))
        hold_id = cur.fetchone()[0]
    log_request("/actions/tcc/hold", message=f"#{hold_id} {location} {time}")
    return page(f"Quality hold #{hold_id} placed",
                f"Stock at <b>{location}</b> ({warehouse}) is on hold until QA checks it: "
                f"{temp:.1f} °C on {time}, allowed {allowed}.")


@app.get("/actions/tcc/contact", response_class=HTMLResponse)
def tcc_contact(shipment: str = "", carrier: str = "", vehicle: str = "", medicine: str = "", delivered: str = "",
                alerts: int = 0, temp: float = 0, allowed: str = "", otif: str = ""):
    """TCC button 'Contact carrier': saves the selected shipment in monitoring.tcc_carrier_contacts."""
    if not shipment or shipment == "NONE":
        log_request("/actions/tcc/contact", status="rejected", message="no shipment selected")
        return page("Select one shipment first",
                    "Click exactly one row in the shipment table, then press the button.", ok=False)
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        cur.execute("SELECT contact_id FROM monitoring.tcc_carrier_contacts WHERE shipment_id = %s", (shipment,))
        old = cur.fetchone()
        if old:
            log_request("/actions/tcc/contact", status="rejected", message=f"{shipment} already requested #{old[0]}")
            return page(f"Already requested (#{old[0]})",
                        f"A contact request to <b>{carrier}</b> about shipment <b>{shipment}</b> already exists.", ok=False)
        cur.execute("""INSERT INTO monitoring.tcc_carrier_contacts (shipment_id, carrier_name, vehicle_id, medicine,
                           delivery_date, alerts, max_temp_c, allowed_range, otif)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING contact_id""",
                    (shipment, carrier, vehicle, medicine, delivered or None, alerts, temp, allowed, otif))
        contact_id = cur.fetchone()[0]
    log_request("/actions/tcc/contact", message=f"#{contact_id} {carrier} {shipment}")
    return page(f"Carrier contact request #{contact_id} saved",
                f"<b>{carrier}</b> is to be contacted about shipment <b>{shipment}</b> ({medicine}): "
                f"{alerts} knocks or breaches, highest temperature {temp:.1f} °C (allowed {allowed}), "
                f"on time in full: {'yes' if otif == 'Y' else 'no'}.")


# ------------------------------------------------------------------ Phase 4: Enterprise (360 + simulator)
# ONE Power BI button on the Action Center page: 'Accept action' (saved in monitoring.ent_actions),
# plus helpers to start / stop the real-time simulator and to run the master DAG now.
from ent import config as ent_config     # noqa: E402  (enterprise folders; no DuckDB needed in the API)


@app.on_event("startup")
def create_ent_tables():
    try:
        with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
            cur.execute(open(ent_config.SQL_DIR / "00_monitoring.sql", encoding="utf-8").read())
    except Exception as e:
        print("database not ready yet:", e)


@app.get("/actions/ent/act", response_class=HTMLResponse)
def ent_act(warehouse_id: str = "", warehouse: str = "", gtin14: str = "", medicine: str = "", status: str = "",
            action: str = "", qty: float = 0, from_warehouse: str = "", as_of: str = ""):
    """Power BI button 'Accept action': saves the selected recommendation in monitoring.ent_actions."""
    if not warehouse_id or not gtin14:
        log_request("/actions/ent/act", status="rejected", message="no row selected")
        return page("Select one row first", "Click exactly one row in the action list, then press the button.", ok=False)
    if not action or action == "No action":
        log_request("/actions/ent/act", status="rejected", message=f"{medicine} @ {warehouse}: nothing to do")
        return page("Nothing to do", f"{medicine} at {warehouse} needs no action on {as_of}.", ok=False)
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        cur.execute("""SELECT action_id FROM monitoring.ent_actions WHERE warehouse_id = %s AND gtin14 = %s
                       AND action = %s AND status = 'Open'""", (warehouse_id, gtin14, action))
        old = cur.fetchone()
        if old:
            log_request("/actions/ent/act", status="rejected", message=f"already open #{old[0]}")
            return page(f"Already accepted (#{old[0]})",
                        f"<b>{action}</b> for {medicine} at {warehouse} is already open.", ok=False)
        cur.execute("""INSERT INTO monitoring.ent_actions (as_of_date, warehouse_id, gtin14, med_name, stock_status,
                           action, quantity, from_warehouse) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING action_id""",
                    (as_of or None, warehouse_id, gtin14, medicine, status, action, round(qty),
                     from_warehouse or None))
        action_id = cur.fetchone()[0]
    log_request("/actions/ent/act", rows=round(qty), message=f"#{action_id} {action}: {medicine} @ {warehouse}")
    return page(f"Action #{action_id} accepted",
                f"<b>{action}</b>: {round(qty):,} packs of <b>{medicine}</b> for <b>{warehouse}</b> ({status}).")


@app.get("/actions/ent/start-simulator", response_class=HTMLResponse)
def ent_start_simulator(refresh: int = 0, tick_seconds: float = ent_config.SIM_TICK_SECONDS,
                        days_per_tick: int = ent_config.SIM_DAYS_PER_TICK, continuous: bool = False):
    """Start the multi-threaded real-time simulator (refresh 0 = the next one)."""
    stop = ent_config.SIM_DIR / "STOP"
    if stop.exists():
        stop.unlink()
    try:
        run = trigger("enterprise_simulator", {"refresh": refresh, "tick_seconds": tick_seconds,
                                               "days_per_tick": days_per_tick, "continuous": continuous})
    except Exception as e:
        log_request("/actions/ent/start-simulator", status="failed", message=str(e))
        return page("Airflow could not be reached", str(e), ok=False)
    log_request("/actions/ent/start-simulator", message=run["dag_run_id"])
    return page("Real-time simulator started",
                f"Five threads now drop one simulated week of manufacturing, shipments, warehouse snapshots, "
                f"sales and IoT readings every {tick_seconds:.0f} s. The enterprise_master DAG (every 5 minutes) "
                f"loads them. Watch Grafana <b>ENT – Real-time Simulator</b>.")


@app.get("/actions/ent/stop-simulator", response_class=HTMLResponse)
def ent_stop_simulator():
    """Stop the simulator after the current tick (creates data/sim/STOP)."""
    ent_config.SIM_DIR.mkdir(parents=True, exist_ok=True)
    (ent_config.SIM_DIR / "STOP").write_text("stop")
    log_request("/actions/ent/stop-simulator")
    return page("Simulator will stop", "The simulator finishes the current week and stops.")


@app.get("/actions/ent/run-master", response_class=HTMLResponse)
def ent_run_master():
    """Run the enterprise_master DAG now (rebuilds the enterprise layer even if no mart changed)."""
    try:
        run = trigger("enterprise_master", {"force": True})
    except Exception as e:
        log_request("/actions/ent/run-master", status="failed", message=str(e))
        return page("Airflow could not be reached", str(e), ok=False)
    log_request("/actions/ent/run-master", message=run["dag_run_id"])
    return page("Master DAG started", f"Run <b>{run['dag_run_id']}</b> is on its way.")


@app.get("/ent/status")
def ent_status():
    """Simulator runs, mart freshness and the last end-to-end SLA results."""
    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        out = {}
        for key, sql in {
            "simulator_runs": """SELECT sim_run_id, refresh, months, ticks_done, ticks_planned, status, started_at::text
                                 FROM monitoring.ent_simulator_runs ORDER BY started_at DESC LIMIT 5""",
            "mart_health": """SELECT DISTINCT ON (mart) mart, data_up_to::text, files_waiting, status, checked_at::text
                              FROM monitoring.ent_mart_health ORDER BY mart, checked_at DESC""",
            "sla": """SELECT dag_run_id, end_to_end_minutes::float, sla_met, published_at::text
                      FROM monitoring.ent_sla ORDER BY recorded_at DESC LIMIT 5""",
            "open_actions": "SELECT COUNT(*) FROM monitoring.ent_actions WHERE status = 'Open'"}.items():
            cur.execute(sql)
            cols = [c[0] for c in cur.description]
            out[key] = [dict(zip(cols, r)) for r in cur.fetchall()]
    return out
