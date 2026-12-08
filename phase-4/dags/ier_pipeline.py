"""DAG 3 – ier_pipeline: the Phase 2 Inventory, Expiry & Replenishment (IER) pipeline.

Runs every 5 minutes. The first task is a FILE WATCHER on data/ier/landing: if no CSV file is waiting,
the run is skipped. When files arrive, all steps run in order:

 wait_for_files -> setup_databases -> ingest_batch_files -> ingest_stream_files -> validate_staging
   -> load_dimensions -> load_facts -> partition_snapshots -> build_summary_tables
   -> collect_storage_metrics -> run_analytical_queries -> publish_to_powerbi
"""
import datetime as dt
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

from ier import ingest, validate, build_mart, query_layer, storage_metrics, publish_bi

default_args = dict(owner="ier", retries=1, retry_delay=dt.timedelta(minutes=1))

with DAG(
    dag_id="ier_pipeline",
    description="IER: landing -> Postgres staging -> DuckDB star schema -> query layer -> Power BI",
    start_date=dt.datetime(2026, 1, 1),
    # Phase 4: ENT_MASTER_MODE=1 (docker-compose) -> no own schedule, the enterprise_master DAG triggers it
    schedule=None if os.getenv("ENT_MASTER_MODE", "0") == "1" else "*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ier", "phase2"],
) as dag:

    wait_for_files = PythonSensor(
        task_id="wait_for_files",
        python_callable=ingest.files_waiting,
        poke_interval=30,          # look into data/ier/landing every 30 seconds
        timeout=240,               # give up after 4 min -> run is 'skipped' (next run in 5 min)
        mode="reschedule",
        soft_fail=True,
    )

    def task(task_id, fn):
        return PythonOperator(task_id=task_id, python_callable=fn)

    setup = task("setup_databases", ingest.setup_databases)
    batch = task("ingest_batch_files", ingest.ingest_batch_files)
    stream = task("ingest_stream_files", ingest.ingest_stream_files)
    check = task("validate_staging", validate.validate_staging)
    dims = task("load_dimensions", build_mart.load_dimensions)
    facts = task("load_facts", build_mart.load_facts)
    parts = task("partition_snapshots", build_mart.partition_snapshots)
    summary = task("build_summary_tables", query_layer.build_summary_tables)
    storage = task("collect_storage_metrics", storage_metrics.collect_storage_metrics)
    queries = task("run_analytical_queries", query_layer.run_queries)
    publish = task("publish_to_powerbi", publish_bi.publish_bi)

    (wait_for_files >> setup >> batch >> stream >> check >> dims >> facts
     >> parts >> summary >> storage >> queries >> publish)
