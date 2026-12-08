"""DAG 5 – tcc_pipeline: the Phase 3 Traceability & Cold Chain (TCC) pipeline.

Runs every 2 MINUTES (micro-batch / high-frequency schedule for the IoT sensor stream). The first task is a
FILE WATCHER on data/tcc/landing: if no CSV file is waiting, the run is skipped. When files arrive:

 wait_for_files -> setup_databases -> ingest_batch_files -> stream_sensor_readings -> validate_staging
   -> load_dimensions -> load_facts -> partition_readings -> build_summary_tables
   -> collect_storage_metrics -> run_analytical_queries -> publish_to_powerbi

stream_sensor_readings streams ONE IoT file per run (micro-batches of 1,000 readings, each checked against its
allowed temperature range), so a 3-month refresh reaches Power BI month by month, one month every ~2 minutes.
"""
import datetime as dt
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

from tcc import ingest, validate, build_mart, query_layer, storage_metrics, publish_bi

default_args = dict(owner="tcc", retries=1, retry_delay=dt.timedelta(minutes=1))

with DAG(
    dag_id="tcc_pipeline",
    description="TCC: landing -> Postgres staging (IoT as a stream) -> DuckDB star schema -> query layer -> Power BI",
    start_date=dt.datetime(2026, 1, 1),
    # Phase 4: ENT_MASTER_MODE=1 (docker-compose) -> no own schedule, the enterprise_master DAG triggers it
    schedule=None if os.getenv("ENT_MASTER_MODE", "0") == "1" else "*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["tcc", "phase3"],
) as dag:

    wait_for_files = PythonSensor(
        task_id="wait_for_files",
        python_callable=ingest.files_waiting,
        poke_interval=20,          # look into data/tcc/landing every 20 seconds
        timeout=90,                # give up after 1.5 min -> run is 'skipped' (next run in 2 min)
        mode="reschedule",
        soft_fail=True,
    )

    def task(task_id, fn):
        return PythonOperator(task_id=task_id, python_callable=fn)

    setup = task("setup_databases", ingest.setup_databases)
    batch = task("ingest_batch_files", ingest.ingest_batch_files)
    stream = task("stream_sensor_readings", ingest.ingest_stream_files)
    check = task("validate_staging", validate.validate_staging)
    dims = task("load_dimensions", build_mart.load_dimensions)
    facts = task("load_facts", build_mart.load_facts)
    parts = task("partition_readings", build_mart.partition_readings)
    summary = task("build_summary_tables", query_layer.build_summary_tables)
    storage = task("collect_storage_metrics", storage_metrics.collect_storage_metrics)
    queries = task("run_analytical_queries", query_layer.run_queries)
    publish = task("publish_to_powerbi", publish_bi.publish_bi)

    (wait_for_files >> setup >> batch >> stream >> check >> dims >> facts
     >> parts >> summary >> storage >> queries >> publish)
