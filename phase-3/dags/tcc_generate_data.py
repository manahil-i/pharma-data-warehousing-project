"""DAG 6 – tcc_generate_data: the Phase 3 data oversampling generator (run it by hand).

Trigger it with a config such as {"refresh": 1}. It writes new CSV files into data/tcc/landing:
deliveries and warehouse snapshots (batch) + one IoT sensor file per month (stream).
The tcc_pipeline DAG (every 2 minutes) loads the batch files and streams one month per run
= the dashboard fills up month by month.
"""
import datetime as dt

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from tcc import generate_data


def _generate(**context):
    return generate_data.generate(refresh=context["params"]["refresh"])


with DAG(
    dag_id="tcc_generate_data",
    description="Create 3 new months of IoT sensor readings (stream), deliveries and warehouse snapshots (batch)",
    start_date=dt.datetime(2026, 1, 1),
    schedule=None,                 # manual only
    catchup=False,
    params={"refresh": Param(1, type="integer", minimum=1, description="1 = Jan-Mar 2026, 2 = Apr-Jun 2026, ...")},
    tags=["tcc", "generator"],
) as dag:
    PythonOperator(task_id="generate_refresh_files", python_callable=_generate)
