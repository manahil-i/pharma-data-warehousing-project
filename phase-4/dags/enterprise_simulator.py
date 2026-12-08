"""DAG 8 – enterprise_simulator: the Phase 4 multi-threaded real-time simulator (manual).

  prepare_refresh  -> the SDI, IER and TCC generators create the next 3-month refresh into data/sim/outbox
  stream_refresh   -> 5 producer threads (manufacturing, shipments, warehouse, sales, IoT) drop one simulated
                      week of every source into the landing folders every 45 s; enterprise_master picks it up

Parameters (Trigger DAG w/ config):
  refresh        0 = the next one (1 = Jan–Mar 2026, 2 = Apr–Jun 2026 ...)
  days_per_tick  simulated days per tick (default 7)
  tick_seconds   real seconds between ticks (default 45)
  continuous     true = keep going refresh after refresh (24/7) until data/sim/STOP exists
For a real 24/7 run outside Airflow use:  docker compose --profile simulator up -d simulator
"""
import datetime as dt

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from ent import config, simulator

with DAG(
    dag_id="enterprise_simulator",
    description="Phase 4: multi-threaded real-time simulator (manufacturing, shipments, warehouse, sales, IoT)",
    start_date=dt.datetime(2026, 1, 1),
    schedule=None,                 # manual only
    catchup=False,
    max_active_runs=1,
    default_args=dict(owner="ent", retries=0),
    params={
        "refresh": Param(0, type="integer", minimum=0, description="0 = next refresh"),
        "days_per_tick": Param(config.SIM_DAYS_PER_TICK, type="integer", minimum=1, maximum=31),
        "tick_seconds": Param(config.SIM_TICK_SECONDS, type="number", minimum=0),
        "continuous": Param(False, type="boolean"),
    },
    tags=["enterprise", "phase4", "simulator"],
) as dag:

    def prepare(params, **_):
        n = int(params["refresh"]) or simulator.next_refresh()
        simulator.prepare(n)
        return n

    def stream(params, ti, **_):
        if simulator.STOP_FILE.exists():
            simulator.STOP_FILE.unlink()
        n = ti.xcom_pull(task_ids="prepare_refresh")
        status = simulator.simulate(n, params["days_per_tick"], params["tick_seconds"], params["continuous"])
        if status == "failed":
            raise RuntimeError("simulator failed – see the task log")
        return status

    p = PythonOperator(task_id="prepare_refresh", python_callable=prepare)
    s = PythonOperator(task_id="stream_refresh", python_callable=stream,
                       execution_timeout=dt.timedelta(hours=24))
    p >> s
