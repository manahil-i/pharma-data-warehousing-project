"""DAG 7 – enterprise_master: the Phase 4 MASTER ORCHESTRATION DAG (Enterprise Fact Constellation).

Runs every 5 minutes. In Phase 4 the three mart pipelines have NO schedule of their own
(ENT_MASTER_MODE=1 in docker-compose) – this DAG decides when they run:

  detect_new_files
     ├─ sdi_has_new_files ─► run_sdi_pipeline ─┐   (TriggerDagRunOperator, waits until the mart run finishes;
     ├─ ier_has_new_files ─► run_ier_pipeline ─┤    a mart without new files is skipped)
     └─ tcc_has_new_files ─► run_tcc_pipeline ─┤
                                               ▼
                              wait_for_marts_ready     CROSS-MART DEPENDENCY SENSOR: no mart pipeline running,
                                │                      all three mart files readable (no write lock)
                                ▼
                              any_mart_changed         skip the build if no mart loaded anything new
                                ▼
          setup_enterprise ► build_conformed_dims ► load_constellation_facts ► build_inventory_360
             ► check_conformance (quality gate) ► build_summary_tables ► run_cross_mart_queries
             ► publish_to_powerbi ► record_sla ► record_mart_health (runs on every master run)

Reliability: every task has 3 retries with exponential back-off (30 s, 60 s, 120 s, max 5 min), a 20-minute
execution timeout and an SLA of 10 minutes; retries, failures and SLA misses are written to monitoring tables
(Grafana "ENT – Pipeline Health"). The end-to-end SLA (new file -> Power BI within 15 minutes) is measured by
record_sla on every run.
"""
import datetime as dt

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.trigger_rule import TriggerRule

from ent import config, health, build_enterprise, query_layer, publish_bi

default_args = dict(
    owner="ent",
    retries=config.RETRIES,                                   # retry policy
    retry_delay=dt.timedelta(seconds=config.RETRY_DELAY_SEC),
    retry_exponential_backoff=True,                           # 30 s -> 60 s -> 120 s
    max_retry_delay=dt.timedelta(minutes=5),
    execution_timeout=dt.timedelta(minutes=20),
    sla=dt.timedelta(minutes=config.TASK_SLA_MINUTES),        # Airflow SLA per task
    on_retry_callback=health.on_retry,
    on_failure_callback=health.on_failure,
    on_success_callback=health.on_success,
)

with DAG(
    dag_id="enterprise_master",
    description="Phase 4: orchestrates SDI, IER and TCC, then builds the Enterprise Fact Constellation and Power BI 360",
    start_date=dt.datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=dt.timedelta(minutes=60),
    default_args=default_args,
    sla_miss_callback=health.sla_miss_callback,
    params={"force": False},                                  # trigger with {"force": true} to rebuild anyway
    tags=["enterprise", "phase4", "master"],
) as dag:

    detect = PythonOperator(task_id="detect_new_files", python_callable=health.detect_new_files)

    ready = PythonSensor(
        task_id="wait_for_marts_ready",
        python_callable=health.marts_ready,
        poke_interval=20,
        timeout=15 * 60,
        mode="reschedule",
        trigger_rule=TriggerRule.NONE_FAILED,                 # also runs when some marts had nothing new
    )

    for mart, dag_id in config.MART_DAGS.items():
        has_files = ShortCircuitOperator(
            task_id=f"{mart}_has_new_files",
            python_callable=lambda m=mart: health.files_waiting(m) > 0,
            ignore_downstream_trigger_rules=False,            # only skip this mart's trigger, not the rest
        )
        run_mart = TriggerDagRunOperator(
            task_id=f"run_{mart}_pipeline",
            trigger_dag_id=dag_id,
            trigger_run_id=f"master__{{{{ run_id }}}}__{mart}",
            reset_dag_run=True,                               # a retry re-runs the same mart run
            wait_for_completion=True,                         # the master waits for the mart to finish
            poke_interval=15,
            allowed_states=["success"],
            failed_states=["failed"],
            execution_timeout=dt.timedelta(minutes=30),
        )
        detect >> has_files >> run_mart >> ready

    health_now = PythonOperator(task_id="record_mart_health", python_callable=health.record_mart_health,
                                trigger_rule=TriggerRule.NONE_FAILED)     # runs on every master run

    changed = ShortCircuitOperator(
        task_id="any_mart_changed",
        python_callable=lambda **ctx: health.marts_changed(force=bool(ctx["params"].get("force"))),
        ignore_downstream_trigger_rules=False,                # record_mart_health still runs when nothing changed
    )

    def task(task_id, fn):
        return PythonOperator(task_id=task_id, python_callable=fn)

    setup = task("setup_enterprise", build_enterprise.setup_enterprise)
    dims = task("build_conformed_dims", build_enterprise.build_conformed_dims)
    facts = task("load_constellation_facts", build_enterprise.load_constellation_facts)
    i360 = task("build_inventory_360", build_enterprise.build_inventory_360)
    conform = task("check_conformance", health.check_conformance)
    summary = task("build_summary_tables", build_enterprise.build_summary_tables)
    queries = task("run_cross_mart_queries", query_layer.run_queries)
    publish = task("publish_to_powerbi", publish_bi.publish_bi)
    sla = PythonOperator(task_id="record_sla", python_callable=health.record_sla,
                         op_kwargs={"dag_run_id": "{{ run_id }}"})

    ready >> changed >> setup >> dims >> facts >> i360 >> conform >> summary >> queries >> publish >> sla >> health_now
