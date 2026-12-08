-- =====================================================================
-- Phase 4 – Enterprise layer: monitoring tables in PostgreSQL (Grafana reads these)
-- Safe to run every time (IF NOT EXISTS).
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS monitoring;

-- one row per step of the enterprise build (dimensions, facts, 360 table, summaries, publish)
CREATE TABLE IF NOT EXISTS monitoring.ent_build_log (
    log_id SERIAL PRIMARY KEY, run_id TEXT, step TEXT, table_name TEXT, rows_out BIGINT,
    duration_ms NUMERIC(12,1), status TEXT, error_message TEXT, logged_at TIMESTAMP DEFAULT now());

-- cross-mart conformance checks (do the three marts agree on dates, warehouses and medicines?)
CREATE TABLE IF NOT EXISTS monitoring.ent_conformance (
    check_id SERIAL PRIMARY KEY, run_id TEXT, check_name TEXT, mart TEXT, bad_rows BIGINT,
    status TEXT, detail TEXT, checked_at TIMESTAMP DEFAULT now());

-- freshness of every mart, seen by the master DAG (one row per mart per master run)
CREATE TABLE IF NOT EXISTS monitoring.ent_mart_health (
    health_id SERIAL PRIMARY KEY, run_id TEXT, mart TEXT, data_up_to DATE, last_loaded_at TIMESTAMP,
    minutes_since_load NUMERIC(10,1), files_waiting INTEGER, fact_rows BIGINT, status TEXT,
    checked_at TIMESTAMP DEFAULT now(), size_mb NUMERIC(12,3));
ALTER TABLE monitoring.ent_mart_health ADD COLUMN IF NOT EXISTS size_mb NUMERIC(12,3);

-- end-to-end service level of every master run: from the first new file in staging to Power BI (bi_ent)
CREATE TABLE IF NOT EXISTS monitoring.ent_sla (
    sla_id SERIAL PRIMARY KEY, run_id TEXT, dag_run_id TEXT, first_new_data_at TIMESTAMP,
    published_at TIMESTAMP, end_to_end_minutes NUMERIC(10,2), sla_minutes INTEGER, sla_met BOOLEAN,
    new_batches INTEGER, recorded_at TIMESTAMP DEFAULT now());

-- SLA misses reported by Airflow itself (sla_miss_callback of the master DAG)
CREATE TABLE IF NOT EXISTS monitoring.ent_sla_misses (
    miss_id SERIAL PRIMARY KEY, dag_id TEXT, task_id TEXT, logical_date TIMESTAMP, sla_minutes INTEGER,
    recorded_at TIMESTAMP DEFAULT now());

-- retries, failures and successes of master-DAG tasks (retry policy in action)
CREATE TABLE IF NOT EXISTS monitoring.ent_task_events (
    event_id SERIAL PRIMARY KEY, dag_id TEXT, task_id TEXT, dag_run_id TEXT, try_number INTEGER,
    event TEXT, duration_sec NUMERIC(10,1), message TEXT, logged_at TIMESTAMP DEFAULT now());

-- cross-mart analytical queries: raw (join the 3 mart files) vs optimised (enterprise tables)
CREATE TABLE IF NOT EXISTS monitoring.ent_query_log (
    log_id SERIAL PRIMARY KEY, run_id TEXT, query_name TEXT, widget TEXT, variant TEXT,
    started_at TIMESTAMP, duration_ms NUMERIC(12,3), rows_returned INTEGER, status TEXT, error_message TEXT);

-- real-time simulator: one row per file a producer thread drops into a landing folder
CREATE TABLE IF NOT EXISTS monitoring.ent_simulator_runs (
    sim_run_id TEXT PRIMARY KEY, refresh INTEGER, months TEXT, days_per_tick INTEGER, tick_seconds NUMERIC(8,1),
    threads INTEGER, ticks_planned INTEGER, ticks_done INTEGER DEFAULT 0, status TEXT,
    started_at TIMESTAMP DEFAULT now(), finished_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS monitoring.ent_simulator_log (
    log_id SERIAL PRIMARY KEY, sim_run_id TEXT, refresh INTEGER, tick INTEGER, thread_name TEXT, source TEXT,
    sim_from DATE, sim_to DATE, target_mart TEXT, file_name TEXT, rows_written INTEGER,
    duration_ms NUMERIC(10,1), written_at TIMESTAMP DEFAULT now());

-- Power BI button on the Action Center page: actions the planner accepted
CREATE TABLE IF NOT EXISTS monitoring.ent_actions (
    action_id SERIAL PRIMARY KEY, as_of_date DATE, warehouse_id TEXT, gtin14 TEXT, med_name TEXT,
    stock_status TEXT, action TEXT, quantity INTEGER, from_warehouse TEXT, requested_by TEXT DEFAULT 'Power BI',
    status TEXT DEFAULT 'Open', created_at TIMESTAMP DEFAULT now());
