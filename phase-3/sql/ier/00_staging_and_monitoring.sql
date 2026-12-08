-- =====================================================================
-- PostgreSQL setup for the IER pipeline (Phase 2) – safe to run many times
--   staging.ier_*            : raw rows from the CSV files (created from each CSV header by ier/ingest.py)
--   monitoring.ier_*         : logs that feed the 4 IER Grafana dashboards
--   monitoring.ier_replenishment_orders : written by the Power BI 'Raise replenishment order' button
-- Shared with SDI: monitoring.etl_batches (control table) and the helper functions
-- staging.is_date / staging.is_num (created by sql/postgres/01_staging_and_monitoring.sql).
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS monitoring;

-- Batch ingestion dashboard
CREATE TABLE IF NOT EXISTS monitoring.ier_batch_ingestion_log (
    log_id SERIAL PRIMARY KEY, batch_id INTEGER, file_name TEXT, staging_table TEXT,
    started_at TIMESTAMP, ended_at TIMESTAMP, duration_sec NUMERIC(10,3),
    rows_read INTEGER, rows_loaded INTEGER, status TEXT, error_message TEXT
);

-- Streaming ingestion dashboard (one row per micro-batch)
CREATE TABLE IF NOT EXISTS monitoring.ier_stream_ingestion_log (
    log_id SERIAL PRIMARY KEY, batch_id INTEGER, file_name TEXT, micro_batch_no INTEGER,
    events_received INTEGER, events_loaded INTEGER, malformed_count INTEGER,
    emitted_at TIMESTAMP, inserted_at TIMESTAMP, latency_sec NUMERIC(10,3), throughput_eps NUMERIC(12,2)
);
CREATE TABLE IF NOT EXISTS monitoring.ier_stream_rejects (
    reject_id SERIAL PRIMARY KEY, batch_id INTEGER, micro_batch_no INTEGER, reason TEXT,
    raw_record TEXT, rejected_at TIMESTAMP DEFAULT now()
);

-- Data-quality (validation) results per rule
CREATE TABLE IF NOT EXISTS monitoring.ier_dq_log (
    log_id SERIAL PRIMARY KEY, batch_id INTEGER, staging_table TEXT, rule_name TEXT,
    failed_rows INTEGER, checked_at TIMESTAMP DEFAULT now()
);

-- Storage dashboard
CREATE TABLE IF NOT EXISTS monitoring.ier_storage_log (
    log_id SERIAL PRIMARY KEY, captured_at TIMESTAMP DEFAULT now(), layer TEXT, table_name TEXT,
    source_domain TEXT, row_count BIGINT, size_mb NUMERIC(12,3), min_date DATE, max_date DATE
);

-- Query dashboard
CREATE TABLE IF NOT EXISTS monitoring.ier_query_log (
    log_id SERIAL PRIMARY KEY, run_id TEXT, query_name TEXT, widget TEXT, variant TEXT,
    started_at TIMESTAMP, duration_ms NUMERIC(12,3), rows_returned INTEGER, status TEXT, error_message TEXT
);

-- Power BI action button (Phase 2 dashboard): replenishment orders
CREATE TABLE IF NOT EXISTS monitoring.ier_replenishment_orders (
    order_id SERIAL PRIMARY KEY, requested_at TIMESTAMP DEFAULT now(), gtin14 TEXT, med_name TEXT,
    warehouse_id TEXT, warehouse_name TEXT, order_qty INTEGER, stock_status TEXT, status TEXT DEFAULT 'Requested'
);
