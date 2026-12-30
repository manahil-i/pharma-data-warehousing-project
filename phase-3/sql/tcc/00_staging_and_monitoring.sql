-- =====================================================================
-- PostgreSQL setup for the TCC pipeline (Phase 3) – safe to run many times
--   staging.tcc_*            : raw rows from the CSV files (created from each CSV header by tcc/ingest.py)
--   monitoring.tcc_*         : logs that feed the 4 TCC Grafana dashboards
--   monitoring.tcc_live_alerts   : excursions found WHILE the sensor stream is read (dynamic range check)
--   monitoring.tcc_quality_holds : written by the Power BI button 'Place quality hold'
--   monitoring.tcc_carrier_contacts : written by the Power BI button 'Contact carrier'
-- Shared with SDI / IER: monitoring.etl_batches (control table) and the helper functions
-- staging.is_date / staging.is_num (created by sql/postgres/01_staging_and_monitoring.sql).
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS monitoring;

-- '2025-03-01T06:00:00Z' -> TRUE ; '2026-02-30T10:00:00Z' or 'abc' -> FALSE
CREATE OR REPLACE FUNCTION staging.is_ts(t TEXT) RETURNS BOOLEAN AS $$
BEGIN
    IF t IS NULL OR t !~ '^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z?$' THEN RETURN FALSE; END IF;
    PERFORM t::TIMESTAMP;
    RETURN TRUE;
EXCEPTION WHEN others THEN
    RETURN FALSE;
END; $$ LANGUAGE plpgsql IMMUTABLE;

-- Batch ingestion dashboard (one row per file)
CREATE TABLE IF NOT EXISTS monitoring.tcc_batch_ingestion_log (
    log_id SERIAL PRIMARY KEY, batch_id INTEGER, file_name TEXT, staging_table TEXT,
    started_at TIMESTAMP, ended_at TIMESTAMP, duration_sec NUMERIC(10,3),
    rows_read INTEGER, rows_loaded INTEGER, status TEXT, error_message TEXT
);

-- Streaming ingestion dashboard (one row per micro-batch of sensor readings)
CREATE TABLE IF NOT EXISTS monitoring.tcc_stream_ingestion_log (
    log_id SERIAL PRIMARY KEY, batch_id INTEGER, file_name TEXT, micro_batch_no INTEGER,
    events_received INTEGER, events_loaded INTEGER, malformed_count INTEGER,
    range_breaches INTEGER,            -- readings outside the allowed temperature / humidity range
    shock_alerts INTEGER,              -- knocks of 2.5 g or more
    emitted_at TIMESTAMP, inserted_at TIMESTAMP, latency_sec NUMERIC(10,3), throughput_eps NUMERIC(12,2)
);
CREATE TABLE IF NOT EXISTS monitoring.tcc_stream_rejects (
    reject_id SERIAL PRIMARY KEY, batch_id INTEGER, micro_batch_no INTEGER, reason TEXT,
    raw_record TEXT, rejected_at TIMESTAMP DEFAULT now()
);

-- Live excursion alerts raised by the dynamic range check during streaming
CREATE TABLE IF NOT EXISTS monitoring.tcc_live_alerts (
    alert_id SERIAL PRIMARY KEY, raised_at TIMESTAMP DEFAULT now(), batch_id INTEGER,
    sensor_reading_id TEXT, device_id TEXT, location TEXT, event_time TIMESTAMP,
    alert_type TEXT,                   -- 'Temperature' / 'Humidity' / 'Shock'
    severity TEXT,                     -- 'Warning' / 'Critical'
    reading NUMERIC(8,3), allowed_range TEXT
);

-- Data-quality (validation) results per rule
CREATE TABLE IF NOT EXISTS monitoring.tcc_dq_log (
    log_id SERIAL PRIMARY KEY, batch_id INTEGER, staging_table TEXT, rule_name TEXT,
    failed_rows INTEGER, checked_at TIMESTAMP DEFAULT now()
);

-- Storage dashboard
CREATE TABLE IF NOT EXISTS monitoring.tcc_storage_log (
    log_id SERIAL PRIMARY KEY, captured_at TIMESTAMP DEFAULT now(), layer TEXT, table_name TEXT,
    source_domain TEXT, row_count BIGINT, size_mb NUMERIC(12,3), min_date DATE, max_date DATE
);

-- Query dashboard
CREATE TABLE IF NOT EXISTS monitoring.tcc_query_log (
    log_id SERIAL PRIMARY KEY, run_id TEXT, query_name TEXT, widget TEXT, variant TEXT,
    started_at TIMESTAMP, duration_ms NUMERIC(12,3), rows_returned INTEGER, status TEXT, error_message TEXT
);

-- Power BI action button (Phase 3 dashboard): quality hold on an excursion
CREATE TABLE IF NOT EXISTS monitoring.tcc_quality_holds (
    hold_id SERIAL PRIMARY KEY, requested_at TIMESTAMP DEFAULT now(), sensor_reading_id TEXT,
    device_id TEXT, location TEXT, warehouse_name TEXT, shipment_id TEXT, event_time TEXT,
    temperature_c NUMERIC(6,2), allowed_range TEXT, status TEXT DEFAULT 'On hold – QA to inspect'
);

-- Power BI action button (Phase 3 dashboard): contact the carrier of a shipment
CREATE TABLE IF NOT EXISTS monitoring.tcc_carrier_contacts (
    contact_id SERIAL PRIMARY KEY, requested_at TIMESTAMP DEFAULT now(), shipment_id TEXT, carrier_name TEXT,
    vehicle_id TEXT, medicine TEXT, delivery_date DATE, alerts INTEGER, max_temp_c NUMERIC(6,2),
    allowed_range TEXT, otif TEXT, status TEXT DEFAULT 'Open – carrier to reply'
);
