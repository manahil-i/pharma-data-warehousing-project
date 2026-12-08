-- =====================================================================
-- Phase 4 – Enterprise Fact Constellation: CONFORMED DIMENSIONS (DuckDB, file mart/ent_mart.duckdb)
-- The three marts are attached read-only as sdi.*, ier.*, tcc.*
-- Conformed = one shared version of the dimension, matched on the NATURAL key
--   date -> date_key (YYYYMMDD) · warehouse -> warehouse_id · medicine -> GTIN-14
-- The enterprise keeps its OWN surrogate keys; they are stable across runs (new SCD versions are appended).
-- =====================================================================

-- Calendar: the same generated calendar is used by all three marts (checked in the conformance step)
CREATE OR REPLACE TABLE dim_date AS SELECT * FROM ier.dim_date ORDER BY date_key;

-- Storage type: the link between a medicine (cold-chain flag) and a warehouse room (cold room / ambient room)
CREATE OR REPLACE TABLE dim_storage AS
SELECT * FROM (VALUES
    (1, 'AMB',  'Room temperature (15–25 °C)', 15.0, 25.0, 65.0),
    (2, 'COLD', 'Cold chain (2–8 °C)',          2.0,  8.0, 75.0)
) AS t(storage_key, storage_code, storage_type, min_temp_c, max_temp_c, max_humidity_pct);

-- Warehouse (SCD Type 2 on capacity, master copy = IER, which also has city / state)
CREATE TABLE IF NOT EXISTS dim_warehouse AS SELECT * FROM ier.dim_warehouse WHERE FALSE;
INSERT INTO dim_warehouse (warehouse_key, warehouse_id, warehouse_name, warehouse_short, row_effective_from,
                           row_effective_to, is_current)
SELECT -1, 'UNKNOWN', 'Unknown', 'UNK', DATE '2023-01-01', DATE '9999-12-31', 'Y'
WHERE NOT EXISTS (SELECT 1 FROM dim_warehouse WHERE warehouse_key = -1);

-- Medicine (SCD Type 2 on prescription class / legal control, master copy = IER, which also has the
-- planning attributes: unit cost, lead time, safety stock, review cycle) + the storage type
CREATE TABLE IF NOT EXISTS dim_medicine AS
SELECT m.*, 1 AS storage_key, 'x' AS storage_type FROM ier.dim_medicine m WHERE FALSE;
INSERT INTO dim_medicine (medicine_key, gtin14, internal_sku, med_name, row_effective_from, row_effective_to,
                          is_current, storage_key, storage_type)
SELECT -1, 'UNKNOWN', 'UNKNOWN', 'Unknown', DATE '2023-01-01', DATE '9999-12-31', 'Y', -1, 'Unknown'
WHERE NOT EXISTS (SELECT 1 FROM dim_medicine WHERE medicine_key = -1);

-- Location (city of a pharmacy) – only the sales fact uses it, copied from SDI
CREATE OR REPLACE TABLE dim_location AS SELECT * FROM sdi.dim_location ORDER BY location_key;
