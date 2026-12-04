-- =====================================================================
-- IER (Inventory, Expiry & Replenishment) data mart – DuckDB file mart/ier_mart.duckdb
-- Two fact tables sharing conformed dimensions:
--   fact_inventory_snapshot (periodic snapshot: one warehouse lot per day)
--   fact_replenishment      (transaction: one inbound shipment line from a plant)
-- dim_date, dim_medicine and dim_warehouse are CONFORMED with the Phase 1 SDI mart
-- (same keys, same attributes, same code), so Phase 4 can join all marts.
-- Safe to run many times (IF NOT EXISTS).
-- =====================================================================

CREATE SEQUENCE IF NOT EXISTS seq_medicine START 1;
CREATE SEQUENCE IF NOT EXISTS seq_warehouse START 1;
CREATE SEQUENCE IF NOT EXISTS seq_batch START 1;

-- ---------------------------------------------------------------- DimDate (conformed with SDI)
-- role-playing in fact_replenishment: dispatch date, promised date, delivery date
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY, date DATE, day_of_month TINYINT, day_name VARCHAR(10), day_short VARCHAR(3),
    day_of_week TINYINT, is_weekend VARCHAR(1), is_working_day VARCHAR(1), is_holiday VARCHAR(1),
    holiday_name VARCHAR(40), iso_week TINYINT, week_start DATE, month_start DATE, year_month VARCHAR(7),
    month_name VARCHAR(10), month_short VARCHAR(3), month_no TINYINT, month_seq SMALLINT, quarter VARCHAR(2),
    quarter_label VARCHAR(7), half VARCHAR(2), year SMALLINT, is_month_end VARCHAR(1),
    is_christmas_month VARCHAR(1), is_thanksgiving_month VARCHAR(1), is_holiday_season VARCHAR(1),
    season VARCHAR(10), flu_season_flag VARCHAR(1), allergy_season_flag VARCHAR(1)
);

-- ---------------------------------------------------------------- DimMedicine (conformed with SDI + planning attributes)
-- SCD Type 2 on presc_class and legal_control (as in SDI); planning attributes are Type 1
CREATE TABLE IF NOT EXISTS dim_medicine (
    medicine_key INTEGER PRIMARY KEY, gtin14 VARCHAR(14), internal_sku VARCHAR(15), med_name VARCHAR(60),
    med_class VARCHAR(60), disease_cat VARCHAR(60), icd10_code VARCHAR(10), therapy_type VARCHAR(10),
    dosage_strength VARCHAR(60), admin_route VARCHAR(20), pack_size VARCHAR(20), presc_class VARCHAR(15),
    legal_control VARCHAR(1), cold_chain VARCHAR(1), shelf_life TINYINT, price_tier VARCHAR(20),
    unit_cost DECIMAL(10,2),               -- unit manufacturing cost (values stock at cost)
    lead_time_days SMALLINT,               -- manufacturing lead time
    safety_stock_days SMALLINT,            -- planning parameter from master data
    review_cycle_days SMALLINT,            -- how often the planner reviews the medicine
    min_shelf_life_days SMALLINT,          -- customers refuse stock with less shelf life left than this
    row_effective_from DATE, row_effective_to DATE, is_current VARCHAR(1)
);

-- ---------------------------------------------------------------- DimWarehouse (conformed with SDI; SCD Type 2 on capacity)
CREATE TABLE IF NOT EXISTS dim_warehouse (
    warehouse_key INTEGER PRIMARY KEY, warehouse_id VARCHAR(10), warehouse_gln VARCHAR(13),
    warehouse_name VARCHAR(40), warehouse_short VARCHAR(6), warehouse_region VARCHAR(15),
    warehouse_type VARCHAR(25), cold_chain_capable VARCHAR(1), capacity_packs INTEGER, capacity_band VARCHAR(25),
    city VARCHAR(30), state VARCHAR(2),
    row_effective_from DATE, row_effective_to DATE, is_current VARCHAR(1)
);

-- ---------------------------------------------------------------- DimBatch (new; SCD Type 1)
CREATE TABLE IF NOT EXISTS dim_batch (
    batch_key INTEGER PRIMARY KEY, production_batch_id VARCHAR(25), manufacturing_order_id VARCHAR(25),
    gtin14 VARCHAR(14), plant_id VARCHAR(10), plant_name VARCHAR(40), priority VARCHAR(10),
    order_date DATE, completion_date DATE, release_date DATE, expiry_date DATE,
    shelf_life_days SMALLINT,              -- expiry date - completion date
    batch_status VARCHAR(15), quality_status VARCHAR(20), deviation_flag VARCHAR(1),
    released_qty INTEGER, yield_pct DECIMAL(5,2), delay_days SMALLINT, delay_reason VARCHAR(40)
);

-- ---------------------------------------------------------------- FactInventorySnapshot (periodic snapshot, daily)
CREATE TABLE IF NOT EXISTS fact_inventory_snapshot (
    date_key INTEGER, warehouse_key INTEGER, medicine_key INTEGER, batch_key INTEGER,
    warehouse_lot_id VARCHAR(25),          -- degenerate dimension (the lot on the shelf)
    storage_zone_id VARCHAR(20),           -- degenerate
    inventory_status VARCHAR(15),          -- degenerate: Available / Near expiry / Quarantined / Depleted / Expired
    expiry_band VARCHAR(15),               -- degenerate: 1 Expired, 2 0-30, 3 31-60, 4 61-90, 5 91-180, 6 180+ days
    opening_qty INTEGER, received_qty INTEGER, available_qty INTEGER, reserved_qty INTEGER, quarantine_qty INTEGER,
    shipped_qty INTEGER, transfer_in_qty INTEGER, transfer_out_qty INTEGER, damaged_qty INTEGER, expired_qty INTEGER,
    closing_qty INTEGER,                   -- semi-additive: do NOT sum across days
    closing_value DECIMAL(14,2),           -- closing_qty x unit cost (semi-additive)
    days_to_expiry SMALLINT,               -- non-additive
    stockout_flag VARCHAR(1), near_expiry_flag VARCHAR(1), fefo_flag VARCHAR(1), picked_flag VARCHAR(1),
    load_batch_id INTEGER,
    PRIMARY KEY (date_key, warehouse_lot_id)
);

-- ---------------------------------------------------------------- FactReplenishment (transaction, one shipment line)
CREATE TABLE IF NOT EXISTS fact_replenishment (
    dispatch_date_key INTEGER, promised_date_key INTEGER, delivery_date_key INTEGER,   -- role-playing DimDate
    warehouse_key INTEGER, medicine_key INTEGER, batch_key INTEGER,
    shipment_id VARCHAR(25), shipment_line_no TINYINT,           -- degenerate dimensions
    carrier_name VARCHAR(40), transport_mode VARCHAR(20),         -- degenerate
    shipped_qty INTEGER, received_qty INTEGER, damaged_qty INTEGER, short_qty INTEGER,
    transit_days SMALLINT,                 -- delivery - dispatch
    delay_days SMALLINT,                   -- delivery - promised (0 if early / on time)
    lead_time_days SMALLINT,               -- manufacturing order date -> delivered to warehouse (replenishment lead time)
    on_time_flag VARCHAR(1), in_full_flag VARCHAR(1), otif_flag VARCHAR(1),
    freight_cost DECIMAL(12,2),
    load_batch_id INTEGER,
    PRIMARY KEY (shipment_id, shipment_line_no)
);
