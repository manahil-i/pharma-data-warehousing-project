-- =====================================================================
-- TCC (Traceability & Cold Chain) data mart – DuckDB file mart/tcc_mart.duckdb
-- ONE fact table: fact_cold_chain_reading (transaction fact, one IoT sensor reading)
-- surrounded by 9 dimensions:
--   conformed with Phase 1 / Phase 2 : dim_date, dim_medicine, dim_warehouse (same keys, columns and code)
--   new in Phase 3                   : dim_time, dim_device, dim_vehicle, dim_shipment, dim_reading_profile (junk)
-- Every Power BI slicer works on every visual because all visuals read this one fact.
-- Safe to run many times (IF NOT EXISTS).
-- =====================================================================

CREATE SEQUENCE IF NOT EXISTS seq_medicine START 1;
CREATE SEQUENCE IF NOT EXISTS seq_warehouse START 1;
CREATE SEQUENCE IF NOT EXISTS seq_device START 1;
CREATE SEQUENCE IF NOT EXISTS seq_vehicle START 1;
CREATE SEQUENCE IF NOT EXISTS seq_shipment START 1;

-- ---------------------------------------------------------------- DimDate (conformed with SDI and IER)
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY, date DATE, day_of_month TINYINT, day_name VARCHAR(10), day_short VARCHAR(3),
    day_of_week TINYINT, is_weekend VARCHAR(1), is_working_day VARCHAR(1), is_holiday VARCHAR(1),
    holiday_name VARCHAR(40), iso_week TINYINT, week_start DATE, month_start DATE, year_month VARCHAR(7),
    month_name VARCHAR(10), month_short VARCHAR(3), month_no TINYINT, month_seq SMALLINT, quarter VARCHAR(2),
    quarter_label VARCHAR(7), half VARCHAR(2), year SMALLINT, is_month_end VARCHAR(1),
    is_christmas_month VARCHAR(1), is_thanksgiving_month VARCHAR(1), is_holiday_season VARCHAR(1),
    season VARCHAR(10), flu_season_flag VARCHAR(1), allergy_season_flag VARCHAR(1)
);

-- ---------------------------------------------------------------- DimTime (new: hour of the day, 24 rows)
CREATE TABLE IF NOT EXISTS dim_time (
    time_key TINYINT PRIMARY KEY,          -- 0 .. 23
    hour_label VARCHAR(5),                 -- '06:00'
    day_part VARCHAR(20),                  -- Night / Morning / Afternoon / Evening
    work_shift VARCHAR(20)                 -- warehouse shift: Day shift (06-18) / Night shift (18-06)
);

-- ---------------------------------------------------------------- DimMedicine (conformed with SDI and IER)
CREATE TABLE IF NOT EXISTS dim_medicine (
    medicine_key INTEGER PRIMARY KEY, gtin14 VARCHAR(14), internal_sku VARCHAR(15), med_name VARCHAR(60),
    med_class VARCHAR(60), disease_cat VARCHAR(60), icd10_code VARCHAR(10), therapy_type VARCHAR(10),
    dosage_strength VARCHAR(60), admin_route VARCHAR(20), pack_size VARCHAR(20), presc_class VARCHAR(15),
    legal_control VARCHAR(1), cold_chain VARCHAR(1), shelf_life TINYINT, price_tier VARCHAR(20),
    unit_cost DECIMAL(10,2), lead_time_days SMALLINT, safety_stock_days SMALLINT, review_cycle_days SMALLINT,
    min_shelf_life_days SMALLINT,
    row_effective_from DATE, row_effective_to DATE, is_current VARCHAR(1)
);

-- ---------------------------------------------------------------- DimWarehouse (conformed; SCD Type 2 on capacity)
CREATE TABLE IF NOT EXISTS dim_warehouse (
    warehouse_key INTEGER PRIMARY KEY, warehouse_id VARCHAR(10), warehouse_gln VARCHAR(13),
    warehouse_name VARCHAR(40), warehouse_short VARCHAR(6), warehouse_region VARCHAR(15),
    warehouse_type VARCHAR(25), cold_chain_capable VARCHAR(1), capacity_packs INTEGER, capacity_band VARCHAR(25),
    city VARCHAR(30), state VARCHAR(2),
    row_effective_from DATE, row_effective_to DATE, is_current VARCHAR(1)
);

-- ---------------------------------------------------------------- DimDevice (new; SCD Type 1) – the IoT logger
CREATE TABLE IF NOT EXISTS dim_device (
    device_key INTEGER PRIMARY KEY, device_id VARCHAR(30), device_type VARCHAR(40),
    location_type VARCHAR(20),             -- 'Warehouse room' / 'In transit'
    warehouse_id VARCHAR(10),              -- room loggers: their warehouse; shipment loggers: destination
    storage_zone_id VARCHAR(20),           -- room loggers only ('N/A' for shipments)
    monitored_area VARCHAR(40),            -- 'WH001 Cold room 1' / 'Shipment MFG-SHP-0000625'
    room_type VARCHAR(30),                 -- Cold room / Ambient room / Cold-chain shipment / Ambient shipment
    allowed_range VARCHAR(12),             -- '2-8 °C'
    min_allowed_c TINYINT, max_allowed_c TINYINT, max_humidity_pct TINYINT,
    source_stream VARCHAR(40), first_reading_date DATE
);

-- ---------------------------------------------------------------- DimVehicle (new; SCD Type 1)
-- The data has no truck / plane number, so a vehicle = the carrier's vehicle type (carrier x transport mode).
-- Member 0 = 'Not in transit' (readings from warehouse rooms).
CREATE TABLE IF NOT EXISTS dim_vehicle (
    vehicle_key INTEGER PRIMARY KEY, vehicle_id VARCHAR(15), carrier_id VARCHAR(10), carrier_name VARCHAR(40),
    transport_mode VARCHAR(20), vehicle_type VARCHAR(30), temperature_controlled VARCHAR(1)
);

-- ---------------------------------------------------------------- DimShipment (new; SCD Type 1, attributes filled in as the trip progresses)
-- One row per shipment (all its lines together). Holds the traceability chain (plant -> batch -> carrier ->
-- warehouse -> lot) and the delivery performance (OTIF, freight). Member 0 = 'Not in transit'.
CREATE TABLE IF NOT EXISTS dim_shipment (
    shipment_key INTEGER PRIMARY KEY, shipment_id VARCHAR(25), sscc18 VARCHAR(20),
    origin_plant VARCHAR(40), destination_warehouse_id VARCHAR(10), vehicle_id VARCHAR(15), carrier_name VARCHAR(40),
    main_medicine_gtin VARCHAR(14), main_medicine VARCHAR(60), medicines_on_board TINYINT, line_count TINYINT,
    batch_ids VARCHAR(80),                 -- production batch(es) on board (traceability)
    lot_ids VARCHAR(80),                   -- warehouse lot(s) the shipment became (traceability)
    dispatch_date DATE, promised_date DATE, delivery_date DATE, stocked_date DATE,
    distance_miles SMALLINT, transit_hours SMALLINT, delay_days SMALLINT, dock_to_stock_hours DECIMAL(6,1),
    shipped_packs INTEGER, received_packs INTEGER, damaged_packs INTEGER, short_packs INTEGER,
    freight_cost_usd DECIMAL(12,2),
    on_time VARCHAR(1), in_full VARCHAR(1), otif VARCHAR(1),   -- shipment is OTIF only if every line is
    exception_reason VARCHAR(40), cold_chain_required VARCHAR(1),
    min_allowed_c TINYINT, max_allowed_c TINYINT, max_humidity_pct TINYINT,   -- strictest range of the medicines on board
    journey_status VARCHAR(25)             -- 'Delivered – in stock' / 'Delivered – not in stock yet'
);

-- ---------------------------------------------------------------- DimReadingProfile (new; JUNK dimension)
-- Four small yes/no style flags of a reading combined into one dimension (3 x 2 x 2 x 2 = 24 rows),
-- instead of four tiny dimensions or four text columns in the big fact.
CREATE TABLE IF NOT EXISTS dim_reading_profile (
    profile_key TINYINT PRIMARY KEY, alert_severity VARCHAR(10), reading_quality VARCHAR(10),
    door_open VARCHAR(1), late_arrival VARCHAR(1), profile_label VARCHAR(60)
);

-- ---------------------------------------------------------------- FactColdChainReading (transaction fact)
-- Grain: ONE sensor reading of one IoT logger (warehouse room or shipment).
CREATE TABLE IF NOT EXISTS fact_cold_chain_reading (
    date_key INTEGER, time_key TINYINT, device_key INTEGER, warehouse_key INTEGER, vehicle_key INTEGER,
    shipment_key INTEGER, medicine_key INTEGER, profile_key TINYINT,
    sensor_reading_id VARCHAR(20),         -- degenerate dimension
    event_ts TIMESTAMP,                    -- exact time of the reading (UTC)
    temperature_c DECIMAL(5,2), humidity_pct DECIMAL(5,2), shock_g DECIMAL(6,3),   -- non-additive (use AVG / MAX)
    battery_pct DECIMAL(5,1), signal_dbm SMALLINT, latency_sec INTEGER,
    min_allowed_c TINYINT, max_allowed_c TINYINT, max_humidity_pct TINYINT,        -- range used for the check
    excursion_c DECIMAL(5,2),              -- degrees outside the allowed range (0 = inside)
    temp_breach TINYINT,                   -- 1 = temperature outside the range (additive: SUM = number of breaches)
    humidity_breach TINYINT,               -- 1 = humidity above the limit
    out_of_range TINYINT,                  -- 1 = temperature OR humidity outside the range
    shock_alert TINYINT,                   -- 1 = knock of 2.5 g or more
    minutes_covered SMALLINT,              -- minutes until the device's next reading (max 180)
    out_of_range_minutes SMALLINT,         -- = minutes_covered when out of range (additive exposure time)
    load_batch_id INTEGER,
    excursion_event_id VARCHAR(50),        -- degenerate: back-to-back out-of-range readings of one logger = one event
    excursion_start_ts TIMESTAMP,          -- first reading of that event (NULL when the reading is in range)
    PRIMARY KEY (sensor_reading_id)
);
