-- =====================================================================
-- TCC summary tables (query layer / query optimisation). Re-built after every load, in seconds.
-- They are small pre-aggregated copies of the ONE fact table, so dashboard-style questions do not have
-- to scan every sensor reading. Power BI does NOT use them (Power BI reads the fact + dimensions so that every
-- slicer filters every visual); they serve the analytical queries, Grafana and the Phase 4 action centre.
--   agg_thermal_hourly   : HOURLY THERMAL EXPOSURE per logger (brief: "aggregate telemetry into hourly tables")
--   agg_hour_of_day      : 24-hour temperature profile per room / shipment type (small, for the hour-of-day chart)
--   agg_room_month       : out-of-range hours per warehouse room per month (heatmap)
--   agg_carrier_month    : OTIF, freight cost per pack and in-transit alerts per carrier / vehicle per month
--   agg_excursion_events : back-to-back out-of-range readings of one logger joined into one excursion event
--   agg_tcc_alerts       : alert rules (kept for the Phase 4 action center)
-- =====================================================================

CREATE OR REPLACE TABLE agg_thermal_hourly AS
SELECT f.date_key, f.time_key, f.device_key, f.warehouse_key, f.vehicle_key, dv.location_type, dv.room_type,
       COUNT(*)                          AS readings,
       ROUND(AVG(f.temperature_c), 2)    AS avg_temp_c,
       MIN(f.temperature_c)              AS min_temp_c,
       MAX(f.temperature_c)              AS max_temp_c,
       ROUND(AVG(f.humidity_pct), 1)     AS avg_humidity_pct,
       SUM(f.out_of_range)               AS out_of_range_readings,
       SUM(f.out_of_range_minutes)       AS out_of_range_minutes,
       MAX(f.excursion_c)                AS max_excursion_c,
       SUM(f.shock_alert)                AS shock_alerts
FROM fact_cold_chain_reading f
JOIN dim_device dv USING (device_key)
GROUP BY ALL;

CREATE OR REPLACE TABLE agg_hour_of_day AS
SELECT location_type, room_type, time_key,
       SUM(readings) AS readings, ROUND(SUM(avg_temp_c * readings) / SUM(readings), 2) AS avg_temp_c,
       MAX(max_temp_c) AS max_temp_c, SUM(out_of_range_readings) AS out_of_range_readings,
       SUM(out_of_range_minutes) AS out_of_range_minutes, SUM(shock_alerts) AS shock_alerts
FROM agg_thermal_hourly
GROUP BY ALL;

CREATE OR REPLACE TABLE agg_room_month AS
SELECT w.warehouse_short, dv.monitored_area, dv.room_type, d.year_month, d.month_start,
       SUM(h.readings)                                                     AS readings,
       SUM(h.out_of_range_readings)                                        AS out_of_range_readings,
       ROUND(SUM(h.out_of_range_minutes) / 60.0, 1)                        AS out_of_range_hours,
       ROUND(100.0 * (1 - SUM(h.out_of_range_readings) / SUM(h.readings)), 2) AS in_range_pct,
       MAX(h.max_temp_c)                                                   AS max_temp_c,
       MIN(h.min_temp_c)                                                   AS min_temp_c
FROM agg_thermal_hourly h
JOIN dim_device dv USING (device_key)
JOIN dim_warehouse w USING (warehouse_key)
JOIN dim_date d USING (date_key)
WHERE h.location_type = 'Warehouse room'
GROUP BY ALL;

CREATE OR REPLACE TABLE agg_carrier_month AS
WITH trip AS (
    SELECT shipment_key, vehicle_key, COUNT(*) AS readings, SUM(shock_alert) AS shock_alerts,
           SUM(out_of_range) AS breaches, SUM(out_of_range_minutes) AS out_of_range_minutes
    FROM fact_cold_chain_reading WHERE shipment_key > 0 GROUP BY ALL)
SELECT v.carrier_name, v.transport_mode, v.vehicle_type, d.year_month, d.month_start,
       COUNT(*)                                                      AS shipments,
       COUNT(*) FILTER (WHERE s.otif = 'Y')                          AS otif_shipments,
       ROUND(100.0 * COUNT(*) FILTER (WHERE s.otif = 'Y') / COUNT(*), 1)    AS otif_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE s.on_time = 'Y') / COUNT(*), 1) AS on_time_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE s.in_full = 'Y') / COUNT(*), 1) AS in_full_pct,
       SUM(s.freight_cost_usd)                                       AS freight_cost_usd,
       SUM(s.shipped_packs)                                          AS shipped_packs,
       ROUND(SUM(s.freight_cost_usd) / NULLIF(SUM(s.shipped_packs), 0), 4) AS cost_per_pack_usd,
       SUM(t.readings)                                               AS transit_readings,
       SUM(t.shock_alerts)                                           AS shock_alerts,
       SUM(t.breaches)                                               AS temp_humidity_breaches,
       COUNT(*) FILTER (WHERE t.shock_alerts + t.breaches > 0)       AS shipments_with_alerts
FROM trip t
JOIN dim_shipment s USING (shipment_key)
JOIN dim_vehicle v ON v.vehicle_key = t.vehicle_key
JOIN dim_date d ON d.date = s.delivery_date
GROUP BY ALL;

CREATE OR REPLACE TABLE agg_excursion_events AS
WITH b AS (
    SELECT f.*, LAG(f.out_of_range) OVER (PARTITION BY f.device_key ORDER BY f.event_ts) AS prev
    FROM fact_cold_chain_reading f),
g AS (
    SELECT *, SUM(CASE WHEN out_of_range = 1 AND COALESCE(prev, 0) = 0 THEN 1 ELSE 0 END)
                  OVER (PARTITION BY device_key ORDER BY event_ts ROWS UNBOUNDED PRECEDING) AS grp
    FROM b),
e AS (
    SELECT device_key, grp, MIN(warehouse_key) AS warehouse_key, MIN(shipment_key) AS shipment_key,
           MIN(vehicle_key) AS vehicle_key, MIN(event_ts) AS start_ts, MAX(event_ts) AS last_ts,
           COUNT(*) AS readings, SUM(out_of_range_minutes) AS minutes_out_of_range,
           MAX(temperature_c) AS peak_temp_c, MIN(temperature_c) AS lowest_temp_c, MAX(excursion_c) AS max_excursion_c,
           MAX(humidity_pct) AS peak_humidity_pct, MIN(min_allowed_c) AS min_allowed_c, MAX(max_allowed_c) AS max_allowed_c
    FROM g WHERE out_of_range = 1 GROUP BY device_key, grp)
SELECT dv.device_id || '-' || strftime(e.start_ts, '%Y%m%d%H%M') AS event_id,
       CAST(strftime(e.start_ts, '%Y%m%d') AS INTEGER) AS start_date_key,
       dv.location_type, dv.monitored_area, dv.room_type, w.warehouse_short, w.warehouse_name,
       s.shipment_id, v.carrier_name, e.start_ts, e.last_ts, e.readings,
       ROUND(e.minutes_out_of_range / 60.0, 1) AS hours_out_of_range,
       e.peak_temp_c, e.lowest_temp_c, e.max_excursion_c, e.peak_humidity_pct,
       e.min_allowed_c || '-' || e.max_allowed_c || ' °C' AS allowed_range,
       CASE WHEN e.max_excursion_c > 2 OR e.minutes_out_of_range >= 360 THEN 'Critical' ELSE 'Warning' END AS severity
FROM e
JOIN dim_device dv USING (device_key)
JOIN dim_warehouse w ON w.warehouse_key = e.warehouse_key
LEFT JOIN dim_shipment s ON s.shipment_key = e.shipment_key
LEFT JOIN dim_vehicle v ON v.vehicle_key = e.vehicle_key
ORDER BY e.start_ts;

-- Alert rules (Phase 4 action center). Window = the last 90 days of data.
CREATE OR REPLACE TABLE agg_tcc_alerts AS
WITH last_day AS (SELECT MAX(event_ts) AS t FROM fact_cold_chain_reading),
room AS (
    SELECT 'R1 Room excursion' AS rule, severity, monitored_area || ' (' || warehouse_short || ')' AS subject,
           'Out of range ' || hours_out_of_range || ' h, peak ' || peak_temp_c || ' °C (allowed ' || allowed_range || ')' AS detail,
           max_excursion_c AS metric_value, 0 AS target, start_ts AS seen_at,
           'Place a quality hold on the stock in this room and check the cooling unit' AS suggested_action
    FROM agg_excursion_events, last_day
    WHERE location_type = 'Warehouse room' AND start_ts > last_day.t - INTERVAL 90 DAY),
trip AS (
    SELECT 'R2 In-transit excursion', severity, 'Shipment ' || shipment_id || ' (' || carrier_name || ')',
           'Out of range ' || hours_out_of_range || ' h, peak ' || peak_temp_c || ' °C (allowed ' || allowed_range || ')',
           max_excursion_c, 0, start_ts,
           'Quarantine the delivered lot until QA releases it; claim against the carrier'
    FROM agg_excursion_events, last_day
    WHERE location_type = 'In transit' AND start_ts > last_day.t - INTERVAL 90 DAY),
otif AS (
    SELECT 'R3 Carrier OTIF below target', 'Warning', carrier_name,
           'OTIF ' || ROUND(100.0 * SUM(otif_shipments) / SUM(shipments), 1) || '% over the last 3 months',
           ROUND(100.0 * SUM(otif_shipments) / SUM(shipments), 1), 95, MAX(month_start)::TIMESTAMP,
           'Review the carrier: late or short deliveries delay replenishment'
    FROM agg_carrier_month
    WHERE month_start > (SELECT MAX(month_start) FROM agg_carrier_month) - INTERVAL 3 MONTH
    GROUP BY carrier_name HAVING 100.0 * SUM(otif_shipments) / SUM(shipments) < 95)
SELECT ROW_NUMBER() OVER (ORDER BY seen_at DESC) AS alert_id, * FROM (
    SELECT * FROM room UNION ALL SELECT * FROM trip UNION ALL SELECT * FROM otif);
