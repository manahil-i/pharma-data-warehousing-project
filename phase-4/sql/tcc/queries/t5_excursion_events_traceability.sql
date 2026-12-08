-- name: T5 Excursion events with traceability
-- widget: Cold Chain page – excursion list + quality-hold button
-- question: Which excursions happened in the last 90 days, how long did they last, and which shipment / batch was affected?
-- @raw
WITH b AS (SELECT f.*, LAG(f.out_of_range) OVER (PARTITION BY f.device_key ORDER BY f.event_ts) AS prev
           FROM fact_cold_chain_reading f),
g AS (SELECT *, SUM(CASE WHEN out_of_range = 1 AND COALESCE(prev, 0) = 0 THEN 1 ELSE 0 END)
                    OVER (PARTITION BY device_key ORDER BY event_ts ROWS UNBOUNDED PRECEDING) AS grp FROM b)
SELECT dv.monitored_area, w.warehouse_short, s.shipment_id, s.batch_ids, MIN(g.event_ts) AS start_ts,
       ROUND(SUM(g.out_of_range_minutes) / 60.0, 1) AS hours_out_of_range, MAX(g.temperature_c) AS peak_temp_c
FROM g
JOIN dim_device dv USING (device_key)
JOIN dim_warehouse w USING (warehouse_key)
JOIN dim_shipment s USING (shipment_key)
WHERE g.out_of_range = 1 AND g.event_ts > (SELECT MAX(event_ts) FROM fact_cold_chain_reading) - INTERVAL 90 DAY
GROUP BY dv.monitored_area, w.warehouse_short, s.shipment_id, s.batch_ids, g.device_key, g.grp
ORDER BY start_ts DESC
-- @summary
SELECT e.monitored_area, e.warehouse_short, e.shipment_id, s.batch_ids, e.start_ts, e.hours_out_of_range, e.peak_temp_c
FROM agg_excursion_events e
LEFT JOIN dim_shipment s USING (shipment_id)
WHERE e.start_ts > (SELECT MAX(event_ts) FROM fact_cold_chain_reading) - INTERVAL 90 DAY
ORDER BY e.start_ts DESC
