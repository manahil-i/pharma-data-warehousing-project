-- name: T2 Hourly thermal exposure
-- widget: Cold Chain page – hour-of-day profile of cold rooms
-- question: At which hours of the day are cold rooms warmest, and when do they leave the 2-8 °C range?
-- @raw
SELECT t.hour_label, ROUND(AVG(f.temperature_c), 2) AS avg_temp_c, MAX(f.temperature_c) AS max_temp_c,
       SUM(f.out_of_range) AS out_of_range_readings, ROUND(SUM(f.out_of_range_minutes) / 60.0, 1) AS out_of_range_hours
FROM fact_cold_chain_reading f
JOIN dim_device dv USING (device_key)
JOIN dim_time t USING (time_key)
WHERE dv.room_type LIKE 'Cold room%'
GROUP BY ALL ORDER BY 1
-- @summary
SELECT t.hour_label, ROUND(SUM(h.avg_temp_c * h.readings) / SUM(h.readings), 2) AS avg_temp_c, MAX(h.max_temp_c) AS max_temp_c,
       SUM(h.out_of_range_readings) AS out_of_range_readings, ROUND(SUM(h.out_of_range_minutes) / 60.0, 1) AS out_of_range_hours
FROM agg_hour_of_day h
JOIN dim_time t USING (time_key)
WHERE h.room_type LIKE 'Cold room%'
GROUP BY ALL ORDER BY 1
