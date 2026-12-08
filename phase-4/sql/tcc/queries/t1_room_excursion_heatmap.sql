-- name: T1 Room excursion heatmap
-- widget: Cold Chain page – warehouse room heatmap
-- question: How many hours was each warehouse room out of its allowed range, month by month (last 12 months)?
-- @raw
SELECT w.warehouse_short, dv.monitored_area, d.year_month,
       ROUND(SUM(f.out_of_range_minutes) / 60.0, 1) AS out_of_range_hours
FROM fact_cold_chain_reading f
JOIN dim_device dv USING (device_key)
JOIN dim_warehouse w USING (warehouse_key)
JOIN dim_date d USING (date_key)
WHERE dv.location_type = 'Warehouse room'
  AND d.month_start > (SELECT MAX(d2.month_start) FROM fact_cold_chain_reading f2 JOIN dim_date d2 USING (date_key)
                       WHERE f2.shipment_key = 0)
                      - INTERVAL 12 MONTH
GROUP BY ALL ORDER BY 1, 2, 3
-- @summary
SELECT warehouse_short, monitored_area, year_month, out_of_range_hours
FROM agg_room_month
WHERE month_start > (SELECT MAX(month_start) FROM agg_room_month) - INTERVAL 12 MONTH
ORDER BY 1, 2, 3
