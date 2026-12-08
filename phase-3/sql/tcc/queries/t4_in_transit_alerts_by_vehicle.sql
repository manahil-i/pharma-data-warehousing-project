-- name: T4 In-transit alerts by vehicle
-- widget: Cold Chain page – in-transit heatmap (vehicle type x month)
-- question: Which vehicle types report knocks (shock >= 2.5 g) or temperature breaches, by month of delivery?
-- @raw
SELECT v.carrier_name, v.vehicle_type, d.year_month,
       SUM(f.shock_alert) AS shock_alerts, SUM(f.out_of_range) AS temp_humidity_breaches, COUNT(*) AS readings
FROM fact_cold_chain_reading f
JOIN dim_vehicle v USING (vehicle_key)
JOIN dim_shipment s USING (shipment_key)
JOIN dim_date d ON d.date = s.delivery_date
WHERE f.vehicle_key > 0
GROUP BY ALL ORDER BY 1, 3
-- @summary
SELECT carrier_name, vehicle_type, year_month,
       SUM(shock_alerts) AS shock_alerts, SUM(temp_humidity_breaches) AS temp_humidity_breaches, SUM(transit_readings) AS readings
FROM agg_carrier_month
GROUP BY ALL ORDER BY 1, 3
