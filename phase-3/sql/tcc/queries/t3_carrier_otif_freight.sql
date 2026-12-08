-- name: T3 Carrier OTIF and freight cost
-- widget: Carrier page – OTIF % and freight cost per pack by carrier
-- question: Which carriers deliver on time and in full, and what does each pack cost to move (last 12 months)?
-- @raw
WITH trips AS (SELECT DISTINCT shipment_key, vehicle_key FROM fact_cold_chain_reading WHERE shipment_key > 0)
SELECT v.carrier_name, v.transport_mode, COUNT(*) AS shipments,
       ROUND(100.0 * COUNT(*) FILTER (WHERE s.otif = 'Y') / COUNT(*), 1) AS otif_pct,
       ROUND(SUM(s.freight_cost_usd) / SUM(s.shipped_packs), 4) AS cost_per_pack_usd
FROM trips t
JOIN dim_shipment s USING (shipment_key)
JOIN dim_vehicle v ON v.vehicle_key = t.vehicle_key
WHERE s.delivery_date > (SELECT MAX(delivery_date) FROM dim_shipment) - INTERVAL 12 MONTH
GROUP BY ALL ORDER BY otif_pct
-- @summary
SELECT carrier_name, transport_mode, SUM(shipments) AS shipments,
       ROUND(100.0 * SUM(otif_shipments) / SUM(shipments), 1) AS otif_pct,
       ROUND(SUM(freight_cost_usd) / SUM(shipped_packs), 4) AS cost_per_pack_usd
FROM agg_carrier_month
WHERE month_start > (SELECT MAX(month_start) FROM agg_carrier_month) - INTERVAL 12 MONTH
GROUP BY ALL ORDER BY otif_pct
