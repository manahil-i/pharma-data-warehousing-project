-- name: I2 Near-expiry risk matrix
-- widget: Expiry page – risk matrix (warehouse x days left)
-- question: How many packs and how much money will expire within 30, 60 and 90 days, and where?
-- @raw
SELECT w.warehouse_short, f.expiry_band, SUM(f.closing_qty) AS packs, ROUND(SUM(f.closing_value), 2) AS value_at_risk
FROM fact_inventory_snapshot f
JOIN dim_warehouse w USING (warehouse_key)
WHERE f.date_key = (SELECT MAX(date_key) FROM fact_inventory_snapshot) AND f.days_to_expiry <= 180 AND f.closing_qty > 0
GROUP BY ALL ORDER BY 1, 2
-- @summary
SELECT warehouse_short, expiry_band, SUM(qty) AS packs, ROUND(SUM(value_at_risk), 2) AS value_at_risk
FROM agg_expiry_lots
GROUP BY ALL ORDER BY 1, 2
