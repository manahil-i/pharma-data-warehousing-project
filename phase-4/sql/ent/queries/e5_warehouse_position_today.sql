-- name: E5 Warehouse position on the latest day
-- widget: Inventory 360 page – stock status by warehouse
-- question: On the latest day all marts have data for: stock value, near-expiry value and medicines out of stock per warehouse
-- @raw
-- latest common day of the 3 marts, then stock (IER) with the 30-day outflow worked out from the lot snapshots
WITH as_of AS (
    SELECT LEAST((SELECT MAX(date_key) FROM ier.fact_inventory_snapshot), (SELECT MAX(date_key) FROM sdi.fact_sales),
                 (SELECT MAX(f.date_key) FROM tcc.fact_cold_chain_reading f JOIN tcc.dim_device dv USING (device_key)
                  WHERE dv.location_type = 'Warehouse room')) AS k),
today AS (
    SELECT w.warehouse_id, SUM(f.closing_value) AS stock_value,
           SUM(CASE WHEN f.days_to_expiry <= 90 THEN f.closing_value ELSE 0 END) AS near_expiry_value
    FROM ier.fact_inventory_snapshot f JOIN ier.dim_warehouse w USING (warehouse_key)
    WHERE f.date_key = (SELECT k FROM as_of) GROUP BY 1)
SELECT warehouse_id, ROUND(stock_value, 2) AS stock_value, ROUND(near_expiry_value, 2) AS near_expiry_value
FROM today ORDER BY 1
-- @optimised
SELECT warehouse_id, stock_value, near_expiry_value FROM agg_ent_latest ORDER BY 1
