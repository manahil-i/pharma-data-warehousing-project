-- name: E2 Stock value exposed to storage-room excursions
-- widget: Inventory 360 page – value exposed to cold-chain excursions by warehouse
-- question: When a storage room went out of its allowed temperature range, how much stock (value) was in it?
-- @raw
-- TCC sensor readings (293k rows) joined to IER lot snapshots on warehouse ID + day + storage type
WITH room_days AS (
    SELECT f.date_key, w.warehouse_id,
           CASE WHEN dv.room_type LIKE 'Cold%' THEN 'Y' ELSE 'N' END AS cold_chain
    FROM tcc.fact_cold_chain_reading f JOIN tcc.dim_device dv USING (device_key)
    JOIN tcc.dim_warehouse w ON w.warehouse_key = f.warehouse_key
    WHERE dv.location_type = 'Warehouse room' AND f.out_of_range = 1
    GROUP BY ALL),
stock AS (
    SELECT f.date_key, w.warehouse_id, m.cold_chain, SUM(f.closing_value) AS closing_value
    FROM ier.fact_inventory_snapshot f JOIN ier.dim_warehouse w USING (warehouse_key)
    JOIN ier.dim_medicine m USING (medicine_key)
    GROUP BY ALL)
SELECT s.warehouse_id, COUNT(*) AS exposed_storage_days, ROUND(SUM(s.closing_value), 2) AS exposed_value_days
FROM stock s JOIN room_days r USING (date_key, warehouse_id, cold_chain)
GROUP BY 1 ORDER BY 1
-- @optimised
SELECT w.warehouse_id, COUNT(DISTINCT (f.date_key, f.storage_key)) AS exposed_storage_days,
       ROUND(SUM(f.exposed_value), 2) AS exposed_value_days
FROM fact_inventory_360 f JOIN dim_warehouse w USING (warehouse_key)
WHERE f.exposed_value > 0
GROUP BY 1 ORDER BY 1
