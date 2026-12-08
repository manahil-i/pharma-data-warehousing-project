-- name: E4 Pharmacy sales while the warehouse had no stock
-- widget: Inventory 360 page – demand that hit an empty warehouse
-- question: How many packs did pharmacies sell on days their supplying warehouse held none of that medicine?
-- @raw
-- SDI sales (keys of the SDI mart) joined to IER stock (keys of the IER mart) on warehouse ID + GTIN + day
WITH sales AS (
    SELECT f.date_key, w.warehouse_id, m.gtin14, SUM(f.units_sold) AS units_sold
    FROM sdi.fact_sales f JOIN sdi.dim_warehouse w USING (warehouse_key) JOIN sdi.dim_medicine m USING (medicine_key)
    GROUP BY ALL),
stock AS (
    SELECT f.date_key, w.warehouse_id, m.gtin14, SUM(f.closing_qty) AS closing_qty
    FROM ier.fact_inventory_snapshot f JOIN ier.dim_warehouse w USING (warehouse_key)
    JOIN ier.dim_medicine m USING (medicine_key)
    GROUP BY ALL)
SELECT s.warehouse_id, COUNT(*) AS empty_shelf_days, SUM(s.units_sold) AS units_sold_while_empty
FROM sales s LEFT JOIN stock k USING (date_key, warehouse_id, gtin14)
WHERE COALESCE(k.closing_qty, 0) = 0
  AND s.date_key <= (SELECT MAX(date_key) FROM ier.fact_inventory_snapshot)
GROUP BY 1 ORDER BY 1
-- @optimised
SELECT warehouse_id, SUM(empty_shelf_days) AS empty_shelf_days, SUM(units_sold_while_empty) AS units_sold_while_empty
FROM agg_ent_month
GROUP BY 1 ORDER BY 1
