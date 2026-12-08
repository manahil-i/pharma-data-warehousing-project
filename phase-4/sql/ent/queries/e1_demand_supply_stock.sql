-- name: E1 Demand vs supply vs stock per warehouse and month
-- widget: Inventory 360 page – packs in / out per month and stock at month end
-- question: For every warehouse and month: how much did pharmacies buy, how much did hospitals ask for, how much came in, and what was left at month end?
-- @raw
-- Without the enterprise layer: four facts from two marts, each with its OWN surrogate keys,
-- re-joined on the natural keys (warehouse ID, month) every time the question is asked.
WITH sales AS (
    SELECT d.year_month, w.warehouse_id, SUM(f.units_sold) AS pharmacy_units_sold
    FROM sdi.fact_sales f JOIN sdi.dim_date d USING (date_key) JOIN sdi.dim_warehouse w USING (warehouse_key)
    GROUP BY ALL),
hosp AS (
    SELECT d.year_month, w.warehouse_id, SUM(f.requested_qty) AS hospital_requested_qty
    FROM sdi.fact_demand f JOIN sdi.dim_date d USING (date_key) JOIN sdi.dim_warehouse w USING (warehouse_key)
    GROUP BY ALL),
stock AS (
    SELECT d.year_month, w.warehouse_id, SUM(f.received_qty) AS received_qty,
           SUM(f.closing_qty) FILTER (WHERE d.date = me.month_end) AS month_end_stock_qty
    FROM ier.fact_inventory_snapshot f JOIN ier.dim_date d USING (date_key)
    JOIN ier.dim_warehouse w USING (warehouse_key)
    JOIN (SELECT year_month, MAX(date) AS month_end FROM ier.dim_date
          WHERE date <= (SELECT MAX(dd.date) FROM ier.fact_inventory_snapshot x JOIN ier.dim_date dd USING (date_key))
          GROUP BY 1) me USING (year_month)
    GROUP BY ALL),
pairs AS (SELECT year_month, warehouse_id FROM sales UNION SELECT year_month, warehouse_id FROM hosp
         UNION SELECT year_month, warehouse_id FROM stock)
SELECT k.year_month, k.warehouse_id, COALESCE(sa.pharmacy_units_sold, 0) AS pharmacy_units_sold,
       COALESCE(h.hospital_requested_qty, 0) AS hospital_requested_qty, COALESCE(s.received_qty, 0) AS received_qty,
       COALESCE(s.month_end_stock_qty, 0) AS month_end_stock_qty
FROM pairs k
LEFT JOIN stock s  ON s.year_month = k.year_month AND s.warehouse_id = k.warehouse_id
LEFT JOIN sales sa ON sa.year_month = k.year_month AND sa.warehouse_id = k.warehouse_id
LEFT JOIN hosp h   ON h.year_month = k.year_month AND h.warehouse_id = k.warehouse_id
WHERE k.year_month <= (SELECT MAX(d.year_month) FROM ier.fact_inventory_snapshot x JOIN ier.dim_date d USING (date_key))
ORDER BY 1, 2
-- @optimised
-- With the enterprise layer: one pre-joined monthly table (conformed keys, built once per master run)
SELECT year_month, warehouse_id, pharmacy_units_sold, hospital_requested_qty, COALESCE(received_qty, 0) AS received_qty,
       COALESCE(month_end_stock_qty, 0) AS month_end_stock_qty
FROM agg_ent_month
ORDER BY 1, 2
