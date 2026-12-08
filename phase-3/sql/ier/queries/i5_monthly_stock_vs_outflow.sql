-- name: I5 Monthly stock vs outflow
-- widget: Overview – stock and outflow trend
-- question: Is stock growing faster than it leaves the warehouses (risk of overstock and expiry), month by month?
-- @raw
WITH month_end AS (
    SELECT d.year_month, MAX(f.date_key) AS k FROM fact_inventory_snapshot f JOIN dim_date d USING (date_key) GROUP BY 1
)
SELECT d.year_month,
       SUM(f.closing_qty) FILTER (WHERE f.date_key = me.k)  AS month_end_stock,
       SUM(f.shipped_qty + f.transfer_out_qty)              AS outflow,
       SUM(f.received_qty)                                  AS received,
       SUM(f.expired_qty)                                   AS expired
FROM fact_inventory_snapshot f
JOIN dim_date d USING (date_key)
JOIN month_end me ON me.year_month = d.year_month
GROUP BY ALL ORDER BY 1
-- @summary
SELECT year_month, SUM(month_end_stock) AS month_end_stock, SUM(outflow_qty) AS outflow,
       SUM(received_qty) AS received, SUM(expired_qty) AS expired
FROM agg_stock_month
GROUP BY ALL ORDER BY 1
