-- name: I1 Stock position by warehouse
-- widget: Overview cards + stock status chart
-- question: How much stock does each warehouse hold today, how many days does it last, and how many medicines need ordering?
-- @raw
WITH latest AS (SELECT MAX(d.date) AS d FROM fact_inventory_snapshot f JOIN dim_date d USING (date_key)),
lots AS (
    SELECT w.warehouse_short, m.gtin14, m.lead_time_days, m.safety_stock_days, d.date, f.closing_qty, f.closing_value,
           f.shipped_qty + f.transfer_out_qty AS outflow
    FROM fact_inventory_snapshot f
    JOIN dim_date d USING (date_key)
    JOIN dim_warehouse w USING (warehouse_key)
    JOIN dim_medicine m USING (medicine_key)
    WHERE d.date > (SELECT d FROM latest) - INTERVAL 30 DAY
),
pair AS (
    SELECT warehouse_short, gtin14, MAX(lead_time_days + safety_stock_days) AS cover_days_needed,
           SUM(closing_qty) FILTER (WHERE date = (SELECT d FROM latest))   AS soh,
           SUM(closing_value) FILTER (WHERE date = (SELECT d FROM latest)) AS value,
           SUM(outflow) / 30.0 AS daily_outflow
    FROM lots GROUP BY ALL
)
SELECT warehouse_short, SUM(soh) AS stock_on_hand, ROUND(SUM(value)) AS stock_value,
       ROUND(SUM(soh) / NULLIF(SUM(daily_outflow), 0)) AS days_of_cover,
       COUNT(*) FILTER (WHERE COALESCE(soh, 0) < daily_outflow * cover_days_needed) AS below_reorder_point
FROM pair
GROUP BY ALL ORDER BY 1
-- @summary
SELECT warehouse_short, SUM(stock_on_hand) AS stock_on_hand, ROUND(SUM(stock_value)) AS stock_value,
       ROUND(SUM(stock_on_hand) / NULLIF(SUM(daily_outflow), 0)) AS days_of_cover,
       COUNT(*) FILTER (WHERE stock_status IN ('1 Out of stock', '2 Reorder now')) AS below_reorder_point
FROM agg_stock_position
GROUP BY ALL ORDER BY 1
