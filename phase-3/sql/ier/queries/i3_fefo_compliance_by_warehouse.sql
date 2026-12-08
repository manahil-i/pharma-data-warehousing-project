-- name: I3 FEFO compliance by warehouse
-- widget: Expiry page – FEFO compliance bar
-- question: Which warehouses pick the earliest-expiring lot first, month by month over the last 12 months?
-- @raw
SELECT w.warehouse_short, d.year_month,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.picked_flag = 'Y' AND f.fefo_flag = 'Y')
             / NULLIF(COUNT(*) FILTER (WHERE f.picked_flag = 'Y'), 0), 2) AS fefo_pct
FROM fact_inventory_snapshot f
JOIN dim_date d USING (date_key)
JOIN dim_warehouse w USING (warehouse_key)
WHERE d.month_start > (SELECT MAX(d2.month_start) FROM fact_inventory_snapshot f2 JOIN dim_date d2 USING (date_key))
                      - INTERVAL 12 MONTH
GROUP BY ALL ORDER BY 1, 2
-- @summary
SELECT warehouse_short, year_month, fefo_pct
FROM agg_fefo_month
WHERE month_start > (SELECT MAX(month_start) FROM agg_fefo_month) - INTERVAL 12 MONTH
ORDER BY 1, 2
