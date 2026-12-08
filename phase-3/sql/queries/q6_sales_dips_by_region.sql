-- name: Q6 Sales dips by region
-- widget: Power BI 'Dip finder' – net sales change vs the previous month per region (red = dip)
-- question: When and where did sales drop most compared with the month before?
-- note: a 'dip' = net sales more than 10% below the previous month. Bulk-posted days are left out.
-- @raw
WITH m AS (
    SELECT d.month_start, d.year_month, l.region, SUM(f.net_sales) AS net_sales
    FROM fact_sales f
    JOIN dim_date d USING (date_key)
    JOIN dim_location l USING (location_key)
    WHERE f.is_bulk_posted = 'N'
    GROUP BY ALL
)
SELECT m.year_month, m.region,
       ROUND(m.net_sales, 0)                                AS net_sales,
       ROUND(p.net_sales, 0)                                AS prev_month_net_sales,
       ROUND(100 * (m.net_sales / p.net_sales - 1), 1)      AS change_vs_prev_month_pct,
       ROUND(m.net_sales / day(last_day(m.month_start)), 0) AS avg_daily_net_sales,
       CASE WHEN m.net_sales < 0.9 * p.net_sales THEN 'Y' ELSE 'N' END AS is_dip
FROM m
JOIN m p ON p.region = m.region AND p.month_start = m.month_start - INTERVAL 1 MONTH
ORDER BY change_vs_prev_month_pct, m.year_month, m.region
LIMIT 10;
-- @summary
WITH m AS (
    SELECT month_start, year_month, region, SUM(net_sales) AS net_sales
    FROM agg_sales_month
    WHERE is_bulk_posted = 'N'
    GROUP BY ALL
)
SELECT m.year_month, m.region,
       ROUND(m.net_sales, 0)                                AS net_sales,
       ROUND(p.net_sales, 0)                                AS prev_month_net_sales,
       ROUND(100 * (m.net_sales / p.net_sales - 1), 1)      AS change_vs_prev_month_pct,
       ROUND(m.net_sales / day(last_day(m.month_start)), 0) AS avg_daily_net_sales,
       CASE WHEN m.net_sales < 0.9 * p.net_sales THEN 'Y' ELSE 'N' END AS is_dip
FROM m
JOIN m p ON p.region = m.region AND p.month_start = m.month_start - INTERVAL 1 MONTH
ORDER BY change_vs_prev_month_pct, m.year_month, m.region
LIMIT 10;
