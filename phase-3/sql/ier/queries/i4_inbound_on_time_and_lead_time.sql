-- name: I4 Inbound on-time and lead time
-- widget: Replenishment page – on-time % by warehouse
-- question: Do replenishment deliveries arrive on time, and how many days pass from manufacturing order to warehouse?
-- @raw
SELECT w.warehouse_short, d.quarter_label, COUNT(*) AS lines,
       ROUND(100.0 * COUNT(*) FILTER (WHERE r.on_time_flag = 'Y') / COUNT(*), 1) AS on_time_pct,
       ROUND(AVG(r.lead_time_days), 1) AS avg_lead_time_days
FROM fact_replenishment r
JOIN dim_date d ON d.date_key = r.delivery_date_key
JOIN dim_warehouse w USING (warehouse_key)
GROUP BY ALL ORDER BY 1, 2
-- @summary
SELECT warehouse_short, quarter_label, SUM(lines) AS lines,
       ROUND(100.0 * SUM(on_time_lines) / SUM(lines), 1) AS on_time_pct,
       ROUND(SUM(avg_lead_time_days * lines) / SUM(lines), 1) AS avg_lead_time_days
FROM agg_inbound_month
GROUP BY ALL ORDER BY 1, 2
