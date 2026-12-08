-- =====================================================================
-- Phase 4 – enterprise summary tables (rebuilt after every master run)
-- Small tables for Grafana, the API and the OPTIMISED version of the cross-mart queries.
-- =====================================================================

-- 1) Month x warehouse: demand (SDI), supply (IER), stock, cold chain (TCC) side by side
CREATE OR REPLACE TABLE agg_ent_month AS
WITH f AS (
    SELECT d.year_month, d.month_start, w.warehouse_id, w.warehouse_short, f.*,
           d.date = MAX(d.date) OVER (PARTITION BY d.year_month) AS is_month_end
    FROM fact_inventory_360 f JOIN dim_date d USING (date_key) JOIN dim_warehouse w USING (warehouse_key)),
cold AS (
    SELECT d.year_month, w.warehouse_id, SUM(c.hours_out_of_range) AS room_hours_out_of_range,
           SUM(c.excursion_events) AS room_excursions
    FROM fact_cold_chain_daily c JOIN dim_date d USING (date_key) JOIN dim_warehouse w USING (warehouse_key)
    GROUP BY ALL)
SELECT f.year_month, f.month_start, f.warehouse_id, f.warehouse_short,
       SUM(f.units_sold)            AS pharmacy_units_sold,
       ROUND(SUM(f.net_sales), 2)   AS pharmacy_net_sales,
       SUM(f.hosp_requested_qty)    AS hospital_requested_qty,
       SUM(f.hosp_unfulfilled_qty)  AS hospital_unfulfilled_qty,
       SUM(f.received_qty)          AS received_qty,
       SUM(f.outflow_qty)           AS outflow_qty,
       SUM(f.expired_qty)           AS expired_qty,
       SUM(f.closing_qty) FILTER (WHERE f.is_month_end)                          AS month_end_stock_qty,
       ROUND(SUM(f.closing_value) FILTER (WHERE f.is_month_end), 2)              AS month_end_stock_value,
       SUM(f.inbound_lines)         AS inbound_lines,
       SUM(f.inbound_otif_lines)    AS inbound_otif_lines,
       SUM(f.inbound_breach_lines)  AS inbound_breach_lines,
       COUNT(*) FILTER (WHERE f.stock_status = '1 Out of stock')                 AS stockout_pair_days,
       COUNT(*) FILTER (WHERE f.stock_status = '2 Reorder now')                  AS reorder_pair_days,
       COUNT(*) FILTER (WHERE f.units_sold > 0 AND f.closing_qty = 0)           AS empty_shelf_days,
       COALESCE(SUM(f.units_sold) FILTER (WHERE f.closing_qty = 0), 0)          AS units_sold_while_empty,
       ROUND(SUM(f.exposed_value), 2) AS exposed_value_days,
       COALESCE(MAX(c.room_hours_out_of_range), 0) AS room_hours_out_of_range,
       COALESCE(MAX(c.room_excursions), 0)         AS room_excursions
FROM f LEFT JOIN cold c ON c.year_month = f.year_month AND c.warehouse_id = f.warehouse_id
GROUP BY ALL
ORDER BY 1, 3;

-- 2) Every warehouse on the enterprise "as of" day (latest day all marts have data for)
CREATE OR REPLACE TABLE agg_ent_latest AS
SELECT d.date AS as_of_date, w.warehouse_id, w.warehouse_short, w.warehouse_name,
       COUNT(*) FILTER (WHERE f.is_stocked = 1)                AS medicines_stocked,
       COUNT(*) FILTER (WHERE f.stock_status = '1 Out of stock') AS out_of_stock,
       COUNT(*) FILTER (WHERE f.stock_status = '2 Reorder now')  AS reorder_now,
       COUNT(*) FILTER (WHERE f.stock_status = '3 OK')           AS ok,
       COUNT(*) FILTER (WHERE f.stock_status = '4 Overstock')    AS overstock,
       SUM(f.closing_qty)                         AS stock_qty,
       ROUND(SUM(f.closing_value), 2)             AS stock_value,
       ROUND(SUM(f.near_expiry_value), 2)         AS near_expiry_value,
       ROUND(SUM(f.closing_qty) / NULLIF(SUM(f.daily_outflow), 0)) AS days_of_cover,
       SUM(f.suggested_order_qty)                 AS suggested_order_qty
FROM fact_inventory_360 f JOIN dim_date d USING (date_key) JOIN dim_warehouse w USING (warehouse_key)
WHERE f.is_latest_day = 1
GROUP BY ALL
ORDER BY 2;

-- 3) Action list on the "as of" day (what the Action Center page and the API show)
CREATE OR REPLACE TABLE agg_ent_actions AS
SELECT d.date AS as_of_date, f.action_priority,
       CASE f.action_priority WHEN 1 THEN 'High' WHEN 2 THEN 'Medium' ELSE 'Low' END AS priority,
       w.warehouse_id, w.warehouse_short, m.gtin14, m.med_name, m.storage_type, f.stock_status,
       f.closing_qty, f.daily_outflow, f.days_of_cover, f.recommended_action, f.action_qty,
       f.donor_warehouse, f.near_expiry_qty, f.storage_oor_hours, f.inbound_breach_lines
FROM fact_inventory_360 f
JOIN dim_date d USING (date_key) JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
WHERE f.is_latest_day = 1 AND f.action_priority < 9
ORDER BY f.action_priority, f.action_qty DESC;

-- 4) One row of enterprise KPIs on the "as of" day (Grafana stat panels and the health check)
CREATE OR REPLACE TABLE agg_ent_kpi AS
SELECT MAX(as_of_date) AS as_of_date, SUM(stock_value) AS stock_value, SUM(out_of_stock) AS out_of_stock,
       SUM(reorder_now) AS reorder_now, SUM(overstock) AS overstock, SUM(near_expiry_value) AS near_expiry_value,
       (SELECT COUNT(*) FROM agg_ent_actions) AS open_actions,
       (SELECT ROUND(100.0 * SUM(inbound_otif_lines) / NULLIF(SUM(inbound_lines), 0), 1) FROM agg_ent_month
        WHERE month_start > (SELECT MAX(month_start) FROM agg_ent_month) - INTERVAL 3 MONTH) AS otif_pct_3m,
       (SELECT ROUND(100.0 * (1 - SUM(hospital_unfulfilled_qty) / NULLIF(SUM(hospital_requested_qty), 0)), 2)
        FROM agg_ent_month WHERE month_start > (SELECT MAX(month_start) FROM agg_ent_month) - INTERVAL 3 MONTH)
                                                                                    AS hospital_fill_rate_3m
FROM agg_ent_latest;
