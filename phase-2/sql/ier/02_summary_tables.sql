-- =====================================================================
-- IER query optimisation: pre-aggregated summary tables (rebuilt after every load)
-- Dashboards and queries read these small tables instead of the big snapshot fact.
-- =====================================================================

-- 1) Daily stock per warehouse and medicine (lots added up)
CREATE OR REPLACE TABLE agg_stock_daily AS
SELECT f.date_key, d.date, d.year_month, f.warehouse_key, f.medicine_key,
       SUM(f.closing_qty)                       AS closing_qty,
       SUM(f.available_qty)                     AS available_qty,
       SUM(f.closing_value)                     AS closing_value,
       SUM(f.shipped_qty + f.transfer_out_qty)  AS outflow_qty,
       SUM(f.received_qty)                      AS received_qty,
       SUM(f.expired_qty)                       AS expired_qty,
       SUM(f.damaged_qty)                       AS damaged_qty,
       SUM(CASE WHEN f.days_to_expiry <= 90 THEN f.closing_qty ELSE 0 END)   AS near_expiry_qty,
       SUM(CASE WHEN f.days_to_expiry <= 90 THEN f.closing_value ELSE 0 END) AS near_expiry_value,
       COUNT(*) FILTER (WHERE f.picked_flag = 'Y')                          AS picks,
       COUNT(*) FILTER (WHERE f.picked_flag = 'Y' AND f.fefo_flag = 'Y')    AS fefo_picks
FROM fact_inventory_snapshot f JOIN dim_date d USING (date_key)
GROUP BY ALL
ORDER BY f.date_key;

-- 1b) Monthly stock per warehouse: stock at month end + packs in and out during the month (trend charts)
CREATE OR REPLACE TABLE agg_stock_month AS
WITH month_end AS (SELECT year_month, MAX(date_key) AS k FROM agg_stock_daily GROUP BY 1)
SELECT s.year_month, w.warehouse_short,
       CAST(SUM(s.closing_qty) FILTER (WHERE s.date_key = me.k) AS BIGINT) AS month_end_stock,
       CAST(SUM(s.outflow_qty) AS BIGINT)   AS outflow_qty,
       CAST(SUM(s.received_qty) AS BIGINT)  AS received_qty,
       CAST(SUM(s.expired_qty) AS BIGINT)   AS expired_qty,
       CAST(SUM(s.damaged_qty) AS BIGINT)   AS damaged_qty
FROM agg_stock_daily s
JOIN month_end me USING (year_month)
JOIN dim_warehouse w ON w.warehouse_key = s.warehouse_key
GROUP BY ALL
ORDER BY 1;

-- 2) Stock position and replenishment plan per warehouse and medicine, on the latest snapshot date
--    Daily outflow    = packs shipped + transferred out, average of the last 30 days
--    Lead time (days) = manufacturing lead time (master data) + average transit days to the warehouse
--    Reorder point    = daily outflow x (lead time + safety stock days)
--    Target stock     = daily outflow x (lead time + safety stock days + review cycle days)
--    Suggested order  = target stock - stock on hand (never below 0)
CREATE OR REPLACE TABLE agg_stock_position AS
WITH latest AS (SELECT MAX(date) AS d FROM agg_stock_daily),
daily AS (   -- natural keys, so a new SCD version of a warehouse or medicine is still the same pair
    SELECT s.*, w.warehouse_id, m.gtin14
    FROM agg_stock_daily s
    JOIN dim_warehouse w ON w.warehouse_key = s.warehouse_key
    JOIN dim_medicine m  ON m.medicine_key = s.medicine_key
    WHERE s.date > (SELECT d FROM latest) - INTERVAL 90 DAY
),
pairs AS (SELECT DISTINCT warehouse_id, gtin14 FROM daily),   -- held stock in the last 90 days
flow AS (
    SELECT warehouse_id, gtin14, SUM(outflow_qty) / 30.0 AS daily_outflow
    FROM daily WHERE date > (SELECT d FROM latest) - INTERVAL 30 DAY
    GROUP BY ALL
),
today AS (
    SELECT warehouse_id, gtin14, SUM(closing_qty) AS closing_qty, SUM(available_qty) AS available_qty,
           SUM(closing_value) AS closing_value, SUM(near_expiry_qty) AS near_expiry_qty,
           SUM(near_expiry_value) AS near_expiry_value
    FROM daily WHERE date = (SELECT d FROM latest) GROUP BY ALL
),
transit AS (
    SELECT w.warehouse_id, AVG(r.transit_days) AS transit_days
    FROM fact_replenishment r JOIN dim_warehouse w USING (warehouse_key)
    GROUP BY ALL
),
p AS (
    SELECT w.warehouse_key, m.medicine_key, (SELECT d FROM latest) AS as_of_date,
           w.warehouse_id, w.warehouse_name, w.warehouse_short, m.gtin14, m.med_name, m.disease_cat, m.cold_chain,
           COALESCE(t.closing_qty, 0)        AS stock_on_hand,
           COALESCE(t.available_qty, 0)      AS available_qty,
           COALESCE(t.closing_value, 0)      AS stock_value,
           COALESCE(t.near_expiry_qty, 0)    AS near_expiry_qty,
           COALESCE(t.near_expiry_value, 0)  AS near_expiry_value,
           ROUND(COALESCE(f.daily_outflow, 0), 1)                     AS daily_outflow,
           m.lead_time_days + ROUND(COALESCE(tr.transit_days, 3))     AS lead_time_days,
           m.safety_stock_days, m.review_cycle_days
    FROM pairs pr
    JOIN dim_warehouse w ON w.warehouse_id = pr.warehouse_id AND w.is_current = 'Y'
    JOIN dim_medicine m  ON m.gtin14 = pr.gtin14 AND m.is_current = 'Y'
    LEFT JOIN today t    ON t.warehouse_id = pr.warehouse_id AND t.gtin14 = pr.gtin14
    LEFT JOIN flow f     ON f.warehouse_id = pr.warehouse_id AND f.gtin14 = pr.gtin14
    LEFT JOIN transit tr ON tr.warehouse_id = pr.warehouse_id
)
SELECT p.*,
       CEIL(daily_outflow * (lead_time_days + safety_stock_days))                       AS reorder_point,
       CEIL(daily_outflow * (lead_time_days + safety_stock_days + review_cycle_days))   AS target_stock,
       ROUND(stock_on_hand / NULLIF(daily_outflow, 0))                                  AS days_of_cover,
       GREATEST(0, CEIL(daily_outflow * (lead_time_days + safety_stock_days + review_cycle_days)) - stock_on_hand)
                                                                                         AS suggested_order_qty,
       CASE WHEN stock_on_hand = 0 AND daily_outflow > 0                                  THEN '1 Out of stock'
            WHEN stock_on_hand < daily_outflow * (lead_time_days + safety_stock_days)     THEN '2 Reorder now'
            WHEN stock_on_hand > 0 AND (daily_outflow = 0 OR stock_on_hand / daily_outflow > 180)
                                                                                           THEN '4 Overstock'
            ELSE '3 OK' END                                                              AS stock_status
FROM p;

-- 3) Lots that expire within 180 days, on the latest snapshot date (near-expiry risk list)
CREATE OR REPLACE TABLE agg_expiry_lots AS
SELECT d.date AS as_of_date, f.warehouse_lot_id, b.production_batch_id, b.expiry_date, f.days_to_expiry, f.expiry_band,
       w.warehouse_key, w.warehouse_id, w.warehouse_short, m.medicine_key, m.gtin14, m.med_name, m.disease_cat,
       f.closing_qty AS qty, f.closing_value AS value_at_risk, f.inventory_status
FROM fact_inventory_snapshot f
JOIN dim_date d USING (date_key)
JOIN dim_warehouse w USING (warehouse_key)
JOIN dim_medicine m USING (medicine_key)
JOIN dim_batch b USING (batch_key)
WHERE f.date_key = (SELECT MAX(date_key) FROM fact_inventory_snapshot)
  AND f.days_to_expiry <= 180 AND f.closing_qty > 0;

-- 4) FEFO compliance per warehouse and month (picks that took the earliest-expiring lot first)
CREATE OR REPLACE TABLE agg_fefo_month AS
SELECT d.year_month, d.month_start, w.warehouse_short,
       COUNT(*) FILTER (WHERE f.picked_flag = 'Y')                         AS picks,
       COUNT(*) FILTER (WHERE f.picked_flag = 'Y' AND f.fefo_flag = 'Y')   AS fefo_picks,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.picked_flag = 'Y' AND f.fefo_flag = 'Y')
             / NULLIF(COUNT(*) FILTER (WHERE f.picked_flag = 'Y'), 0), 2)   AS fefo_pct,
       SUM(f.expired_qty) AS expired_qty, SUM(f.damaged_qty) AS damaged_qty
FROM fact_inventory_snapshot f
JOIN dim_date d USING (date_key)
JOIN dim_warehouse w USING (warehouse_key)
GROUP BY ALL
ORDER BY d.year_month;

-- 5) Inbound deliveries per month, warehouse and carrier (on time, in full, lead time)
CREATE OR REPLACE TABLE agg_inbound_month AS
SELECT d.year_month, d.month_start, d.quarter_label, w.warehouse_short, r.carrier_name,
       COUNT(*)                                          AS lines,
       COUNT(*) FILTER (WHERE r.on_time_flag = 'Y')      AS on_time_lines,
       COUNT(*) FILTER (WHERE r.otif_flag = 'Y')         AS otif_lines,
       SUM(r.received_qty) AS received_qty, SUM(r.damaged_qty) AS damaged_qty, SUM(r.short_qty) AS short_qty,
       ROUND(AVG(r.transit_days), 2) AS avg_transit_days, ROUND(AVG(r.lead_time_days), 1) AS avg_lead_time_days,
       SUM(r.freight_cost) AS freight_cost
FROM fact_replenishment r
JOIN dim_date d ON d.date_key = r.delivery_date_key
JOIN dim_warehouse w USING (warehouse_key)
GROUP BY ALL
ORDER BY d.year_month;

-- 6) Alerts with a likely cause and a recommended action (kept in the mart for the Phase 4 enterprise action center;
--    not shown in the Phase 2 dashboard)
--    severity: 1 High = act this week, 2 Medium = act this month, 3 Low = plan ahead
CREATE OR REPLACE TABLE agg_ier_alerts AS
WITH latest AS (SELECT MAX(as_of_date) AS d FROM agg_stock_position),
pos AS (     -- per warehouse, from the stock position
    SELECT warehouse_short AS wh, warehouse_name,
           COUNT(*) FILTER (WHERE stock_status = '1 Out of stock')                    AS out_of_stock,
           COUNT(*) FILTER (WHERE stock_status = '2 Reorder now')                     AS reorder_now,
           COUNT(*) FILTER (WHERE stock_status = '4 Overstock')                       AS overstock,
           SUM(suggested_order_qty) FILTER (WHERE stock_status = '1 Out of stock')    AS oos_order,
           SUM(suggested_order_qty) FILTER (WHERE stock_status = '2 Reorder now')     AS reorder_order,
           SUM(stock_value) FILTER (WHERE stock_status = '4 Overstock')               AS overstock_value
    FROM agg_stock_position GROUP BY ALL
),
exp AS (     -- per warehouse, lots expiring within 90 days
    SELECT warehouse_short AS wh, SUM(value_at_risk) AS value_90, SUM(qty) AS qty_90,
           SUM(qty) FILTER (WHERE days_to_expiry <= 30) AS qty_30
    FROM agg_expiry_lots WHERE days_to_expiry <= 90 GROUP BY ALL
),
lm AS (SELECT MAX(month_start) AS m FROM agg_fefo_month),
fefo AS (    -- latest month, per warehouse
    SELECT warehouse_short AS wh, month_start, fefo_pct, picks - fefo_picks AS not_fefo, expired_qty
    FROM agg_fefo_month WHERE month_start = (SELECT m FROM lm)
),
expired AS ( -- packs written off as expired in the latest month, valued at cost
    SELECT w.warehouse_short AS wh, SUM(f.expired_qty) AS qty, SUM(f.expired_qty * m.unit_cost) AS value
    FROM fact_inventory_snapshot f JOIN dim_date d USING (date_key)
    JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
    WHERE d.month_start = (SELECT m FROM lm) GROUP BY ALL HAVING SUM(f.expired_qty) > 0
),
inb AS (     -- inbound deliveries of the last 3 months, per warehouse
    SELECT warehouse_short AS wh, SUM(lines) AS lines, SUM(on_time_lines) AS on_time,
           100.0 * SUM(on_time_lines) / SUM(lines) AS on_time_pct,
           arg_max(carrier_name, lines - on_time_lines) AS worst_carrier
    FROM agg_inbound_month
    WHERE month_start > (SELECT MAX(month_start) FROM agg_inbound_month) - INTERVAL 3 MONTH
    GROUP BY ALL
),
alerts AS (
    -- Rule 1: out of stock – a medicine that sells has no stock left in the warehouse
    SELECT 'Stock' AS area, 'Out of stock' AS rule, wh AS subject, '1 High' AS severity,
           out_of_stock || ' medicine(s) out of stock at ' || wh AS title,
           'Stock ran out before the next delivery arrived' AS likely_cause,
           'Raise replenishment orders for ' || wh || ' on the Replenishment page (' || CAST(oos_order AS INTEGER) || ' packs suggested)' AS recommended_action,
           'Supply Planner' AS owner, oos_order AS impact, 'packs to order' AS impact_unit
    FROM pos WHERE out_of_stock >= 1
    UNION ALL
    -- Rule 2: below reorder point – stock will run out before a new order can arrive
    SELECT 'Stock', 'Below reorder point', wh, CASE WHEN reorder_now >= 5 THEN '1 High' ELSE '2 Medium' END,
           reorder_now || ' medicine(s) below the reorder point at ' || wh,
           'Stock covers fewer days than the lead time plus safety stock',
           'Raise replenishment orders for ' || wh || ' on the Replenishment page (' || CAST(reorder_order AS INTEGER) || ' packs suggested)',
           'Supply Planner', reorder_order, 'packs to order'
    FROM pos WHERE reorder_now >= 1
    UNION ALL
    -- Rule 3: near expiry – stock that expires within 90 days
    SELECT 'Expiry', 'Near expiry', wh, CASE WHEN COALESCE(qty_30, 0) > 0 THEN '1 High' ELSE '2 Medium' END,
           CAST(qty_90 AS INTEGER) || ' packs expire within 90 days at ' || wh,
           CASE WHEN COALESCE(qty_30, 0) > 0 THEN CAST(qty_30 AS INTEGER) || ' packs expire within 30 days'
                ELSE 'Slow-moving lots are getting old' END,
           'Pick the lots at ' || wh || ' that expire first (FEFO) and move them to a warehouse that sells the medicine faster',
           'Warehouse Manager', ROUND(value_90, 2), 'USD at risk'
    FROM exp WHERE qty_90 > 0
    UNION ALL
    -- Rule 4: expired stock written off this month
    SELECT 'Expiry', 'Expired stock', wh, '2 Medium',
           CAST(qty AS INTEGER) || ' packs expired at ' || wh || ' this month',
           'Stock was ordered faster than it was sold',
           'Order smaller quantities more often for the expired medicines at ' || wh || ' and check the expiry list every week',
           'Supply Planner', ROUND(value, 2), 'USD written off'
    FROM expired
    UNION ALL
    -- Rule 5: FEFO compliance below target in the latest month
    SELECT 'Warehouse', 'FEFO below target', wh, '2 Medium',
           'FEFO compliance at ' || wh || ' is ' || fefo_pct || '% (target 96%)',
           'Pickers took newer lots before older lots',
           'Use the FEFO pick list at ' || wh || ' and check picks daily for two weeks',
           'Warehouse Manager', not_fefo, 'picks not FEFO'
    FROM fefo WHERE fefo_pct < 96
    UNION ALL
    -- Rule 6: late inbound deliveries (on time below 90% in the last 3 months)
    SELECT 'Inbound', 'Late deliveries', wh, '2 Medium',
           'Only ' || ROUND(on_time_pct, 1) || '% of deliveries to ' || wh || ' arrived on time',
           'Most late lines: ' || worst_carrier,
           'Review late shipments with ' || worst_carrier || ' and add buffer days to the lead time for ' || wh,
           'Logistics Manager', lines - on_time, 'late delivery lines'
    FROM inb WHERE on_time_pct < 90
    UNION ALL
    -- Rule 7: overstock – 3 or more medicines with more than 180 days of stock
    SELECT 'Stock', 'Overstock', wh, '3 Low',
           overstock || ' medicine(s) overstocked at ' || wh,
           'Stock is more than 180 days of sales',
           'Pause replenishment orders for the overstocked medicines at ' || wh || ' and move extra stock to warehouses that are low',
           'Supply Planner', ROUND(overstock_value, 2), 'USD tied up'
    FROM pos WHERE overstock >= 3
)
SELECT replace(rule, ' ', '-') || '_' || strftime((SELECT d FROM latest), '%Y-%m') || '_' || subject AS alert_id,
       CAST(strftime(date_trunc('month', (SELECT d FROM latest)), '%Y%m%d') AS INTEGER)            AS date_key,
       strftime((SELECT d FROM latest), '%Y-%m')                                                     AS year_month,
       area, rule, subject, severity, title, likely_cause, recommended_action, owner, impact, impact_unit
FROM alerts;
