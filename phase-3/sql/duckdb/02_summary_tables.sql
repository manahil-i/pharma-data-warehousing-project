-- =====================================================================
-- Query optimisation: pre-aggregated summary tables (materialised views)
-- Rebuilt after every load. Dashboards read these small tables instead of
-- joining the big fact tables every time -> much faster queries.
-- =====================================================================

-- 1) Monthly sales by region, channel and pharmacy type (Q1, KPI cards)
CREATE OR REPLACE TABLE agg_sales_month AS
SELECT d.year, d.year_month, d.month_start, l.region, f.sales_channel, p.pharmacy_type, f.is_bulk_posted,
       SUM(f.net_sales) AS net_sales, SUM(f.gross_sales) AS gross_sales, SUM(f.discount_amt) AS discount_amt,
       SUM(f.cogs) AS cogs, SUM(f.pharmacy_margin) AS pharmacy_margin, SUM(f.manuf_cost_value) AS manuf_cost_value,
       SUM(f.units_sold) AS units_sold, SUM(f.txn_count) AS txn_count
FROM fact_sales f
JOIN dim_date d USING (date_key)
JOIN dim_location l USING (location_key)
JOIN dim_pharmacy p USING (pharmacy_key)
GROUP BY ALL
ORDER BY d.year_month;

-- 2) Monthly hospital demand by disease area and flu season (Q2)
CREATE OR REPLACE TABLE agg_demand_month AS
SELECT d.year, d.year_month, d.flu_season_flag, m.disease_cat, m.cold_chain, h.hospital_type,
       SUM(f.forecast_qty) AS forecast_qty, SUM(f.consumed_qty) AS consumed_qty,
       SUM(ABS(f.forecast_qty - f.consumed_qty)) AS abs_error,
       SUM(f.requested_qty) AS requested_qty, SUM(f.received_qty) AS received_qty,
       SUM(f.unfulfilled_qty) AS unfulfilled_qty, SUM(f.emergency_qty) AS emergency_qty,
       SUM(f.wasted_qty) AS wasted_qty, SUM(f.stockout_days) AS stockout_days, COUNT(*) AS n_rows
FROM fact_demand f
JOIN dim_date d USING (date_key)
JOIN dim_medicine m USING (medicine_key)
JOIN dim_hospital h USING (hospital_key)
GROUP BY ALL
ORDER BY d.year_month;

-- 3) Stock cover (days of supply) band per hospital-medicine-month (Q4)
CREATE OR REPLACE TABLE agg_stock_cover AS
WITH x AS (
    SELECT f.*, d.year_month,
           f.opening_qty / NULLIF(f.consumed_qty / day(last_day(d.date)), 0) AS days_of_supply
    FROM fact_demand f JOIN dim_date d USING (date_key)
)
SELECT year_month,
       CASE WHEN days_of_supply IS NULL THEN '5-No demand'
            WHEN days_of_supply < 7  THEN '1-Under 7 days'
            WHEN days_of_supply < 14 THEN '2-7 to 14 days'
            WHEN days_of_supply < 30 THEN '3-14 to 30 days'
            ELSE '4-30+ days' END AS cover_band,
       COUNT(*) AS n_rows, SUM(stockout_days) AS stockout_days, SUM(unfulfilled_qty) AS unfulfilled_qty,
       SUM(requested_qty) AS requested_qty, SUM(wasted_qty) AS wasted_qty, SUM(consumed_qty) AS consumed_qty,
       median(days_of_supply) AS median_days_of_supply
FROM x
GROUP BY ALL;

-- 4) Cold-chain demand by warehouse and quarter – drill-across BOTH facts (Q3)
CREATE OR REPLACE TABLE agg_coldchain_wh_quarter AS
SELECT d.quarter_label, d.quarter, w.warehouse_short, w.cold_chain_capable, 'Pharmacy' AS source,
       SUM(f.units_sold) AS demand_units
FROM fact_sales f JOIN dim_date d USING (date_key) JOIN dim_medicine m USING (medicine_key)
JOIN dim_warehouse w USING (warehouse_key)
WHERE m.cold_chain = 'Y' AND f.is_bulk_posted = 'N'
GROUP BY ALL
UNION ALL
SELECT d.quarter_label, d.quarter, w.warehouse_short, w.cold_chain_capable, 'Hospital' AS source,
       SUM(f.consumed_qty) AS demand_units
FROM fact_demand f JOIN dim_date d USING (date_key) JOIN dim_medicine m USING (medicine_key)
JOIN dim_warehouse w USING (warehouse_key)
WHERE m.cold_chain = 'Y'
GROUP BY ALL;

-- 5) Daily net sales with calendar flags (Q5 seasonality)
CREATE OR REPLACE TABLE agg_sales_day AS
SELECT d.date_key, d.date, d.year, d.month_no, d.is_weekend, d.is_holiday, d.is_christmas_month,
       d.flu_season_flag, d.season, SUM(f.net_sales) AS net_sales
FROM fact_sales f JOIN dim_date d USING (date_key)
WHERE f.is_bulk_posted = 'N'
GROUP BY ALL
ORDER BY d.date_key;

-- 6) Inventory plan per hospital and medicine, as of the latest demand month (Phase 2, Power BI 'Inventory actions')
--    ABC  = share of pharmacy net sales in the last 12 months (A = top 80%, B = next 15%, C = last 5%)
--    XYZ  = how steady monthly demand is (coefficient of variation: X < 0.2, Y < 0.4, Z = 0.4 or more)
--    Safety stock = 1.65 x standard deviation of monthly demand (about 95% service level)
--    Target stock = average monthly demand (last 3 months) + safety stock
--    Suggested order = target stock - stock on hand (never below 0)
CREATE OR REPLACE TABLE agg_inventory_plan AS
WITH latest AS (
    SELECT MAX(d.month_start) AS m FROM fact_demand f JOIN dim_date d USING (date_key)
),
m AS (   -- one row per medicine, hospital and month; stock left at the end of the month
    SELECT f.medicine_key, f.hospital_key, f.location_key, f.warehouse_key, d.month_start, f.consumed_qty,
           GREATEST(0, f.opening_qty + f.received_qty - f.dispensed_qty - f.wasted_qty) AS closing_qty
    FROM fact_demand f JOIN dim_date d USING (date_key)
),
stats AS (
    SELECT medicine_key, hospital_key,
           AVG(consumed_qty) FILTER (WHERE month_start > (SELECT m FROM latest) - INTERVAL 3 MONTH) AS avg_3m,
           AVG(consumed_qty)         AS avg_12m,
           STDDEV_SAMP(consumed_qty) AS std_12m
    FROM m
    WHERE month_start > (SELECT m FROM latest) - INTERVAL 12 MONTH
    GROUP BY ALL
),
sales12 AS (
    SELECT f.medicine_key, SUM(f.net_sales) AS net_sales_12m
    FROM fact_sales f JOIN dim_date d USING (date_key)
    WHERE f.is_bulk_posted = 'N' AND d.month_start > (SELECT m FROM latest) - INTERVAL 12 MONTH
    GROUP BY ALL
),
abc AS (
    SELECT medicine_key, net_sales_12m,
           SUM(net_sales_12m) OVER (ORDER BY net_sales_12m DESC, medicine_key) / SUM(net_sales_12m) OVER () AS cum_share
    FROM sales12
),
plan AS (
    SELECT n.medicine_key, n.hospital_key, n.location_key, n.warehouse_key, n.month_start AS as_of_month,
           CASE WHEN a.cum_share <= 0.80 THEN 'A' WHEN a.cum_share <= 0.95 THEN 'B' ELSE 'C' END AS abc_class,
           CASE WHEN s.std_12m / NULLIF(s.avg_12m, 0) < 0.2 THEN 'X'
                WHEN s.std_12m / NULLIF(s.avg_12m, 0) < 0.4 THEN 'Y' ELSE 'Z' END             AS xyz_class,
           ROUND(s.avg_3m)                                                                     AS avg_monthly_demand,
           CEIL(1.65 * COALESCE(s.std_12m, 0))                                                 AS safety_stock,
           n.closing_qty                                                                       AS stock_on_hand
    FROM m n
    JOIN stats s USING (medicine_key, hospital_key)
    LEFT JOIN abc a USING (medicine_key)
    WHERE n.month_start = (SELECT m FROM latest)
)
SELECT p.*, med.gtin14, med.med_name, h.hospital_id, h.hospital_name,
       avg_monthly_demand + safety_stock                                          AS target_stock,
       ROUND(stock_on_hand / NULLIF(avg_monthly_demand / 30, 0))                  AS days_of_cover,
       GREATEST(0, avg_monthly_demand + safety_stock - stock_on_hand)             AS suggested_order_qty,
       CASE WHEN stock_on_hand < safety_stock                              THEN '1 Reorder now'
            WHEN stock_on_hand < avg_monthly_demand + safety_stock         THEN '2 Order this month'
            WHEN stock_on_hand > 3 * (avg_monthly_demand + safety_stock)   THEN '4 Overstock'
            ELSE '3 OK' END                                                        AS stock_status
FROM plan p
JOIN dim_medicine med USING (medicine_key)
JOIN dim_hospital h USING (hospital_key);

-- 7) KPI alerts with a likely cause and a recommended action (Phase 2, Power BI 'Action center')
--    Simple, readable rules on the KPIs of the dashboard. Rebuilt after every load.
--    severity: 1 High = act this week, 2 Medium = act this month, 3 Low = plan ahead
CREATE OR REPLACE TABLE agg_kpi_alerts AS
WITH s AS (   -- monthly sales per region (bulk-posted days left out)
    SELECT l.region, d.month_start, SUM(f.net_sales) AS ns, SUM(f.txn_count) AS txn, SUM(f.units_sold) AS units,
           SUM(f.discount_amt) AS disc, SUM(f.gross_sales) AS gross
    FROM fact_sales f JOIN dim_date d USING (date_key) JOIN dim_location l USING (location_key)
    WHERE f.is_bulk_posted = 'N'
    GROUP BY ALL
),
sc AS (       -- this month next to last month, the same month last year and the month before that
    SELECT c.region, c.month_start, c.ns, p.ns AS ns_prev, y.ns AS ns_ly,
           c.ns / p.ns - 1                                   AS change_pct,
           c.txn / p.txn - 1                                 AS txn_change,
           (c.ns / c.units) / (p.ns / p.units) - 1           AS price_change,
           c.disc / c.gross - p.disc / p.gross               AS discount_change,
           y.ns / yp.ns - 1                                  AS ly_change,
           c.ns / y.ns - 1                                   AS yoy
    FROM s c
    JOIN s p        ON p.region = c.region  AND p.month_start  = c.month_start - INTERVAL 1 MONTH
    LEFT JOIN s y   ON y.region = c.region  AND y.month_start  = c.month_start - INTERVAL 12 MONTH
    LEFT JOIN s yp  ON yp.region = c.region AND yp.month_start = c.month_start - INTERVAL 13 MONTH
),
dm AS (       -- monthly demand per hospital
    SELECT h.hospital_name, d.month_start, SUM(f.unfulfilled_qty) AS unmet, SUM(f.requested_qty) AS requested,
           SUM(f.forecast_qty) AS forecast, SUM(f.consumed_qty) AS actual, SUM(f.stockout_days) AS stockout_days
    FROM fact_demand f JOIN dim_date d USING (date_key) JOIN dim_hospital h USING (hospital_key)
    GROUP BY ALL
),
inv AS (      -- latest inventory plan per hospital
    SELECT hospital_name, as_of_month,
           SUM(CASE WHEN stock_status = '1 Reorder now' THEN 1 ELSE 0 END)      AS reorder_now,
           SUM(CASE WHEN stock_status = '4 Overstock' THEN 1 ELSE 0 END)        AS overstock,
           SUM(suggested_order_qty)                                             AS suggested
    FROM agg_inventory_plan
    GROUP BY ALL
),
alerts AS (
    -- Rule 1: sales dip – net sales more than 10% below last month
    SELECT 'Sales' AS area, 'Sales dip' AS rule, region AS subject, month_start,
           CASE WHEN ly_change < -0.10 AND change_pct >= ly_change - 0.10 THEN '3 Low' ELSE '1 High' END AS severity,
           'Sales dip in ' || region || ': ' || ROUND(100 * change_pct, 1) || '% vs last month' AS title,
           CASE WHEN ly_change < -0.10 AND change_pct >= ly_change - 0.10
                     THEN 'Seasonal: the same month also dipped last year (' || ROUND(100 * ly_change, 1) || '%)'
                WHEN txn_change <= -0.10 THEN 'Fewer sales: transactions ' || ROUND(100 * txn_change, 1) || '%'
                WHEN price_change <= -0.05 THEN 'Lower average price: ' || ROUND(100 * price_change, 1) || '%'
                WHEN discount_change >= 0.01 THEN 'Bigger discounts: +' || ROUND(100 * discount_change, 1) || ' points'
                ELSE 'Mixed: no single driver moved much' END AS likely_cause,
           CASE WHEN ly_change < -0.10 AND change_pct >= ly_change - 0.10
                     THEN 'Plan promotions and pharmacy stock for this month before it starts next year'
                WHEN txn_change <= -0.10 THEN 'Call the top 10 pharmacies in ' || region || ' and run a 4-week promotion on A-class medicines'
                WHEN price_change <= -0.05 THEN 'Review prices and the product mix sold in ' || region
                WHEN discount_change >= 0.01 THEN 'Tighten discount approvals in ' || region
                ELSE 'Review the region sales plan with the sales team' END AS recommended_action,
           CASE WHEN ly_change < -0.10 AND change_pct >= ly_change - 0.10 THEN 'Regional Sales Manager ' || region
                WHEN txn_change <= -0.10 THEN 'Regional Sales Manager ' || region
                WHEN price_change <= -0.05 OR discount_change >= 0.01 THEN 'CFO'
                ELSE 'Regional Sales Manager ' || region END AS owner,
           ROUND(ns_prev - ns) AS impact, 'USD below last month' AS impact_unit
    FROM sc WHERE change_pct < -0.10
    UNION ALL
    -- Rule 2: below last year – net sales more than 10% below the same month last year
    SELECT 'Sales', 'Below last year', region, month_start, '2 Medium',
           'Sales in ' || region || ' ' || ROUND(100 * yoy, 1) || '% vs same month last year',
           CASE WHEN txn_change <= -0.05 THEN 'Fewer transactions than before' ELSE 'Lower sales value per transaction' END,
           'Review pharmacy coverage, promotions and pricing for ' || region || ' with the CCO',
           'CCO', ROUND(ns_ly - ns), 'USD below last year'
    FROM sc WHERE yoy < -0.10
    UNION ALL
    -- Rule 3: unmet hospital demand – fill rate below 99.5%
    SELECT 'Demand', 'Unmet demand', hospital_name, month_start, '1 High',
           'Unmet demand at ' || hospital_name || ': ' || CAST(unmet AS INTEGER) || ' packs (fill rate ' || ROUND(100 * (1 - unmet / requested), 2) || '%)',
           CASE WHEN stockout_days > 0 THEN 'Stockouts: ' || CAST(stockout_days AS INTEGER) || ' stockout days' ELSE 'Orders only partly supplied' END,
           'Expedite deliveries to ' || hospital_name || ' and raise the order approval for its top medicines',
           'Demand Planner', unmet, 'packs not supplied'
    FROM dm WHERE unmet > 0 AND 1 - unmet / requested < 0.995
    UNION ALL
    -- Rule 4: forecast off – forecast more than 5% away from actual demand
    SELECT 'Demand', 'Forecast off', hospital_name, month_start, '2 Medium',
           'Forecast for ' || hospital_name || ' ' || ROUND(100 * (forecast / actual - 1), 1) || '% vs actual demand',
           CASE WHEN forecast < actual THEN 'Forecast too low: risk of stockouts' ELSE 'Forecast too high: risk of overstock and waste' END,
           CASE WHEN forecast < actual THEN 'Raise next month''s forecast for ' || hospital_name
                ELSE 'Lower next month''s forecast for ' || hospital_name END,
           'Demand Planner', ROUND(ABS(forecast - actual)), 'packs forecast error'
    FROM dm WHERE ABS(forecast / actual - 1) > 0.05
    UNION ALL
    -- Rule 5: low stock – medicines below safety stock (latest month)
    SELECT 'Inventory', 'Low stock', hospital_name, as_of_month,
           CASE WHEN reorder_now >= 5 THEN '1 High' ELSE '2 Medium' END,
           reorder_now || ' medicine(s) below safety stock at ' || hospital_name,
           'Stock on hand is lower than the safety stock',
           'Raise reorder requests on the Inventory actions page (' || CAST(suggested AS INTEGER) || ' packs suggested)',
           'Demand Planner', suggested, 'packs to order'
    FROM inv WHERE reorder_now >= 1
    UNION ALL
    -- Rule 6: overstock – 10 or more medicines above 3x target stock (latest month)
    SELECT 'Inventory', 'Overstock', hospital_name, as_of_month, '3 Low',
           overstock || ' medicine(s) overstocked at ' || hospital_name,
           'Stock is more than 3 times the target stock',
           'Pause orders for these medicines or transfer stock to hospitals that are low',
           'Demand Planner', overstock, 'medicines overstocked'
    FROM inv WHERE overstock >= 10
)
SELECT replace(rule, ' ', '-') || '_' || strftime(month_start, '%Y-%m') || '_' || replace(subject, ' ', '-') AS alert_id,
       CAST(strftime(month_start, '%Y%m%d') AS INTEGER) AS date_key,
       strftime(month_start, '%Y-%m') AS year_month,
       area, rule, subject, severity, title, likely_cause, recommended_action, owner, impact, impact_unit
FROM alerts;
