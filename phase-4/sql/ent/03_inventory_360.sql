-- =====================================================================
-- Phase 4 – fact_inventory_360: the ONE integrated fact for the Enterprise 360 Power BI dashboard
-- Grain: one row per WAREHOUSE x MEDICINE x DAY (every day from the pair's first activity to the
--        enterprise "as of" day = the last day that ALL marts have data for).
-- It is a DRILL-ACROSS of the five constellation facts, joined on the conformed keys:
--   stock (IER) + pharmacy sales and hospital demand (SDI) + inbound deliveries (IER + TCC transit)
--   + storage-room temperature (TCC)
-- The replenishment plan (Phase 2 rules) is worked out FOR EVERY DAY, so the stock status follows the
-- date slicer in Power BI (Phase 2 only had it for "today").
--   Daily outflow    = packs shipped + transferred out, average of the last 30 days (up to that day)
--   Lead time (days) = manufacturing lead time + average transit days to the warehouse
--   Reorder point    = daily outflow x (lead time + safety stock days)
--   Target stock     = daily outflow x (lead time + safety stock days + review cycle days)
--   Status           = 1 Out of stock / 2 Reorder now / 3 OK / 4 Overstock (> 180 days of cover)
--   A pair counts as "stocked" if it held stock in the last 90 days; other days get no status.
-- =====================================================================
--
-- INCREMENTAL: only the days from {start} on are deleted and rebuilt ("@fact" block, see build_enterprise.py);
-- the 30-day outflow and the 90-day "stocked" rule look back 120 days ({lookback_date}) so they stay exact.
-- =====================================================================
-- @fact fact_inventory_360 | date_key >= {start}
WITH
nat_inv AS (            -- natural keys, so a new SCD version of a warehouse / medicine stays the same pair
    SELECT d.date, w.warehouse_id, m.gtin14,
           SUM(f.lots) AS lots, SUM(f.closing_qty) AS closing_qty, SUM(f.available_qty) AS available_qty,
           SUM(f.closing_value) AS closing_value, SUM(f.received_qty) AS received_qty,
           SUM(f.outflow_qty) AS outflow_qty, SUM(f.expired_qty) AS expired_qty, SUM(f.damaged_qty) AS damaged_qty,
           SUM(f.near_expiry_qty) AS near_expiry_qty, SUM(f.near_expiry_value) AS near_expiry_value,
           SUM(f.expiring_30d_value) AS expiring_30d_value
    FROM fact_inventory_daily f JOIN dim_date d USING (date_key)
    JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
    WHERE f.warehouse_key > 0 AND f.medicine_key > 0 AND d.date >= DATE '{lookback_date}'
    GROUP BY ALL),
nat_sales AS (
    SELECT d.date, w.warehouse_id, m.gtin14, SUM(f.units_sold) AS units_sold, SUM(f.net_sales) AS net_sales
    FROM fact_sales_daily f JOIN dim_date d USING (date_key)
    JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
    WHERE f.warehouse_key > 0 AND f.medicine_key > 0 AND d.date >= DATE '{lookback_date}'
    GROUP BY ALL),
nat_hosp AS (           -- monthly: stored on the first day of the month
    SELECT d.date, w.warehouse_id, m.gtin14, SUM(f.requested_qty) AS hosp_requested_qty,
           SUM(f.received_qty) AS hosp_received_qty, SUM(f.unfulfilled_qty) AS hosp_unfulfilled_qty,
           SUM(f.stockout_days) AS hosp_stockout_days
    FROM fact_hospital_demand_monthly f JOIN dim_date d USING (date_key)
    JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
    WHERE f.warehouse_key > 0 AND f.medicine_key > 0 AND d.date >= DATE '{lookback_date}'
    GROUP BY ALL),
nat_inb AS (            -- on the delivery day
    SELECT d.date, w.warehouse_id, m.gtin14, COUNT(*) AS inbound_lines, SUM(f.on_time) AS inbound_on_time_lines,
           SUM(f.otif) AS inbound_otif_lines, SUM(f.received_qty) AS inbound_qty,
           SUM(f.transit_breach) AS inbound_breach_lines,
           SUM(CASE WHEN f.transit_breach = 1 THEN f.received_qty ELSE 0 END) AS inbound_breach_qty
    FROM fact_inbound_line f JOIN dim_date d ON d.date_key = f.delivery_date_key
    JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
    WHERE f.warehouse_key > 0 AND f.medicine_key > 0 AND d.date >= DATE '{lookback_date}'
    GROUP BY ALL),
nat_cold AS (
    SELECT d.date, w.warehouse_id, st.storage_code, MAX(f.hours_out_of_range) AS storage_oor_hours
    FROM fact_cold_chain_daily f JOIN dim_date d USING (date_key)
    JOIN dim_warehouse w USING (warehouse_key) JOIN dim_storage st USING (storage_key)
    WHERE d.date >= DATE '{lookback_date}'
    GROUP BY ALL),
horizon AS (            -- the enterprise "as of" day: the last day that stock, sales AND room sensors all reached
    SELECT LEAST((SELECT MAX(date) FROM nat_inv), (SELECT MAX(date) FROM nat_sales),
                 (SELECT MAX(date) FROM nat_cold)) AS h),
pairs AS (              -- every warehouse x medicine pair and its first day with any activity (whole history)
    SELECT w.warehouse_id, m.gtin14, MIN(d.date) AS first_date
    FROM (SELECT date_key, warehouse_key, medicine_key FROM fact_inventory_daily
          UNION ALL SELECT date_key, warehouse_key, medicine_key FROM fact_sales_daily
          UNION ALL SELECT date_key, warehouse_key, medicine_key FROM fact_hospital_demand_monthly
          UNION ALL SELECT delivery_date_key, warehouse_key, medicine_key FROM fact_inbound_line) f
    JOIN dim_date d USING (date_key) JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
    WHERE f.warehouse_key > 0 AND f.medicine_key > 0
    GROUP BY ALL),
med AS (                -- current planning attributes of each medicine
    SELECT gtin14, lead_time_days, safety_stock_days, review_cycle_days,
           CASE WHEN cold_chain = 'Y' THEN 'COLD' ELSE 'AMB' END AS storage_code
    FROM dim_medicine WHERE is_current = 'Y' AND medicine_key > 0),
transit_day AS (        -- transit days of the deliveries that arrived at each warehouse on each day
    SELECT w.warehouse_id, d.date, SUM(f.transit_days) AS transit_sum, COUNT(*) AS lines
    FROM fact_inbound_line f JOIN dim_date d ON d.date_key = f.delivery_date_key
    JOIN dim_warehouse w USING (warehouse_key) GROUP BY ALL),
transit AS (            -- average transit days to each warehouse AS KNOWN ON EACH DAY (deliveries up to that day)
    SELECT w.warehouse_id, d.date,
           SUM(t.transit_sum) OVER (PARTITION BY w.warehouse_id ORDER BY d.date ROWS UNBOUNDED PRECEDING)
             / NULLIF(SUM(t.lines) OVER (PARTITION BY w.warehouse_id ORDER BY d.date ROWS UNBOUNDED PRECEDING), 0)
             AS transit_days
    FROM (SELECT DISTINCT warehouse_id FROM pairs) w
    JOIN dim_date d ON d.date BETWEEN (SELECT MIN(date) FROM transit_day) AND (SELECT h FROM horizon)
    LEFT JOIN transit_day t ON t.warehouse_id = w.warehouse_id AND t.date = d.date),
base AS (               -- complete daily grid per pair, every source joined on (day, warehouse, medicine)
    SELECT p.warehouse_id, p.gtin14, d.date, d.date_key,
           COALESCE(i.lots, 0) AS lots, COALESCE(i.closing_qty, 0) AS closing_qty,
           COALESCE(i.available_qty, 0) AS available_qty, COALESCE(i.closing_value, 0) AS closing_value,
           COALESCE(i.received_qty, 0) AS received_qty, COALESCE(i.outflow_qty, 0) AS outflow_qty,
           COALESCE(i.expired_qty, 0) AS expired_qty, COALESCE(i.damaged_qty, 0) AS damaged_qty,
           COALESCE(i.near_expiry_qty, 0) AS near_expiry_qty, COALESCE(i.near_expiry_value, 0) AS near_expiry_value,
           COALESCE(i.expiring_30d_value, 0) AS expiring_30d_value,
           COALESCE(s.units_sold, 0) AS units_sold, COALESCE(s.net_sales, 0) AS net_sales,
           COALESCE(h.hosp_requested_qty, 0) AS hosp_requested_qty, COALESCE(h.hosp_received_qty, 0) AS hosp_received_qty,
           COALESCE(h.hosp_unfulfilled_qty, 0) AS hosp_unfulfilled_qty, COALESCE(h.hosp_stockout_days, 0) AS hosp_stockout_days,
           COALESCE(b.inbound_lines, 0) AS inbound_lines, COALESCE(b.inbound_on_time_lines, 0) AS inbound_on_time_lines,
           COALESCE(b.inbound_otif_lines, 0) AS inbound_otif_lines, COALESCE(b.inbound_qty, 0) AS inbound_qty,
           COALESCE(b.inbound_breach_lines, 0) AS inbound_breach_lines, COALESCE(b.inbound_breach_qty, 0) AS inbound_breach_qty,
           COALESCE(c.storage_oor_hours, 0) AS storage_oor_hours,
           COALESCE(md.lead_time_days, 0) + ROUND(COALESCE(t.transit_days, 3)) AS lead_time_days,
           COALESCE(md.safety_stock_days, 0) AS safety_stock_days, COALESCE(md.review_cycle_days, 0) AS review_cycle_days
    FROM pairs p
    JOIN dim_date d ON d.date BETWEEN GREATEST(p.first_date, DATE '{lookback_date}') AND (SELECT h FROM horizon)
    LEFT JOIN med md ON md.gtin14 = p.gtin14
    LEFT JOIN transit t ON t.warehouse_id = p.warehouse_id AND t.date = d.date
    LEFT JOIN nat_inv i   ON i.warehouse_id = p.warehouse_id AND i.gtin14 = p.gtin14 AND i.date = d.date
    LEFT JOIN nat_sales s ON s.warehouse_id = p.warehouse_id AND s.gtin14 = p.gtin14 AND s.date = d.date
    LEFT JOIN nat_hosp h  ON h.warehouse_id = p.warehouse_id AND h.gtin14 = p.gtin14 AND h.date = d.date
    LEFT JOIN nat_inb b   ON b.warehouse_id = p.warehouse_id AND b.gtin14 = p.gtin14 AND b.date = d.date
    LEFT JOIN nat_cold c  ON c.warehouse_id = p.warehouse_id AND c.storage_code = md.storage_code AND c.date = d.date),
rolling AS (            -- window functions over the daily grid: 30-day outflow and the last day with stock
    SELECT b.*,
           ROUND(SUM(outflow_qty) OVER (PARTITION BY warehouse_id, gtin14 ORDER BY date
                                  ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) / 30.0, 1) AS daily_outflow,
           MAX(CASE WHEN closing_qty > 0 THEN date END) OVER (PARTITION BY warehouse_id, gtin14 ORDER BY date
                                  ROWS UNBOUNDED PRECEDING) AS last_stock_date
    FROM base b),
plan AS (
    SELECT r.*,
           CASE WHEN last_stock_date IS NOT NULL AND date - last_stock_date <= 90 THEN 1 ELSE 0 END AS is_stocked,
           CEIL(daily_outflow * (lead_time_days + safety_stock_days))                     AS reorder_point,
           CEIL(daily_outflow * (lead_time_days + safety_stock_days + review_cycle_days)) AS target_stock
    FROM rolling r),
status AS (
    SELECT p.*,
           CASE WHEN is_stocked = 0 THEN NULL
                WHEN closing_qty = 0 AND daily_outflow > 0 THEN '1 Out of stock'
                WHEN closing_qty < daily_outflow * (lead_time_days + safety_stock_days) THEN '2 Reorder now'
                WHEN closing_qty > 0 AND (daily_outflow = 0 OR closing_qty / daily_outflow > 180) THEN '4 Overstock'
                ELSE '3 OK' END AS stock_status,
           CASE WHEN is_stocked = 1 THEN GREATEST(0, target_stock - closing_qty) ELSE 0 END AS suggested_order_qty,
           CASE WHEN is_stocked = 1 THEN GREATEST(0, closing_qty - target_stock) ELSE 0 END AS excess_qty
    FROM plan p),
donor AS (              -- for every day and medicine: the warehouse with the most stock above its target
    SELECT date, gtin14, warehouse_id AS donor_id, excess_qty AS donor_spare_qty
    FROM status WHERE excess_qty > 0
    QUALIFY ROW_NUMBER() OVER (PARTITION BY date, gtin14 ORDER BY excess_qty DESC, warehouse_id) = 1),
acted AS (
    SELECT s.*,
           CASE WHEN s.stock_status IN ('1 Out of stock', '2 Reorder now') AND dn.donor_id <> s.warehouse_id
                THEN dn.donor_id END AS donor_warehouse_id,
           CASE WHEN s.stock_status IN ('1 Out of stock', '2 Reorder now') AND dn.donor_id <> s.warehouse_id
                THEN dn.donor_spare_qty ELSE 0 END AS donor_spare_qty
    FROM status s LEFT JOIN donor dn ON dn.date = s.date AND dn.gtin14 = s.gtin14)
SELECT a.date_key,
       COALESCE(w.warehouse_key, -1) AS warehouse_key,
       COALESCE(m.medicine_key, -1)  AS medicine_key,
       COALESCE(m.storage_key, -1)   AS storage_key,
       -- stock (IER)
       a.lots, a.closing_qty, a.available_qty, a.closing_value, a.received_qty, a.outflow_qty, a.expired_qty,
       a.damaged_qty, a.near_expiry_qty, a.near_expiry_value, a.expiring_30d_value,
       -- demand (SDI)
       a.units_sold, a.net_sales, a.hosp_requested_qty, a.hosp_received_qty, a.hosp_unfulfilled_qty, a.hosp_stockout_days,
       -- inbound supply (IER) + what the logger saw on the road (TCC)
       a.inbound_lines, a.inbound_on_time_lines, a.inbound_otif_lines, a.inbound_qty, a.inbound_breach_lines,
       a.inbound_breach_qty,
       -- storage room temperature (TCC): hours the medicine's room type was out of range, and the stock exposed
       a.storage_oor_hours,
       CASE WHEN a.storage_oor_hours > 0 THEN a.closing_qty ELSE 0 END   AS exposed_qty,
       CASE WHEN a.storage_oor_hours > 0 THEN a.closing_value ELSE 0 END AS exposed_value,
       -- replenishment plan for THIS day
       a.is_stocked, a.daily_outflow, a.lead_time_days, a.reorder_point, a.target_stock,
       CASE WHEN a.is_stocked = 1 AND a.daily_outflow > 0 THEN ROUND(a.closing_qty / a.daily_outflow) END AS days_of_cover,
       a.suggested_order_qty, a.excess_qty,
       COALESCE(a.stock_status, '0 Not stocked') AS stock_status,
       COALESCE(dw.warehouse_short, '') AS donor_warehouse, a.donor_spare_qty,
       -- what to do (Action Center)
       CASE WHEN a.stock_status IN ('1 Out of stock', '2 Reorder now') AND a.donor_spare_qty >= a.suggested_order_qty
                 AND a.suggested_order_qty > 0                              THEN 'Transfer from ' || dw.warehouse_short
            WHEN a.stock_status IN ('1 Out of stock', '2 Reorder now')      THEN 'Order from plant'
            WHEN a.closing_qty > 0 AND a.storage_oor_hours > 0              THEN 'Quality check - room out of range'
            WHEN a.inbound_breach_lines > 0                                 THEN 'Quality check - breach in transit'
            WHEN a.near_expiry_qty > 0 AND a.near_expiry_qty > a.daily_outflow * 60 THEN 'Use first or move near-expiry stock'
            WHEN a.stock_status = '4 Overstock'                             THEN 'Pause orders'
            ELSE 'No action' END AS recommended_action,
       CASE WHEN a.stock_status = '1 Out of stock'                          THEN 1
            WHEN a.closing_qty > 0 AND a.storage_oor_hours > 0
                 AND a.stock_status NOT IN ('2 Reorder now')               THEN 1
            WHEN a.stock_status = '2 Reorder now' OR a.inbound_breach_lines > 0 THEN 2
            WHEN (a.near_expiry_qty > 0 AND a.near_expiry_qty > a.daily_outflow * 60)
                 OR a.stock_status = '4 Overstock'                          THEN 3
            ELSE 9 END AS action_priority,
       CASE WHEN a.stock_status IN ('1 Out of stock', '2 Reorder now')      THEN a.suggested_order_qty
            WHEN a.closing_qty > 0 AND a.storage_oor_hours > 0              THEN a.closing_qty
            WHEN a.inbound_breach_lines > 0                                 THEN a.inbound_breach_qty
            WHEN a.near_expiry_qty > 0 AND a.near_expiry_qty > a.daily_outflow * 60 THEN a.near_expiry_qty
            WHEN a.stock_status = '4 Overstock'                             THEN a.excess_qty
            ELSE 0 END AS action_qty,
       CASE WHEN a.date = (SELECT h FROM horizon) THEN 1 ELSE 0 END AS is_latest_day
FROM acted a
LEFT JOIN dim_warehouse w ON w.warehouse_id = a.warehouse_id AND a.date BETWEEN w.row_effective_from AND w.row_effective_to
LEFT JOIN dim_medicine m  ON m.gtin14 = a.gtin14 AND a.date BETWEEN m.row_effective_from AND m.row_effective_to
LEFT JOIN dim_warehouse dw ON dw.warehouse_id = a.donor_warehouse_id AND dw.is_current = 'Y'
WHERE a.date >= DATE '{start_date}'                       -- only the days being (re)built
  AND (a.is_stocked = 1                                    -- keep stocked days ...
       OR a.units_sold + a.hosp_requested_qty + a.inbound_lines + a.closing_qty + a.received_qty > 0)  -- ... and any activity
ORDER BY a.date_key, warehouse_key, medicine_key
