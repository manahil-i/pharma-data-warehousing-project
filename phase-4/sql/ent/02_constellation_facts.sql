-- =====================================================================
-- Phase 4 – Enterprise Fact Constellation: the FACTS
-- Every fact of the three marts is re-keyed to the CONFORMED dimensions:
--   mart surrogate key -> natural key (mart dimension) -> enterprise key valid ON THAT DATE (SCD Type 2)
-- The facts keep their own grain; they share dim_date, dim_warehouse, dim_medicine (and dim_storage).
--
-- INCREMENTAL LOAD (history is never emptied): each "@fact" block below is a SELECT for the days from
-- {start} on. build_enterprise.py works out {start} = the first day touched by the mart batches loaded
-- since the last run (minus 1 day), deletes only those days from the fact and inserts the SELECT result.
-- Older days stay exactly as they were. The first run loads everything ({start} = 20000101).
-- =====================================================================

-- F1) Pharmacy sales (SDI) – grain: day x warehouse x medicine x pharmacy city x sales channel
-- @fact fact_sales_daily | date_key >= {start}
SELECT f.date_key,
       COALESCE(w.warehouse_key, -1) AS warehouse_key,
       COALESCE(m.medicine_key, -1)  AS medicine_key,
       f.location_key, f.sales_channel,
       SUM(f.units_sold)        AS units_sold,
       SUM(f.gross_sales)       AS gross_sales,
       SUM(f.net_sales)         AS net_sales,
       SUM(f.cogs)              AS cogs,
       SUM(f.units_returned)    AS units_returned,
       SUM(f.undelivered_units) AS undelivered_units,
       SUM(f.txn_count)         AS txn_count
FROM sdi.fact_sales f
JOIN dim_date d USING (date_key)
LEFT JOIN sdi.dim_warehouse sw ON sw.warehouse_key = f.warehouse_key
LEFT JOIN sdi.dim_medicine sm  ON sm.medicine_key = f.medicine_key
LEFT JOIN dim_warehouse w ON w.warehouse_id = sw.warehouse_id AND d.date BETWEEN w.row_effective_from AND w.row_effective_to
LEFT JOIN dim_medicine m  ON m.gtin14 = sm.gtin14 AND d.date BETWEEN m.row_effective_from AND m.row_effective_to
WHERE f.date_key >= {start}
GROUP BY ALL
ORDER BY f.date_key

-- F2) Hospital demand (SDI) – grain: month (first day) x warehouse x medicine
-- @fact fact_hospital_demand_monthly | date_key >= {start}
SELECT f.date_key,
       COALESCE(w.warehouse_key, -1) AS warehouse_key,
       COALESCE(m.medicine_key, -1)  AS medicine_key,
       COUNT(DISTINCT f.hospital_key) AS hospitals,
       SUM(f.forecast_qty)    AS forecast_qty,
       SUM(f.requested_qty)   AS requested_qty,
       SUM(f.approved_qty)    AS approved_qty,
       SUM(f.received_qty)    AS received_qty,
       SUM(f.emergency_qty)   AS emergency_qty,
       SUM(f.consumed_qty)    AS consumed_qty,
       SUM(f.wasted_qty)      AS wasted_qty,
       SUM(f.unfulfilled_qty) AS unfulfilled_qty,
       SUM(f.stockout_days)   AS stockout_days
FROM sdi.fact_demand f
JOIN dim_date d USING (date_key)
LEFT JOIN sdi.dim_warehouse sw ON sw.warehouse_key = f.warehouse_key
LEFT JOIN sdi.dim_medicine sm  ON sm.medicine_key = f.medicine_key
LEFT JOIN dim_warehouse w ON w.warehouse_id = sw.warehouse_id AND d.date BETWEEN w.row_effective_from AND w.row_effective_to
LEFT JOIN dim_medicine m  ON m.gtin14 = sm.gtin14 AND d.date BETWEEN m.row_effective_from AND m.row_effective_to
WHERE f.date_key >= {start}
GROUP BY ALL
ORDER BY f.date_key

-- F3) Inventory (IER) – periodic snapshot, grain: day x warehouse x medicine (lots added up)
-- @fact fact_inventory_daily | date_key >= {start}
SELECT f.date_key,
       COALESCE(w.warehouse_key, -1) AS warehouse_key,
       COALESCE(m.medicine_key, -1)  AS medicine_key,
       COALESCE(m.storage_key, -1)   AS storage_key,
       COUNT(*)                      AS lots,
       SUM(f.closing_qty)            AS closing_qty,
       SUM(f.available_qty)          AS available_qty,
       SUM(f.quarantine_qty)         AS quarantine_qty,
       SUM(f.closing_value)          AS closing_value,
       SUM(f.received_qty)           AS received_qty,
       SUM(f.shipped_qty + f.transfer_out_qty) AS outflow_qty,
       SUM(f.expired_qty)            AS expired_qty,
       SUM(f.damaged_qty)            AS damaged_qty,
       SUM(CASE WHEN f.days_to_expiry <= 90 THEN f.closing_qty   ELSE 0 END) AS near_expiry_qty,
       SUM(CASE WHEN f.days_to_expiry <= 90 THEN f.closing_value ELSE 0 END) AS near_expiry_value,
       SUM(CASE WHEN f.days_to_expiry <= 30 THEN f.closing_value ELSE 0 END) AS expiring_30d_value
FROM ier.fact_inventory_snapshot f
JOIN dim_date d USING (date_key)
LEFT JOIN ier.dim_warehouse iw ON iw.warehouse_key = f.warehouse_key
LEFT JOIN ier.dim_medicine im  ON im.medicine_key = f.medicine_key
LEFT JOIN dim_warehouse w ON w.warehouse_id = iw.warehouse_id AND d.date BETWEEN w.row_effective_from AND w.row_effective_to
LEFT JOIN dim_medicine m  ON m.gtin14 = im.gtin14 AND d.date BETWEEN m.row_effective_from AND m.row_effective_to
WHERE f.date_key >= {start}
GROUP BY ALL
ORDER BY f.date_key

-- F4) Inbound deliveries (IER) enriched with what the shipment's logger saw in transit (TCC)
--     grain: one shipment line; dates: dispatch / promised / delivery (role-playing dim_date)
--     window: lines dispatched up to 60 days before {start}, because a truck still on the road can send
--     new logger readings after its dispatch day
-- @fact fact_inbound_line | COALESCE(dispatch_date_key, 99999999) >= {start_inbound}
WITH transit AS (                       -- one row per shipment: what its IoT logger recorded on the road
    SELECT s.shipment_id,
           COUNT(*)                                     AS logger_readings,
           SUM(f.out_of_range)                          AS out_of_range_readings,
           ROUND(SUM(f.out_of_range_minutes) / 60.0, 2) AS transit_oor_hours,
           MAX(f.temperature_c)                         AS max_temp_c,
           SUM(f.shock_alert)                           AS shock_alerts
    FROM tcc.fact_cold_chain_reading f
    JOIN tcc.dim_shipment s USING (shipment_key)
    WHERE f.shipment_key > 0
    GROUP BY 1
)
SELECT r.dispatch_date_key, r.promised_date_key, r.delivery_date_key,
       COALESCE(w.warehouse_key, -1) AS warehouse_key,
       COALESCE(m.medicine_key, -1)  AS medicine_key,
       COALESCE(m.storage_key, -1)   AS storage_key,
       r.shipment_id, r.shipment_line_no, r.carrier_name, r.transport_mode,
       r.shipped_qty, r.received_qty, r.damaged_qty, r.short_qty,
       r.transit_days, r.delay_days, r.lead_time_days, r.freight_cost,
       CASE WHEN r.on_time_flag = 'Y' THEN 1 ELSE 0 END  AS on_time,
       CASE WHEN r.in_full_flag = 'Y' THEN 1 ELSE 0 END  AS in_full,
       CASE WHEN r.otif_flag = 'Y' THEN 1 ELSE 0 END     AS otif,
       COALESCE(t.logger_readings, 0)    AS logger_readings,
       COALESCE(t.transit_oor_hours, 0)  AS transit_oor_hours,
       t.max_temp_c                      AS transit_max_temp_c,
       COALESCE(t.shock_alerts, 0)       AS transit_shock_alerts,
       CASE WHEN COALESCE(t.out_of_range_readings, 0) + COALESCE(t.shock_alerts, 0) > 0 THEN 1 ELSE 0 END
                                         AS transit_breach
FROM ier.fact_replenishment r
LEFT JOIN dim_date d ON d.date_key = r.delivery_date_key
LEFT JOIN ier.dim_warehouse iw ON iw.warehouse_key = r.warehouse_key
LEFT JOIN ier.dim_medicine im  ON im.medicine_key = r.medicine_key
LEFT JOIN dim_warehouse w ON w.warehouse_id = iw.warehouse_id
      AND COALESCE(d.date, DATE '2023-01-01') BETWEEN w.row_effective_from AND w.row_effective_to
LEFT JOIN dim_medicine m  ON m.gtin14 = im.gtin14
      AND COALESCE(d.date, DATE '2023-01-01') BETWEEN m.row_effective_from AND m.row_effective_to
LEFT JOIN transit t ON t.shipment_id = r.shipment_id
WHERE COALESCE(r.dispatch_date_key, 99999999) >= {start_inbound}
ORDER BY r.delivery_date_key

-- F5) Storage-room temperature (TCC) – grain: day x warehouse x storage type (cold room / ambient room)
-- @fact fact_cold_chain_daily | date_key >= {start}
WITH per_logger AS (                    -- one row per room logger per day
    SELECT f.date_key, tw.warehouse_id, dv.device_id,
           CASE WHEN dv.room_type LIKE 'Cold%' THEN 'COLD' ELSE 'AMB' END AS storage_code,
           COUNT(*) AS readings, SUM(f.out_of_range) AS oor_readings,
           SUM(f.out_of_range_minutes) / 60.0 AS oor_hours,
           MAX(f.excursion_c) AS max_excursion_c, MAX(f.temperature_c) AS max_temp_c,
           MIN(f.temperature_c) AS min_temp_c, SUM(f.shock_alert) AS shock_alerts,
           COUNT(DISTINCT f.excursion_event_id) AS excursion_events
    FROM tcc.fact_cold_chain_reading f
    JOIN tcc.dim_device dv USING (device_key)
    JOIN tcc.dim_warehouse tw ON tw.warehouse_key = f.warehouse_key
    WHERE dv.location_type = 'Warehouse room' AND f.date_key >= {start}
    GROUP BY ALL
)
SELECT p.date_key,
       COALESCE(w.warehouse_key, -1) AS warehouse_key,
       st.storage_key,
       COUNT(*)                         AS loggers,
       SUM(p.readings)                  AS readings,
       SUM(p.oor_readings)              AS out_of_range_readings,
       ROUND(SUM(p.oor_hours), 2)       AS logger_hours_out_of_range,
       ROUND(LEAST(24, MAX(p.oor_hours)), 2) AS hours_out_of_range,    -- hours at least one room of this type was out
       MAX(p.max_excursion_c)           AS max_excursion_c,
       MAX(p.max_temp_c)                AS max_temp_c,
       MIN(p.min_temp_c)                AS min_temp_c,
       SUM(p.shock_alerts)              AS shock_alerts,
       SUM(p.excursion_events)          AS excursion_events
FROM per_logger p
JOIN dim_date d USING (date_key)
JOIN dim_storage st USING (storage_code)
LEFT JOIN dim_warehouse w ON w.warehouse_id = p.warehouse_id AND d.date BETWEEN w.row_effective_from AND w.row_effective_to
GROUP BY ALL
ORDER BY p.date_key
