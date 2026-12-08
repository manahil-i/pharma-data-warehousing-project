-- name: E3 Carrier OTIF and in-transit breaches
-- widget: Action Center page – which carriers bring late, short or warm deliveries
-- question: Per carrier: inbound lines, OTIF %, and lines whose IoT logger saw a temperature breach or a knock on the road
-- @raw
-- IER delivery lines joined to TCC sensor readings through the shipment ID (string join on 293k readings)
WITH transit AS (
    SELECT s.shipment_id, MAX(f.out_of_range) AS breach, MAX(f.shock_alert) AS knock
    FROM tcc.fact_cold_chain_reading f JOIN tcc.dim_shipment s USING (shipment_key)
    WHERE f.shipment_key > 0 GROUP BY 1)
SELECT r.carrier_name, COUNT(*) AS inbound_lines,
       ROUND(100.0 * COUNT(*) FILTER (WHERE r.otif_flag = 'Y') / COUNT(*), 1) AS otif_pct,
       COUNT(*) FILTER (WHERE t.breach = 1 OR t.knock = 1) AS lines_with_transit_breach,
       SUM(CASE WHEN t.breach = 1 OR t.knock = 1 THEN r.received_qty ELSE 0 END) AS packs_with_transit_breach
FROM ier.fact_replenishment r LEFT JOIN transit t USING (shipment_id)
GROUP BY 1 ORDER BY otif_pct
-- @optimised
-- fact_inbound_line already carries the transit result (enriched once, during the master run)
SELECT carrier_name, COUNT(*) AS inbound_lines, ROUND(100.0 * SUM(otif) / COUNT(*), 1) AS otif_pct,
       SUM(transit_breach) AS lines_with_transit_breach,
       SUM(CASE WHEN transit_breach = 1 THEN received_qty ELSE 0 END) AS packs_with_transit_breach
FROM fact_inbound_line
GROUP BY 1 ORDER BY otif_pct
