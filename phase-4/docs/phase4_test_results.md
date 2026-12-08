# Phase 4 – end-to-end test results

Run on a clean database with the real Airflow 2.10.4 scheduler (LocalExecutor), exactly as in the guide:
initial load through `enterprise_master`, then refresh 1 and refresh 2 streamed by the real-time simulator
(one simulated week per tick) while the master DAG kept running every 5 minutes (and 3 extra manual runs in the
middle of refresh 1, to test loading half a refresh).

## Results
| Check | Initial load | After refresh 1 | After refresh 2 |
|---|---|---|---|
| Enterprise "as of" day | 2025-12-31 | 2026-03-31 | 2026-06-30 |
| fact_inventory_360 rows | 177,447 | 199,104 | 216,498 |
| fact_sales_daily / fact_inventory_daily | 236,969 / 97,551 | 250,998 / 108,145 | 261,947 / 117,934 |
| fact_inbound_line / fact_cold_chain_daily | 999 / 13,152 | 1,105 / 14,232 | 1,158 / 15,324 |
| TCC sensor readings (same as Phase 3) | 293,425 | 319,097 | 341,541 |
| Unknown (-1) keys in any mart or in the 360 fact | 0 | 0 | 0 |
| Quality-gate checks passed (conformance, grain, totals) | 20 / 20 | 20 / 20 | 20 / 20 |
| Medicine SCD 2 (01 master-data refresh) | – | Lactulose OTC → Prescription from 2026-01-01 | + Acetylcysteine from 2026-04-01 |
| Latest-day status = Phase 2 agg_stock_position | 169 / 169 pairs | – | 148 / 148 pairs (status, order qty, cover) |
| End-to-end time (new file → bi_ent), SLA 15 min | 1.4 – 2.9 min across all runs, every run within the SLA | | |

## Timings (averages)
| Item | Seconds |
|---|---|
| enterprise_master run (incl. the mart pipelines) | 57 (max 120 = initial load) |
| sdi_pipeline / ier_pipeline / tcc_pipeline (triggered by the master, in parallel) | 44 / 38 / 47 |
| build_inventory_360 · load_constellation_facts · publish_to_powerbi | 3.7 · 1.5 · 1.9 |
| simulator: one refresh (13 ticks of 7 days, test speed 12 s per tick) | 154 |

## Cross-mart queries – raw (3 mart files, natural keys) vs optimised (enterprise tables), median ms
| Query | Raw | Optimised | Same answer |
|---|---|---|---|
| E1 Demand vs supply vs stock per warehouse and month | 24.7 | 1.6 | yes |
| E2 Stock value exposed to storage-room excursions | 9.6 | 3.1 | yes |
| E3 Carrier OTIF and in-transit breaches | 5.8 | 1.2 | yes |
| E4 Pharmacy sales while the warehouse had no stock | 48.7 | 1.1 | yes |
| E5 Warehouse position on the latest day | 4.4 | 0.4 | yes |

(Docker on a laptop is slower than this test machine; expect roughly 2–4× these times.)

## Incremental load = full rebuild
The constellation is loaded incrementally (only the days touched by new mart batches are deleted and re-inserted).
Test: initial load, then refresh 1 and refresh 2 each loaded in 3 partial steps while the simulator was writing.
The result was compared with a full rebuild from the marts, on natural keys (warehouse ID, GTIN-14, version start):

| Table | Rows | Differences |
|---|---|---|
| fact_sales_daily | 261,947 | 0 |
| fact_hospital_demand_monthly | 15,876 | 0 |
| fact_inventory_daily | 117,934 | 0 |
| fact_inbound_line | 1,158 | 0 |
| fact_cold_chain_daily | 15,324 | 0 |
| fact_inventory_360 | 216,498 | 0 |
| dim_warehouse / dim_medicine | 8 / 66 | 0 / 0 |

## Grain and totals
Every fact has exactly one row per grain value (0 duplicates in all 5 mart facts and all 6 enterprise facts), and the
enterprise totals equal the mart totals: 654,622 units sold, 7,327,882 hospital packs requested, 716,780,115 closing
pack-days, 245,184 room readings.
