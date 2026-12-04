# Phase 2 – Inventory, Expiry & Replenishment (IER) Data Mart

### Group Members - IBA MS-DS KARACHI
Syeda Fizza Rizvi - ERP 24745 || Manahil Imran - ERP 36400

**Phase 2 demo video:** _(add the link after recording)_

**Deliverables:** [`Reports/Phase.2.Report.pdf`](Reports/Phase.2.Report.pdf) · [`ExcelFiles/Phase.2.DWH.Excel.xlsx`](ExcelFiles/Phase.2.DWH.Excel.xlsx) · [`ExcelFiles/Phase.2.BI.Excel.xlsx`](ExcelFiles/Phase.2.BI.Excel.xlsx) · [`powerbi/IER_Dashboard.pbix`](powerbi/IER_Dashboard.pbix)

**Business question:** *Where will we run out, what will expire, and what should we order or move?*

> This folder is a complete, runnable project. It also contains the Phase 1 (SDI) code, because the IER pipeline
> reuses its helpers (`scripts/sdi/`). Phase 1 is documented in [`../phase-1`](../phase-1).

```
02 batches, 03 deliveries ──┐ (batch)
04 daily warehouse snapshots ┴─(stream)─► data/ier/landing ──► staging.ier_* ──► validation (DQ rules)
        ▲                                                                              │
 ier_generate_data (oversampling, refresh N)                                           ▼
                                        mart/ier_mart.duckdb: star schema (SCD 1/2, 2 facts)
                                                 │                    │
                     Parquet partitions by month ◄┘                    ▼
                                        summary tables (stock position, expiry, FEFO, inbound)
                                                 │
                                                 ▼
          Grafana IER 1–4 ◄── monitoring.ier_*        PostgreSQL schema bi_ier ──► Power BI (4 pages)
                                                                                     │ Raise replenishment order
                                                                                     ▼
                                                                  FastAPI ──► monitoring.ier_replenishment_orders
```

## Tools
| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.10.4 (Docker, LocalExecutor) – DAGs `ier_pipeline` (every 5 min) and `ier_generate_data` (manual) |
| Staging, monitoring, BI layer | PostgreSQL 16 (database `pharma`, schemas `staging`, `monitoring`, `bi_ier`; host port **5433**) |
| Data mart | DuckDB 1.1.3 (file `mart/ier_mart.duckdb`) + Parquet partitions (`mart/ier_snapshots/`) |
| Pipeline dashboards | Grafana 11.3 – IER 1–4 (provisioned automatically) |
| BI dashboard | Power BI Desktop (Import mode from PostgreSQL schema `bi_ier`) |
| API | FastAPI (http://localhost:8000/docs) – file upload, refresh helpers, replenishment button |
| Language | Python 3.11 (pandas, numpy, psycopg2, duckdb) |

## Quick start
1. Put these files in `data/source/`: `01_master_data.csv`, `02_manufacturing_data.csv`, `03_manufacturer_delivery_data.csv`, `04_warehouse_data.csv`.
2. `docker compose up -d` (first time ≈ 5–10 min; if `airflow-init` fails on the first start, run it again).
3. Airflow → http://localhost:8080 (airflow / airflow) · Grafana → http://localhost:3000 (admin / admin) · API → http://localhost:8000/docs
4. Copy the same 4 files into **`data/ier/landing/`**, switch on **ier_pipeline** and **ier_generate_data**, and trigger `ier_pipeline` → initial load (1–3 min).
5. Health check: `docker compose exec airflow-scheduler python -m ier.mart_sql check` → 112,184 snapshot rows, 999 replenishment rows, 0 unknown keys.
6. Open `powerbi/IER_Dashboard.pbix` → **Home → Refresh** (server `localhost:5433`, database `pharma`, **Database** credentials airflow / airflow).

## Refreshing the data
Each refresh generates 3 new months by oversampling the same months of 2025 (refresh 1 = Jan–Mar 2026, 2 = Apr–Jun 2026, …), with about 4% growth and 12 deliberately broken rows for the data-quality checks.
1. Open http://localhost:8000/actions/ier/next-refresh **once** (each visit starts another refresh).
2. When **ier_generate_data** is green, open http://localhost:8000/actions/ier/run-pipeline and wait until **ier_pipeline** is green.
3. In Power BI click **Refresh**.

| Check | After refresh 1 | After refresh 2 |
|---|---|---|
| Power BI subtitle | Stock up to 31 Mar 2026 | Stock up to 30 Jun 2026 |
| Snapshot fact rows | 124,983 | 136,595 |
| Replenishment fact rows | 1,105 | 1,158 |
| SCD Type 2 (WH003 capacity) | no change yet | two rows: 900,000 until 31 Mar 2026, 1,000,000 from 1 Apr 2026 |

## Power BI dashboard
| Page | Question it answers |
|---|---|
| 1. Overview | Is our stock healthy? (stock on hand, days of cover, stockout rate, stock expiring within 180 days; stock trend, stock status by warehouse, stock value by shelf life left) |
| 2. Replenishment | Where will we run out, and what should we order? (packs to order by warehouse, on-time % by carrier, Order-now list + **Raise replenishment order** button) |
| 3. Expiry & FEFO | What will expire, and do we pick the oldest stock first? (30/60/90-day risk matrix, FEFO score per warehouse vs expired packs, medicines expiring within 180 days) |
| 4. Warehouses | Which warehouses hold too little or too much? (days of cover vs reorder level, capacity used, overstock list) |

* Slicers on every page (synced): Year, Warehouse, Storage (cold chain / room temperature), Disease · **Reset** clears them.
* Stock is semi-additive: cards always show the latest snapshot day, never a sum over days.
* The button works in Power BI Desktop with **Ctrl + click** on the machine running Docker.
* All DAX measures are documented in the sheet `BI.DAX.Measures` of `Phase.2.BI.Excel.xlsx`.

## Phase 2 star schema (fact constellation)
* **fact_inventory_snapshot** – periodic snapshot, grain: warehouse lot × day. Closing stock and value are semi-additive; days to expiry is non-additive. Degenerate: lot, zone, status, expiry band. Also written as Parquet, one folder per snapshot month.
* **fact_replenishment** – transaction, grain: inbound shipment line. Role-playing `dim_date` (dispatch, promised, delivery). Degenerate: shipment, line, carrier, mode. Lead time = delivery date − batch order date.
* Dimensions: **dim_date**, **dim_medicine** (+ unit cost, lead time, safety stock days, review cycle, minimum shelf life), **dim_warehouse** (+ city, state; SCD Type 2 on capacity) – conformed with Phase 1 · **dim_batch** (new, SCD Type 1).
* Summary tables: `agg_stock_daily`, `agg_stock_month`, `agg_stock_position` (reorder point, target stock, suggested order, status), `agg_expiry_lots`, `agg_fefo_month`, `agg_inbound_month`, `agg_ier_alerts` (7 alert rules, not shown on the Phase 2 dashboard).
* Rules: daily outflow = packs shipped + transferred out (30-day average) · reorder point = outflow × (lead time + safety stock days) · target = reorder point + outflow × review days · near expiry ≤ 90 days · overstock > 180 days of cover · FEFO target 96% · on-time target 90%.

## Folder map (Phase 2 files)
| Path | What it is |
|---|---|
| `dags/ier_pipeline.py` | main DAG, every 5 min: file sensor → batch + stream ingestion → validate → dims → facts → partitions → summaries → storage → queries → publish |
| `dags/ier_generate_data.py` | generator DAG (manual, parameter `refresh`) |
| `scripts/ier/` | config, generator, ingestion, validation, mart build, partitions, query layer, storage metrics, publish to `bi_ier` |
| `sql/ier/` | monitoring tables, star schema DDL, summary tables, queries I1–I5 (each with a raw and a summary version) |
| `grafana/dashboards/05_`–`08_ier_*.json` | the 4 IER monitoring dashboards |
| `powerbi/IER_Dashboard.pbix` | IER Power BI report and model |
| `api/main.py` | `/ier/files` upload, `/actions/ier/...` helpers and button |
| `Reports/`, `ExcelFiles/` | Phase 2 report and the DWH / BI Excel workbooks |
| `dags/sdi_*`, `scripts/sdi/`, `sql/duckdb/`, `sql/postgres/` | Phase 1 code (needed by Phase 2; the `sdi_` DAGs stay switched off here) |

## Endpoints
| Endpoint | What it does |
|---|---|
| `/actions/ier/replenish?...` | Power BI button *Raise replenishment order*: saves the selected row in `monitoring.ier_replenishment_orders` |
| `/actions/ier/next-refresh` | starts the next data refresh |
| `/actions/ier/run-pipeline` | starts `ier_pipeline` now |
| `POST /ier/files` | upload a CSV into `data/ier/landing` |

## Useful commands
```bash
docker compose ps                                                         # are all containers up?
docker compose exec airflow-scheduler python -m ier.mart_sql check        # IER mart health check
docker compose exec airflow-scheduler python -m ier.publish_bi            # re-publish the mart to schema bi_ier by hand
docker compose exec airflow-scheduler python -m sdi.api_trigger ier-refresh 1
docker compose exec postgres psql -U airflow -d pharma -c "TRUNCATE monitoring.ier_replenishment_orders RESTART IDENTITY;"   # clear test orders
docker compose restart grafana                                            # after changing grafana/ files
docker compose down                                                       # stop (data is kept)
```
