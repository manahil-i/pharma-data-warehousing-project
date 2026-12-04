# Pharma Cold-Chain DWH + BI – Phase 1 (SDI) and Phase 2 (IER) Data Marts

### Group Members - IBA MS-DS KARACHI
Syeda Fizza Rizvi - ERP 24745 || Manahil Imran - ERP 36400

Demo videos: https://drive.google.com/drive/folders/1hqaVS51tTArPRo-hXcKmKTeocRTlVH-q?usp=sharing

| Milestone | What it covers |
|---|---|
| 1 | Airflow pipeline from CSV files to an optimised analytical query layer, with 4 Grafana monitoring dashboards |
| 2 | Power BI dashboard (5 pages) on the SDI mart, with KPI alerts, Fix-now action buttons and automatic refresh |
| Phase 2 | **IER – Inventory, Expiry & Replenishment** mart: own Airflow pipeline, 4 Grafana dashboards and a 4-page Power BI dashboard (see [Phase 2](#phase-2--inventory-expiry--replenishment-ier-mart)) |

**Phase 2 deliverables:** [`Reports/Phase.2.Report.pdf`](Reports/Phase.2.Report.pdf) · [`ExcelFiles/Phase.2.DWH.Excel.xlsx`](ExcelFiles/Phase.2.DWH.Excel.xlsx) · [`ExcelFiles/Phase.2.BI.Excel.xlsx`](ExcelFiles/Phase.2.BI.Excel.xlsx) · [`powerbi/IER_Dashboard.pbix`](powerbi/IER_Dashboard.pbix)

**Phase 1 Milestone 2 deliverables:** [`Reports/SDI.BI.Report.pdf`](Reports/SDI.BI.Report.pdf) · [`ExcelFiles/SDI.Excel.BI.xlsx`](ExcelFiles/SDI.Excel.BI.xlsx) · [`powerbi/SDI_Dashboard.pbix`](powerbi/SDI_Dashboard.pbix)

```
CSV files ──► data/landing ──► PostgreSQL staging ──► validation ──► DuckDB star schema ──► summary tables ──► queries
   ▲  (file watcher + REST API)    (batch + stream)     (DQ rules)    (SCD 1/2, 2 facts)    (+ inventory plan,      │
   │                                                                                         KPI alerts)           ▼
 generator (oversampling)                                                       publish_to_powerbi ──► PostgreSQL schema bi
   ▲                                                                                                          │
   │                                                                                                          ▼
 Airflow DAGs ──► monitoring logs ──► Grafana          Power BI (5 pages) ──► Fix-now / reorder buttons ──► FastAPI
                                                              ▲                                               │
                                                              └──── tasks + reorder requests (PostgreSQL) ◄───┘
```

## Tools
| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.10.4 (Docker, LocalExecutor) |
| Staging, monitoring, BI layer | PostgreSQL 16 (database `pharma`, schemas `staging`, `monitoring`, `bi`; host port **5433**) |
| Data mart | DuckDB 1.1.3 (file `mart/sdi_mart.duckdb`) |
| Pipeline dashboards | Grafana 11.3 (provisioned automatically) |
| BI dashboard | Power BI Desktop (Import mode from PostgreSQL schema `bi`) |
| API | FastAPI + uvicorn (http://localhost:8000/docs) – ingestion and dashboard actions |
| Language | Python 3.11 (pandas, numpy, psycopg2, duckdb) |

## Quick start
1. Put the 4 original files in `data/source/` with exactly these names:
   `01_master_data.csv`, `04_warehouse_data.csv`, `05_pharmacy_sales_data.csv`, `06_hospital_demand_data.csv`
2. `docker compose up -d --build` (first time ≈ 5–10 min)
3. Airflow → http://localhost:8080 (airflow / airflow) · Grafana → http://localhost:3000 (admin / admin) · API → http://localhost:8000/docs
4. Copy the 4 files from `data/source/` to `data/landing/` and un-pause the DAG **sdi_pipeline** → initial load. Its last task, `publish_to_powerbi`, fills the PostgreSQL schema `bi`.
5. Open `powerbi/SDI_Dashboard.pbix` in Power BI Desktop and click **Home → Refresh**.
   First time only: PostgreSQL server `localhost:5433`, database `pharma`, **Database** credentials airflow / airflow, accept the unencrypted connection.

## Refreshing the data
Each refresh generates 3 new months by oversampling 2025 (refresh 1 = Jan–Mar 2026, 2 = Apr–Jun, 3 = Jul–Sep, 4 = Oct–Dec, 5 = Jan–Mar 2027, and so on). The calendar runs to Dec 2027, so up to refresh 8 is supported.
1. Start the next refresh: open http://localhost:8000/actions/next-refresh (or trigger **sdi_generate_data** with `{"refresh": 3}`).
2. Wait until **sdi_generate_data** and **sdi_pipeline** are green in Airflow (if the pipeline does not start, open http://localhost:8000/actions/run-pipeline).
3. In Power BI click **Refresh**. The page subtitle shows the new "Data up to" date; KPIs, alerts and the reorder plan update automatically.

## Power BI dashboard (Milestone 2)
| Page | Question it answers |
|---|---|
| 1. Overview | Are sales on track? (4 KPI cards vs last year / target, monthly trends, High alerts) |
| 2. Sales analysis | What changed in sales? Fewer sales, lower prices or bigger discounts? (monthly sales change by region, channel, cold-chain medicines) |
| 3. Hospital demand analysis | Where and when is hospital demand unmet? Season, forecast or missing stock? (unmet demand, stockout days, flu season, top 5 hospitals) |
| 4. Inventory | Inventory priorities: what needs ordering? (stock status, ABC × XYZ, reorder list) |
| 5. Action center | What are we doing about it? (all alerts, task tracker) |

* Filters on every page (synced): Year (single-select, default 2027), Region, Channel, Disease · **Reset** returns to the default.
* Red = worse than last year or below target, green = better or on target, purple = normal values. The 1 January bulk postings are excluded.
* Pale lilac pages with dark purple text in Trebuchet MS (built into Power BI, so no font install is needed).
* **Fix-now buttons:** when a KPI falls, the button turns red and shows the recommended action; Ctrl+click creates a task with an owner and a due date (High 3 days, Medium 7, Low 14). The buttons work in Power BI Desktop on the machine running Docker.
* All 87 DAX measures are documented in the sheet `BI.DAX.Measures` of `SDI.Excel.BI.xlsx`.

## Phase 2 – Inventory, Expiry & Replenishment (IER) mart
**Business question:** *Where will we run out, what will expire, and what should we order or move?* – the supply side of
inventory management. Phase 1 (SDI) shows demand; IER shows stock, expiry and replenishment. Both marts share
conformed dimensions (`dim_date`, `dim_medicine`, `dim_warehouse`), so Phase 4 can join them into one fact constellation.

```
02 batches, 03 deliveries, 04 daily snapshots ──► data/ier/landing ──► staging.ier_* ──► validation ──► mart/ier_mart.duckdb
          ▲ (file watcher, batch + stream)                                                  │ (SCD 1/2, 2 facts)
 ier_generate_data (oversampling)                    snapshot Parquet partitions by month ◄─┤
                                                                     summary tables + alerts ◄─┘──► schema bi_ier ──► Power BI
```

| | IER (Phase 2) |
|---|---|
| Sources | `01_master_data`, `02_manufacturing_data`, `03_manufacturer_delivery_data`, `04_warehouse_data` |
| DAGs | `ier_pipeline` (every 5 min, file watcher on `data/ier/landing`) · `ier_generate_data` (manual, parameter `refresh`) |
| Facts | **fact_inventory_snapshot** – periodic snapshot, one warehouse lot per day (closing stock is semi-additive) · **fact_replenishment** – transaction, one inbound shipment line (role-playing dates: dispatch, promised, delivery) |
| Dimensions | dim_date, dim_medicine (+ planning attributes), dim_warehouse (SCD Type 2 on capacity) – all conformed with SDI · **dim_batch** (new, Type 1) |
| Summary tables | `agg_stock_daily`, `agg_stock_month`, `agg_stock_position` (reorder point, target stock, suggested order, status), `agg_expiry_lots`, `agg_fefo_month`, `agg_inbound_month`, `agg_ier_alerts` (7 alert rules, kept for the Phase 4 action center) |
| Partitioning | the snapshot fact is also written as Parquet, one folder per month: `mart/ier_snapshots/snapshot_month=YYYY-MM/` |
| Queries | `sql/ier/queries/i1`–`i5` (raw vs summary, timed every run) |
| Monitoring | `monitoring.ier_*` tables + Grafana dashboards **IER 1–4** (batch, streaming, storage, queries) |
| Power BI | `powerbi/IER_Dashboard.pbix` reads schema `bi_ier`: Overview · Replenishment · Expiry & FEFO · Warehouses (mostly charts, one action button) |
| Button and helpers | `/actions/ier/replenish` (Power BI button *Raise replenishment order*) · `/actions/ier/next-refresh` · `/actions/ier/run-pipeline` |

**Key rules (also in the Excel design):** daily outflow = packs shipped + transferred out (30-day average) ·
reorder point = outflow × (lead time + safety stock days) · target = reorder point + outflow × review days ·
near expiry = 90 days or less · overstock = more than 180 days of cover · FEFO target 96% · on-time target 90%.

**Run Phase 2**
1. Also put `02_manufacturing_data.csv` and `03_manufacturer_delivery_data.csv` in `data/source/` (the generator reads them).
2. Copy `01`, `02`, `03` and `04` from `data/source/` to **`data/ier/landing/`** and un-pause **ier_pipeline** → initial load.
3. Open `powerbi/IER_Dashboard.pbix` and click **Refresh** (same PostgreSQL connection as Phase 1).
4. Refresh: open http://localhost:8000/actions/ier/next-refresh (refresh 1 = Jan–Mar 2026, 2 = Apr–Jun 2026 …), wait until
   **ier_generate_data** and **ier_pipeline** are green, then click **Refresh** in Power BI.
5. Health check: `docker compose exec airflow-scheduler python -m ier.mart_sql check`

## Folder map
| Path | What it is |
|---|---|
| `dags/sdi_pipeline.py` | main DAG, every 5 min: file sensor → ingest → validate → dims → facts → summaries → storage → queries → publish to Power BI |
| `dags/sdi_generate_data.py` | generator DAG (manual, parameter `refresh`) |
| `scripts/sdi/config.py` | all settings (paths, DB connection, stream speed, bulk-posting rule) |
| `scripts/sdi/ingest.py` | batch + stream ingestion into PostgreSQL staging, ingestion logs |
| `scripts/sdi/validate.py` | data-quality rules, valid / rejected flag per row |
| `scripts/sdi/build_mart.py` | 6 dimensions (SCD Type 1 + 2) and 2 fact tables (incremental) in DuckDB |
| `scripts/sdi/reference.py` | calendar, US states/cities enrichment, bands and short names |
| `scripts/sdi/query_layer.py` | summary tables + timed query runs (raw vs summary) |
| `scripts/sdi/publish_bi.py` | **M2:** copies the star schema, inventory plan and KPI alerts to PostgreSQL schema `bi` (one transaction) |
| `scripts/sdi/storage_metrics.py` | rows / MB / date range per table and layer |
| `scripts/sdi/generate_data.py` | data oversampling generator |
| `api/main.py` | own API: upload CSV, send JSON rows, start generator/pipeline, status; **M2:** dashboard actions (`/actions/...`) |
| `scripts/sdi/api_trigger.py` | REST-API client (trigger refresh / pipeline, show status) |
| `scripts/sdi/mart_sql.py` | run SQL on the mart; `check` = health check |
| `sql/postgres/` | staging + monitoring tables |
| `sql/duckdb/` | star-schema DDL and summary tables (**M2:** `agg_inventory_plan`, `agg_kpi_alerts`) |
| `sql/queries/` | the dashboard queries (Q1–Q6, **M2:** Q6 sales dips by region), each with a `-- @raw` and a `-- @summary` version |
| `grafana/` | data source, dashboard provider and the 4 dashboard JSON files |
| `powerbi/` | **M2:** `SDI_Dashboard.pbix` (Power BI report and model) |
| `deliverables/` | **M2:** BI report (PDF) and SDI.Excel.BI workbook |
| `dags/ier_pipeline.py`, `dags/ier_generate_data.py` | **Phase 2:** IER pipeline and generator DAGs |
| `scripts/ier/` | **Phase 2:** IER config, generator, ingestion, validation, mart build, partitions, queries, storage metrics, publish |
| `sql/ier/` | **Phase 2:** IER monitoring tables, star schema, summary tables + alerts, queries I1–I5 |
| `grafana/dashboards/05_`–`08_ier_*.json` | **Phase 2:** the 4 IER monitoring dashboards |
| `powerbi/IER_Dashboard.pbix` | **Phase 2:** IER Power BI report and model |

## Dashboard action endpoints (Milestone 2)
| Endpoint | Used by | What it does |
|---|---|---|
| `/actions/create-task?alert_id=…` | Fix-now and Create task buttons | creates a task in `monitoring.action_tasks` (duplicates refused) |
| `/actions/task-done?task_id=…` | Mark done button | closes the task |
| `/actions/reorder?...` | Raise reorder button | saves a request in `monitoring.reorder_requests` |
| `/actions/no-action?area=…` | green Fix-now button | confirms that no action is needed |
| `/actions/next-refresh` · `/actions/run-pipeline` | demo | start the next data refresh / the pipeline |

## Useful commands
```bash
docker compose ps                                                        # are all containers up?
docker compose logs -f airflow-scheduler                                 # live scheduler log
docker compose exec airflow-scheduler python -m sdi.mart_sql check       # mart health check
docker compose exec airflow-scheduler python -m sdi.mart_sql "SELECT * FROM agg_kpi_alerts LIMIT 5"
docker compose exec airflow-scheduler python -m sdi.publish_bi           # re-publish the mart to schema bi by hand
docker compose exec airflow-scheduler python -m sdi.api_trigger refresh 3
docker compose exec airflow-scheduler python -m sdi.api_trigger status
docker compose restart sdi-api                                           # after changing api/main.py
docker compose exec postgres psql -U airflow -d pharma -c "TRUNCATE monitoring.action_tasks, monitoring.reorder_requests RESTART IDENTITY;"   # clear test tasks
docker compose exec airflow-scheduler python -m ier.mart_sql check       # Phase 2: IER mart health check
docker compose exec airflow-scheduler python -m sdi.api_trigger ier-refresh 1                         # Phase 2: IER refresh 1
docker compose exec postgres psql -U airflow -d pharma -c "TRUNCATE monitoring.ier_replenishment_orders RESTART IDENTITY;"
docker compose down          # stop (data is kept)
docker compose down -v       # stop AND delete the PostgreSQL + Grafana data (full reset; also delete mart/*.duckdb)
```

## Phase 1 star schema (fact constellation)
* **fact_sales** – grain: day × medicine × pharmacy × sales channel (location and warehouse as extra keys)
* **fact_demand** – grain: month × medicine × hospital
* Conformed dimensions: dim_date, dim_medicine, dim_location, dim_warehouse · own dimensions: dim_pharmacy, dim_hospital
* SCD Type 2: dim_medicine (presc_class, legal_control), dim_pharmacy (pharmacy_type), dim_hospital (hospital_type)
* Data-quality flag: `is_bulk_posted = 'Y'` on days with > 10× the median daily sales count (2024-01-01, 2025-01-01)
* **M2 summary tables for the dashboard:** `agg_inventory_plan` (safety stock, target stock, days of cover, suggested order, ABC/XYZ per hospital × medicine) and `agg_kpi_alerts` (6 alert rules with likely cause, recommended action, owner and severity)
