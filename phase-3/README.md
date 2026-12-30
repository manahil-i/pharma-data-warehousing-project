# Phase 3 – Traceability & Cold Chain (TCC) Data Mart

### Group Members - IBA MS-DS KARACHI
Syeda Fizza Rizvi - ERP 24745 || Manahil Imran - ERP 36400

**Deliverables:** [`Reports/Phase.3.Report.pdf`](Reports/Phase.3.Report.pdf) · [`ExcelFiles/Phase.3.DWH.Excel.xlsx`](ExcelFiles/Phase.3.DWH.Excel.xlsx) · [`ExcelFiles/Phase.3.BI.Excel.xlsx`](ExcelFiles/Phase.3.BI.Excel.xlsx) · [`powerbi/TCC_Dashboard.pbix`](powerbi/TCC_Dashboard.pbix)

**Business question:** *Are our medicines kept in their allowed temperature range from the plant to the warehouse shelf – and which carriers deliver on time, in full and at a fair cost?*

> This folder is a complete, runnable project. It also contains the Phase 1 (SDI) and Phase 2 (IER) code, because
> the TCC pipeline re-uses their helpers (`scripts/sdi/`, `scripts/ier/`) and Phase 4 will join all three marts.
> Phase 1 is documented in [`../phase-1`](../phase-1), Phase 2 in [`../phase-2`](../phase-2).

```
01 master, 03 deliveries, 04 warehouse ──(batch)──┐
07 IoT sensor readings ──(stream, 1,000 per micro-batch, ─┴─► data/tcc/landing ──► staging.tcc_* ──► validation (DQ rules)
      dynamic range check + live alerts)                                                                │
        ▲                                                                                               ▼
 tcc_generate_data (oversampling, refresh N)             mart/tcc_mart.duckdb: star schema – ONE fact, 8 dimensions
                                                                │                    │
                                     Parquet partitions by month ◄┘                    ▼
                                                     summary tables (hourly thermal exposure, rooms, carriers, excursions)
                                                                │
                                                                ▼
          Grafana TCC 1–4 ◄── monitoring.tcc_*         PostgreSQL schema bi_tcc ──► Power BI (2 pages)
                                                                                     │ Place quality hold
                                                                                     ▼
                                                                  FastAPI ──► monitoring.tcc_quality_holds
```

## Tools
| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.10.4 (Docker, LocalExecutor) – DAGs `tcc_pipeline` (**every 2 min**, micro-batch) and `tcc_generate_data` (manual) |
| Staging, monitoring, BI layer | PostgreSQL 16 (database `pharma`, schemas `staging`, `monitoring`, `bi_tcc`; host port **5433**) |
| Data mart | DuckDB 1.1.3 (file `mart/tcc_mart.duckdb`) + Parquet partitions (`mart/tcc_readings/`) |
| Pipeline dashboards | Grafana 11.3 – TCC 1–4 (provisioned automatically) |
| BI dashboard | Power BI Desktop (Import mode from PostgreSQL schema `bi_tcc`) |
| API | FastAPI (http://localhost:8000/docs) – file upload, refresh helpers, quality-hold button |
| Language | Python 3.11 (pandas, numpy, psycopg2, duckdb) |

## Quick start
1. Put these files in `data/source/`: `01_master_data.csv`, `02_manufacturing_data.csv`, `03_manufacturer_delivery_data.csv`, `04_warehouse_data.csv`, `07_iot_streaming_data.csv` (02 is only read by the generator).
2. `docker compose up -d` (first time ≈ 5–10 min; if `airflow-init` fails on the first start, run it again).
3. Airflow → http://localhost:8080 (airflow / airflow) · Grafana → http://localhost:3000 (admin / admin) · API → http://localhost:8000/docs
4. Copy `01`, `03`, `04` and `07` into **`data/tcc/landing/`**, switch on **tcc_pipeline** and **tcc_generate_data**, and trigger `tcc_pipeline` → initial load (3–5 min; the 293,425 sensor readings are streamed in 294 micro-batches).
5. Health check: `docker compose exec airflow-scheduler python -m tcc.mart_sql check` → 293,425 readings, 0 unknown keys.
6. Open `powerbi/TCC_Dashboard.pbip` → **Home → Refresh** (server `localhost:5433`, database `pharma`, **Database** credentials airflow / airflow).

## Refreshing the data
Each refresh generates 3 new months by copying the same months of 2025 (refresh 1 = Jan–Mar 2026, 2 = Apr–Jun 2026, …). Deliveries and warehouse snapshots are made with the **same code and seed as the Phase 2 generator**, so both marts see the same new shipments. The IoT readings come as **one file per month**, and the pipeline streams **one file per run** – so a refresh reaches Power BI month by month (about every 2 minutes).
1. Open http://localhost:8000/actions/tcc/next-refresh **once** (each visit starts another refresh).
2. Watch **tcc_pipeline** in Airflow: 3 green runs (one per month). After each run you can press **Refresh** in Power BI and see the month appear.

| Check | After refresh 1 | After refresh 2 |
|---|---|---|
| Power BI subtitle | Readings up to 2 Apr 2026 | Readings up to 5 Jul 2026 |
| Sensor readings (fact rows) | 319,097 | 341,541 |
| Shipments with a logger | 955 | 1,007 |
| Demo story | WH002 Cold room 1 out of range for 12 h on 17 Feb 2026 (peak 12.6 °C) | refrigerated truck MFG-SHP-0000625-G1 above 25 °C for 5 h on 24 Apr 2026 |
| SCD Type 2 (WH003 capacity) | no change yet | two rows: 900,000 until 31 Mar 2026, 1,000,000 from 1 Apr 2026 |
| Broken rows caught | 3 dropped while streaming + 5 rejected by validation (IoT), 2 deliveries, 2 snapshots | same again |

## Power BI dashboard (2 pages – every slicer filters every visual)
| Page | Question it answers |
|---|---|
| 1. Cold Chain Monitoring | Are medicines kept in their allowed range? (readings in range %, hours out of range, rooms / trucks with an excursion, packs on trucks with a knock or breach; heatmap of storage rooms; hours out of range per month; in-transit heatmap by vehicle and quarter; excursion events (one row per incident: hours, worst °C, level, door open) + **Place quality hold** button; hourly thermal exposure by hour of day) |
| 2. Carriers & Traceability | Do carriers deliver on time, in full, at a fair cost – and what happened to each shipment? (OTIF %, freight cost per pack, shipments with a knock or breach, packs damaged or short; OTIF vs freight cost per pack per 1,000 miles by carrier; why shipments were late / short / damaged; traceability table: shipment → batch → medicine → carrier → delivery → what the logger saw) |

* Slicers: **Dates** (a slider – pick any start and end day from 1 Jan 2023 to the last reading; it grows by itself after each refresh), Warehouse, Location (room / in transit) on page 1, Carrier on page 2 · **Reset** clears them.
* ONE fact table: every visual reads `fact_cold_chain_reading` (directly or through its dimensions), so every slicer changes every visual.
* The button works in Power BI Desktop with **Ctrl + click** on the machine running Docker.
* All DAX measures are documented in the sheet `BI.DAX.Measures` of `Phase.3.BI.Excel.xlsx`.

## Phase 3 star schema
* **fact_cold_chain_reading** – transaction fact, grain: **one IoT sensor reading** (warehouse room every 3 h, shipment every 30–60 min). Measures: temperature, humidity, shock, battery (non-additive); the allowed min / max used for the check and the excursion in °C (non-additive); breach / out-of-range / shock flags as 0/1 and out-of-range minutes (additive). Degenerate: sensor reading ID, event time, excursion event ID and start (back-to-back out-of-range readings of one logger = one event). Also written as Parquet, one folder per month.
* Dimensions: **dim_date**, **dim_medicine**, **dim_warehouse** (SCD Type 2 on capacity) – conformed with Phase 1 and 2 · **dim_time** (hour of day) · **dim_device** (the logger: room or shipment, allowed range) · **dim_vehicle** (carrier × transport mode; the data has no truck numbers) · **dim_shipment** (traceability: plant → batch → carrier → warehouse → lot, dates, OTIF, freight) · **dim_reading_profile** (junk: alert severity × reading quality × door open × late arrival = 24 rows).
* **Dynamic range validation**: a warehouse room uses the range of its room type (cold room 2–8 °C / 75 %, ambient 15–25 °C / 65 %); a shipment uses the strictest range of the medicines on board (from the master file). It runs while streaming (live alerts) and again in the mart.
* Summary tables: `agg_thermal_hourly` (hourly thermal exposure per logger), `agg_hour_of_day`, `agg_room_month`, `agg_carrier_month`, `agg_excursion_events` (back-to-back out-of-range readings = one event), `agg_tcc_alerts` (3 alert rules, kept for the Phase 4 action center).

## Folder map (Phase 3 files)
| Path | What it is |
|---|---|
| `dags/tcc_pipeline.py` | main DAG, every 2 min: file sensor → batch files → stream one IoT file → validate → dims → fact → partitions → summaries → storage → queries → publish |
| `dags/tcc_generate_data.py` | generator DAG (manual, parameter `refresh`) |
| `scripts/tcc/` | config, generator, ingestion (stream + range check), validation, mart build, query layer, storage metrics, publish to `bi_tcc`, command-line SQL tool |
| `sql/tcc/` | monitoring tables, star schema DDL, summary tables, queries T1–T5 (each with a raw and a summary version) |
| `grafana/dashboards/09_`–`12_tcc_*.json` | the 4 TCC monitoring dashboards |
| `powerbi/TCC_Dashboard.pbip` (+ `.Report`, `.SemanticModel`) | TCC Power BI report and model |
| `api/main.py` | `/tcc/files` upload, `/actions/tcc/...` helpers and button |
| `Reports/`, `ExcelFiles/` | Phase 3 report and the DWH / BI Excel workbooks |
| `dags/sdi_*`, `dags/ier_*`, `scripts/sdi/`, `scripts/ier/`, `sql/duckdb/`, `sql/postgres/`, `sql/ier/` | Phase 1 and 2 code (needed by Phase 3 and Phase 4; their DAGs stay switched off here) |

## Endpoints
| Endpoint | What it does |
|---|---|
| `/actions/tcc/hold?...` | Power BI button *Place quality hold*: saves the selected excursion event in `monitoring.tcc_quality_holds` |
| `/actions/tcc/contact?...` | Power BI button *Contact carrier*: saves the selected shipment in `monitoring.tcc_carrier_contacts` |
| `/actions/tcc/next-refresh` | starts the next data refresh |
| `/actions/tcc/run-pipeline` | starts `tcc_pipeline` now |
| `POST /tcc/files` | upload a CSV into `data/tcc/landing` (07_ files are streamed) |

## Useful commands
```bash
docker compose ps                                                          # are all containers up?
docker compose exec airflow-scheduler python -m tcc.mart_sql check         # TCC mart health check
docker compose exec -it airflow-scheduler python -m tcc.mart_sql shell     # type SQL live (demo)
docker compose exec airflow-scheduler python -m tcc.publish_bi             # re-publish the mart to schema bi_tcc by hand
docker compose exec airflow-scheduler python -m sdi.api_trigger tcc-refresh 1
docker compose exec postgres psql -U airflow -d pharma -c "TRUNCATE monitoring.tcc_quality_holds RESTART IDENTITY;"   # clear test holds
docker compose restart grafana                                             # after changing grafana/ files
docker compose down                                                        # stop (data is kept)
```
