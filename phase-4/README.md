# Phase 4 – Enterprise Fact Constellation & 360° Inventory Intelligence

### Group Members - IBA MS-DS KARACHI
Syeda Fizza Rizvi - ERP 24745 || Manahil Imran - ERP 36400

**Phase 4 demo video:** _(add the link after recording)_

**Deliverables:** [`Reports/Phase.4.Report.pdf`](Reports/Phase.4.Report.pdf) · [`powerbi/Enterprise_360_Dashboard.pbip`](powerbi/Enterprise_360_Dashboard.pbip) · Grafana **ENT - Unified Pipeline Observability** · [`docs/`](docs)

**Business question:** *Do we have the right stock, in the right place, in the right condition – and what should we do about it today?*

> This folder is the complete, runnable platform. It contains the Phase 1 (SDI), Phase 2 (IER) and Phase 3 (TCC)
> pipelines unchanged in purpose, plus the Phase 4 enterprise layer that joins them. Phases 1–3 are documented in
> [`../phase-1`](../phase-1), [`../phase-2`](../phase-2) and [`../phase-3`](../phase-3).

```
 Real-time simulator (5 threads) ──► data/landing · data/ier/landing · data/tcc/landing
                                                     │
                     Airflow enterprise_master (every 5 min) ── triggers ──► sdi_pipeline · ier_pipeline · tcc_pipeline
                                                     │                        (run in parallel, master waits)
                                   cross-mart dependency sensor (all marts idle + readable)
                                                     │
   mart/ent_mart.duckdb  ◄── conformed dims ◄── 5 constellation facts ◄── 360 fact ◄── conformance gate
                                                     │
              PostgreSQL bi_ent ──► Power BI Enterprise 360 (2 pages, ONE fact) ──► FastAPI "Accept action"
              monitoring.ent_* + Airflow metadata ──► Grafana "ENT - Unified Pipeline Observability"
```

## What Phase 4 adds
| Brief requirement | Where it is |
|---|---|
| Unify the marts into an **Enterprise Fact Constellation** | `sql/ent/01_conformed_dims.sql`, `02_constellation_facts.sql`: five facts (pharmacy sales, hospital demand, inventory, inbound deliveries, storage-room temperature) re-keyed to ONE set of conformed dimensions (date, warehouse SCD 2, medicine SCD 2, storage type). Loaded **incrementally** – history is never emptied (see below) |
| **Master orchestrated DAG** with **cross-mart dependency sensors** | `dags/enterprise_master.py`: triggers the three mart DAGs (waits for them), then a sensor waits until every mart is idle and readable before the enterprise build |
| **SLA monitoring and retry policies** | every master task: 3 retries with exponential back-off (30 s → 60 s → 120 s), 20-min timeout, 10-min Airflow SLA (`sla_miss_callback`); end-to-end SLA (new file → Power BI ≤ 15 min) measured on every run → `monitoring.ent_sla` |
| **Optimised multi-fact join queries** | `sql/ent/queries/e1–e5`: each cross-mart question in a raw version (joins the three mart files on natural keys) and an optimised version (conformed keys, pre-joined grain); timings + "same answer" check in `monitoring.ent_query_log` |
| **24/7 multi-threaded real-time simulator** | `scripts/ent/simulator.py` + DAG `enterprise_simulator` (or the `simulator` container): manufacturing (+ 01 master data), shipments, warehouse snapshots, sales (+ 06 hospital demand) and IoT – one thread each, synchronised on a simulated clock. **All 7 source files** get new data in every refresh |
| **Enterprise 360° Inventory Intelligence dashboard** | `powerbi/Enterprise_360_Dashboard.pbip` – 2 pages, one fact, every slicer filters every visual, status follows the date slider |
| **Unified DE observability dashboard** | Grafana `ENT - Unified Pipeline Observability` (`grafana/dashboards/13_ent_unified_observability.json`) |

## Tools
| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.10.4 – **enterprise_master** (every 5 min), **enterprise_simulator** (manual); the mart DAGs have no schedule of their own in Phase 4 (`ENT_MASTER_MODE=1`) |
| Data marts | DuckDB 1.1.3 – `sdi_mart`, `ier_mart`, `tcc_mart` + **`ent_mart.duckdb`** (the marts are ATTACHed read-only) |
| Staging, monitoring, BI layer | PostgreSQL 16 (`pharma`: `staging`, `monitoring`, `bi_sdi…`, **`bi_ent`**; host port 5433) |
| Dashboards | Grafana 11.3 (all phases + ENT) · Power BI Desktop (Import from `bi_ent`) |
| API | FastAPI (http://localhost:8000/docs) – Power BI button, simulator start / stop |

## Quick start (first time ≈ 10 min)
1. Put the original CSV files `01`–`07` in `data/source/`.
2. `docker compose up -d --build` (if `airflow-init` fails the first time, run the command again).
3. Copy the files into the three landing folders – `01, 04, 05, 06` → `data/landing/`; `01, 02, 03, 04` → `data/ier/landing/`; `01, 03, 04, 07` → `data/tcc/landing/`.
4. Airflow (http://localhost:8080, airflow / airflow): all DAGs are ON. Trigger **enterprise_master** (or wait ≤ 5 min). It runs the three mart pipelines in parallel and then builds the enterprise layer (≈ 3–6 min on a laptop).
5. Check: `docker compose exec airflow-scheduler python -m ent.mart_sql check` → 0 unknown keys, enterprise as of 2025-12-31.
6. Open `powerbi/Enterprise_360_Dashboard.pbip` → **Refresh** (server `localhost:5433`, database `pharma`, *Database* credentials airflow / airflow).

## Real-time refreshes (the simulator)
Open http://localhost:8000/actions/ent/start-simulator (or trigger **enterprise_simulator**). It generates the next 3-month refresh and streams it **one simulated week every 45 s** (≈ 10 min per refresh) into all three landing folders; the master DAG loads it every 5 min. Refresh Power BI to watch the weeks arrive. Stop: http://localhost:8000/actions/ent/stop-simulator. For a non-stop 24/7 run: `docker compose --profile simulator up -d simulator`.

| Check | Initial load | After refresh 1 | After refresh 2 |
|---|---|---|---|
| Enterprise as of (Power BI subtitle) | 31 Dec 2025 | 31 Mar 2026 | 30 Jun 2026 |
| `fact_inventory_360` rows | 177,447 | 199,104 | 216,498 |
| TCC sensor readings (Phase 3 numbers) | 293,425 | 319,097 | 341,541 |
| Stock value on the last day | $1,485,983 | $1,729,549 | $1,552,994 |
| Medicines to reorder / stocked | 71 / 169 | 60 / 221 | 58 / 148 |
| Inbound OTIF (whole period) | 88.6 % | 88.9 % | 88.8 % |
| SCD Type 2 (WH003 capacity) | 1 version | 1 version | 2 versions (key 3 → key 7 from 1 Apr 2026) |
| SCD Type 2 (medicine, from the 01 master-data refresh) | – | Lactulose OTC → Prescription from 1 Jan 2026 | + Acetylcysteine OTC → Prescription from 1 Apr 2026 |
| Quality gate (conformance, grain, totals) | 20 / 20 pass | 20 / 20 pass | 20 / 20 pass |

## Incremental loading (the warehouse is never emptied)
Every master run remembers the last load batch it took from each mart (`ent_load_state`). The new batches tell
which days changed; only those days (minus one, plus a 60-day window for trucks still on the road) are deleted and
re-inserted in the five facts and in `fact_inventory_360` – older days are never touched. The first run loads
everything. Tested: after the initial load and two refreshes streamed in 6 partial loads, the incremental result is
**identical, cell by cell,** to a full rebuild. `python -m ent.build_enterprise --full` rebuilds everything if ever needed.

## Quality gate (20 checks before every publish)
Calendar, warehouse and GTIN conformance across the marts · SCD 2 versions agree (warehouse and medicine) · 0 unknown
keys in every fact · **grain checks** – each fact has exactly one row per grain value (day × warehouse × medicine,
shipment line, …) · **totals reconcile** with the marts (units sold, closing packs, room readings) · how far apart the
marts are. A failed critical check stops the run before Power BI is touched.

## Power BI – Enterprise 360 (2 pages, ONE fact, every slicer filters every visual)
| Page | Question it answers |
|---|---|
| 1. Inventory 360 | Stock value and days of cover, medicines to reorder, hospital fill rate and inbound OTIF; demand vs supply vs stock per month; stock status by warehouse; cold-chain hours out of range and stock at risk; days of cover vs reorder level |
| 2. Action Center | High-priority actions, packs to order from plants, packs to transfer between warehouses, overstock; the action list (order / transfer / quality check / use near-expiry stock first / pause orders) with an **Accept action** button |

* Slicers: **Dates** (slider from 1 Jan 2023 to the last loaded day), **Warehouse**, **Storage** (cold chain / room temperature) · **Reset**.
* The stock status, reorder list and actions are worked out **for every day** in the warehouse layer, so they show the **last day of the selected dates** – move the slider back to 30 Sep 2025 and you see the plan as it was then. (In Phase 2 the status only existed for "today", so it ignored the year slicer – fixed here.)
* All DAX measures are listed in [`docs/powerbi_measures.md`](docs/powerbi_measures.md). The button works in Power BI Desktop with **Ctrl + click**.

## Folder map (Phase 4 files)
| Path | What it is |
|---|---|
| `dags/enterprise_master.py` | master DAG: detect files → run mart DAGs → cross-mart sensor → build → conformance gate → queries → publish → SLA / health |
| `dags/enterprise_simulator.py` | simulator DAG (manual; parameters refresh, days_per_tick, tick_seconds, continuous) |
| `scripts/ent/` | `config`, `build_enterprise` (dims, incremental facts, 360, summaries), `health` (sensor, quality gate, SLA, callbacks), `query_layer` (E1–E5), `publish_bi`, `simulator`, `generate_master` (01 refresh), `mart_sql` (check / live SQL shell) |
| `sql/ent/` | monitoring tables, conformed dims, constellation facts, 360 fact, summary tables, queries E1–E5 (raw + optimised) |
| `grafana/dashboards/13_ent_unified_observability.json` | the unified DE observability dashboard: service level, orchestration, data flow, enterprise build, simulator, and the batch / stream / storage / query pillars of all marts (needs the `AirflowMetadata` data source, provisioned automatically) |
| `powerbi/Enterprise_360_Dashboard.*` | the Enterprise 360 report and model |
| `docs/` | test results and the list of DAX measures |
| everything else | Phase 1–3 pipelines (now triggered by the master DAG) |

Small Phase 1–3 changes made for Phase 4: the three mart DAGs take their schedule from `ENT_MASTER_MODE`; each pipeline run now works on the files that were in its landing folder when the run started (so a stream file never arrives before the batch file it depends on, even while the simulator is writing); TCC can stream several IoT files per run (`TCC_STREAM_FILES_PER_RUN`).

## Endpoints (Phase 4)
| Endpoint | What it does |
|---|---|
| `/actions/ent/act?...` | Power BI button *Accept action*: saves the selected recommendation in `monitoring.ent_actions` |
| `/actions/ent/start-simulator` · `/actions/ent/stop-simulator` | start (next refresh) / stop the real-time simulator |
| `/actions/ent/run-master` | run the master DAG now (rebuilds even if nothing changed) |
| `GET /ent/status` | simulator runs, mart freshness and the last SLA results as JSON |

## Useful commands
```bash
docker compose exec airflow-scheduler python -m ent.mart_sql check          # enterprise health check
docker compose exec -it airflow-scheduler python -m ent.mart_sql shell      # live cross-mart SQL (sdi.*, ier.*, tcc.* attached)
docker compose exec airflow-scheduler python -m ent.query_layer             # run the E1–E5 raw vs optimised queries
docker compose exec airflow-scheduler python -m sdi.api_trigger ent-master  # run the master DAG now
docker compose --profile simulator up -d simulator                          # 24/7 simulator (stop: docker compose stop simulator)
docker compose down                                                         # stop (data is kept)
```
