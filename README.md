# Pharma Cold Chain Data Warehouse & BI (Phase 1: SDI Mart)

Course project for **Intelligent Data Architectures** (Fall 2026). Phase 1 builds the Sales and Demand Intelligence (SDI) data warehouse from raw files up to the analytical query layer (Milestone 1) and the Business Intelligence layer with executive Grafana dashboards (Milestone 2), orchestrated by Apache Airflow.

## Group Members
| Name | Roll No. | GitHub |
|------|----------|--------|
| Narin Nadeem | 29167 | [narinnadeem](https://github.com/narinnadeem) |
| Ayesha Salahuddin | 29157 | [ayeshasalahuddin](https://github.com/ayeshasalahuddin) |

## Deliverables

### Milestone 2 (Business Intelligence)
| Deliverable | Location |
|-------------|----------|
| Project report (PDF, 5 pages) | `Milestone.1.SDI.BI.Report.pdf` |
| Excel workbook (11 sheets + charts) | `Milestone.1.SDI.BI.Excel.xlsx` |
| Demo video (max 5 min, 2 live refreshes) | `Milestone.2.SDI.BI.Video.mp4` |
| BI scripts & DAG | `dags/phase1_sdi_pipeline.py`, `scripts/build_bi_layer.py`, `scripts/generate_grafana_bi_dashboards.py` |
| Grafana BI dashboards | `grafana/dashboards/04_bi_hospital.json`, `05_bi_channel.json`, `06_bi_velocity.json` |
| GitHub link file | `Milestone.2.SDI.BI.GitHub.txt` |

### Milestone 1 (Data Warehouse & Data Engineering)
| Deliverable | Location |
|-------------|----------|
| Project report (PDF, 5 pages) | `Milestone.1.SDI.DWH.Report.pdf` |
| Excel file | `Milestone.1.SDI.DWH.Excel.xlsx` |
| Demo video (max 5 min) | `Milestone.1.SDI.DWH.Video.mp4` (or link in `Milestone.1.SDI.DWH.Video.txt`) |
| Oversampling methodology note | `Milestone.1.SDI.DWH.Oversampling.pdf` |
| All code | `dags/`, `scripts/`, `sql/`, `grafana/`, `docker-compose.yaml`, `Dockerfile` |
| Oversampled data & data dictionary | `oversampled_data/`, `data_dictionary/` |
| GitHub link file | `Milestone.1.SDI.DWH.GitHub.txt` |

## End-to-End Architecture
`oversample.py` -> `data/landing` -> `ingest_staging.py` (validation, PostgreSQL staging) -> `build_datamart.py` (DuckDB star schema, SCD Type 2 on `Dim_Medicine`) -> `run_queries.py` (timed analytical queries, summary table) -> `collect_metrics.py` (DE metrics in PostgreSQL) -> `build_bi_layer.py` (reads DuckDB read-only, writes curated `bi.*` tables in PostgreSQL + exports `Milestone.1.SDI.BI.Excel.xlsx`).

- **Airflow DAG (`phase1_sdi_pipeline`, 6 tasks):**
  `synthesize_incremental_batches >> stage_and_validate_postgres >> transform_duckdb_star_schema >> run_analytical_and_storage_queries >> collect_pipeline_metrics >> publish_bi_tables`
- **Star schema diagram:** `docs/star_schema_diagram.png`

## Repository Layout
- `dags/` — Airflow DAG (`phase1_sdi_pipeline.py`)
- `scripts/` — Pipeline & BI scripts (`oversample.py`, `ingest_staging.py`, `build_datamart.py`, `run_queries.py`, `collect_metrics.py`, `build_bi_layer.py`, `generate_grafana_bi_dashboards.py`, `make_data_dictionary.py`)
- `sql/` — Staging schema DDL (`01_staging_schema.sql`, `02_metrics_schema.sql`)
- `grafana/` — Grafana provisioning and 6 dashboards (`01..03` Data Engineering, `04..06` Business Intelligence, auto-refresh `10s`)
- `docs/` — Star schema diagram, run logs, dashboard screenshots
- `oversampled_data/` — Generated incremental batches (sales and hospital demand CSVs)
- `data_dictionary/` — Generated data dictionary (raw files, mart tables, pipeline metrics, query log)
- `data/` — Excluded from Git (large files); place raw CSVs in `data/raw/`

## Setup (Windows, Docker Desktop with WSL 2)
1. Clone the repo and create `data/raw`, `data/landing`, `logs`, `config`, `plugins`.
2. Put `01_master_data.csv`, `05_pharmacy_sales_data.csv`, `06_hospital_demand_data.csv` into `data/raw/`.
3. Create `.env` with `AIRFLOW_UID=50000` and `FERNET_KEY=`.
4. Ensure `AIRFLOW__API_AUTH__JWT_SECRET` is set in `docker-compose.yaml` so all Airflow services share one token secret.
5. Allocate at least 5 GB RAM to Docker (`%USERPROFILE%\.wslconfig`: `memory=5GB`) and keep 20 GB free disk.
6. Run `docker compose up airflow-init`, then `docker compose up -d` and `docker start grafana` (wait 4–5 minutes for startup package installation).
7. Airflow UI: `http://localhost:8080` | Staging DB: `localhost:5433` (db `staging`, user `dwh`) | Grafana: `http://localhost:3000`.
8. Initialize staging tables using `sql/01_staging_schema.sql`.

## Results & Dashboards
- **Data Engineering Dashboards (`01..03`):** DE 1 Batch Ingestion, DE 2 Storage Footprint, DE 3 Analytical Query Performance (21 queries, sub-second average execution).
- **Business Intelligence Dashboards (`04..06`):**
  1. **BI 1 (`04_bi_hospital.json`):** Hospital Forecast vs. Actual Consumption Ratio and Unfulfilled Demand
  2. **BI 2 (`05_bi_channel.json`):** Channel Revenue Split and Gross Margin Comparison (Retail vs. Hospital vs. E-commerce)
  3. **BI 3 (`06_bi_velocity.json`):** Top 10 Fast-Moving vs. Bottom 10 Slow-Moving Medicines by Therapeutic Class (with `ColdChainFlag = Y` watchlist)
- **Live Refresh Tracking (`bi.refresh_history`):** Refresh 1 (620,000 sales rows, $14.68M net sales) -> Refresh 2 (640,000 rows, $16.13M) -> Refresh 3 (660,000 rows, $17.60M), plus two additional live refreshes demonstrated in `Milestone.2.SDI.BI.Video.mp4`.

## Phase 2 - Inventory, Expiry and Replenishment (IER) - Milestone 3

Objective: fewer warehouse stockouts, less overstock and less expiry waste.

**Airflow DAG `phase2_ier_pipeline`** (6 tasks, one function per task, trigger by hand):
`synthesize_ier_batches` (scripts/oversample_ier.py) -> `stage_and_validate_ier` (ingest_ier_staging.py) -> `transform_ier_star_schema` (build_ier_datamart.py) -> `run_ier_analytical_queries` (run_ier_queries.py) -> `collect_ier_metrics` (collect_metrics.py) -> `publish_ier_bi_tables` (build_ier_bi_layer.py).
Each run adds two 30-day batches of manufacturing (02), delivery (03) and warehouse snapshot (04) data with continuing IDs. A run takes about 36 to 60 seconds.
The DuckDB tasks of both DAGs use the Airflow pool `duckdb_writer` (1 slot): `docker compose exec airflow-apiserver airflow pools set duckdb_writer 1 "One DuckDB task at a time"`.

**Star schema (DuckDB)**: facts Fact_InventorySnapshot (periodic snapshot, lot x day), Fact_ManufacturingBatch, Fact_DeliveryLine, Fact_StockCoverDaily (warehouse x medicine x day, days of cover); dimensions Dim_Calendar (role-playing: snapshot, expiry, order, release, dispatch, delivery), Dim_Warehouse, Dim_Plant, Dim_Lot, Dim_InventoryFlags (junk), Dim_ExpiryBucket, Dim_MedicinePolicy, and the conformed SCD Type 2 Dim_Medicine from Phase 1 (point-in-time join). Parquet copy of the snapshot fact partitioned by year and month.

**Dashboards (Grafana, folder Pharma DE)**: BI 4 Warehouse Stockout vs Overstock, BI 5 Near-Expiry Risk Matrix, BI 6 FEFO Compliance; DE 1, DE 2 and DE 3 also show the IER files, tables and queries. Generated by `scripts/generate_grafana_ier_dashboards.py` and `scripts/extend_de_dashboards.py`.

**Run it**: start Docker Desktop, `docker compose up -d`, `docker start grafana`, wait 5 minutes, open Airflow (http://localhost:8080) and trigger `phase2_ier_pipeline`, open Grafana (http://localhost:3000).
Excel files: `python scripts/build_ier_bi_layer.py --excel-only` and `python scripts/build_ier_dwh_excel.py` (written to data/bi_exports).

**Milestone 3 deliverables** are in the folder `deliverables/`: Milestone.3.Report.pdf, Milestone.3.IER.DWH.Excel.xlsx, Milestone.3.IER.BI.Excel.xlsx.

## Phase 3: End-to-End Traceability
- DAG: dags/phase3_eet_pipeline.py (6 tasks)
- IoT sensor data traced across lots and shipments
- Grafana dashboards: BI 7, BI 8, BI 9 and DE 4
- Deliverables: milestone_4 folder

## Phase 3 - EET: End-to-End Traceability and cold chain performance (Milestone 4)
- DAG `phase3_eet_pipeline` (6 tasks): synthesize IoT batches -> stage and validate (micro-batches of 5,000 readings, 11 rules) -> star schema -> analytical queries -> metrics -> BI tables.
- Star schema: Fact_SensorReading (transaction), Fact_ThermalExposureHourly (periodic snapshot), Fact_ShipmentTrace (accumulating snapshot), Fact_LotTrace (trace fact); Dim_Device, Dim_SensorZone, Dim_Vehicle, Dim_Carrier, Dim_TimeOfDay, Dim_AlertProfile (junk); role-playing date views; conformed Dim_Medicine (SCD2), Dim_Calendar, Dim_Warehouse, Dim_Plant, Dim_Lot.
- Dashboards: BI 7 Cold Chain Excursions, BI 8 Transit and Carrier Performance, BI 9 End-to-End Lot Traceability, DE 4 Streaming Ingestion (files `10`, `11`, `12`, `16` in `grafana/dashboards`).
- Deliverables: `milestone_4/` (report, DWH and BI Excel, video).

## Phase 4 - AI: All Integrated mart (Milestone 5, bonus)
- Fact constellation over the three marts: 12 facts share 8 conformed dimensions; two integrated facts `Fact_Enterprise360_Monthly` (medicine x month) and `Fact_Inventory360_WarehouseMonthly` (warehouse x medicine x month); new `Dim_Month`, bridge `Dim_HospitalServing`, junk `Dim_RiskProfile`. Built by `scripts/build_ai_datamart.py` (21 checks printed at every build).
- Master DAG `master_ai_pipeline`: multi-threaded generator (`scripts/generate_realtime.py`), task groups SDI -> IER -> EET -> AI, cross-mart sensor gates, SLA monitoring and retry policies (`scripts/master_support.py`), parameter `scope` = `full` or `integrate_only`.
- Dashboards: BI 10 Enterprise Inventory 360, BI 11 Risk 360, BI 12 Warehouse 360 and Hospital Service (files `13`, `14`, `15`), DE 5 Unified Pipeline Observability (file `17`).
- Profiling before design: `scripts/profile_ai.py`. DWH Excel: `scripts/build_ai_dwh_excel.py`; BI layer and BI Excel: `scripts/build_ai_bi_layer.py`.
- Deliverables: `milestone_5/` (report, DWH and BI Excel, video).

### Run it
1. Start Docker Desktop, then `docker compose up -d` and `docker start grafana` (wait 5 minutes).
2. Airflow `http://localhost:8080`: trigger `master_ai_pipeline` (scope `full` about 13 minutes on a laptop, `integrate_only` about 30 seconds). Grafana `http://localhost:3000`, folder "Pharma DE".
3. Excel files: `python scripts\build_eet_dwh_excel.py`, `python scripts\build_ai_dwh_excel.py`, `python scripts\build_ai_bi_layer.py --excel-only` (output in `data/bi_exports`, not committed).
