"""Phase 3 EET pipeline (Airflow 3): End-to-End Traceability and cold chain performance.

generate IoT batches -> ingest + validate (micro-batches) -> star schema -> analytical queries -> collect DE metrics -> publish BI tables
Same thin-orchestration pattern as phase1_sdi_pipeline and phase2_ier_pipeline: each task only calls one function from scripts/.

Every task that opens data/warehouse.duckdb uses the pool "duckdb_writer" (1 slot, shared with the Phase 1 and Phase 2 DAGs),
because DuckDB allows only one process on the file at a time. Airflow therefore never runs two such tasks together,
even if several DAGs are triggered by mistake.

Prerequisite: the Phase 1 and Phase 2 DAGs ran at least once (they build Dim_Medicine, Dim_Calendar, Dim_Warehouse, Dim_Plant, Dim_Lot
and stage files 03 and 04, which the EET mart reuses).
"""
import os
import sys
from datetime import datetime, timedelta

from airflow.sdk import dag, task

AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
if AIRFLOW_HOME not in sys.path:
    sys.path.append(AIRFLOW_HOME)

default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="phase3_eet_pipeline",
    default_args=default_args,
    description="End-to-end Pharma Cold Chain EET pipeline (Phase 3: IoT sensors, traceability, cold chain performance)",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["pharma", "coldchain", "milestone4", "eet"],
)
def phase3_eet_pipeline():

    @task
    def synthesize_eet_batches():
        from scripts.oversample_eet import generate_eet_batches
        generate_eet_batches(num_batches=2)

    @task
    def stage_and_validate_eet():
        from scripts.ingest_eet_staging import run_eet_ingestion
        run_eet_ingestion()

    @task(pool="duckdb_writer")
    def transform_eet_star_schema():
        from scripts.build_eet_datamart import build_eet_star_schema
        build_eet_star_schema()

    @task(pool="duckdb_writer")
    def run_eet_analytical_queries():
        from scripts.run_eet_queries import run_eet_analytical_layer
        run_eet_analytical_layer()

    @task(pool="duckdb_writer")
    def collect_eet_metrics():
        from scripts.collect_metrics import collect_all
        collect_all()

    @task(pool="duckdb_writer")
    def publish_eet_bi_tables():
        from scripts.build_eet_bi_layer import run_eet_bi_layer
        run_eet_bi_layer()

    (synthesize_eet_batches()
     >> stage_and_validate_eet()
     >> transform_eet_star_schema()
     >> run_eet_analytical_queries()
     >> collect_eet_metrics()
     >> publish_eet_bi_tables())


phase3_eet_pipeline()
