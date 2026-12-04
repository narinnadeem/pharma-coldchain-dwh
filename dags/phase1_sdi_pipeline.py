"""Phase 1 SDI pipeline (Airflow 3).

generate -> ingest + validate -> star schema -> analytical queries -> collect DE metrics -> publish BI tables
Each task only calls one function from scripts/, so the DAG file stays a thin orchestration layer.
Tasks that open data/warehouse.duckdb use the shared pool "duckdb_writer" (1 slot) so they never overlap with Phase 2.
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
    dag_id="phase1_sdi_pipeline",
    default_args=default_args,
    description="End-to-end Pharma Cold Chain SDI pipeline (Phase 1)",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["pharma", "coldchain", "milestone1", "milestone2"],
)
def phase1_sdi_pipeline():

    @task
    def synthesize_incremental_batches():
        from scripts.oversample import generate_batches
        generate_batches(num_batches=2)

    @task
    def stage_and_validate_postgres():
        from scripts.ingest_staging import run_ingestion
        run_ingestion()

    @task(pool="duckdb_writer")
    def transform_duckdb_star_schema():
        from scripts.build_datamart import build_star_schema
        build_star_schema()

    @task(pool="duckdb_writer")
    def run_analytical_and_storage_queries():
        from scripts.run_queries import run_analytical_layer
        run_analytical_layer()

    @task(pool="duckdb_writer")
    def collect_pipeline_metrics():
        from scripts.collect_metrics import collect_all
        collect_all()

    @task(pool="duckdb_writer")
    def publish_bi_tables():
        from scripts.build_bi_layer import run_bi_layer
        run_bi_layer()

    (synthesize_incremental_batches()
     >> stage_and_validate_postgres()
     >> transform_duckdb_star_schema()
     >> run_analytical_and_storage_queries()
     >> collect_pipeline_metrics()
     >> publish_bi_tables())


phase1_sdi_pipeline()
