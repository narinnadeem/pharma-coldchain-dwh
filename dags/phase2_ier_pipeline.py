"""Phase 2 IER pipeline (Airflow 3): Inventory, Expiry and Replenishment.

generate -> ingest + validate -> star schema -> analytical queries -> collect DE metrics -> publish BI tables
Same thin-orchestration pattern as phase1_sdi_pipeline: each task only calls one function from scripts/.

Every task that opens data/warehouse.duckdb uses the pool "duckdb_writer" (1 slot, shared with the Phase 1 DAG),
because DuckDB allows only one process on the file at a time. Airflow therefore never runs two such tasks together,
even if both DAGs are triggered by mistake.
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
    dag_id="phase2_ier_pipeline",
    default_args=default_args,
    description="End-to-end Pharma Cold Chain IER pipeline (Phase 2: inventory, expiry, replenishment)",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["pharma", "coldchain", "milestone3", "ier"],
)
def phase2_ier_pipeline():

    @task
    def synthesize_ier_batches():
        from scripts.oversample_ier import generate_ier_batches
        generate_ier_batches(num_batches=2)

    @task
    def stage_and_validate_ier():
        from scripts.ingest_ier_staging import run_ier_ingestion
        run_ier_ingestion()

    @task(pool="duckdb_writer")
    def transform_ier_star_schema():
        from scripts.build_ier_datamart import build_ier_star_schema
        build_ier_star_schema()

    @task(pool="duckdb_writer")
    def run_ier_analytical_queries():
        from scripts.run_ier_queries import run_ier_analytical_layer
        run_ier_analytical_layer()

    @task(pool="duckdb_writer")
    def collect_ier_metrics():
        from scripts.collect_metrics import collect_all
        collect_all()

    @task(pool="duckdb_writer")
    def publish_ier_bi_tables():
        from scripts.build_ier_bi_layer import run_ier_bi_layer
        run_ier_bi_layer()

    (synthesize_ier_batches()
     >> stage_and_validate_ier()
     >> transform_ier_star_schema()
     >> run_ier_analytical_queries()
     >> collect_ier_metrics()
     >> publish_ier_bi_tables())


phase2_ier_pipeline()
