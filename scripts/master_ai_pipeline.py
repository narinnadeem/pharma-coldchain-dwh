"""Master DAG (Phase 4 / Milestone 5): All Integrated (AI) pipeline.

choose_scope -> generate_all_streams (multi-threaded generator: sales, hospital, manufacturing, delivery, warehouse, IoT in parallel)
   -> sdi_mart group -> GATE sdi -> ier_mart group -> GATE ier -> eet_mart group -> GATE eet
   -> GATE all -> ai_mart group (integrated star schema, queries, metrics, BI tables) -> sla_report

* Cross-mart sensors: each gate polls staging.metrics_storage until the upstream mart has exactly the rows of its staging table
  (and, in a full run, was measured after this run started). The AI group only starts after the three marts passed their gates.
* SLA monitoring: every task logs its duration against an SLA budget in staging.sla_monitoring (MET / BREACHED / FAILED);
  sla_report summarises the run. Retry policies are set per task class (generator, ingestion, DuckDB, AI, sensors).
* Parameter scope: "full" runs all marts; "integrate_only" skips generation and the three phase groups and rebuilds only the AI mart
  (fast refresh for the demo). The three phase DAGs stay as they are and can still be triggered alone.
* All DuckDB tasks use the pool duckdb_writer (1 slot): only one task opens data/warehouse.duckdb at a time.
"""
import os
import sys
from datetime import datetime, timedelta
from functools import wraps

from airflow.sdk import Param, dag, get_current_context, task, task_group
from airflow.sdk.bases.sensor import PokeReturnValue

AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
if AIRFLOW_HOME not in sys.path:
    sys.path.append(AIRFLOW_HOME)

# ---- retry policies per task class (assumptions, written in the report)
RETRY_GENERATOR = dict(retries=2, retry_delay=timedelta(seconds=30), retry_exponential_backoff=True, max_retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=10))
RETRY_INGEST = dict(retries=2, retry_delay=timedelta(seconds=30), retry_exponential_backoff=True, max_retry_delay=timedelta(minutes=3), execution_timeout=timedelta(minutes=10))
RETRY_DUCKDB = dict(retries=1, retry_delay=timedelta(seconds=60), execution_timeout=timedelta(minutes=15), pool="duckdb_writer")
RETRY_AI = dict(retries=2, retry_delay=timedelta(seconds=45), retry_exponential_backoff=True, max_retry_delay=timedelta(minutes=4), execution_timeout=timedelta(minutes=15), pool="duckdb_writer")
SENSOR = dict(poke_interval=5, timeout=180, mode="poke", retries=0)
# ---- SLA budgets in seconds (about 2 x the usual duration of the phase DAGs on this laptop; assumptions)
SLA = {"generate_all_streams": 120, "stage": 40, "transform": 60, "queries": 25, "metrics": 25, "publish": 30,
       "ai.build": 90, "ai.queries": 30, "ai.metrics": 25, "ai.publish": 40}
RUN_SLA_S = 600


def monitored(task_id, sla_s):
    """Wrap a task body: run it, then log the duration against its SLA budget."""
    def deco(fn):
        @wraps(fn)
        def inner(*a, **k):
            from scripts.master_support import record
            ctx = get_current_context()
            return record(ctx["run_id"], task_id, sla_s, ctx["ti"].try_number, fn, *a, **k)
        return inner
    return deco


def _gate(gate):
    ctx = get_current_context()
    from scripts.master_support import check_gate
    start = ctx["dag_run"].start_date.replace(tzinfo=None)
    fresh = ctx["params"].get("scope", "full") == "full"
    ready, detail = check_gate(gate, ctx["run_id"], start, require_fresh=fresh)
    print(f"[gate {gate}] {'READY' if ready else 'waiting'}: {detail}", flush=True)
    return PokeReturnValue(is_done=ready, xcom_value=detail)


@dag(
    dag_id="master_ai_pipeline",
    default_args={"owner": "data_engineering"},
    description="Master pipeline: generator -> SDI -> IER -> EET marts with cross-mart sensors -> All Integrated (AI) mart, with SLA monitoring",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"scope": Param("full", enum=["full", "integrate_only"], description="full = generate + refresh all marts + AI mart; integrate_only = rebuild only the AI mart")},
    tags=["pharma", "coldchain", "milestone5", "ai", "master"],
    doc_md=__doc__,
)
def master_ai_pipeline():

    @task.branch
    def choose_scope():
        return "generate_all_streams" if get_current_context()["params"].get("scope", "full") == "full" else "skip_marts"

    @task
    def skip_marts():
        print("scope = integrate_only: generator and the three phase marts are skipped")

    @task(**RETRY_GENERATOR)
    @monitored("generate_all_streams", SLA["generate_all_streams"])
    def generate_all_streams():
        from scripts.generate_realtime import run_generator
        run_generator(cycles=1, interval=0, batches=2, retries=0)     # the task retries; the threads run once per attempt

    # ------------------------------------------------------------ Phase 1: SDI (sales and demand)
    @task_group(group_id="sdi")
    def sdi():
        @task(**RETRY_INGEST)
        @monitored("sdi.stage", SLA["stage"])
        def stage():
            from scripts.ingest_staging import run_ingestion
            run_ingestion()

        @task(**RETRY_DUCKDB)
        @monitored("sdi.transform", SLA["transform"])
        def transform():
            from scripts.build_datamart import build_star_schema
            build_star_schema()

        @task(**RETRY_DUCKDB)
        @monitored("sdi.queries", SLA["queries"])
        def queries():
            from scripts.run_queries import run_analytical_layer
            run_analytical_layer()

        @task(**RETRY_DUCKDB)
        @monitored("sdi.metrics", SLA["metrics"])
        def metrics():
            from scripts.collect_metrics import collect_all
            collect_all()

        @task(**RETRY_DUCKDB)
        @monitored("sdi.publish", SLA["publish"])
        def publish():
            from scripts.build_bi_layer import run_bi_layer
            run_bi_layer()

        stage() >> transform() >> queries() >> metrics() >> publish()

    @task.sensor(task_id="gate_sdi", **SENSOR)
    def gate_sdi():
        return _gate("sdi")

    # ------------------------------------------------------------ Phase 2: IER (inventory, expiry, replenishment)
    @task_group(group_id="ier")
    def ier():
        @task(**RETRY_INGEST)
        @monitored("ier.stage", SLA["stage"])
        def stage():
            from scripts.ingest_ier_staging import run_ier_ingestion
            run_ier_ingestion()

        @task(**RETRY_DUCKDB)
        @monitored("ier.transform", SLA["transform"])
        def transform():
            from scripts.build_ier_datamart import build_ier_star_schema
            build_ier_star_schema()

        @task(**RETRY_DUCKDB)
        @monitored("ier.queries", SLA["queries"])
        def queries():
            from scripts.run_ier_queries import run_ier_analytical_layer
            run_ier_analytical_layer()

        @task(**RETRY_DUCKDB)
        @monitored("ier.metrics", SLA["metrics"])
        def metrics():
            from scripts.collect_metrics import collect_all
            collect_all()

        @task(**RETRY_DUCKDB)
        @monitored("ier.publish", SLA["publish"])
        def publish():
            from scripts.build_ier_bi_layer import run_ier_bi_layer
            run_ier_bi_layer()

        stage() >> transform() >> queries() >> metrics() >> publish()

    @task.sensor(task_id="gate_ier", **SENSOR)
    def gate_ier():
        return _gate("ier")

    # ------------------------------------------------------------ Phase 3: EET (IoT, traceability)
    @task_group(group_id="eet")
    def eet():
        @task(**RETRY_INGEST)
        @monitored("eet.stage", SLA["stage"])
        def stage():
            from scripts.ingest_eet_staging import run_eet_ingestion
            run_eet_ingestion()

        @task(**RETRY_DUCKDB)
        @monitored("eet.transform", SLA["transform"])
        def transform():
            from scripts.build_eet_datamart import build_eet_star_schema
            build_eet_star_schema()

        @task(**RETRY_DUCKDB)
        @monitored("eet.queries", SLA["queries"])
        def queries():
            from scripts.run_eet_queries import run_eet_analytical_layer
            run_eet_analytical_layer()

        @task(**RETRY_DUCKDB)
        @monitored("eet.metrics", SLA["metrics"])
        def metrics():
            from scripts.collect_metrics import collect_all
            collect_all()

        @task(**RETRY_DUCKDB)
        @monitored("eet.publish", SLA["publish"])
        def publish():
            from scripts.build_eet_bi_layer import run_eet_bi_layer
            run_eet_bi_layer()

        stage() >> transform() >> queries() >> metrics() >> publish()

    @task.sensor(task_id="gate_eet", **SENSOR)
    def gate_eet():
        return _gate("eet")

    # ------------------------------------------------------------ Phase 4: AI (All Integrated mart)
    @task.sensor(task_id="gate_ai", trigger_rule="none_failed_min_one_success", **SENSOR)
    def gate_ai():
        return _gate("all")

    @task_group(group_id="ai")
    def ai():
        @task(**RETRY_AI)
        @monitored("ai.build", SLA["ai.build"])
        def build():
            from scripts.build_ai_datamart import build_ai_star_schema
            build_ai_star_schema()

        @task(**RETRY_AI)
        @monitored("ai.queries", SLA["ai.queries"])
        def queries():
            from scripts.run_ai_queries import run_ai_analytical_layer
            run_ai_analytical_layer()

        @task(**RETRY_AI)
        @monitored("ai.metrics", SLA["ai.metrics"])
        def metrics():
            from scripts.collect_metrics import collect_all
            collect_all()

        @task(**RETRY_AI)
        @monitored("ai.publish", SLA["ai.publish"])
        def publish():
            from scripts.build_ai_bi_layer import run_ai_bi_layer
            run_ai_bi_layer()

        build() >> queries() >> metrics() >> publish()

    @task(trigger_rule="all_done")
    def sla_report():
        ctx = get_current_context()
        from scripts.master_support import PG, _conn
        c = _conn()
        with c.cursor() as cur:
            cur.execute("SELECT task_id, duration_s, sla_s, status FROM staging.sla_monitoring WHERE run_id = %s ORDER BY id", (ctx["run_id"],))
            rows = cur.fetchall()
        c.close()
        total = sum(float(r[1]) for r in rows)
        breached = [r for r in rows if r[3] != "MET"]
        print(f"[SLA report] {len(rows)} monitored tasks, {total:.1f}s of task time (run budget {RUN_SLA_S}s), {len(breached)} not MET")
        for r in breached:
            print(f"   {r[0]}: {r[1]}s vs SLA {r[2]}s -> {r[3]}")
        if total > RUN_SLA_S:
            print(f"[SLA report] WARNING: total task time {total:.1f}s is above the run budget {RUN_SLA_S}s")

    choose = choose_scope()
    skip = skip_marts()
    gen = generate_all_streams()
    g1, g2, g3, g4 = gate_sdi(), gate_ier(), gate_eet(), gate_ai()
    a = ai()
    choose >> [gen, skip]
    gen >> sdi() >> g1 >> ier() >> g2 >> eet() >> g3 >> g4
    skip >> g4
    g4 >> a >> sla_report()


master_ai_pipeline()
