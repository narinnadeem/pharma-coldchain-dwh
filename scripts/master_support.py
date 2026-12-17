"""
Support code of the master DAG (Phase 4 / Milestone 5): SLA monitoring and cross-mart readiness gates.

SLA monitoring   record(): runs a task function, measures it and writes one row to staging.sla_monitoring
                 (MET if the duration is within the SLA budget, BREACHED if longer, FAILED if the function raised).
                 A breach is a warning, not a failure: the task still succeeds, the dashboard shows it. The hard limit is
                 execution_timeout of the task in the DAG; retries are set per task class in the DAG.
Cross-mart gates check_gate(): a sensor poke. A mart is READY when, in the LATEST metrics snapshot, its fact table has exactly
                 as many rows as its staging table (the mart is in sync with staging) and, in a full run, the snapshot was taken
                 after this run started. Every poke is written to staging.gate_log.
"""
import os
import time
from datetime import datetime, timezone

import psycopg2

IN_DOCKER = os.path.exists("/.dockerenv")
PG = {"host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
      "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)), "dbname": "staging", "user": "dwh", "password": "dwh123"}

DDL = """
CREATE TABLE IF NOT EXISTS staging.sla_monitoring (
    id SERIAL PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL, mart TEXT, try_number INT, started_at TIMESTAMP NOT NULL,
    finished_at TIMESTAMP NOT NULL, duration_s NUMERIC(10,2) NOT NULL, sla_s NUMERIC(10,2) NOT NULL, status TEXT NOT NULL, error TEXT);
CREATE TABLE IF NOT EXISTS staging.gate_log (
    id SERIAL PRIMARY KEY, run_id TEXT, gate TEXT NOT NULL, checked_at TIMESTAMP NOT NULL, ready BOOLEAN NOT NULL, detail TEXT);
"""

# gate -> list of (mart table, staging table): the mart must hold exactly the rows of its staging table
GATES = {
    "sdi": [("Fact_Sales", "stg_pharmacy_sales"), ("Fact_HospitalDemand", "stg_hospital_demand")],
    "ier": [("Fact_InventorySnapshot", "stg_warehouse_snapshot"), ("Fact_DeliveryLine", "stg_delivery"), ("Fact_ManufacturingBatch", "stg_manufacturing")],
    "eet": [("Fact_SensorReading", "stg_iot_readings")],
}
GATES["all"] = GATES["sdi"] + GATES["ier"] + GATES["eet"]


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _conn():
    c = psycopg2.connect(**PG)
    c.autocommit = True
    with c.cursor() as cur:
        cur.execute(DDL)
    return c


def record(run_id, task_id, sla_s, try_number, fn, *args, **kwargs):
    """Run fn, then log duration against the SLA budget. Re-raises the task error after logging it."""
    mart = task_id.split(".")[0] if "." in task_id else "master"
    started, t0 = _now(), time.time()
    status, error, result = "MET", None, None
    try:
        result = fn(*args, **kwargs)
    except Exception as exc:
        status, error = "FAILED", str(exc)[:300]
        raise
    finally:
        dur = round(time.time() - t0, 2)
        if status == "MET" and dur > sla_s:
            status = "BREACHED"
            print(f"[SLA] WARNING {task_id}: {dur}s > SLA {sla_s}s", flush=True)
        try:
            c = _conn()
            with c.cursor() as cur:
                cur.execute("INSERT INTO staging.sla_monitoring (run_id, task_id, mart, try_number, started_at, finished_at, duration_s, sla_s, status, error) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            (run_id, task_id, mart, try_number, started, _now(), dur, sla_s, status, error))
            c.close()
        except Exception as log_exc:                       # monitoring must never hide the real task result
            print(f"[SLA] could not write the monitoring row: {log_exc}", flush=True)
    print(f"[SLA] {task_id}: {dur}s (budget {sla_s}s) -> {status}", flush=True)
    return result


def check_gate(gate, run_id, run_start, require_fresh=True):
    """One sensor poke. Returns (ready, detail). run_start is a naive UTC datetime."""
    c = _conn()
    try:
        with c.cursor() as cur:
            cur.execute("SELECT MAX(snapshot_ts) FROM staging.metrics_storage")
            snap = cur.fetchone()[0]
            if snap is None:
                ready, detail = False, "no metrics snapshot yet"
            else:
                cur.execute("SELECT layer, table_name, row_count FROM staging.metrics_storage WHERE snapshot_ts = %s", (snap,))
                rows = {(l, t): n for l, t, n in cur.fetchall()}
                problems, parts = [], []
                for mart_t, stg_t in GATES[gate]:
                    m, s = rows.get(("mart", mart_t)), rows.get(("staging", stg_t))
                    parts.append(f"{mart_t}={m} vs {stg_t}={s}")
                    if m is None or s is None or m != s:
                        problems.append(f"{mart_t} ({m}) is not in sync with {stg_t} ({s})")
                if require_fresh and snap < run_start:
                    problems.append(f"latest snapshot {snap:%H:%M:%S} is older than the run start {run_start:%H:%M:%S}")
                ready, detail = (not problems), ("; ".join(problems) if problems else "in sync: " + ", ".join(parts))
            cur.execute("INSERT INTO staging.gate_log (run_id, gate, checked_at, ready, detail) VALUES (%s,%s,%s,%s,%s)", (run_id, gate, _now(), ready, detail[:500]))
        return ready, detail
    finally:
        c.close()
