"""
Multi-threaded data generator (Phase 4 / Milestone 5).

One worker THREAD per source family keeps dropping new files into data/landing, so the warehouse can be fed 24/7:
    sdi  thread : sales (05) + hospital demand (06)        -> scripts.oversample.generate_batches
    ier  thread : manufacturing (02), delivery (03), warehouse snapshots (04) -> scripts.oversample_ier.generate_ier_batches
    eet  thread : IoT sensor readings (07)                 -> scripts.oversample_eet.generate_eet_batches
The eet thread WAITS for the ier thread of the same cycle, because IoT loggers are created for the shipments that the ier
thread has just generated (dependency between threads, not a race).
A fourth HEARTBEAT thread writes the state of every worker to Postgres every 5 s (staging.generator_status), and every call is
logged in staging.generator_log (cycle, stream, thread, seconds, new files, new rows, attempt, status, error) for the DE dashboard.
Each call has its own retry policy (--retries, exponential back-off). 1 cycle = one new 30-day business period per stream (the
oversamplers keep IDs and dates continuing), so a short real interval simulates a continuous flow of operations.

Run (from the project root, inside the airflow container or locally with Docker running):
    python scripts\\generate_realtime.py --cycles 2 --interval 5          # test: 2 cycles
    python scripts\\generate_realtime.py --cycles 0 --interval 60         # 24/7: until data\\STOP_GENERATOR exists or Ctrl+C
Never run it at the same time as a DAG that ingests the landing folder (the DAG would see half-written files).
"""
import argparse
import glob
import importlib
import os
import sys
import threading
import time
from datetime import datetime, timezone

import psycopg2

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)
LANDING_DIR = os.path.join(BASE_DIR, "data", "landing")
STOP_FILE = os.path.join(BASE_DIR, "data", "STOP_GENERATOR")
LOG_PATH = os.path.join(BASE_DIR, "data", "oversampling_log.csv")
IN_DOCKER = os.path.exists("/.dockerenv")
PG = {"host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
      "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)), "dbname": "staging", "user": "dwh", "password": "dwh123"}

STREAMS = {  # name -> (module, function, landing file pattern prefix)
    "sdi": ("scripts.oversample", "generate_batches", ["incremental_sales_", "incremental_hosp_"]),
    "ier": ("scripts.oversample_ier", "generate_ier_batches", ["incremental_mfg_", "incremental_ship_", "incremental_wh_"]),
    "eet": ("scripts.oversample_eet", "generate_eet_batches", ["incremental_iot_"]),
}

DDL = """
CREATE TABLE IF NOT EXISTS staging.generator_log (
    log_id SERIAL PRIMARY KEY, started_at TIMESTAMP NOT NULL, cycle INT NOT NULL, stream TEXT NOT NULL, thread_name TEXT,
    attempt INT, seconds NUMERIC(10,2), new_files INT, new_rows BIGINT, status TEXT NOT NULL, error TEXT);
CREATE TABLE IF NOT EXISTS staging.generator_status (
    stream TEXT PRIMARY KEY, thread_name TEXT, state TEXT, last_cycle INT, last_run_at TIMESTAMP, files_total BIGINT,
    rows_total BIGINT, errors_total INT, heartbeat_at TIMESTAMP);
"""


def now_utc():
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Db:
    """Small thread-safe Postgres writer; if Postgres is down the generator keeps running and says so once."""

    def __init__(self):
        self.lock = threading.Lock()
        self.ok = True
        try:
            self.conn = psycopg2.connect(**PG)
            self.conn.autocommit = True
            with self.conn.cursor() as cur:
                cur.execute(DDL)
        except Exception as exc:
            self.ok = False
            print(f"[generator] WARNING: Postgres not reachable ({exc}); logging to console only", flush=True)

    def run(self, sql, params=None):
        if not self.ok:
            return
        with self.lock:
            try:
                with self.conn.cursor() as cur:
                    cur.execute(sql, params)
            except Exception as exc:
                print(f"[generator] WARNING: log write failed: {exc}", flush=True)


def landing_snapshot(prefixes):
    files = set()
    for p in prefixes:
        files |= set(glob.glob(os.path.join(LANDING_DIR, f"{p}*.csv")))
    return files


def count_rows(paths):
    n = 0
    for p in paths:
        with open(p, "rb") as fh:
            n += max(sum(1 for _ in fh) - 1, 0)
    return n


class Coordinator:
    def __init__(self, args, db):
        self.args, self.db = args, db
        self.stop = threading.Event()
        self.cond = threading.Condition()
        self.done = {s: 0 for s in STREAMS}               # last finished cycle per stream
        self.state = {s: {"state": "starting", "last_cycle": 0, "last_run_at": None, "files": 0, "rows": 0, "errors": 0} for s in STREAMS}

    def should_stop(self):
        return self.stop.is_set() or os.path.exists(STOP_FILE)

    def call_with_retry(self, stream, cycle):
        mod, fn, prefixes = STREAMS[stream]
        func = getattr(importlib.import_module(mod), fn)
        for attempt in range(1, self.args.retries + 2):
            before = landing_snapshot(prefixes)
            t0, started = time.time(), now_utc()
            try:
                func(num_batches=self.args.batches)
                new = sorted(landing_snapshot(prefixes) - before)
                rows = count_rows(new)
                self.db.run("INSERT INTO staging.generator_log (started_at, cycle, stream, thread_name, attempt, seconds, new_files, new_rows, status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'SUCCESS')",
                            (started, cycle, stream, threading.current_thread().name, attempt, round(time.time() - t0, 2), len(new), rows))
                print(f"[{stream}] cycle {cycle}: {len(new)} files, {rows:,} rows in {time.time() - t0:.1f}s ({threading.current_thread().name})", flush=True)
                return len(new), rows, True
            except Exception as exc:
                status = "RETRY" if attempt <= self.args.retries else "FAILED"
                self.db.run("INSERT INTO staging.generator_log (started_at, cycle, stream, thread_name, attempt, seconds, new_files, new_rows, status, error) VALUES (%s,%s,%s,%s,%s,%s,0,0,%s,%s)",
                            (started, cycle, stream, threading.current_thread().name, attempt, round(time.time() - t0, 2), status, str(exc)[:300]))
                print(f"[{stream}] cycle {cycle} attempt {attempt} {status}: {exc}", flush=True)
                if status == "RETRY":
                    self.stop.wait(self.args.retry_delay * 2 ** (attempt - 1))
        return 0, 0, False

    def worker(self, stream):
        cycle = 0
        while not self.should_stop():
            cycle += 1
            if self.args.cycles and cycle > self.args.cycles:
                break
            if stream == "eet":                                   # dependency: IoT loggers need this cycle's new shipments
                with self.cond:
                    self.state[stream]["state"] = "waiting for ier"
                    while self.done["ier"] < cycle and not self.should_stop() and "ier" in self.args.active:
                        self.cond.wait(timeout=1)
            self.state[stream]["state"] = "generating"
            files, rows, ok = self.call_with_retry(stream, cycle)
            with self.cond:
                self.done[stream] = cycle
                st = self.state[stream]
                st.update(last_cycle=cycle, last_run_at=now_utc(), files=st["files"] + files, rows=st["rows"] + rows, errors=st["errors"] + (0 if ok else 1))
                self.cond.notify_all()
            self.state[stream]["state"] = "sleeping"
            if self.args.cycles and cycle >= self.args.cycles:
                break
            self.stop.wait(self.args.interval)
        self.state[stream]["state"] = "stopped"
        with self.cond:
            self.done[stream] = 10 ** 9                              # never block a waiting thread after this one stopped
            self.cond.notify_all()

    def heartbeat(self):
        while True:
            for s, st in self.state.items():
                if s in self.args.active:
                    self.db.run("""INSERT INTO staging.generator_status (stream, thread_name, state, last_cycle, last_run_at, files_total, rows_total, errors_total, heartbeat_at)
                                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (stream) DO UPDATE SET thread_name=EXCLUDED.thread_name, state=EXCLUDED.state,
                                   last_cycle=EXCLUDED.last_cycle, last_run_at=EXCLUDED.last_run_at, files_total=EXCLUDED.files_total, rows_total=EXCLUDED.rows_total,
                                   errors_total=EXCLUDED.errors_total, heartbeat_at=EXCLUDED.heartbeat_at""",
                                (s, f"gen-{s}", st["state"], st["last_cycle"], st["last_run_at"], st["files"], st["rows"], st["errors"], now_utc()))
            if all(self.state[s]["state"] == "stopped" for s in self.args.active):
                return
            time.sleep(self.args.heartbeat)


def run_generator(cycles=1, interval=5.0, batches=2, retries=2, retry_delay=5.0, heartbeat=5.0, streams=("sdi", "ier", "eet")):
    """Callable form (used by the master DAG): runs the threads and returns a summary dict."""
    args = argparse.Namespace(cycles=cycles, interval=interval, batches=batches, retries=retries, retry_delay=retry_delay, heartbeat=heartbeat, active=list(streams))
    os.makedirs(LANDING_DIR, exist_ok=True)
    if os.path.exists(STOP_FILE) and cycles:
        os.remove(STOP_FILE)                                          # a leftover stop file must not block a bounded run
    if not os.path.exists(LOG_PATH):
        with open(LOG_PATH, "w", encoding="utf-8") as fh:             # avoid two threads writing the header at the same time
            fh.write("generated_at,source,file,rows,period_start,period_end,total_value\n")
    print("=" * 65)
    print(f"MULTI-THREADED GENERATOR: streams={list(streams)} cycles={cycles or 'until stopped'} interval={interval}s batches/call={batches} retries={retries}")
    print("=" * 65, flush=True)
    db = Db()
    co = Coordinator(args, db)
    threads = [threading.Thread(target=co.worker, args=(s,), name=f"gen-{s}", daemon=True) for s in streams]
    hb = threading.Thread(target=co.heartbeat, name="gen-heartbeat", daemon=True)
    t0 = time.time()
    for t in threads:
        t.start()
    hb.start()
    try:
        while any(t.is_alive() for t in threads):
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("[generator] Ctrl+C: stopping after the current calls ...", flush=True)
        co.stop.set()
        for t in threads:
            t.join()
    hb.join(timeout=args.heartbeat + 2)
    summary = {s: dict(co.state[s]) for s in streams}
    failed = sum(v["errors"] for v in summary.values())
    print(f"[generator] finished in {time.time() - t0:.1f}s | " + " | ".join(f"{s}: {v['files']} files, {v['rows']:,} rows, {v['errors']} errors" for s, v in summary.items()), flush=True)
    if failed:
        raise RuntimeError(f"generator finished with {failed} failed call(s); see staging.generator_log")
    return summary


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cycles", type=int, default=1, help="number of cycles per stream; 0 = run until data\\STOP_GENERATOR exists or Ctrl+C")
    ap.add_argument("--interval", type=float, default=5.0, help="seconds to sleep between cycles")
    ap.add_argument("--batches", type=int, default=2, help="30-day batches per call (the DAGs use 2)")
    ap.add_argument("--retries", type=int, default=2)
    ap.add_argument("--retry-delay", type=float, default=5.0, dest="retry_delay")
    ap.add_argument("--heartbeat", type=float, default=5.0)
    ap.add_argument("--streams", default="sdi,ier,eet")
    a = ap.parse_args()
    run_generator(a.cycles, a.interval, a.batches, a.retries, a.retry_delay, a.heartbeat, tuple(a.streams.split(",")))
