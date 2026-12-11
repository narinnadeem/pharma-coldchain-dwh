"""
Ingestion layer for Phase 3 (EET): loads the IoT sensor file (07 raw + data/landing/incremental_iot_*.csv) into Postgres
staging.stg_iot_readings as MICRO-BATCHES, with validation and streaming metrics.

Same ideas as ingest_staging.py / ingest_ier_staging.py (and it re-uses their helpers):
  * staging.ingested_files is the registry: a file that is already registered is skipped (nothing loads twice).
  * Each file loads in ONE transaction (all micro-batches + registry + metric) -> a failure leaves no partial load.
  * Bad rows go to staging.stg_rejected_records with the rule name, the good rows are loaded.
  * Failures are logged as FAILED in staging.pipeline_metrics_batch, then the task raises (Airflow shows red).
  * Bootstrap is per table: if the registry has no file for stg_iot_readings, only THAT table is cleared and reloaded.

What is new (streaming simulation, plan: "micro-batch ... validation ... throughput, latency, malformed records"):
  * A file is sorted by event time and cut into micro-batches of MICRO_BATCH_ROWS readings, loaded one after the other.
  * Every micro-batch writes one row to staging.stream_batch_metrics:
        events_per_sec (rows / load seconds), source latency (avg / p95 / max of DataLatencySeconds),
        e2e_latency_s (average source latency + load seconds), late events, malformed (rejected) rows.
"""
import os
import glob
import time

import numpy as np
import pandas as pd
import psycopg2

try:                                    # inside Airflow: scripts is a package
    from scripts.ingest_staging import (DB_CONFIG, RAW_DIR, LANDING_DIR, REGISTRY_DDL,
                                        log_metric, fast_copy, validate_and_reject)
    from scripts.ingest_ier_staging import _whole_numbers_as_int
except ImportError:                     # by hand: python scripts\ingest_eet_staging.py
    from ingest_staging import (DB_CONFIG, RAW_DIR, LANDING_DIR, REGISTRY_DDL,
                                log_metric, fast_copy, validate_and_reject)
    from ingest_ier_staging import _whole_numbers_as_int

IOT_TABLE = "stg_iot_readings"
IOT_RAW = "07_iot_streaming_data.csv"
STR_COLS = {"SSCC18": str}
MICRO_BATCH_ROWS = 5000        # readings per micro-batch (assumption: a 5,000-reading slice stands for one polling cycle)


def _ts(s):
    return pd.to_datetime(s, errors="coerce", utc=True)


def _num(s):
    return pd.to_numeric(s, errors="coerce")


# Validation rules (a row that fails any rule is rejected and audited). 0 rejected rows is the target.
RULES_IOT = {
    "Null SensorReadingID": lambda d: d["SensorReadingID"].notna(),
    "Null DeviceID": lambda d: d["DeviceID"].notna(),
    "Unreadable EventTimestampUTC": lambda d: _ts(d["EventTimestampUTC"]).notna(),
    "IngestionTimestampUTC before EventTimestampUTC": lambda d: _ts(d["IngestionTimestampUTC"]) >= _ts(d["EventTimestampUTC"]),
    "Shipment reading without ShipmentID": lambda d: (d["AssetType"] != "Shipment") | d["ShipmentID"].notna(),
    "Warehouse reading without StorageZoneID": lambda d: (d["AssetType"] != "WarehouseZone") | d["StorageZoneID"].notna(),
    "Temperature outside the physical range (-50 to 80 C)": lambda d: _num(d["TemperatureC"]).between(-50, 80),
    "Humidity outside 0 to 100 %": lambda d: _num(d["RelativeHumidityPct"]).between(0, 100),
    "Negative DataLatencySeconds": lambda d: _num(d["DataLatencySeconds"]) >= 0,
    "Temperature breach flag does not follow the limits of the row": lambda d: (
        ((_num(d["TemperatureC"]) < _num(d["StorageMinTempC"])) | (_num(d["TemperatureC"]) > _num(d["StorageMaxTempC"])))
        == (d["TemperatureBreachFlag"] == "Y")),
    "Humidity breach flag does not follow the limit of the row": lambda d: (
        (_num(d["RelativeHumidityPct"]) > _num(d["MaxHumidityPct"])) == (d["HumidityBreachFlag"] == "Y")),
}


def build_job_list():
    paths = [os.path.join(RAW_DIR, IOT_RAW)] + sorted(glob.glob(os.path.join(LANDING_DIR, "incremental_iot_*.csv")))
    return [(p, IOT_TABLE, "SensorReadingID", RULES_IOT) for p in paths]


def _record_micro_batch(cur, fn, no, n_in, n_ok, seconds, clean, status):
    lat = _num(clean["DataLatencySeconds"]).dropna() if len(clean) else pd.Series(dtype=float)
    avg = float(lat.mean()) if len(lat) else None
    p95 = float(np.percentile(lat, 95)) if len(lat) else None
    mx = float(lat.max()) if len(lat) else None
    late = int((clean["LateArrivalFlag"] == "Y").sum()) if len(clean) else 0
    cur.execute(
        "INSERT INTO staging.stream_batch_metrics (source_file, micro_batch_no, rows_received, rows_loaded, rows_malformed, "
        "load_seconds, events_per_sec, avg_source_latency_s, p95_source_latency_s, max_source_latency_s, late_events, "
        "e2e_latency_s, status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
        (fn, no, n_in, n_ok, n_in - n_ok, round(seconds, 4), round(n_ok / seconds, 2) if seconds > 0 else None,
         avg, p95, mx, late, round(avg + seconds, 2) if avg is not None else None, status))


def load_file_as_micro_batches(conn, cur, path, table, id_col, rules):
    """Reads one CSV, cuts it into micro-batches in event-time order and loads them. Returns (rows read, rows loaded, batches)."""
    fn = os.path.basename(path)
    df = pd.read_csv(path, dtype=STR_COLS)
    cur.execute("SELECT count(*) FROM information_schema.columns WHERE table_schema='staging' AND table_name=%s", (table,))
    n_cols = cur.fetchone()[0]
    if df.shape[1] != n_cols:
        raise ValueError(f"{fn} has {df.shape[1]} columns but staging.{table} has {n_cols}")
    df = df.sort_values(["EventTimestampUTC", "DeviceID"], kind="mergesort").reset_index(drop=True)   # stream order = event order
    total_ok, no = 0, 0
    for start in range(0, len(df), MICRO_BATCH_ROWS):
        no += 1
        chunk = df.iloc[start:start + MICRO_BATCH_ROWS]
        t0 = time.perf_counter()
        clean = _whole_numbers_as_int(validate_and_reject(conn, chunk, fn, id_col, rules))
        fast_copy(conn, clean, table)
        seconds = time.perf_counter() - t0
        _record_micro_batch(cur, fn, no, len(chunk), len(clean), seconds, clean, "SUCCESS")
        total_ok += len(clean)
    return len(df), total_ok, no


def run_eet_ingestion():
    print("=" * 65)
    print("EET INGESTION & VALIDATION (07 IoT sensor readings, micro-batches)")
    print("=" * 65)
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute(REGISTRY_DDL)
    conn.commit()
    cur.execute("SELECT source_file, target_table FROM staging.ingested_files")
    registry = cur.fetchall()
    loaded = {r[0] for r in registry}

    if not any(r[1] == IOT_TABLE for r in registry):         # per-table bootstrap (never touches other phases)
        cur.execute(f"TRUNCATE TABLE staging.{IOT_TABLE};")
        cur.execute("DELETE FROM staging.stream_batch_metrics;")
        print(f"Bootstrap: staging.{IOT_TABLE} has no registered file -> cleared, full load")
    conn.commit()

    new_files, skipped, failures = 0, 0, []
    for path, table, id_col, rules in build_job_list():
        fn = os.path.basename(path)
        if fn in loaded:
            skipped += 1
            print(f"Skipping {fn} (already loaded)")
            continue
        t0 = time.time()
        try:
            n_read, n_ok, n_batches = load_file_as_micro_batches(conn, cur, path, table, id_col, rules)
            cur.execute("INSERT INTO staging.ingested_files (source_file, target_table, rows_loaded) VALUES (%s, %s, %s)",
                        (fn, table, n_ok))
            log_metric(cur, fn, t0, n_ok, "SUCCESS")
            conn.commit()
            new_files += 1
            cur.execute("SELECT round(avg(events_per_sec)), round(avg(e2e_latency_s), 1) FROM staging.stream_batch_metrics WHERE source_file = %s", (fn,))
            eps, e2e = cur.fetchone()
            print(f"Loaded {fn}: {n_ok:,} valid rows in {n_batches} micro-batches ({n_read - n_ok:,} rejected) "
                  f"| avg {eps:,.0f} events/s | avg end-to-end latency {e2e} s")
        except Exception as exc:
            conn.rollback()
            log_metric(cur, fn, t0, 0, "FAILED", str(exc)[:500])
            cur.execute("INSERT INTO staging.stream_batch_metrics (source_file, micro_batch_no, rows_received, rows_loaded, "
                        "rows_malformed, load_seconds, status) VALUES (%s, 0, 0, 0, 0, %s, 'FAILED')", (fn, round(time.time() - t0, 4)))
            conn.commit()
            failures.append(fn)
            print(f"[X] FAILED {fn}: {exc}")

    print(f"\nDone: {new_files} new file(s) loaded, {skipped} skipped.")
    cur.execute(f"SELECT count(*), min(eventtimestamputc), max(eventtimestamputc) FROM staging.{IOT_TABLE}")
    n, mn, mx = cur.fetchone()
    print(f"  staging.{IOT_TABLE}: {n:,} rows, events {mn} -> {mx}")
    cur.execute("SELECT source_file, rejection_reason, count(*) FROM staging.stg_rejected_records "
                "WHERE source_file ~ '^(07_|incremental_iot_)' GROUP BY 1, 2 ORDER BY 1, 2")
    rej = cur.fetchall()
    if rej:
        print("  rejected rows by rule:")
        for f, r, c in rej:
            print(f"    {f} | {r} | {c:,}")
    else:
        print("  rejected rows: 0")
    cur.close()
    conn.close()
    if failures:
        raise RuntimeError(f"EET ingestion failed for: {', '.join(failures)}")


if __name__ == "__main__":
    run_eet_ingestion()
