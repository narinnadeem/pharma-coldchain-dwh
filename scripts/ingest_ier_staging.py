"""
Ingestion layer for Phase 2 (IER): loads manufacturing (02), delivery (03) and warehouse snapshot (04)
CSVs (raw + landing) into Postgres staging, with validation.

Same ideas as ingest_staging.py of Phase 1, and it re-uses its helpers (validate_and_reject, fast_copy, log_metric):
  * staging.ingested_files is the registry: a file that is already registered is skipped (nothing loads twice).
  * Each file loads in ONE transaction (data + registry + metric) -> a failure leaves no partial load.
  * Bad rows go to staging.stg_rejected_records with the rule name, the good rows are loaded.
  * Failures are logged as FAILED in staging.pipeline_metrics_batch, then the task raises (Airflow shows red).
  * Bootstrap is per table: if the registry has no file for an IER table, only THAT table is cleared and reloaded.
    Phase 1 tables are never touched here.
"""
import os
import glob
import time

import pandas as pd
import psycopg2

try:                                    # inside Airflow: scripts is a package
    from scripts.ingest_staging import (DB_CONFIG, RAW_DIR, LANDING_DIR, REGISTRY_DDL,
                                        log_metric, fast_copy, validate_and_reject)
except ImportError:                     # by hand: python scripts\ingest_ier_staging.py
    from ingest_staging import (DB_CONFIG, RAW_DIR, LANDING_DIR, REGISTRY_DDL,
                                log_metric, fast_copy, validate_and_reject)

STR_COLS = {"GTIN14": str, "SSCC18": str, "OriginPlantGLN": str, "DestinationWarehouseGLN": str, "WarehouseGLN": str}
IER_TABLES = ["stg_manufacturing", "stg_delivery", "stg_warehouse_snapshot"]


def _d(s):
    return pd.to_datetime(s, errors="coerce")


RULES_MFG = {
    "Null ManufacturingOrderID": lambda d: d["ManufacturingOrderID"].notna(),
    "Null ProductionBatchID": lambda d: d["ProductionBatchID"].notna(),
    "Non-positive ActualQuantityPacks": lambda d: d["ActualQuantityPacks"] > 0,
    "Released quantity above actual quantity": lambda d: d["ReleasedQuantityPacks"] <= d["ActualQuantityPacks"],
    "ExpiryDate before BatchReleaseDate": lambda d: _d(d["ExpiryDate"]) >= _d(d["BatchReleaseDate"]),
}
RULES_SHIP = {
    "Null ShipmentID": lambda d: d["ShipmentID"].notna(),
    "Non-positive ShippedQuantityPacks": lambda d: d["ShippedQuantityPacks"] > 0,
    "Received quantity above shipped quantity": lambda d: d["ReceivedQuantityPacks"] <= d["ShippedQuantityPacks"],
    "ActualDeliveryDate before DispatchDate": lambda d: _d(d["ActualDeliveryDate"]) >= _d(d["DispatchDate"]),
}
RULES_WH = {
    "Null InventorySnapshotID": lambda d: d["InventorySnapshotID"].notna(),
    "Negative ClosingQuantityPacks": lambda d: d["ClosingQuantityPacks"] >= 0,
    "Negative DaysToExpiry": lambda d: d["DaysToExpiry"] >= 0,
    "Stock movement does not add up (closing <> opening + in - out)": lambda d: (
        d["OpeningQuantityPacks"] + d["ReceivedQuantityPacks"] + d["TransferInQuantityPacks"]
        - d["DamagedQuantityPacks"] - d["ShippedQuantityPacks"] - d["TransferOutQuantityPacks"]
        - d["ExpiredQuantityPacks"] + d["AdjustmentQuantityPacks"] == d["ClosingQuantityPacks"]),
}


def build_job_list():
    """(path, staging table, id column, rules) in load order: manufacturing, delivery, warehouse."""
    jobs = []
    spec = [("02_manufacturing_data.csv", "mfg", "stg_manufacturing", "ManufacturingOrderID", RULES_MFG),
            ("03_manufacturer_delivery_data.csv", "ship", "stg_delivery", "ShipmentID", RULES_SHIP),
            ("04_warehouse_data.csv", "wh", "stg_warehouse_snapshot", "InventorySnapshotID", RULES_WH)]
    for raw_name, kind, table, id_col, rules in spec:
        paths = [os.path.join(RAW_DIR, raw_name)] + sorted(glob.glob(os.path.join(LANDING_DIR, f"incremental_{kind}_*.csv")))
        for p in paths:
            jobs.append((p, table, id_col, rules))
    return jobs


def _whole_numbers_as_int(df):
    """A float column that holds only whole numbers (and maybe blanks) is written as 12, not 12.0 (safe for INT columns)."""
    for c in df.columns:
        if pd.api.types.is_float_dtype(df[c]):
            col = df[c].dropna()
            if len(col) and (col == col.round()).all():
                df[c] = df[c].astype("Int64")
    return df


def run_ier_ingestion():
    print("=" * 65)
    print("IER INGESTION & VALIDATION (02 manufacturing, 03 delivery, 04 warehouse)")
    print("=" * 65)
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute(REGISTRY_DDL)
    conn.commit()
    cur.execute("SELECT source_file, target_table FROM staging.ingested_files")
    registry = cur.fetchall()
    loaded = {r[0] for r in registry}

    # per-table bootstrap: a table with no registered file is cleared so it can be loaded cleanly
    for t in IER_TABLES:
        if not any(r[1] == t for r in registry):
            cur.execute(f"TRUNCATE TABLE staging.{t};")
            print(f"Bootstrap: staging.{t} has no registered file -> cleared, full load")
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
            df = pd.read_csv(path, dtype=STR_COLS)
            clean = _whole_numbers_as_int(validate_and_reject(conn, df, fn, id_col, rules))
            cur.execute("SELECT count(*) FROM information_schema.columns WHERE table_schema='staging' AND table_name=%s", (table,))
            n_cols = cur.fetchone()[0]
            if clean.shape[1] != n_cols:
                raise ValueError(f"{fn} has {clean.shape[1]} columns but staging.{table} has {n_cols}")
            fast_copy(conn, clean, table)
            cur.execute("INSERT INTO staging.ingested_files (source_file, target_table, rows_loaded) VALUES (%s, %s, %s)",
                        (fn, table, len(clean)))
            log_metric(cur, fn, t0, len(clean), "SUCCESS")
            conn.commit()
            new_files += 1
            print(f"Loaded {fn}: {len(clean):,} valid rows -> staging.{table} ({len(df) - len(clean):,} rejected)")
        except Exception as exc:
            conn.rollback()
            log_metric(cur, fn, t0, 0, "FAILED", str(exc)[:500])
            conn.commit()
            failures.append(fn)
            print(f"[X] FAILED {fn}: {exc}")

    print(f"\nDone: {new_files} new file(s) loaded, {skipped} skipped.")
    for t in IER_TABLES:
        cur.execute(f"SELECT count(*) FROM staging.{t}")
        print(f"  staging.{t}: {cur.fetchone()[0]:,} rows")
    cur.execute("SELECT source_file, rejection_reason, count(*) FROM staging.stg_rejected_records "
                "WHERE source_file ~ '^(02_|03_|04_|incremental_(mfg|ship|wh)_)' GROUP BY 1, 2 ORDER BY 1, 2")
    rej = cur.fetchall()
    if rej:
        print("  rejected rows by rule:")
        for f, r, n in rej:
            print(f"    {f} | {r} | {n:,}")
    cur.close()
    conn.close()
    if failures:
        raise RuntimeError(f"IER ingestion failed for: {', '.join(failures)}")


if __name__ == "__main__":
    run_ier_ingestion()
