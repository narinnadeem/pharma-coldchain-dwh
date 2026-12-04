"""
Phase 2 (IER) analytical layer: 3 business queries on the star schema + a query-optimisation benchmark.

Every query is timed and written to Query_Execution_Log (the same log table Phase 1 uses), so
collect_metrics.py copies it into Postgres and the DE 3 Query Performance dashboard shows IER queries too.

Optimisation evidence (same question asked three ways, median of 5 runs each):
  1. unsorted copy of the snapshot fact        -> baseline, full scan
  2. Fact_InventorySnapshot (sorted by date)   -> DuckDB zone maps skip row groups outside the date range
  3. Parquet files partitioned by year/month   -> whole partition folders are skipped (partition pruning)
Also creates the pre-aggregated view Summary_IER_Stock_Status (same idea as Summary_Hospital_Fulfillment in Phase 1).
"""
import os
import time
import statistics

import duckdb

try:
    from scripts.run_queries import init_query_log, log_query_metric
except ImportError:
    from run_queries import init_query_log, log_query_metric

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
PARQUET_GLOB = os.path.join(BASE_DIR, "data", "parquet", "fact_inventory_snapshot", "*", "*", "*.parquet").replace(os.sep, "/")


def _timed(con, sql):
    t0 = time.perf_counter()
    df = con.execute(sql).df()
    return df, (time.perf_counter() - t0) * 1000.0


def _median_ms(con, sql, runs=5):
    times = []
    for _ in range(runs):
        _, ms = _timed(con, sql)
        times.append(ms)
    return statistics.median(times)


def run_ier_analytical_layer():
    con = duckdb.connect(DUCKDB_PATH)
    init_query_log(con)
    latest = con.execute("SELECT MAX(SnapshotDateKey) FROM Fact_StockCoverDaily").fetchone()[0]

    con.execute(f"""
        CREATE OR REPLACE VIEW Summary_IER_Stock_Status AS
        SELECT w.WarehouseID, w.WarehouseName, f.CoverStatus, COUNT(*) AS PairCount,
               SUM(f.ClosingStockPacks) AS StockPacks, ROUND(SUM(f.StockValueCostUSD), 2) AS StockValueCostUSD
        FROM Fact_StockCoverDaily f JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey
        WHERE f.SnapshotDateKey = (SELECT MAX(SnapshotDateKey) FROM Fact_StockCoverDaily)
        GROUP BY w.WarehouseID, w.WarehouseName, f.CoverStatus;
    """)

    # Query 1: stock status per warehouse on the latest day (Stockout vs Overstock)
    q1, d1 = _timed(con, "SELECT * FROM Summary_IER_Stock_Status ORDER BY WarehouseID, CoverStatus;")
    log_query_metric(con, "IER Warehouse Stock Status (latest day)", d1, len(q1))

    # Query 2: near-expiry buckets with money at risk (latest day, stock still on hand)
    q2, d2 = _timed(con, f"""
        SELECT eb.BucketName, w.WarehouseID, COUNT(DISTINCT dl.WarehouseLotID) AS Lots,
               SUM(f.ClosingQuantityPacks) AS Packs, ROUND(SUM(f.StockValueCostUSD), 2) AS AtRiskValueUSD
        FROM Fact_InventorySnapshot f
        JOIN Dim_ExpiryBucket eb ON eb.ExpiryBucketKey = f.ExpiryBucketKey
        JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey
        JOIN Dim_Lot dl ON dl.LotKey = f.LotKey
        WHERE f.SnapshotDateKey = {latest} AND f.ClosingQuantityPacks > 0
        GROUP BY eb.BucketName, eb.SortOrder, w.WarehouseID ORDER BY eb.SortOrder, w.WarehouseID;
    """)
    log_query_metric(con, "IER Near-Expiry At-Risk Value", d2, len(q2))

    # Query 3: FEFO compliance per warehouse
    q3, d3 = _timed(con, """
        SELECT w.WarehouseID, COUNT(*) AS Snapshots,
               SUM(CASE WHEN fl.FEFOComplianceFlag = 'Y' THEN 1 ELSE 0 END) AS CompliantSnapshots,
               ROUND(100.0 * SUM(CASE WHEN fl.FEFOComplianceFlag = 'Y' THEN 1 ELSE 0 END) / COUNT(*), 2) AS FEFOCompliancePct
        FROM Fact_InventorySnapshot f
        JOIN Dim_InventoryFlags fl ON fl.FlagsKey = f.FlagsKey
        JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey
        GROUP BY w.WarehouseID ORDER BY w.WarehouseID;
    """)
    log_query_metric(con, "IER FEFO Compliance by Warehouse", d3, len(q3))

    # Optimisation benchmark: totals for the latest month of snapshots
    ym = con.execute(f"SELECT c.Year, c.Month, MIN(f.SnapshotDateKey), MAX(f.SnapshotDateKey) FROM Fact_InventorySnapshot f "
                     f"JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey WHERE c.YearMonth = "
                     f"(SELECT MAX(c2.YearMonth) FROM Fact_InventorySnapshot f2 JOIN Dim_Calendar c2 ON c2.DateKey = f2.SnapshotDateKey) "
                     f"GROUP BY c.Year, c.Month").fetchone()
    year, month, k0, k1 = ym
    con.execute("CREATE OR REPLACE TEMP TABLE _ier_unsorted AS SELECT * FROM Fact_InventorySnapshot ORDER BY hash(InventorySnapshotID);")
    sel = "SELECT COUNT(*) AS n, SUM(ClosingQuantityPacks) AS packs, SUM(StockValueCostUSD) AS value"
    variants = [
        ("IER Optimisation: latest month, unsorted copy", f"{sel} FROM _ier_unsorted WHERE SnapshotDateKey BETWEEN {k0} AND {k1}"),
        ("IER Optimisation: latest month, sorted by date", f"{sel} FROM Fact_InventorySnapshot WHERE SnapshotDateKey BETWEEN {k0} AND {k1}"),
        ("IER Optimisation: latest month, partitioned parquet",
         f"{sel} FROM read_parquet('{PARQUET_GLOB}', hive_partitioning = true) WHERE SnapshotYear = {year} AND SnapshotMonth = {month}"),
    ]
    results = []
    for name, sql in variants:
        ms = _median_ms(con, sql)
        n = con.execute(sql).fetchone()[0]
        log_query_metric(con, name, ms, n)
        results.append((name, ms, n))
    con.execute("DROP TABLE IF EXISTS _ier_unsorted;")

    print("=" * 65)
    print("IER ANALYTICAL EXECUTION BENCHMARKS:")
    print(f"  * Query 1 (Stock status, latest day) : {d1:.2f} ms ({len(q1)} rows)")
    print(f"  * Query 2 (Near-expiry at-risk value): {d2:.2f} ms ({len(q2)} rows)")
    print(f"  * Query 3 (FEFO by warehouse)        : {d3:.2f} ms ({len(q3)} rows)")
    print(f"\nOPTIMISATION: same question, latest month ({year}-{month:02d}), median of 5 runs")
    for name, ms, n in results:
        print(f"  * {name.replace('IER Optimisation: ', ''):<38} {ms:8.2f} ms  ({n:,} rows)")
    print("\nSTOCK STATUS on the latest day (share of warehouse x medicine pairs):")
    share = con.execute("SELECT CoverStatus, SUM(PairCount) AS pairs FROM Summary_IER_Stock_Status GROUP BY CoverStatus ORDER BY pairs DESC").fetchall()
    total = sum(p for _, p in share)
    for s, p in share:
        print(f"  * {s:<16} {p:>5}  ({100.0 * p / total:.1f}%)")
    print("=" * 65)
    con.close()


if __name__ == "__main__":
    run_ier_analytical_layer()
