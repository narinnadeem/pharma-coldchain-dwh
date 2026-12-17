"""
Analytical layer of the AI mart: 3 timed business queries and one optimisation benchmark, all logged in Query_Execution_Log
(names start with 'AI ') so the DE 3 dashboard and the DWH Excel can show them.

Benchmark question: "For the last 12 months, what are total sales packs, hospital consumed packs, received packs and lots with a confirmed alert?"
  1. drill-across at query time: aggregate each base fact (Fact_Sales, Fact_HospitalDemand, Fact_DeliveryLine, Fact_LotTrace) and join the results
  2. integrated fact, unsorted copy of Fact_Enterprise360_Monthly
  3. integrated fact, as built (sorted by month and medicine)
Median of 5 runs each; the four totals must be the same in all three ways (checked and printed).
"""
import os
import statistics
import time
from datetime import datetime

import duckdb

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")

LAST12 = "(SELECT MonthKey FROM Dim_Month ORDER BY MonthKey DESC LIMIT 12)"
QUERIES = {
    "AI Enterprise 360 Monthly Trend (last 12 months)": f"""
        SELECT d.YearMonth, SUM(f.DemandPacks) AS demand_packs, SUM(f.ReceivedPacks) AS supply_packs, SUM(f.SupplyDemandGapPacks) AS gap_packs,
               SUM(f.ClosingStockPacks) AS closing_stock_packs, SUM(f.NearExpiryValue90USD) AS near_expiry_usd, SUM(f.LotsConfirmedAlert) AS lots_confirmed_alert
        FROM Fact_Enterprise360_Monthly f JOIN Dim_Month d ON d.MonthKey = f.MonthKey WHERE f.MonthKey IN {LAST12} GROUP BY d.YearMonth ORDER BY d.YearMonth""",
    "AI Warehouse Risk Ranking (latest month)": """
        SELECT w.WarehouseID, SUM(f.StockValueCostUSD) AS stock_value_usd, SUM(f.NearExpiryValue90USD) AS near_expiry_usd,
               SUM(CASE WHEN r.StockStatus = 'Stockout' THEN 1 ELSE 0 END) AS stockout_medicines, SUM(f.LotsConfirmedAlert) AS lots_confirmed_alert,
               SUM(CASE WHEN r.RiskBand = 'High' THEN 1 ELSE 0 END) AS high_risk_medicines, ROUND(AVG(r.RiskScore), 2) AS avg_risk_score
        FROM Fact_Inventory360_WarehouseMonthly f JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey
        WHERE f.MonthKey = (SELECT MAX(MonthKey) FROM Dim_Month) GROUP BY w.WarehouseID ORDER BY high_risk_medicines DESC, w.WarehouseID""",
    "AI Top 10 Medicines by Risk (latest month)": """
        SELECT m.MedicineID, m.GenericName, r.RiskScore, r.RiskBand, r.StockStatus, r.SupplyBalance, r.ColdChainRisk, r.ExpiryRisk, f.DemandPacks, f.ClosingStockPacks
        FROM Fact_Enterprise360_Monthly f JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey
        WHERE f.MonthKey = (SELECT MAX(MonthKey) FROM Dim_Month) ORDER BY r.RiskScore DESC, f.DemandPacks DESC LIMIT 10""",
}

BASE_FACTS_SQL = f"""
    WITH s AS (SELECT SUM(f.QuantitySoldPacks) AS v FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month IN {LAST12}),
    h AS (SELECT SUM(f.ConsumedQuantityPacks) AS v FROM Fact_HospitalDemand f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month IN {LAST12}),
    d AS (SELECT SUM(f.ReceivedQuantityPacks) AS v FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DispatchDateKey WHERE c.Year * 100 + c.Month IN {LAST12}),
    l AS (SELECT SUM(CASE WHEN (t.SensorLinkType = 'Direct' AND t.StorageExcursionFlag = 'Y') OR t.TransitShockAlerts > 0 THEN 1 ELSE 0 END) AS v
          FROM Fact_LotTrace t JOIN Dim_Calendar c ON c.DateKey = t.FirstSnapshotDateKey WHERE c.Year * 100 + c.Month IN {LAST12})
    SELECT s.v, h.v, d.v, l.v FROM s, h, d, l"""
INTEGRATED_SQL = f"SELECT SUM(SalesPacks), SUM(HospitalConsumedPacks), SUM(ReceivedPacks), SUM(LotsConfirmedAlert) FROM {{t}} WHERE MonthKey IN {LAST12}"


def _timed(con, sql, runs=1):
    times, rows = [], None
    for _ in range(runs):
        t0 = time.perf_counter()
        rows = con.execute(sql).fetchall()
        times.append((time.perf_counter() - t0) * 1000)
    return statistics.median(times), rows


def run_ai_analytical_layer():
    print("=" * 65)
    print("AI ANALYTICAL LAYER: BUSINESS QUERIES AND OPTIMISATION BENCHMARK")
    print("=" * 65)
    con = duckdb.connect(DUCKDB_PATH)
    con.execute("CREATE TABLE IF NOT EXISTS Query_Execution_Log (log_id INTEGER, query_name VARCHAR, execution_time_ms DOUBLE, rows_returned BIGINT, executed_at TIMESTAMP)")
    next_id = con.execute("SELECT COALESCE(MAX(log_id), 0) + 1 FROM Query_Execution_Log").fetchone()[0]
    now = datetime.now()
    log = []
    for name, sql in QUERIES.items():
        ms, rows = _timed(con, sql, runs=1)
        log.append((name, ms, len(rows)))
        print(f"  {name:<52} {ms:8.2f} ms  {len(rows):>4} rows")

    print("  --- Optimisation: same question, three ways (median of 5 runs)")
    con.execute("DROP TABLE IF EXISTS _e360_unsorted")
    con.execute("CREATE TEMP TABLE _e360_unsorted AS SELECT * FROM Fact_Enterprise360_Monthly ORDER BY hash(MedicineID, MonthKey)")
    variants = [("AI Optimisation: last 12 months, base facts (drill-across at query time)", BASE_FACTS_SQL),
                ("AI Optimisation: last 12 months, integrated fact (unsorted copy)", INTEGRATED_SQL.format(t="_e360_unsorted")),
                ("AI Optimisation: last 12 months, integrated fact (sorted by month)", INTEGRATED_SQL.format(t="Fact_Enterprise360_Monthly"))]
    answers = []
    for name, sql in variants:
        _timed(con, sql, runs=1)                                  # warm-up
        ms, rows = _timed(con, sql, runs=5)
        answers.append(tuple(None if v is None else round(float(v), 2) for v in rows[0]))
        log.append((name, ms, 1))
        print(f"  {name:<72} {ms:8.2f} ms   totals {answers[-1]}")
    same = len(set(answers)) == 1
    print(f"  same answer in all three ways: {'YES' if same else 'NO - CHECK THE MART'}")
    for i, (n, ms, r) in enumerate(log):
        con.execute("INSERT INTO Query_Execution_Log VALUES (?,?,?,?,?)", [next_id + i, n, round(ms, 3), r, now])
    con.close()
    print(f"  logged {len(log)} executions in Query_Execution_Log")
    if not same:
        raise RuntimeError("The three ways of answering the benchmark question gave different totals")
    print("Done.")


if __name__ == "__main__":
    run_ai_analytical_layer()
