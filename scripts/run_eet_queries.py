"""
Phase 3 (EET) analytical layer: 3 business queries on the star schema + a query-optimisation benchmark.

Every query is timed and written to Query_Execution_Log (same log table as Phases 1 and 2), so collect_metrics.py copies it
into Postgres and the DE 3 Query Performance dashboard shows the EET queries too.

Optimisation evidence (same question asked three ways, median of 5 runs each):
  1. unsorted copy of Fact_SensorReading        -> baseline, full scan
  2. Fact_SensorReading (sorted by event date)  -> DuckDB zone maps skip row groups outside the date range
  3. Fact_ThermalExposureHourly (pre-aggregated)-> the answer is built from one row per device and hour instead of one per reading
Also creates the pre-aggregated view Summary_EET_Zone_Exposure (zone x month), like Summary_IER_Stock_Status in Phase 2.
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


def run_eet_analytical_layer():
    con = duckdb.connect(DUCKDB_PATH)
    init_query_log(con)
    last_day = con.execute("SELECT CAST(MAX(EventTimestamp) AS DATE) FROM Fact_SensorReading WHERE ZoneKey IS NOT NULL").fetchone()[0]

    con.execute("""
        CREATE OR REPLACE VIEW Summary_EET_Zone_Exposure AS
        SELECT z.WarehouseID, z.StorageZoneID, z.ZoneType, c.YearMonth, SUM(h.ReadingCount) AS Readings,
               SUM(h.TempBreachReadings) AS TempBreaches, ROUND(100.0 * SUM(h.TempBreachReadings) / SUM(h.ReadingCount), 3) AS BreachRatePct,
               ROUND(SUM(h.DegreeHoursOutside), 2) AS DegreeHoursOutside
        FROM Fact_ThermalExposureHourly h JOIN Dim_SensorZone z ON z.ZoneKey = h.ZoneKey JOIN Dim_Calendar c ON c.DateKey = h.EventDateKey
        GROUP BY z.WarehouseID, z.StorageZoneID, z.ZoneType, c.YearMonth;
    """)

    # Query 1: which warehouse zones had temperature excursions in the last 30 days of sensor data
    q1, d1 = _timed(con, f"""
        SELECT z.WarehouseID, z.StorageZoneID, z.ZoneType, SUM(h.ReadingCount) AS Readings, SUM(h.TempBreachReadings) AS TempBreaches,
               ROUND(100.0 * SUM(h.TempBreachReadings) / SUM(h.ReadingCount), 3) AS BreachRatePct,
               ROUND(SUM(h.DegreeHoursOutside), 2) AS DegreeHoursOutside
        FROM Fact_ThermalExposureHourly h
        JOIN Dim_SensorZone z ON z.ZoneKey = h.ZoneKey
        WHERE h.HourStart >= TIMESTAMP '{last_day}' - INTERVAL 30 DAY
        GROUP BY z.WarehouseID, z.StorageZoneID, z.ZoneType ORDER BY DegreeHoursOutside DESC, z.StorageZoneID;
    """)
    log_query_metric(con, "EET Zone Excursions (last 30 days)", d1, len(q1))

    # Query 2: carrier scorecard (service and cold chain safety in transit)
    q2, d2 = _timed(con, """
        SELECT c.CarrierName, COUNT(*) AS Shipments, SUM(CASE WHEN s.OTIFFlag = 'Y' THEN 1 ELSE 0 END) AS OTIFShipments,
               ROUND(100.0 * SUM(CASE WHEN s.OTIFFlag = 'Y' THEN 1 ELSE 0 END) / COUNT(*), 2) AS OTIFPct,
               ROUND(SUM(s.FreightCostUSD) / NULLIF(SUM(s.ShippedPacks), 0), 4) AS FreightPerPackUSD,
               SUM(s.ShockAlerts) AS ShockAlerts, ROUND(100.0 * SUM(CASE WHEN s.ShockAlerts > 0 THEN 1 ELSE 0 END) / COUNT(*), 2) AS ShipmentsWithAlertPct
        FROM Fact_ShipmentTrace s JOIN Dim_Carrier c ON c.CarrierKey = s.CarrierKey
        GROUP BY c.CarrierName ORDER BY OTIFPct DESC, c.CarrierName;
    """)
    log_query_metric(con, "EET Carrier Scorecard", d2, len(q2))

    # Query 3: end-to-end trace: lots touched by an alert (storage excursion or transit shock), per warehouse
    q3, d3 = _timed(con, """
        SELECT w.WarehouseID, COUNT(*) AS Lots,
               SUM(CASE WHEN t.StorageExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS LotsWithStorageExcursion,
               SUM(CASE WHEN t.TransitShockAlerts > 0 THEN 1 ELSE 0 END) AS LotsWithTransitShock,
               SUM(CASE WHEN t.StorageExcursionFlag = 'Y' OR t.TransitShockAlerts > 0 THEN 1 ELSE 0 END) AS LotsWithAnyAlert,
               ROUND(100.0 * SUM(CASE WHEN t.StorageExcursionFlag = 'Y' OR t.TransitShockAlerts > 0 THEN 1 ELSE 0 END) / COUNT(*), 2) AS LotsWithAnyAlertPct,
               ROUND(AVG(t.SensorCoveragePct), 1) AS AvgSensorCoveragePct
        FROM Fact_LotTrace t JOIN Dim_Warehouse w ON w.WarehouseKey = t.WarehouseKey
        GROUP BY w.WarehouseID ORDER BY w.WarehouseID;
    """)
    log_query_metric(con, "EET Lot Trace Alerts by Warehouse", d3, len(q3))

    # Optimisation benchmark: totals of the latest month
    ym = con.execute("SELECT MIN(f.EventDateKey), MAX(f.EventDateKey), MAX(c.YearMonth) FROM Fact_SensorReading f "
                     "JOIN Dim_Calendar c ON c.DateKey = f.EventDateKey WHERE c.YearMonth = "
                     "(SELECT MAX(c2.YearMonth) FROM Fact_SensorReading f2 JOIN Dim_Calendar c2 ON c2.DateKey = f2.EventDateKey)").fetchone()
    k0, k1, month = ym
    con.execute("CREATE OR REPLACE TEMP TABLE _eet_unsorted AS SELECT * FROM Fact_SensorReading ORDER BY hash(SensorReadingID);")
    variants = [
        ("EET Optimisation: latest month, unsorted copy",
         f"SELECT COUNT(*) AS n, SUM(TempBreach) AS breaches, ROUND(SUM(DegreeHoursOutside), 2) AS dh FROM _eet_unsorted WHERE EventDateKey BETWEEN {k0} AND {k1}"),
        ("EET Optimisation: latest month, sorted by date",
         f"SELECT COUNT(*) AS n, SUM(TempBreach) AS breaches, ROUND(SUM(DegreeHoursOutside), 2) AS dh FROM Fact_SensorReading WHERE EventDateKey BETWEEN {k0} AND {k1}"),
        ("EET Optimisation: latest month, pre-aggregated hourly",
         f"SELECT SUM(ReadingCount) AS n, SUM(TempBreachReadings) AS breaches, ROUND(SUM(DegreeHoursOutside), 2) AS dh FROM Fact_ThermalExposureHourly WHERE EventDateKey BETWEEN {k0} AND {k1}"),
    ]
    results, answers = [], []
    for name, sql in variants:
        ms = _median_ms(con, sql)
        row = con.execute(sql).fetchone()
        log_query_metric(con, name, ms, int(row[0]))
        results.append((name, ms, int(row[0])))
        answers.append(tuple(float(x) for x in row))
    con.execute("DROP TABLE IF EXISTS _eet_unsorted;")
    same = len({tuple(round(x, 2) for x in a) for a in answers}) == 1

    print("=" * 65)
    print("EET ANALYTICAL EXECUTION BENCHMARKS:")
    print(f"  * Query 1 (Zone excursions, last 30 days): {d1:.2f} ms ({len(q1)} rows)")
    print(f"  * Query 2 (Carrier scorecard)           : {d2:.2f} ms ({len(q2)} rows)")
    print(f"  * Query 3 (Lot trace alerts by warehouse): {d3:.2f} ms ({len(q3)} rows)")
    print(f"\nOPTIMISATION: same question, latest month ({month}), median of 5 runs; all three give the same answer: {'YES' if same else 'NO'}")
    for name, ms, n in results:
        print(f"  * {name.replace('EET Optimisation: latest month, ', ''):<28} {ms:8.2f} ms  ({n:,} readings)")
    print("\nTRANSIT SAFETY (shipments with a logger):")
    for status, n in con.execute("SELECT TraceStatus, COUNT(*) FROM Fact_ShipmentTrace GROUP BY 1 ORDER BY 2 DESC").fetchall():
        print(f"  * {status:<18} {n:>6}")
    print("=" * 65)
    con.close()


if __name__ == "__main__":
    run_eet_analytical_layer()
