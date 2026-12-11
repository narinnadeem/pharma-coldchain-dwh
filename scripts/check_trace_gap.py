"""Read-only check: why does trace completeness fall a little with every refresh (100.00 -> 99.91 -> 99.83 -> 99.51)?
Lists the lots that were dispatched up to the latest sensor reading but have no transit logger, by dispatch month.
Run from the project root while NO DAG runs:  python scripts\\check_trace_gap.py
"""
import os
import duckdb

BASE = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
con = duckdb.connect(os.path.join(BASE, "data", "warehouse.duckdb"), read_only=True)
last = con.execute("SELECT CAST(MAX(EventTimestamp) AS DATE) FROM Fact_SensorReading").fetchone()[0]
key = int(last.strftime("%Y%m%d"))
print("latest sensor reading date:", last)
df = con.execute(f"""
    SELECT strftime(c.FullDate, '%Y-%m') AS dispatch_month, COUNT(*) AS lots,
           SUM(CASE WHEN t.TransitReadings = 0 THEN 1 ELSE 0 END) AS lots_without_logger
    FROM Fact_LotTrace t JOIN Dim_Calendar c ON c.DateKey = t.DispatchDateKey
    WHERE t.DispatchDateKey <= {key} GROUP BY 1 HAVING SUM(CASE WHEN t.TransitReadings = 0 THEN 1 ELSE 0 END) > 0 ORDER BY 1""").df()
print(df.to_string(index=False) if len(df) else "no lot without logger")
print("total lots without logger:", int(df.lots_without_logger.sum()) if len(df) else 0)
sh = con.execute(f"""
    SELECT MIN(c.FullDate) AS first_dispatch, MAX(c.FullDate) AS last_dispatch, COUNT(*) AS shipments_without_logger
    FROM Fact_ShipmentTrace s JOIN Dim_Calendar c ON c.DateKey = s.DispatchDateKey WHERE s.HasLogger = 'N' AND s.DispatchDateKey <= {key}""").df()
print(sh.to_string(index=False))
con.close()
