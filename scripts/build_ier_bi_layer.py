"""
BI layer for the Phase 2 IER mart (Milestone 3).  Last task of the DAG phase2_ier_pipeline: publish_ier_bi_tables.

Same pattern as build_bi_layer.py (Milestone 2):
  1. Open the DuckDB star schema READ-ONLY (Grafana cannot read DuckDB, and DuckDB allows one writer).
  2. Run small aggregate queries - one per business question.
  3. Write the results into Postgres schema "bi" (tables ier_*). Snapshot tables are replaced every run;
     bi.ier_refresh_history gets ONE NEW ROW per run, so the dashboards visibly change and show "vs previous refresh".
  4. Export the same tables to Excel: data/bi_exports/Milestone.3.IER.BI.Excel.xlsx  (native charts + Metric_Definitions).

Run by hand (needs only the warehouse-db container):   python scripts\\build_ier_bi_layer.py
Only rebuild the Excel file:                           python scripts\\build_ier_bi_layer.py --excel-only
"""
import os
import time
from datetime import datetime, timedelta, timezone

import duckdb
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
EXCEL_PATH = os.path.join(BASE_DIR, "data", "bi_exports", "Milestone.3.IER.BI.Excel.xlsx")
IN_DOCKER = os.path.exists("/.dockerenv")
DB_CONFIG = {
    "host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
    "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)),
    "dbname": "staging", "user": "dwh", "password": "dwh123",
}
SCHEMA = "bi"
WINDOW_DAYS = 90        # FEFO is judged over the last 90 days of data

# Targets are OUR assumptions (the data set has no targets). Change here, re-run generate_grafana_ier_dashboards.py.
TARGETS = {"stockout_max_pct": 10.0, "overstock_max_pct": 25.0, "near_expiry_90d_max_pct": 2.0,
           "fefo_min_pct": 98.0, "utilisation_max_pct": 60.0}

# "Metric contract" (Lecture 11): every KPI is defined before it is drawn.
METRICS = [
    ("Stockout share", "Stockout pairs / active pairs x 100. Stockout = zero stock on hand for a warehouse x medicine pair that shipped packs in the last 30 days",
     "Percent; warehouse x medicine pair on the latest snapshot day", "Latest snapshot day in the warehouse", "<= 10% (assumed)",
     "Inactive pairs (no stock and no demand) are not counted as active", "Data engineering; every DAG run"),
    ("Overstock share", "Overstock pairs / active pairs x 100. Overstock = days of cover above 3 x the medicine's safety stock days, OR stock on hand with no shipment in the last 30 days (dormant stock)",
     "Percent; warehouse x medicine pair on the latest snapshot day", "Latest snapshot day in the warehouse", "<= 25% (assumed)",
     "Inactive pairs excluded; the 3x multiple is an assumption", "Data engineering; every DAG run"),
    ("Days of cover", "Closing stock / (packs shipped in the last 30 days / 30). Shown capped at 365 days because shipping is lumpy",
     "Days; warehouse x medicine pair x day", "Trailing 30 days", "Safety stock days per medicine (master data, 21-49 days)",
     "Undefined (blank) when nothing was shipped in the last 30 days", "Data engineering; every DAG run"),
    ("Stock status bands", "Stockout: cover 0 | Critical: < 0.5 x safety stock days | Low: < 1 x | Healthy: 1 to 3 x | Overstock: > 3 x or dormant | Inactive: no stock, no demand",
     "Label per warehouse x medicine pair", "Latest snapshot day", "n/a", "n/a", "BI layer"),
    ("Warehouse utilisation", "Total closing stock of all lots / warehouse total capacity x 100",
     "Percent; per warehouse", "Latest snapshot day; trend uses month-end", "<= 60% (assumed)",
     "Capacity is fixed per warehouse in the source file", "Data engineering; every DAG run"),
    ("Near-expiry value at risk", "Closing packs x unit manufacturing cost (the price version valid on the snapshot date, SCD2 point-in-time) for lots with 0 to 30, 31 to 60 or 61 to 90 days to expiry",
     "USD; lot x day, summed", "Latest snapshot day (stock still on hand)", "At-risk share of stock value <= 2% (assumed)",
     "Lots with 0 stock excluded; wholesale value also stored (value_wholesale_usd)", "Data engineering; every DAG run"),
    ("Near-expiry share of stock value", "Value of stock expiring within 90 days / total stock value x 100",
     "Percent", "Latest snapshot day", "<= 2% (assumed)", "Same as above", "BI layer"),
    ("FEFO compliance", "Snapshots with FEFOComplianceFlag = Y / all snapshots x 100",
     "Percent; lot x day rows, per warehouse", "Last 90 days of data", ">= 98% (assumed)",
     "Flag comes from the warehouse system; all warehouses sit near 96.5%, so the gap is systemic, not local", "Data engineering; every DAG run"),
    ("Packs dispatched out of FEFO order", "Packs shipped on snapshots where FEFOComplianceFlag = N",
     "Packs; summed", "Last 90 days of data", "n/a", "n/a", "Data engineering; every DAG run"),
    ("OTIF", "Delivery lines delivered on time AND in full / all delivery lines x 100",
     "Percent; per dispatch month", "All history", "n/a", "Replenishment context only", "Data engineering; every DAG run"),
    ("Change vs previous refresh", "Value after the latest BI refresh minus value after the refresh before it",
     "Same unit as the KPI", "Between two consecutive DAG runs", "n/a", "First refresh has no previous value", "BI layer"),
]
LIMITS_NOTE = ("Records from 2026-01 onward are synthetic refresh batches made by our oversampling step (30 days of new warehouse "
               "snapshots per batch). Step changes after 2025-12 come from that generator, not from business performance. "
               "Targets and the 3x overstock multiple are assumptions.")

STATUS_ORDER = ["Stockout", "Critical", "Low", "Healthy", "Overstock"]

SPEC = {
    "ier_stock_status": [
        ("snapshot_date", "DATE", "Latest snapshot day (position date)"),
        ("warehouse_id", "TEXT", "Warehouse identifier"), ("warehouse_name", "TEXT", "Warehouse name"),
        ("medicine_id", "TEXT", "Medicine identifier"), ("generic_name", "TEXT", "Generic drug name"),
        ("therapeutic_class", "TEXT", "Therapeutic class"), ("cold_chain_flag", "TEXT", "Y if the medicine needs 2-8 C storage"),
        ("stock_packs", "BIGINT", "Closing stock of all lots of this medicine in this warehouse, packs"),
        ("avg_daily_shipped_packs", "NUMERIC(14,2)", "Packs shipped in the last 30 days / 30"),
        ("safety_stock_days", "INT", "Safety stock target of the medicine, days of demand"),
        ("days_of_cover", "NUMERIC(10,1)", "Stock / average daily shipped, capped at 365; blank when no demand"),
        ("cover_status", "TEXT", "Stockout, Critical, Low, Healthy, Overstock or Inactive"),
        ("recent_demand_flag", "TEXT", "Y if packs were shipped in the last 30 days"),
        ("stock_value_cost_usd", "NUMERIC(16,2)", "Stock x unit manufacturing cost (point-in-time), USD"),
    ],
    "ier_status_trend": [
        ("month", "DATE", "First day of the month (month-end position)"), ("warehouse_id", "TEXT", "Warehouse identifier"),
        ("cover_status", "TEXT", "Stock status band"), ("pairs", "BIGINT", "Warehouse x medicine pairs in this band"),
        ("stock_packs", "BIGINT", "Closing stock, packs"), ("stock_value_usd", "NUMERIC(16,2)", "Stock value at cost, USD"),
    ],
    "ier_utilisation_monthly": [
        ("month", "DATE", "First day of the month (month-end position)"), ("warehouse_id", "TEXT", "Warehouse identifier"),
        ("warehouse_name", "TEXT", "Warehouse name"), ("stock_packs", "BIGINT", "Total closing stock, packs"),
        ("capacity_packs", "BIGINT", "Warehouse total capacity, packs"), ("utilisation_pct", "NUMERIC(8,2)", "Stock / capacity x 100"),
    ],
    "ier_near_expiry": [
        ("snapshot_date", "DATE", "Latest snapshot day"), ("warehouse_id", "TEXT", "Warehouse identifier"),
        ("medicine_id", "TEXT", "Medicine identifier"), ("generic_name", "TEXT", "Generic drug name"),
        ("therapeutic_class", "TEXT", "Therapeutic class"), ("cold_chain_flag", "TEXT", "Cold chain medicine flag"),
        ("expiry_bucket", "TEXT", "Expired, 0-30, 31-60, 61-90, 91-180 or Over 180 days to expiry"),
        ("bucket_order", "INT", "Sort order of the bucket"), ("lots", "BIGINT", "Distinct lots with stock"),
        ("packs", "BIGINT", "Closing packs"), ("value_cost_usd", "NUMERIC(16,2)", "At-risk value at unit manufacturing cost, USD"),
        ("value_wholesale_usd", "NUMERIC(16,2)", "Same stock at wholesale price, USD"),
    ],
    "ier_expiry_trend": [
        ("month", "DATE", "First day of the month (month-end position)"), ("expiry_bucket", "TEXT", "Days-to-expiry bucket"),
        ("bucket_order", "INT", "Sort order of the bucket"), ("packs", "BIGINT", "Closing packs"),
        ("value_cost_usd", "NUMERIC(16,2)", "Value at unit manufacturing cost, USD"),
    ],
    "ier_fefo_monthly": [
        ("month", "DATE", "First day of the month"), ("warehouse_id", "TEXT", "Warehouse identifier"),
        ("snapshots", "BIGINT", "Lot x day snapshot rows"), ("compliant_snapshots", "BIGINT", "Rows with FEFOComplianceFlag = Y"),
        ("shipped_packs", "BIGINT", "Packs shipped"), ("out_of_order_packs", "BIGINT", "Packs shipped on non-compliant rows"),
        ("fefo_pct", "NUMERIC(8,2)", "Compliant / all x 100"),
    ],
    "ier_fefo_warehouse": [
        ("window_start", "DATE", "First day of the 90-day window"), ("window_end", "DATE", "Last day of the 90-day window"),
        ("warehouse_id", "TEXT", "Warehouse identifier"), ("warehouse_name", "TEXT", "Warehouse name"),
        ("snapshots", "BIGINT", "Lot x day snapshot rows"), ("compliant_snapshots", "BIGINT", "Rows with FEFOComplianceFlag = Y"),
        ("shipped_packs", "BIGINT", "Packs shipped"), ("out_of_order_packs", "BIGINT", "Packs shipped on non-compliant rows"),
        ("out_of_order_value_usd", "NUMERIC(16,2)", "Those packs at unit manufacturing cost, USD"),
        ("fefo_pct", "NUMERIC(8,2)", "Compliant / all x 100"),
    ],
    "ier_fefo_medicine": [
        ("window_start", "DATE", "First day of the 90-day window"), ("window_end", "DATE", "Last day of the 90-day window"),
        ("medicine_id", "TEXT", "Medicine identifier"), ("generic_name", "TEXT", "Generic drug name"),
        ("therapeutic_class", "TEXT", "Therapeutic class"), ("snapshots", "BIGINT", "Lot x day snapshot rows"),
        ("breach_snapshots", "BIGINT", "Rows with FEFOComplianceFlag = N"), ("fefo_pct", "NUMERIC(8,2)", "Compliant / all x 100"),
        ("out_of_order_packs", "BIGINT", "Packs shipped on non-compliant rows"),
        ("out_of_order_value_usd", "NUMERIC(16,2)", "Those packs at unit manufacturing cost, USD"),
    ],
    "ier_supply_monthly": [
        ("month", "DATE", "First day of the month"), ("batches", "BIGINT", "Production batches ordered"),
        ("released_packs", "BIGINT", "Packs released by quality"), ("avg_yield_pct", "NUMERIC(8,2)", "Average batch yield"),
        ("delivery_lines", "BIGINT", "Plant-to-warehouse delivery lines dispatched"), ("shipped_packs", "BIGINT", "Packs shipped to warehouses"),
        ("otif_pct", "NUMERIC(8,2)", "On time and in full lines / all lines x 100"),
        ("avg_transit_hours", "NUMERIC(10,1)", "Average transit time, hours"),
    ],
    "ier_refresh_history": [
        ("refresh_no", "INT", "Running number of the IER BI refresh"), ("refreshed_at", "TIMESTAMP", "UTC time of the refresh"),
        ("snapshot_rows", "BIGINT", "Rows in Fact_InventorySnapshot"), ("lots", "BIGINT", "Rows in Dim_Lot"),
        ("batches", "BIGINT", "Rows in Fact_ManufacturingBatch"), ("delivery_lines", "BIGINT", "Rows in Fact_DeliveryLine"),
        ("data_to", "DATE", "Latest snapshot date in the mart"), ("active_pairs", "BIGINT", "Warehouse x medicine pairs that are not Inactive"),
        ("stockout_pairs", "BIGINT", "Pairs in Stockout"), ("critical_pairs", "BIGINT", "Pairs in Critical"),
        ("overstock_pairs", "BIGINT", "Pairs in Overstock (incl. dormant)"), ("dormant_pairs", "BIGINT", "Overstock pairs with stock but no shipment in 30 days"),
        ("stockout_pct", "NUMERIC(8,2)", "Stockout pairs / active pairs x 100"), ("overstock_pct", "NUMERIC(8,2)", "Overstock pairs / active pairs x 100"),
        ("at_risk_pairs", "BIGINT", "Stockout + Critical pairs"), ("max_utilisation_pct", "NUMERIC(8,2)", "Highest warehouse utilisation"),
        ("total_stock_value_usd", "NUMERIC(16,2)", "All stock at unit cost, USD"), ("near30_value_usd", "NUMERIC(16,2)", "Stock value expiring within 30 days, USD"),
        ("near90_value_usd", "NUMERIC(16,2)", "Stock value expiring within 90 days, USD"), ("near90_packs", "BIGINT", "Packs expiring within 90 days"),
        ("near90_lots", "BIGINT", "Lots expiring within 90 days"), ("near90_pct", "NUMERIC(8,2)", "Near-expiry (90 days) share of stock value"),
        ("fefo_pct_90d", "NUMERIC(8,2)", "FEFO compliance, last 90 days"), ("out_of_order_packs_90d", "BIGINT", "Packs shipped out of FEFO order, last 90 days"),
        ("warehouses_below_fefo_target", "INT", "Warehouses under the FEFO target"),
    ],
}
SNAPSHOT_TABLES = [t for t in SPEC if t != "ier_refresh_history"]

MED = ("(SELECT MedicineID, MAX(GenericName) AS generic_name, MAX(TherapeuticClass) AS therapeutic_class, "
       "MAX(ColdChainFlag) AS cold_chain_flag FROM Dim_Medicine GROUP BY MedicineID)")
ME_COVER = ("SELECT MAX(f0.SnapshotDateKey) AS k FROM Fact_StockCoverDaily f0 "
            "JOIN Dim_Calendar c0 ON c0.DateKey = f0.SnapshotDateKey GROUP BY c0.YearMonth")
ME_SNAP = ("SELECT MAX(f0.SnapshotDateKey) AS k FROM Fact_InventorySnapshot f0 "
           "JOIN Dim_Calendar c0 ON c0.DateKey = f0.SnapshotDateKey GROUP BY c0.YearMonth")


def _pct(num, den):
    return (num * 100.0 / den.where(den != 0)).round(2)


def build_frames(con):
    """Run the aggregate queries on the DuckDB star schema; returns {table: DataFrame}."""
    F = {}
    latest = con.execute("SELECT MAX(SnapshotDateKey) FROM Fact_StockCoverDaily").fetchone()[0]
    latest_date = datetime.strptime(str(latest), "%Y%m%d").date()
    win_start = latest_date - timedelta(days=WINDOW_DAYS - 1)
    win_key = int(win_start.strftime("%Y%m%d"))

    # ---- BI 4: current stock position per warehouse x medicine
    F["ier_stock_status"] = con.execute(f"""
        SELECT CAST(c.FullDate AS DATE) AS snapshot_date, w.WarehouseID AS warehouse_id, w.WarehouseName AS warehouse_name,
               f.MedicineID AS medicine_id, md.generic_name, md.therapeutic_class, md.cold_chain_flag,
               CAST(f.ClosingStockPacks AS BIGINT) AS stock_packs, f.AvgDailyShippedPacks AS avg_daily_shipped_packs,
               CAST(f.SafetyStockDays AS INT) AS safety_stock_days, f.DaysOfCoverCapped AS days_of_cover,
               f.CoverStatus AS cover_status, f.RecentDemandFlag AS recent_demand_flag,
               ROUND(CAST(f.StockValueCostUSD AS DOUBLE), 2) AS stock_value_cost_usd
        FROM Fact_StockCoverDaily f
        JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey
        JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey
        LEFT JOIN {MED} md ON md.MedicineID = f.MedicineID
        WHERE f.SnapshotDateKey = {latest}
        ORDER BY w.WarehouseID, f.MedicineID""").df()

    F["ier_status_trend"] = con.execute(f"""
        SELECT CAST(date_trunc('month', c.FullDate) AS DATE) AS month, w.WarehouseID AS warehouse_id, f.CoverStatus AS cover_status,
               CAST(COUNT(*) AS BIGINT) AS pairs, CAST(SUM(f.ClosingStockPacks) AS BIGINT) AS stock_packs,
               ROUND(CAST(SUM(f.StockValueCostUSD) AS DOUBLE), 2) AS stock_value_usd
        FROM Fact_StockCoverDaily f
        JOIN ({ME_COVER}) me ON me.k = f.SnapshotDateKey
        JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey
        JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey
        GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""").df()

    F["ier_utilisation_monthly"] = con.execute(f"""
        SELECT CAST(date_trunc('month', c.FullDate) AS DATE) AS month, w.WarehouseID AS warehouse_id, w.WarehouseName AS warehouse_name,
               CAST(SUM(f.ClosingStockPacks) AS BIGINT) AS stock_packs, CAST(w.TotalCapacityPacks AS BIGINT) AS capacity_packs
        FROM Fact_StockCoverDaily f
        JOIN ({ME_COVER}) me ON me.k = f.SnapshotDateKey
        JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey
        JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey
        GROUP BY 1, 2, 3, w.TotalCapacityPacks ORDER BY 1, 2""").df()
    u = F["ier_utilisation_monthly"]
    u["utilisation_pct"] = _pct(u.stock_packs, u.capacity_packs)

    # ---- BI 5: near-expiry risk (latest day, stock on hand)
    F["ier_near_expiry"] = con.execute(f"""
        SELECT CAST(c.FullDate AS DATE) AS snapshot_date, w.WarehouseID AS warehouse_id, f.MedicineID AS medicine_id,
               MAX(md.generic_name) AS generic_name, MAX(md.therapeutic_class) AS therapeutic_class, MAX(md.cold_chain_flag) AS cold_chain_flag,
               eb.BucketName AS expiry_bucket, eb.SortOrder AS bucket_order, CAST(COUNT(DISTINCT f.LotKey) AS BIGINT) AS lots,
               CAST(SUM(f.ClosingQuantityPacks) AS BIGINT) AS packs,
               ROUND(CAST(SUM(f.StockValueCostUSD) AS DOUBLE), 2) AS value_cost_usd,
               ROUND(CAST(SUM(f.StockValueWholesaleUSD) AS DOUBLE), 2) AS value_wholesale_usd
        FROM Fact_InventorySnapshot f
        JOIN Dim_ExpiryBucket eb ON eb.ExpiryBucketKey = f.ExpiryBucketKey
        JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey
        JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey
        LEFT JOIN {MED} md ON md.MedicineID = f.MedicineID
        WHERE f.SnapshotDateKey = {latest} AND f.ClosingQuantityPacks > 0
        GROUP BY c.FullDate, w.WarehouseID, f.MedicineID, eb.BucketName, eb.SortOrder
        ORDER BY eb.SortOrder, w.WarehouseID, f.MedicineID""").df()

    F["ier_expiry_trend"] = con.execute(f"""
        SELECT CAST(date_trunc('month', c.FullDate) AS DATE) AS month, eb.BucketName AS expiry_bucket, eb.SortOrder AS bucket_order,
               CAST(SUM(f.ClosingQuantityPacks) AS BIGINT) AS packs, ROUND(CAST(SUM(f.StockValueCostUSD) AS DOUBLE), 2) AS value_cost_usd
        FROM Fact_InventorySnapshot f
        JOIN ({ME_SNAP}) me ON me.k = f.SnapshotDateKey
        JOIN Dim_ExpiryBucket eb ON eb.ExpiryBucketKey = f.ExpiryBucketKey
        JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey
        WHERE f.ClosingQuantityPacks > 0
        GROUP BY 1, 2, 3 ORDER BY 1, 3""").df()

    # ---- BI 6: FEFO compliance
    base = """FROM Fact_InventorySnapshot f
        JOIN Dim_InventoryFlags fl ON fl.FlagsKey = f.FlagsKey
        JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey
        JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey"""
    F["ier_fefo_monthly"] = con.execute(f"""
        SELECT CAST(date_trunc('month', c.FullDate) AS DATE) AS month, w.WarehouseID AS warehouse_id,
               CAST(COUNT(*) AS BIGINT) AS snapshots,
               CAST(SUM(CASE WHEN fl.FEFOComplianceFlag = 'Y' THEN 1 ELSE 0 END) AS BIGINT) AS compliant_snapshots,
               CAST(SUM(f.ShippedQuantityPacks) AS BIGINT) AS shipped_packs,
               CAST(SUM(CASE WHEN fl.FEFOComplianceFlag = 'N' THEN f.ShippedQuantityPacks ELSE 0 END) AS BIGINT) AS out_of_order_packs
        {base} GROUP BY 1, 2 ORDER BY 1, 2""").df()
    fm = F["ier_fefo_monthly"]
    fm["fefo_pct"] = _pct(fm.compliant_snapshots, fm.snapshots)

    fw = con.execute(f"""
        SELECT w.WarehouseID AS warehouse_id, w.WarehouseName AS warehouse_name, CAST(COUNT(*) AS BIGINT) AS snapshots,
               CAST(SUM(CASE WHEN fl.FEFOComplianceFlag = 'Y' THEN 1 ELSE 0 END) AS BIGINT) AS compliant_snapshots,
               CAST(SUM(f.ShippedQuantityPacks) AS BIGINT) AS shipped_packs,
               CAST(SUM(CASE WHEN fl.FEFOComplianceFlag = 'N' THEN f.ShippedQuantityPacks ELSE 0 END) AS BIGINT) AS out_of_order_packs,
               ROUND(CAST(SUM(CASE WHEN fl.FEFOComplianceFlag = 'N' THEN f.ShippedQuantityPacks * m.UnitManufacturingCostUSD ELSE 0 END) AS DOUBLE), 2) AS out_of_order_value_usd
        {base} JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK
        WHERE f.SnapshotDateKey >= {win_key} GROUP BY 1, 2 ORDER BY 1""").df()
    fw.insert(0, "window_end", latest_date)
    fw.insert(0, "window_start", win_start)
    fw["fefo_pct"] = _pct(fw.compliant_snapshots, fw.snapshots)
    F["ier_fefo_warehouse"] = fw

    fmed = con.execute(f"""
        SELECT f.MedicineID AS medicine_id, MAX(md.generic_name) AS generic_name, MAX(md.therapeutic_class) AS therapeutic_class,
               CAST(COUNT(*) AS BIGINT) AS snapshots,
               CAST(SUM(CASE WHEN fl.FEFOComplianceFlag = 'N' THEN 1 ELSE 0 END) AS BIGINT) AS breach_snapshots,
               CAST(SUM(CASE WHEN fl.FEFOComplianceFlag = 'N' THEN f.ShippedQuantityPacks ELSE 0 END) AS BIGINT) AS out_of_order_packs,
               ROUND(CAST(SUM(CASE WHEN fl.FEFOComplianceFlag = 'N' THEN f.ShippedQuantityPacks * m.UnitManufacturingCostUSD ELSE 0 END) AS DOUBLE), 2) AS out_of_order_value_usd
        {base} JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK
        LEFT JOIN {MED} md ON md.MedicineID = f.MedicineID
        WHERE f.SnapshotDateKey >= {win_key} GROUP BY f.MedicineID ORDER BY out_of_order_packs DESC""").df()
    fmed["fefo_pct"] = (100.0 - fmed.breach_snapshots * 100.0 / fmed.snapshots).round(2)
    fmed.insert(0, "window_end", latest_date)
    fmed.insert(0, "window_start", win_start)
    F["ier_fefo_medicine"] = fmed[[c for c, _, _ in SPEC["ier_fefo_medicine"]]]

    # ---- replenishment context: manufacturing + delivery per month
    mfg = con.execute("""
        SELECT CAST(date_trunc('month', c.FullDate) AS DATE) AS month, CAST(COUNT(*) AS BIGINT) AS batches,
               CAST(SUM(b.ReleasedQuantityPacks) AS BIGINT) AS released_packs, ROUND(CAST(AVG(b.YieldPct) AS DOUBLE), 2) AS avg_yield_pct
        FROM Fact_ManufacturingBatch b JOIN Dim_Calendar c ON c.DateKey = b.OrderDateKey GROUP BY 1""").df()
    dl = con.execute("""
        SELECT CAST(date_trunc('month', c.FullDate) AS DATE) AS month, CAST(COUNT(*) AS BIGINT) AS delivery_lines,
               CAST(SUM(d.ShippedQuantityPacks) AS BIGINT) AS shipped_packs,
               ROUND(100.0 * SUM(CASE WHEN d.OTIFFlag = 'Y' THEN 1 ELSE 0 END) / COUNT(*), 2) AS otif_pct,
               ROUND(CAST(AVG(d.TransitHours) AS DOUBLE), 1) AS avg_transit_hours
        FROM Fact_DeliveryLine d JOIN Dim_Calendar c ON c.DateKey = d.DispatchDateKey GROUP BY 1""").df()
    F["ier_supply_monthly"] = mfg.merge(dl, on="month", how="outer").sort_values("month").reset_index(drop=True)

    # ---- refresh history row (one per run), derived from the frames above
    ss, ne = F["ier_stock_status"], F["ier_near_expiry"]
    active = ss[ss.cover_status != "Inactive"]
    n_act = len(active)
    n = lambda s: int((active.cover_status == s).sum())
    util_latest = u[u.month == u.month.max()]
    total_val = float(ss.stock_value_cost_usd.sum())
    near = ne[ne.expiry_bucket.isin(["0-30 days", "31-60 days", "61-90 days"])]
    fw_below = int((fw.fefo_pct < TARGETS["fefo_min_pct"]).sum())
    cnt = lambda t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
    F["ier_refresh_history"] = pd.DataFrame([{
        "refresh_no": None, "refreshed_at": datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0),
        "snapshot_rows": cnt("Fact_InventorySnapshot"), "lots": cnt("Dim_Lot"), "batches": cnt("Fact_ManufacturingBatch"),
        "delivery_lines": cnt("Fact_DeliveryLine"), "data_to": latest_date, "active_pairs": n_act,
        "stockout_pairs": n("Stockout"), "critical_pairs": n("Critical"), "overstock_pairs": n("Overstock"),
        "dormant_pairs": int(((active.cover_status == "Overstock") & (active.recent_demand_flag == "N")).sum()),
        "stockout_pct": round(n("Stockout") * 100.0 / n_act, 2) if n_act else None,
        "overstock_pct": round(n("Overstock") * 100.0 / n_act, 2) if n_act else None,
        "at_risk_pairs": n("Stockout") + n("Critical"),
        "max_utilisation_pct": float(util_latest.utilisation_pct.max()),
        "total_stock_value_usd": round(total_val, 2),
        "near30_value_usd": round(float(ne[ne.expiry_bucket == "0-30 days"].value_cost_usd.sum()), 2),
        "near90_value_usd": round(float(near.value_cost_usd.sum()), 2),
        "near90_packs": int(near.packs.sum()), "near90_lots": int(near.lots.sum()),
        "near90_pct": round(float(near.value_cost_usd.sum()) * 100.0 / total_val, 2) if total_val else None,
        "fefo_pct_90d": round(float(fw.compliant_snapshots.sum()) * 100.0 / float(fw.snapshots.sum()), 2),
        "out_of_order_packs_90d": int(fw.out_of_order_packs.sum()), "warehouses_below_fefo_target": fw_below}])
    return F


def _rows(df, cols):
    """DataFrame -> list of tuples with plain Python values (NaN/NA -> None)."""
    d = df[cols].astype(object).where(df[cols].notna(), None)
    return [tuple(r) for r in d.itertuples(index=False, name=None)]


def write_postgres(F):
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn, conn.cursor() as cur:                       # one transaction: all or nothing
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
            for t, cols in SPEC.items():
                ddl = ", ".join(f"{c} {typ}" for c, typ, _ in cols)
                cur.execute(f"CREATE TABLE IF NOT EXISTS {SCHEMA}.{t} ({ddl})")
            cur.execute(f"SELECT COALESCE(MAX(refresh_no), 0) + 1 FROM {SCHEMA}.ier_refresh_history")
            F["ier_refresh_history"].loc[:, "refresh_no"] = cur.fetchone()[0]
            for t in SNAPSHOT_TABLES:                          # snapshots: replace with the full current mart
                cur.execute(f"TRUNCATE {SCHEMA}.{t}")
            for t, cols in SPEC.items():
                names = [c for c, _, _ in cols]
                execute_values(cur, f"INSERT INTO {SCHEMA}.{t} ({', '.join(names)}) VALUES %s", _rows(F[t], names), page_size=2000)
            cur.execute(f"SELECT * FROM {SCHEMA}.ier_refresh_history ORDER BY refresh_no")
            hist = pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])
    finally:
        conn.close()
    return hist


def export_excel(F, hist, path=EXCEL_PATH):
    from openpyxl.chart import BarChart, LineChart, Reference
    from openpyxl.styles import Alignment, Font, PatternFill
    os.makedirs(os.path.dirname(path), exist_ok=True)

    ss, ne, u = F["ier_stock_status"], F["ier_near_expiry"], F["ier_utilisation_monthly"]
    active = ss[ss.cover_status != "Inactive"]
    by_wh = (active.pivot_table(index="warehouse_id", columns="cover_status", values="medicine_id", aggfunc="count", fill_value=0)
             .reindex(columns=STATUS_ORDER, fill_value=0).reset_index())
    by_wh["stockout_pct"] = (by_wh.Stockout * 100.0 / by_wh[STATUS_ORDER].sum(axis=1)).round(2)
    by_wh["overstock_pct"] = (by_wh.Overstock * 100.0 / by_wh[STATUS_ORDER].sum(axis=1)).round(2)
    util_latest = u[u.month == u.month.max()].drop(columns=["month"])
    risk = ne[ne.expiry_bucket.isin(["0-30 days", "31-60 days", "61-90 days"])]
    ne_bucket = ne.groupby(["expiry_bucket", "bucket_order"], as_index=False)[["lots", "packs", "value_cost_usd", "value_wholesale_usd"]].sum().sort_values("bucket_order").drop(columns=["bucket_order"])
    matrix = (risk.pivot_table(index=["generic_name", "therapeutic_class", "cold_chain_flag"], columns="expiry_bucket", values="value_cost_usd", aggfunc="sum", fill_value=0)
              .reindex(columns=["0-30 days", "31-60 days", "61-90 days"], fill_value=0).reset_index())
    matrix["total_90d_usd"] = matrix[["0-30 days", "31-60 days", "61-90 days"]].sum(axis=1).round(2)
    matrix = matrix.sort_values("total_90d_usd", ascending=False)
    ne_wh = risk.groupby("warehouse_id", as_index=False)[["lots", "packs", "value_cost_usd"]].sum()
    top_fefo = F["ier_fefo_medicine"].head(30)

    latest = hist.iloc[-1]
    readme = pd.DataFrame({"Item": ["Project", "Mart", "Refresh number", "Refreshed at (UTC)", "Source", "Sheets", "Stock status",
                                    "Near-expiry", "FEFO", "Limits"], "Description": [
        "Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI (Narin Nadeem 29167, Ayesha Salahuddin 29157)",
        "Phase 2: Inventory, Expiry and Replenishment (IER) - BI layer",
        str(latest["refresh_no"]), str(latest["refreshed_at"]),
        "DuckDB star schema (Fact_InventorySnapshot, Fact_StockCoverDaily, Fact_ManufacturingBatch, Fact_DeliveryLine, Dim_*) -> Airflow task publish_ier_bi_tables -> Postgres schema bi -> Grafana + this file",
        "Metric_Definitions, Refresh_History, Status_ByWarehouse, Stock_Status, Utilisation_Latest, Utilisation_Monthly, Status_Trend, NearExpiry_ByBucket, NearExpiry_Matrix, NearExpiry_ByWarehouse, Expiry_Trend, FEFO_ByWarehouse, FEFO_ByMedicine, FEFO_Monthly, Supply_Monthly, BI_Data_Dictionary",
        "Per warehouse x medicine pair on the latest snapshot day: Stockout (cover 0), Critical (< 0.5 x safety stock days), Low (< 1 x), Healthy (1 to 3 x), Overstock (> 3 x or stock with no shipment in 30 days), Inactive (no stock, no demand; excluded). Cover = stock / (packs shipped in last 30 days / 30).",
        "Buckets 0-30, 31-60, 61-90 days to expiry on the latest day; value = closing packs x unit manufacturing cost valid on that date (SCD2 point-in-time join).",
        "FEFO compliance = snapshots flagged Y / all snapshots, last 90 days. All warehouses are close to each other, so breaches are systemic.",
        LIMITS_NOTE + " Targets are assumptions: " + str(TARGETS)]})
    dd = pd.DataFrame([(t, c, typ, desc) for t, cols in SPEC.items() for c, typ, desc in cols], columns=["bi_table", "column", "type", "description"])
    metric_df = pd.DataFrame(METRICS, columns=["metric", "definition", "unit_and_grain", "time_rule", "target", "exclusions", "owner_and_refresh"])
    sheets = {"README": readme, "Metric_Definitions": metric_df, "Refresh_History": hist, "Status_ByWarehouse": by_wh, "Stock_Status": ss,
              "Utilisation_Latest": util_latest, "Utilisation_Monthly": u, "Status_Trend": F["ier_status_trend"],
              "NearExpiry_ByBucket": ne_bucket, "NearExpiry_Matrix": matrix, "NearExpiry_ByWarehouse": ne_wh, "Expiry_Trend": F["ier_expiry_trend"],
              "FEFO_ByWarehouse": F["ier_fefo_warehouse"], "FEFO_ByMedicine": top_fefo, "FEFO_Monthly": F["ier_fefo_monthly"],
              "Supply_Monthly": F["ier_supply_monthly"], "BI_Data_Dictionary": dd}

    def col(df, name):
        return list(df.columns).index(name) + 1

    def chart(kind, title, ws, df, ycols, xcol, anchor, horizontal=False, stacked=False, w=17, hgt=8.5):
        c = LineChart() if kind == "line" else BarChart()
        if kind == "bar" and horizontal:
            c.type = "bar"
        if stacked:
            c.grouping, c.overlap = "stacked", 100
        c.title, c.width, c.height = title, w, hgt
        last = len(df) + 1
        for y in ycols:
            c.add_data(Reference(ws, min_col=col(df, y), min_row=1, max_row=last), titles_from_data=True)
        c.set_categories(Reference(ws, min_col=col(df, xcol), min_row=2, max_row=last))
        ws.add_chart(c, anchor)

    with pd.ExcelWriter(path, engine="openpyxl", datetime_format="yyyy-mm-dd", date_format="yyyy-mm-dd") as xw:
        for name, df in sheets.items():
            df.to_excel(xw, sheet_name=name, index=False)
        wb = xw.book
        for ws in wb.worksheets:
            for c in ws[1]:
                c.font, c.alignment = Font(bold=True, color="FFFFFF"), Alignment(horizontal="center")
                c.fill = PatternFill("solid", fgColor="1F4E78")
            for cc in ws.columns:
                wd = max(len(str(c.value)) if c.value is not None else 0 for c in cc[:80])
                ws.column_dimensions[cc[0].column_letter].width = min(max(12, wd + 2), 30)
            ws.freeze_panes = "A2"
        wb["README"].column_dimensions["B"].width = 130
        wb["BI_Data_Dictionary"].column_dimensions["D"].width = 80
        for r in wb["README"].iter_rows(min_row=2):
            r[1].alignment = Alignment(wrap_text=True, vertical="top")

        chart("bar", "Stock status by warehouse (pairs, latest day)", wb["Status_ByWarehouse"], by_wh, STATUS_ORDER, "warehouse_id", "K2", stacked=True)
        chart("bar", "Warehouse utilisation % (latest month-end)", wb["Utilisation_Latest"], util_latest, ["utilisation_pct"], "warehouse_id", "H2", w=13)
        chart("bar", "Value at risk by days to expiry (USD)", wb["NearExpiry_ByBucket"], ne_bucket, ["value_cost_usd"], "expiry_bucket", "H2", w=13)
        chart("bar", "Value expiring within 90 days by warehouse (USD)", wb["NearExpiry_ByWarehouse"], ne_wh, ["value_cost_usd"], "warehouse_id", "G2", w=13)
        chart("bar", "FEFO compliance % by warehouse (last 90 days)", wb["FEFO_ByWarehouse"], F["ier_fefo_warehouse"], ["fefo_pct"], "warehouse_id", "L2", w=13)
        chart("line", "Stockout pairs per IER refresh", wb["Refresh_History"], hist, ["stockout_pairs", "overstock_pairs"], "refresh_no", "AA2", w=13)
    return path


def export_excel_only():
    """Rebuild only the Excel file from the current mart + stored refresh history (no new refresh row)."""
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        F = build_frames(con)
    finally:
        con.close()
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        hist = pd.read_sql(f"SELECT * FROM {SCHEMA}.ier_refresh_history ORDER BY refresh_no", conn)
    finally:
        conn.close()
    print("Excel   :", export_excel(F, hist))


def run_ier_bi_layer():
    print("=" * 65)
    print("BUILDING IER BI LAYER (DuckDB star schema -> Postgres schema bi + Excel)")
    print("=" * 65)
    t0 = time.time()
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        F = build_frames(con)
    finally:
        con.close()
    for t, df in F.items():
        print(f"  {t:<26}: {len(df):>6,} rows")

    # reconciliation checks (printed as evidence for the report)
    ss, ne, h = F["ier_stock_status"], F["ier_near_expiry"], F["ier_refresh_history"].iloc[0]
    print(f"  check: pairs by status add up to all pairs: {int(ss.shape[0])} rows, active {int(h.active_pairs)} "
          f"(stockout {int(h.stockout_pairs)}, critical {int(h.critical_pairs)}, overstock {int(h.overstock_pairs)}, "
          f"of which dormant {int(h.dormant_pairs)})")
    print(f"  check: stock packs in status table {int(ss.stock_packs.sum()):,} vs near-expiry table (all buckets) {int(ne.packs.sum()):,} "
          f"-> {'OK' if int(ss.stock_packs.sum()) == int(ne.packs.sum()) else 'MISMATCH'}")
    print(f"  position date {h.data_to} | stock value at cost ${h.total_stock_value_usd:,.0f} | "
          f"expiring <= 90 days ${h.near90_value_usd:,.0f} ({h.near90_pct}% of stock value) | FEFO 90d {h.fefo_pct_90d}%")

    hist = write_postgres(F)
    print(f"  Postgres: schema {SCHEMA} written, refresh number {int(hist.refresh_no.iloc[-1])}")
    xlsx = export_excel(F, hist)
    print(f"  Excel   : {xlsx}")
    print(f"Done in {time.time() - t0:.1f} s")


if __name__ == "__main__":
    import sys
    if "--excel-only" in sys.argv:
        export_excel_only()
    else:
        run_ier_bi_layer()
