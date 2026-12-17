"""
BI layer of the All Integrated (AI) mart (Phase 4 / Milestone 5).

Reads the DuckDB AI facts (read-only), writes Postgres schema bi tables for Grafana and exports Milestone.5.AI.BI.Excel.xlsx.
Snapshot tables are dropped and recreated at every run; bi.ai_refresh_history is append-only (one row per refresh, used for 'change vs previous refresh').
It also creates the operations tables (SLA log, gate log, generator status) if they do not exist yet, so the unified DE dashboard never shows an error.

Run by hand:  python scripts\\build_ai_bi_layer.py [--excel-only | --init-ops]
"""
import os
import sys
import time
from datetime import datetime, timezone

import duckdb
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
EXCEL_PATH = os.path.join(BASE_DIR, "data", "bi_exports", "Milestone.5.AI.BI.Excel.xlsx")
IN_DOCKER = os.path.exists("/.dockerenv")
DB_CONFIG = {"host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
             "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)), "dbname": "staging", "user": "dwh", "password": "dwh123"}
SCHEMA = "bi"

# Targets are OUR assumptions (the data set has no targets). Change here, then run generate_grafana_ai_dashboards.py.
TARGETS = {"near_expiry_max_pct": 2.0, "stockout_max_pct": 10.0, "high_risk_max_pct": 10.0, "service_level_min_pct": 95.0, "unfulfilled_max_pct": 5.0,
           "supply_demand_min_pct": 90.0, "supply_demand_max_pct": 125.0}

METRICS = [
    ("Supply / demand ratio", "Packs received in the warehouses (delivery lines, by dispatch month) / demand packs x 100. Demand = pharmacy sales packs + hospital consumed packs", "Percent; all medicines, last 12 months of the mart",
     "Last 12 months", "90% to 125% (assumed)", "Sales and hospital demand are added because both are packs leaving the supply chain; the generated data does not reconcile them (supply is about 1.3 to 1.5 times demand)", "Data engineering; every DAG run"),
    ("Stock value", "Closing stock packs x unit manufacturing cost valid on the snapshot date (SCD2), on the last snapshot day of the latest month, all warehouses", "USD; warehouse x medicine", "Last snapshot day of the latest month", "n/a",
     "Quarantined and depleted lots have no stock value", "Data engineering; every DAG run"),
    ("Near-expiry share of stock value", "Value of stock that expires within 90 days / stock value x 100, on the last snapshot day of the latest month", "Percent; all warehouses", "Latest month", "<= 2% (assumed)",
     "Only lots with stock on hand", "Data engineering; every DAG run"),
    ("Stockout share of active pairs", "Warehouse x medicine pairs whose cover status is Stockout / pairs that have a stock status (not 'No stock data') x 100, last snapshot day of the latest month", "Percent; warehouse x medicine",
     "Latest month", "<= 10% (assumed)", "Pairs with no stock and no demand are not active", "Data engineering; every DAG run"),
    ("High-risk share of active pairs", "Pairs with RiskBand High (risk score 6 or more) / active pairs x 100. Risk score = stock points (Stockout 3, Critical or Low 2, Overstock 1) + supply balance (Shortfall 2) + cold chain (Confirmed alert 3, Possible exposure 1) + expiry (Near expiry 2)",
     "Percent; warehouse x medicine", "Latest month", "<= 10% (assumed)", "Months without sensor data have no cold chain points (label 'No sensor data')", "Data engineering; every DAG run"),
    ("Lots with a confirmed alert", "Lots started in the window with a storage breach in their OWN zone (Direct sensor) or a shock on the inbound shipment / lots started x 100", "Percent; warehouse lot",
     "Last 12 months that have sensor data", "n/a", "Lots without an own-zone sensor are not counted (see Possible exposure); months after the last sensor reading are left out", "Data engineering; every DAG run"),
    ("Hospital service level", "Average of the source field ServiceLevelPct over hospital x medicine x month records", "Percent; hospital demand record", "Last 12 months", ">= 95% (assumed)",
     "Hospital demand records only (pharmacy sales have no service level)", "Data engineering; every DAG run"),
    ("Unfulfilled hospital demand", "Unfulfilled packs / requested packs x 100 (sum over the 12 months)", "Percent; hospital demand record", "Last 12 months", "<= 5% (assumed)",
     "Served by the warehouse that the bridge Dim_HospitalServing assigns (same state, else same census region)", "Data engineering; every DAG run"),
    ("Days of cover (end of month)", "Closing stock packs / (demand packs of the month / days in the month)", "Days; medicine", "Month", "n/a", "Months with no demand have no value", "Data engineering; every DAG run"),
    ("Change vs previous refresh", "Value after the latest BI refresh minus value after the refresh before it", "Same unit as the KPI", "Between two consecutive DAG runs", "n/a", "First refresh has no previous value", "BI layer"),
]
LIMITS_NOTE = ("The AI mart sits on top of the Phase 1, 2 and 3 marts. Everything after 2025-12 comes from our oversampling generators, so step changes come from the generators, not from business performance. "
               "Months without sensor data are shown as 'No sensor data', never as 'Clean'. Hospital demand is attached to a warehouse through an assumed bridge (same state, else same census region). Targets are assumptions.")

DESC = {
    "year_month": "Month (YYYY-MM)", "month_key": "Month key YYYYMM", "demand_packs": "Pharmacy sales packs + hospital consumed packs", "sales_packs": "Pharmacy sales packs", "hospital_consumed_packs": "Packs consumed by hospitals",
    "supply_packs": "Packs received in warehouses (delivery lines by dispatch month)", "released_packs": "Packs released by the plants", "gap_packs": "Supply minus demand, packs", "supply_demand_ratio_pct": "Supply / demand x 100",
    "closing_stock_packs": "Closing stock on the last snapshot day of the month, packs", "stock_value_usd": "Stock value at cost, USD", "near_expiry_usd": "Stock value expiring within 90 days, USD", "near_expiry_pct": "Near-expiry value / stock value x 100",
    "days_of_cover_end": "Closing stock / daily demand of the month", "lots_started": "Lots whose first warehouse day is in the month", "lots_confirmed_alert": "Lots with an own-zone breach or a transit shock", "confirmed_alert_pct": "Confirmed alert lots / lots started x 100",
    "has_sensor_data": "1 if sensor readings exist in the month", "service_level_pct": "Average hospital service level, percent", "unfulfilled_pct": "Unfulfilled / requested hospital packs x 100",
    "pairs_active": "Warehouse x medicine pairs with a stock status", "high_risk_pairs": "Pairs with RiskBand High", "high_risk_pct": "High-risk pairs / active pairs x 100", "avg_risk_score": "Average risk score of active pairs",
    "warehouse_id": "Warehouse", "stock_status": "Stockout, Critical or Low, Healthy, Overstock or No stock data", "pairs": "Warehouse x medicine pairs", "cold_chain_risk": "Confirmed alert, Possible exposure, Clean or No sensor data",
    "risk_band": "High, Medium or Low", "city": "Warehouse city", "state": "Warehouse state", "near_expiry_value_usd": "Near-expiry value, USD", "stockout_pairs": "Pairs in Stockout", "overstock_pairs": "Pairs in Overstock",
    "inbound_packs_12m": "Packs received, last 12 months", "outbound_packs_12m": "Packs shipped out, last 12 months", "flow_ratio_pct": "Inbound / outbound x 100", "served_consumed_12m": "Hospital packs consumed (served hospitals), 12 months",
    "served_unfulfilled_12m": "Unfulfilled hospital packs, 12 months", "served_requested_12m": "Requested hospital packs, 12 months", "lots_started_12m": "Lots started in the sensor window", "lots_confirmed_12m": "Confirmed alert lots in the sensor window",
    "status": "On target or Below target (high-risk share against the target)", "medicine_id": "Medicine", "generic_name": "Generic name", "risk_score": "Risk points (0 to 10)", "supply_balance": "Shortfall, Balanced, Surplus or No demand",
    "expiry_risk": "Near expiry or OK", "demand_12m": "Demand packs, last 12 months", "supply_12m": "Supply packs, last 12 months", "gap_12m": "Supply minus demand, 12 months", "gap_pct": "Gap / demand x 100", "direction": "Surplus or Shortfall",
    "hospitals_served": "Hospitals assigned to the warehouse", "forecast_12m": "Forecast demand packs, 12 months", "consumed_12m": "Consumed packs, 12 months", "unfulfilled_12m": "Unfulfilled packs, 12 months", "hospital_id": "Hospital",
    "hospital_name": "Hospital name", "serving_warehouse": "Warehouse assigned by Dim_HospitalServing", "link_rule": "SameState, SameRegion or Default", "avg_service_level_pct": "Average service level of the hospital, 12 months",
    "phase": "Phase of the mart", "fact_table": "Fact table", "grain": "Grain of the fact", "rows": "Rows", "first_date": "First date covered", "last_date": "Last date covered",
    "refresh_no": "Refresh number (1 = first AI refresh)", "refreshed_at": "UTC time of the refresh", "data_to": "Last month of the AI mart (month end)", "cold_chain_to": "Last month with sensor data", "medicines": "Medicines in the mart",
    "demand_12m_packs": "Demand packs, last 12 months", "supply_12m_packs": "Supply packs, last 12 months", "stockout_pct": "Stockout pairs / active pairs x 100", "confirmed_lots_12m": "Confirmed alert lots in the sensor window",
    "confirmed_alert_pct_12m": "Confirmed alert lots / lots started, sensor window", "unfulfilled_pct_12m": "Unfulfilled / requested hospital packs, 12 months", "service_level_pct_12m": "Average hospital service level, 12 months",
}
HISTORY_COLS = ["refresh_no", "refreshed_at", "data_to", "cold_chain_to", "medicines", "pairs_active", "demand_12m_packs", "supply_12m_packs", "supply_demand_ratio_pct", "stock_value_usd", "near_expiry_pct", "stockout_pct",
                "high_risk_pct", "avg_risk_score", "confirmed_lots_12m", "confirmed_alert_pct_12m", "service_level_pct_12m", "unfulfilled_pct_12m"]
HISTORY_TYPES = {"refresh_no": "INT", "refreshed_at": "TIMESTAMP", "data_to": "DATE", "cold_chain_to": "DATE", "medicines": "INT", "pairs_active": "INT", "demand_12m_packs": "BIGINT", "supply_12m_packs": "BIGINT",
                 "stock_value_usd": "NUMERIC(16,0)", "confirmed_lots_12m": "INT"}
FACTS = [("Phase 1 SDI", "Fact_Sales", "pharmacy sales transaction", "DateKey"), ("Phase 1 SDI", "Fact_HospitalDemand", "hospital x medicine x month", "DateKey"),
         ("Phase 2 IER", "Fact_ManufacturingBatch", "production batch", "ReleaseDateKey"), ("Phase 2 IER", "Fact_DeliveryLine", "shipment line", "DispatchDateKey"),
         ("Phase 2 IER", "Fact_InventorySnapshot", "lot x day", "SnapshotDateKey"), ("Phase 2 IER", "Fact_StockCoverDaily", "warehouse x medicine x day", "SnapshotDateKey"),
         ("Phase 3 EET", "Fact_SensorReading", "sensor reading", "EventDateKey"), ("Phase 3 EET", "Fact_ThermalExposureHourly", "device x hour", "EventDateKey"),
         ("Phase 3 EET", "Fact_ShipmentTrace", "shipment", "DispatchDateKey"), ("Phase 3 EET", "Fact_LotTrace", "warehouse lot", "FirstSnapshotDateKey"),
         ("Phase 4 AI", "Fact_Enterprise360_Monthly", "medicine x month", "MonthEndDateKey"), ("Phase 4 AI", "Fact_Inventory360_WarehouseMonthly", "warehouse x medicine x month", "MonthEndDateKey")]


def _q(con, sql):
    return con.execute(sql).df()


def build_frames(con):
    F = {}
    last_m = con.execute("SELECT MAX(MonthKey) FROM Dim_Month").fetchone()[0]
    sens_to = con.execute("SELECT MAX(MonthKey) FROM Fact_Enterprise360_Monthly WHERE HasSensorData = 1").fetchone()[0]
    W12 = "(SELECT MonthKey FROM Dim_Month ORDER BY MonthKey DESC LIMIT 12)"
    WS = f"(SELECT MonthKey FROM Dim_Month WHERE MonthKey <= {sens_to} ORDER BY MonthKey DESC LIMIT 12)" if sens_to else "(SELECT MonthKey FROM Dim_Month WHERE 1 = 0)"

    F["ai_monthly"] = _q(con, """
        SELECT d.YearMonth AS year_month, d.MonthKey AS month_key, SUM(f.DemandPacks) AS demand_packs, SUM(f.SalesPacks) AS sales_packs, SUM(f.HospitalConsumedPacks) AS hospital_consumed_packs,
               SUM(f.ReceivedPacks) AS supply_packs, SUM(f.ReleasedPacks) AS released_packs, SUM(f.SupplyDemandGapPacks) AS gap_packs,
               ROUND(100.0 * SUM(f.ReceivedPacks) / NULLIF(SUM(f.DemandPacks), 0), 1) AS supply_demand_ratio_pct, SUM(f.ClosingStockPacks) AS closing_stock_packs,
               ROUND(SUM(f.StockValueCostUSD), 0) AS stock_value_usd, ROUND(SUM(f.NearExpiryValue90USD), 0) AS near_expiry_usd,
               ROUND(100.0 * SUM(f.NearExpiryValue90USD) / NULLIF(SUM(f.StockValueCostUSD), 0), 3) AS near_expiry_pct,
               ROUND(SUM(f.ClosingStockPacks) / NULLIF(SUM(f.DemandPacks) * 1.0 / MAX(d.DaysInMonth), 0), 1) AS days_of_cover_end,
               SUM(f.LotsStarted) AS lots_started, SUM(f.LotsConfirmedAlert) AS lots_confirmed_alert,
               ROUND(100.0 * SUM(f.LotsConfirmedAlert) / NULLIF(SUM(f.LotsStarted), 0), 2) AS confirmed_alert_pct, MAX(f.HasSensorData) AS has_sensor_data,
               ROUND(AVG(f.AvgServiceLevelPct), 2) AS service_level_pct,
               ROUND(100.0 * SUM(f.HospitalUnfulfilledPacks) / NULLIF(SUM(f.HospitalRequestedPacks), 0), 2) AS unfulfilled_pct
        FROM Fact_Enterprise360_Monthly f JOIN Dim_Month d ON d.MonthKey = f.MonthKey GROUP BY d.YearMonth, d.MonthKey ORDER BY d.MonthKey""")

    F["ai_risk_trend"] = _q(con, """
        SELECT d.YearMonth AS year_month, COUNT(*) FILTER (WHERE r.StockStatus <> 'No stock data') AS pairs_active,
               COUNT(*) FILTER (WHERE r.StockStatus <> 'No stock data' AND r.RiskBand = 'High') AS high_risk_pairs,
               ROUND(100.0 * COUNT(*) FILTER (WHERE r.StockStatus <> 'No stock data' AND r.RiskBand = 'High') / NULLIF(COUNT(*) FILTER (WHERE r.StockStatus <> 'No stock data'), 0), 2) AS high_risk_pct,
               ROUND(AVG(r.RiskScore) FILTER (WHERE r.StockStatus <> 'No stock data'), 2) AS avg_risk_score
        FROM Fact_Inventory360_WarehouseMonthly f JOIN Dim_Month d ON d.MonthKey = f.MonthKey JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey GROUP BY d.YearMonth, d.MonthKey ORDER BY d.MonthKey""")

    F["ai_stock_status"] = _q(con, f"""
        SELECT w.WarehouseID AS warehouse_id, r.StockStatus AS stock_status, COUNT(*) AS pairs
        FROM Fact_Inventory360_WarehouseMonthly f JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey
        WHERE f.MonthKey = {last_m} GROUP BY 1, 2 ORDER BY 1, 2""")
    F["ai_risk_matrix"] = _q(con, f"""
        SELECT r.StockStatus AS stock_status, r.ColdChainRisk AS cold_chain_risk, r.RiskBand AS risk_band, COUNT(*) AS pairs
        FROM Fact_Inventory360_WarehouseMonthly f JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey
        WHERE f.MonthKey = {last_m} AND r.StockStatus <> 'No stock data' GROUP BY 1, 2, 3 ORDER BY pairs DESC, 1, 2""")

    F["ai_risk_band_wh"] = _q(con, f"""
        SELECT w.WarehouseID AS warehouse_id, r.RiskBand AS risk_band, COUNT(*) AS pairs
        FROM Fact_Inventory360_WarehouseMonthly f JOIN Dim_Warehouse w ON w.WarehouseKey = f.WarehouseKey JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey
        WHERE f.MonthKey = {last_m} AND r.StockStatus <> 'No stock data' GROUP BY 1, 2 ORDER BY 1, 2""")

    F["ai_warehouse_scorecard"] = _q(con, f"""
        WITH lat AS (SELECT f.WarehouseKey, SUM(f.StockValueCostUSD) AS sv, SUM(f.NearExpiryValue90USD) AS ne,
                            COUNT(*) FILTER (WHERE r.StockStatus <> 'No stock data') AS act, COUNT(*) FILTER (WHERE r.StockStatus = 'Stockout') AS so,
                            COUNT(*) FILTER (WHERE r.StockStatus = 'Overstock') AS ov, COUNT(*) FILTER (WHERE r.StockStatus <> 'No stock data' AND r.RiskBand = 'High') AS hi
                     FROM Fact_Inventory360_WarehouseMonthly f JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey WHERE f.MonthKey = {last_m} GROUP BY 1),
        y AS (SELECT WarehouseKey, SUM(ReceivedPacks) AS inb, SUM(OutboundPacks) AS outb FROM Fact_Inventory360_WarehouseMonthly WHERE MonthKey IN {W12} GROUP BY 1),
        hy AS (SELECT s.ServingWarehouseKey AS WarehouseKey, SUM(h.RequestedQuantityPacks) AS req, SUM(h.ConsumedQuantityPacks) AS cons, SUM(h.UnfulfilledDemandPacks) AS unf
               FROM Fact_HospitalDemand h JOIN Dim_Calendar c ON c.DateKey = h.DateKey JOIN Dim_HospitalServing s ON s.HospitalID = h.HospitalID WHERE c.Year * 100 + c.Month IN {W12} GROUP BY 1),
        c AS (SELECT WarehouseKey, SUM(LotsStarted) AS ls, SUM(LotsConfirmedAlert) AS lc FROM Fact_Inventory360_WarehouseMonthly WHERE MonthKey IN {WS} GROUP BY 1)
        SELECT w.WarehouseID AS warehouse_id, w.City AS city, w.State AS state, ROUND(lat.sv, 0) AS stock_value_usd, ROUND(lat.ne, 0) AS near_expiry_value_usd,
               ROUND(100.0 * lat.ne / NULLIF(lat.sv, 0), 3) AS near_expiry_pct, lat.act AS pairs_active, lat.so AS stockout_pairs, lat.ov AS overstock_pairs,
               y.inb AS inbound_packs_12m, y.outb AS outbound_packs_12m, ROUND(100.0 * y.inb / NULLIF(y.outb, 0), 1) AS flow_ratio_pct,
               hy.cons AS served_consumed_12m, hy.unf AS served_unfulfilled_12m, ROUND(100.0 * hy.unf / NULLIF(hy.req, 0), 2) AS unfulfilled_pct,
               COALESCE(c.ls, 0) AS lots_started_12m, COALESCE(c.lc, 0) AS lots_confirmed_12m, lat.hi AS high_risk_pairs, ROUND(100.0 * lat.hi / NULLIF(lat.act, 0), 2) AS high_risk_pct
        FROM Dim_Warehouse w LEFT JOIN lat ON lat.WarehouseKey = w.WarehouseKey LEFT JOIN y ON y.WarehouseKey = w.WarehouseKey LEFT JOIN hy ON hy.WarehouseKey = w.WarehouseKey LEFT JOIN c ON c.WarehouseKey = w.WarehouseKey ORDER BY w.WarehouseID""")
    sc = F["ai_warehouse_scorecard"]
    sc["status"] = ["\u25B2 On target" if (h is not None and h == h and h <= TARGETS["high_risk_max_pct"]) else "\u25BC Below target" for h in sc["high_risk_pct"]]

    F["ai_medicine_risk_top"] = _q(con, f"""
        SELECT m.MedicineID AS medicine_id, m.GenericName AS generic_name, r.RiskScore AS risk_score, r.RiskBand AS risk_band, r.StockStatus AS stock_status, r.SupplyBalance AS supply_balance,
               r.ColdChainRisk AS cold_chain_risk, r.ExpiryRisk AS expiry_risk, f.DemandPacks AS demand_packs, f.ReceivedPacks AS supply_packs, f.ClosingStockPacks AS closing_stock_packs, f.DaysOfCoverEnd AS days_of_cover_end
        FROM Fact_Enterprise360_Monthly f JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey
        WHERE f.MonthKey = {last_m} ORDER BY r.RiskScore DESC, f.DemandPacks DESC, m.MedicineID LIMIT 15""")

    gap = _q(con, f"""
        SELECT f.MedicineID AS medicine_id, MAX(m.GenericName) AS generic_name, SUM(f.DemandPacks) AS demand_12m, SUM(f.ReceivedPacks) AS supply_12m, SUM(f.SupplyDemandGapPacks) AS gap_12m,
               ROUND(100.0 * SUM(f.SupplyDemandGapPacks) / NULLIF(SUM(f.DemandPacks), 0), 1) AS gap_pct
        FROM Fact_Enterprise360_Monthly f JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK WHERE f.MonthKey IN {W12} GROUP BY f.MedicineID""")
    top_sur = gap[gap.gap_12m > 0].sort_values("gap_12m", ascending=False).head(5).assign(direction="Surplus")
    top_sho = gap[gap.gap_12m < 0].sort_values("gap_12m").head(5).assign(direction="Shortfall")
    gp = pd.concat([top_sho, top_sur], ignore_index=True)
    F["ai_gap_top"] = gp[["direction", "medicine_id", "generic_name", "demand_12m", "supply_12m", "gap_12m", "gap_pct"]] if len(gp) else gap.head(0).assign(direction="")[["direction", "medicine_id", "generic_name", "demand_12m", "supply_12m", "gap_12m", "gap_pct"]]

    F["ai_service_by_wh"] = _q(con, f"""
        SELECT w.WarehouseID AS warehouse_id, (SELECT COUNT(*) FROM Dim_HospitalServing s WHERE s.ServingWarehouseKey = w.WarehouseKey) AS hospitals_served,
               COALESCE(SUM(h.ForecastDemandPacks), 0) AS forecast_12m, COALESCE(SUM(h.ConsumedQuantityPacks), 0) AS consumed_12m, COALESCE(SUM(h.UnfulfilledDemandPacks), 0) AS unfulfilled_12m,
               ROUND(100.0 * SUM(h.UnfulfilledDemandPacks) / NULLIF(SUM(h.RequestedQuantityPacks), 0), 2) AS unfulfilled_pct
        FROM Dim_Warehouse w
        LEFT JOIN Dim_HospitalServing s ON s.ServingWarehouseKey = w.WarehouseKey
        LEFT JOIN (SELECT h.*, c.Year * 100 + c.Month AS mk FROM Fact_HospitalDemand h JOIN Dim_Calendar c ON c.DateKey = h.DateKey) h ON h.HospitalID = s.HospitalID AND h.mk IN {W12}
        GROUP BY w.WarehouseID, w.WarehouseKey ORDER BY w.WarehouseID""")
    F["ai_hospital_service"] = _q(con, f"""
        SELECT s.HospitalID AS hospital_id, s.HospitalName AS hospital_name, s.State AS state, s.ServingWarehouseID AS serving_warehouse, s.LinkRule AS link_rule,
               COALESCE(SUM(h.ForecastDemandPacks), 0) AS forecast_12m, COALESCE(SUM(h.ConsumedQuantityPacks), 0) AS consumed_12m, COALESCE(SUM(h.UnfulfilledDemandPacks), 0) AS unfulfilled_12m,
               ROUND(100.0 * SUM(h.UnfulfilledDemandPacks) / NULLIF(SUM(h.RequestedQuantityPacks), 0), 2) AS unfulfilled_pct, ROUND(AVG(h.ServiceLevelPct), 2) AS avg_service_level_pct
        FROM Dim_HospitalServing s LEFT JOIN (SELECT h.*, c.Year * 100 + c.Month AS mk FROM Fact_HospitalDemand h JOIN Dim_Calendar c ON c.DateKey = h.DateKey) h
             ON h.HospitalID = s.HospitalID AND h.mk IN {W12} GROUP BY 1, 2, 3, 4, 5 ORDER BY unfulfilled_pct DESC NULLS LAST, 1""")

    cov = []
    for phase, fact, grain, dcol in FACTS:
        r = con.execute(f"SELECT COUNT(*), MIN(c.FullDate), MAX(c.FullDate) FROM {fact} f JOIN Dim_Calendar c ON c.DateKey = f.{dcol}").fetchone()
        cov.append((phase, fact, grain, r[0], r[1], r[2]))
    F["ai_mart_coverage"] = pd.DataFrame(cov, columns=["phase", "fact_table", "grain", "rows", "first_date", "last_date"])

    # ---- refresh history row (12-month windows end at the last horizon month; the cold chain window ends at the last sensor month)
    m = F["ai_monthly"]
    last12 = m.tail(12)
    lat = m.iloc[-1]
    stat = con.execute(f"""SELECT COUNT(*) FILTER (WHERE r.StockStatus <> 'No stock data'), COUNT(*) FILTER (WHERE r.StockStatus = 'Stockout'),
                                  COUNT(*) FILTER (WHERE r.StockStatus <> 'No stock data' AND r.RiskBand = 'High'), AVG(r.RiskScore) FILTER (WHERE r.StockStatus <> 'No stock data')
                           FROM Fact_Inventory360_WarehouseMonthly f JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey WHERE f.MonthKey = {last_m}""").fetchone()
    ws = m[m.month_key <= (sens_to or 0)].tail(12)
    unf12 = float(con.execute(f"SELECT ROUND(100.0 * SUM(HospitalUnfulfilledPacks) / NULLIF(SUM(HospitalRequestedPacks), 0), 2) FROM Fact_Enterprise360_Monthly WHERE MonthKey IN {W12}").fetchone()[0] or 0)
    ym_to = lambda ym: datetime.strptime(str(ym), "%Y-%m")
    month_end = lambda ym: (pd.Timestamp(ym_to(ym)) + pd.offsets.MonthEnd(0)).date()
    h = dict(refresh_no=1, refreshed_at=datetime.now(timezone.utc).replace(tzinfo=None), data_to=month_end(lat.year_month),
             cold_chain_to=month_end(ws.iloc[-1].year_month) if len(ws) else None, medicines=int(con.execute("SELECT COUNT(DISTINCT MedicineID) FROM Dim_Medicine").fetchone()[0]),
             pairs_active=int(stat[0]), demand_12m_packs=int(last12.demand_packs.sum()), supply_12m_packs=int(last12.supply_packs.sum()),
             supply_demand_ratio_pct=round(100.0 * last12.supply_packs.sum() / max(last12.demand_packs.sum(), 1), 1), stock_value_usd=float(lat.stock_value_usd), near_expiry_pct=float(lat.near_expiry_pct or 0),
             stockout_pct=round(100.0 * stat[1] / stat[0], 2) if stat[0] else 0.0, high_risk_pct=round(100.0 * stat[2] / stat[0], 2) if stat[0] else 0.0, avg_risk_score=round(float(stat[3] or 0), 2),
             confirmed_lots_12m=int(ws.lots_confirmed_alert.sum()) if len(ws) else 0,
             confirmed_alert_pct_12m=round(100.0 * ws.lots_confirmed_alert.sum() / max(ws.lots_started.sum(), 1), 2) if len(ws) else 0.0,
             service_level_pct_12m=round(float(last12.service_level_pct.mean()), 2), unfulfilled_pct_12m=unf12)
    F["ai_refresh_history"] = pd.DataFrame([h])[HISTORY_COLS]
    return F


def _pgtype(s):
    k = str(s.dtype)
    if k.startswith("int"):
        return "BIGINT"
    if k.startswith("float"):
        return "NUMERIC"
    if k.startswith("bool"):
        return "BOOLEAN"
    if "datetime" in k:
        return "TIMESTAMP"
    if len(s.dropna()) and hasattr(s.dropna().iloc[0], "isoformat") and not isinstance(s.dropna().iloc[0], str):
        return "DATE"
    return "TEXT"


def _rows(df, cols):
    d = df[cols].astype(object).where(df[cols].notna(), None)
    return [tuple(r) for r in d.itertuples(index=False, name=None)]


def _ops_ddl():
    ddl = []
    try:
        from master_support import DDL as d1
        ddl.append(d1)
    except Exception:
        try:
            from scripts.master_support import DDL as d1
            ddl.append(d1)
        except Exception as exc:
            print(f"  [warn] master_support DDL not found: {exc}")
    try:
        from generate_realtime import DDL as d2
        ddl.append(d2)
    except Exception:
        try:
            from scripts.generate_realtime import DDL as d2
            ddl.append(d2)
        except Exception as exc:
            print(f"  [warn] generate_realtime DDL not found: {exc}")
    return ddl


def ensure_ops_tables():
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            for d in _ops_ddl():
                cur.execute(d)
    finally:
        conn.close()


def write_postgres(F):
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
            snaps = [t for t in F if t != "ai_refresh_history"]
            for t in snaps:
                cur.execute(f"DROP TABLE IF EXISTS {SCHEMA}.{t}")
                cols = list(F[t].columns)
                cur.execute(f"CREATE TABLE {SCHEMA}.{t} (" + ", ".join(f"{c} {_pgtype(F[t][c])}" for c in cols) + ")")
                if len(F[t]):
                    execute_values(cur, f"INSERT INTO {SCHEMA}.{t} ({', '.join(cols)}) VALUES %s", _rows(F[t], cols), page_size=2000)
            cur.execute(f"CREATE TABLE IF NOT EXISTS {SCHEMA}.ai_refresh_history (" + ", ".join(f"{c} {HISTORY_TYPES.get(c, 'NUMERIC(14,3)')}" for c in HISTORY_COLS) + ")")
            for c in HISTORY_COLS:
                cur.execute(f"ALTER TABLE {SCHEMA}.ai_refresh_history ADD COLUMN IF NOT EXISTS {c} {HISTORY_TYPES.get(c, 'NUMERIC(14,3)')}")
            cur.execute(f"SELECT COALESCE(MAX(refresh_no), 0) + 1 FROM {SCHEMA}.ai_refresh_history")
            F["ai_refresh_history"].loc[:, "refresh_no"] = cur.fetchone()[0]
            execute_values(cur, f"INSERT INTO {SCHEMA}.ai_refresh_history ({', '.join(HISTORY_COLS)}) VALUES %s", _rows(F["ai_refresh_history"], HISTORY_COLS))
            cur.execute(f"SELECT * FROM {SCHEMA}.ai_refresh_history ORDER BY refresh_no")
            hist = pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])
    finally:
        conn.close()
    return hist


def export_excel(F, hist, path=EXCEL_PATH):
    from openpyxl.chart import BarChart, LineChart, Reference
    from openpyxl.styles import Alignment, Font, PatternFill
    os.makedirs(os.path.dirname(path), exist_ok=True)
    latest = hist.iloc[-1]
    readme = pd.DataFrame({"Item": ["Project", "Mart", "Refresh number", "Refreshed at (UTC)", "Source", "Sheets", "Supply and demand", "Risk", "Warehouse and hospital", "Limits"], "Description": [
        "Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI (Narin Nadeem 29167, Ayesha Salahuddin 29157)",
        "Phase 4: All Integrated (AI) - enterprise 360 BI layer on top of the SDI, IER and EET marts",
        str(latest["refresh_no"]), str(latest["refreshed_at"]),
        "DuckDB facts Fact_Enterprise360_Monthly and Fact_Inventory360_WarehouseMonthly (built from the three marts) -> Airflow master DAG task ai.publish -> Postgres schema bi -> Grafana + this file",
        "Metric_Definitions, Refresh_History, Monthly_360, Risk_Trend, Stock_Status, Risk_Matrix, Risk_By_Warehouse, Warehouse_Scorecard, Medicine_Risk_Top, Supply_Gap_Top, Service_By_Warehouse, Hospital_Service, Mart_Coverage, BI_Data_Dictionary",
        "Demand = pharmacy sales packs + hospital consumed packs. Supply = packs received in the warehouses (by dispatch month). Closing stock is taken on the last snapshot day of the month.",
        "Risk score = stock points + supply balance + cold chain + expiry (see Metric_Definitions). Months without sensor data are labelled 'No sensor data'.",
        "Hospital demand is attached to a warehouse through Dim_HospitalServing (same state, else same census region): an assumption.",
        LIMITS_NOTE + " Targets: " + str(TARGETS)]})
    dd = pd.DataFrame([(t, c, _pgtype(F[t][c]) if t in F else "", DESC.get(c, "")) for t in F for c in F[t].columns], columns=["bi_table", "column", "type", "description"])
    metric_df = pd.DataFrame(METRICS, columns=["metric", "definition", "unit_and_grain", "time_rule", "target", "exclusions", "owner_and_refresh"])
    sheets = {"README": readme, "Metric_Definitions": metric_df, "Refresh_History": hist, "Monthly_360": F["ai_monthly"], "Risk_Trend": F["ai_risk_trend"], "Stock_Status": F["ai_stock_status"],
              "Risk_Matrix": F["ai_risk_matrix"], "Risk_By_Warehouse": F["ai_risk_band_wh"], "Warehouse_Scorecard": F["ai_warehouse_scorecard"], "Medicine_Risk_Top": F["ai_medicine_risk_top"], "Supply_Gap_Top": F["ai_gap_top"],
              "Service_By_Warehouse": F["ai_service_by_wh"], "Hospital_Service": F["ai_hospital_service"], "Mart_Coverage": F["ai_mart_coverage"], "BI_Data_Dictionary": dd}

    def col(df, name):
        return list(df.columns).index(name) + 1

    def chart(kind, title, ws, df, ycols, xcol, anchor, w=17, hgt=8.5):
        c = LineChart() if kind == "line" else BarChart()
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
        wb["BI_Data_Dictionary"].column_dimensions["D"].width = 70
        for r in wb["README"].iter_rows(min_row=2):
            r[1].alignment = Alignment(wrap_text=True, vertical="top")
        chart("line", "Supply vs demand packs per month", wb["Monthly_360"], F["ai_monthly"], ["demand_packs", "supply_packs"], "year_month", "Y2", w=24)
        chart("line", "Stock value (USD) and near-expiry value per month", wb["Monthly_360"], F["ai_monthly"], ["stock_value_usd", "near_expiry_usd"], "year_month", "Y20", w=24)
        chart("line", "High-risk share of warehouse x medicine pairs per month (%)", wb["Risk_Trend"], F["ai_risk_trend"], ["high_risk_pct"], "year_month", "G2", w=18)
        chart("bar", "Warehouse x medicine pairs by stock status", wb["Stock_Status"], F["ai_stock_status"], ["pairs"], "warehouse_id", "F2", w=14)
        chart("bar", "High-risk share by warehouse (%)", wb["Warehouse_Scorecard"], F["ai_warehouse_scorecard"], ["high_risk_pct"], "warehouse_id", "U2", w=14)
        chart("bar", "Unfulfilled hospital demand by serving warehouse (%)", wb["Service_By_Warehouse"], F["ai_service_by_wh"], ["unfulfilled_pct"], "warehouse_id", "H2", w=14)
        chart("line", "Supply / demand ratio (%) per AI refresh", wb["Refresh_History"], hist, ["supply_demand_ratio_pct"], "refresh_no", "T2", w=14)
    return path


def export_excel_only():
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        F = build_frames(con)
    finally:
        con.close()
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        hist = pd.read_sql(f"SELECT * FROM {SCHEMA}.ai_refresh_history ORDER BY refresh_no", conn)
    finally:
        conn.close()
    print("Excel   :", export_excel(F, hist))


def run_ai_bi_layer():
    print("=" * 65)
    print("BUILDING AI BI LAYER (DuckDB AI facts -> Postgres schema bi + Excel)")
    print("=" * 65)
    t0 = time.time()
    ensure_ops_tables()
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        F = build_frames(con)
        n_dem = con.execute("SELECT SUM(DemandPacks) FROM Fact_Enterprise360_Monthly").fetchone()[0]
        n_lots = con.execute("SELECT SUM(LotsStarted) FROM Fact_Enterprise360_Monthly").fetchone()[0]
    finally:
        con.close()
    for t, df in F.items():
        print(f"  {t:<24}: {len(df):>6,} rows")
    m, sc = F["ai_monthly"], F["ai_warehouse_scorecard"]
    ok1 = int(m.demand_packs.sum()) == int(n_dem)
    print(f"  check: monthly demand packs {int(m.demand_packs.sum()):,} vs Fact_Enterprise360_Monthly {int(n_dem):,} -> {'OK' if ok1 else 'MISMATCH'}")
    ok2 = int(m.lots_started.sum()) == int(n_lots)
    print(f"  check: monthly lots started {int(m.lots_started.sum()):,} vs fact {int(n_lots):,} -> {'OK' if ok2 else 'MISMATCH'}")
    h = F["ai_refresh_history"].iloc[0]
    print(f"  data to {h.data_to} | cold chain data to {h.cold_chain_to} | last 12 months: supply/demand {h.supply_demand_ratio_pct}% | stock value ${h.stock_value_usd:,.0f} | "
          f"near-expiry {h.near_expiry_pct}% | stockout {h.stockout_pct}% | high risk {h.high_risk_pct}% | confirmed lots {h.confirmed_lots_12m} ({h.confirmed_alert_pct_12m}%) | "
          f"service level {h.service_level_pct_12m}% | unfulfilled {h.unfulfilled_pct_12m}%")
    hist = write_postgres(F)
    print(f"  Postgres: schema {SCHEMA} written, AI refresh number {int(hist.refresh_no.iloc[-1])}")
    print("  Excel   :", export_excel(F, hist))
    print(f"Done in {time.time() - t0:.1f} s")
    if not (ok1 and ok2):
        raise RuntimeError("BI reconciliation failed")


if __name__ == "__main__":
    if "--excel-only" in sys.argv:
        export_excel_only()
    elif "--init-ops" in sys.argv:
        ensure_ops_tables()
        print("operations tables ready (sla_monitoring, gate_log, generator_log, generator_status)")
    else:
        run_ai_bi_layer()
