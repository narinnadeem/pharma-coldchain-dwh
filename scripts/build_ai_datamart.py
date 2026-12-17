"""
All Integrated (AI) mart - Phase 4 / Milestone 5.

Builds the enterprise layer ON TOP of the three marts (Phase 1 SDI, Phase 2 IER, Phase 3 EET) in data/warehouse.duckdb.
It reads the facts of the marts (not the staging tables) and never drops or changes a Phase 1, 2 or 3 object.

FACT CONSTELLATION: the existing facts (Fact_Sales, Fact_HospitalDemand, Fact_ManufacturingBatch, Fact_DeliveryLine, Fact_InventorySnapshot,
Fact_StockCoverDaily, Fact_SensorReading, Fact_ThermalExposureHourly, Fact_ShipmentTrace, Fact_LotTrace) share the conformed dimensions
Dim_Medicine (SCD2), Dim_Calendar, Dim_Warehouse, Dim_Plant, Dim_Lot, Dim_Carrier, Dim_Hospital, Dim_Channel. Two integrated facts are added:
    Fact_Enterprise360_Monthly            grain: medicine x month          demand + supply + stock + expiry + cold chain risk
    Fact_Inventory360_WarehouseMonthly    grain: warehouse x medicine x month   stock, flow, served hospital demand, expiry, cold chain
New dimensions: Dim_Month (conformed month), Dim_HospitalServing (hospital -> serving warehouse bridge), Dim_RiskProfile (junk dimension).

Why month grain: the profile showed that the marts only share medicine, month and (for 3 of 5 sources) warehouse. Sales and hospital demand have
no warehouse, so demand is attached to a warehouse only through Dim_HospitalServing (an assumption).
Horizon = months that have inventory snapshots (sales and hospital demand reach 2027, stock stops in 2026-12; later months are left out and counted).
Run: python scripts\\build_ai_datamart.py (no DAG running). The master DAG calls build_ai_star_schema().
"""
import os
import time

import duckdb
import pandas as pd

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")

# US state -> (name, census region). Used only to decide which warehouse serves a hospital (assumption).
STATES = {
    "CT": ("Connecticut", "Northeast"), "ME": ("Maine", "Northeast"), "MA": ("Massachusetts", "Northeast"), "NH": ("New Hampshire", "Northeast"), "RI": ("Rhode Island", "Northeast"),
    "VT": ("Vermont", "Northeast"), "NJ": ("New Jersey", "Northeast"), "NY": ("New York", "Northeast"), "PA": ("Pennsylvania", "Northeast"),
    "IL": ("Illinois", "Midwest"), "IN": ("Indiana", "Midwest"), "MI": ("Michigan", "Midwest"), "OH": ("Ohio", "Midwest"), "WI": ("Wisconsin", "Midwest"), "IA": ("Iowa", "Midwest"),
    "KS": ("Kansas", "Midwest"), "MN": ("Minnesota", "Midwest"), "MO": ("Missouri", "Midwest"), "NE": ("Nebraska", "Midwest"), "ND": ("North Dakota", "Midwest"), "SD": ("South Dakota", "Midwest"),
    "DE": ("Delaware", "South"), "DC": ("District of Columbia", "South"), "FL": ("Florida", "South"), "GA": ("Georgia", "South"), "MD": ("Maryland", "South"), "NC": ("North Carolina", "South"),
    "SC": ("South Carolina", "South"), "VA": ("Virginia", "South"), "WV": ("West Virginia", "South"), "AL": ("Alabama", "South"), "KY": ("Kentucky", "South"), "MS": ("Mississippi", "South"),
    "TN": ("Tennessee", "South"), "AR": ("Arkansas", "South"), "LA": ("Louisiana", "South"), "OK": ("Oklahoma", "South"), "TX": ("Texas", "South"),
    "AZ": ("Arizona", "West"), "CO": ("Colorado", "West"), "ID": ("Idaho", "West"), "MT": ("Montana", "West"), "NV": ("Nevada", "West"), "NM": ("New Mexico", "West"), "UT": ("Utah", "West"),
    "WY": ("Wyoming", "West"), "AK": ("Alaska", "West"), "CA": ("California", "West"), "HI": ("Hawaii", "West"), "OR": ("Oregon", "West"), "WA": ("Washington", "West"),
}
NAME_TO_CODE = {v[0].upper(): k for k, v in STATES.items()}

AI_OBJECTS = ["Fact_Enterprise360_Monthly", "Fact_Inventory360_WarehouseMonthly", "Dim_Month", "Dim_HospitalServing", "Dim_RiskProfile"]

# thresholds of the risk labels (our assumptions, written in the report)
THR = dict(stockout_share=0.25, low_share=0.5, over_share=0.5, shortfall=-0.10, surplus=0.25, near_expiry=0.02)


def _step(msg, t0):
    print(f"    -> {msg} ({time.time() - t0:.1f}s)", flush=True)


def build_ai_star_schema():
    print("=" * 65)
    print("BUILDING THE ALL INTEGRATED (AI) MART: FACT CONSTELLATION")
    print("=" * 65)
    con = duckdb.connect(DUCKDB_PATH)
    have = {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'").fetchall()}
    need = ["Fact_Sales", "Fact_HospitalDemand", "Fact_ManufacturingBatch", "Fact_DeliveryLine", "Fact_InventorySnapshot", "Fact_StockCoverDaily", "Fact_ThermalExposureHourly",
            "Fact_LotTrace", "Dim_Medicine", "Dim_Hospital", "Dim_Warehouse", "Dim_Calendar"]
    missing = [t for t in need if t not in have]
    if missing:
        con.close()
        raise RuntimeError(f"The AI mart needs the Phase 1, 2 and 3 marts first. Missing: {missing}. Run the three phase DAGs (or the master DAG, scope full).")
    for o in AI_OBJECTS:
        con.execute(f'DROP TABLE IF EXISTS "{o}"')

    # ------------------------------------------------------------------ Dim_Month (conformed month, horizon = months with stock data)
    t0 = time.time()
    con.execute("""
        CREATE TABLE Dim_Month AS
        WITH h AS (SELECT MIN(c.Year * 100 + c.Month) AS a, MAX(c.Year * 100 + c.Month) AS b
                   FROM (SELECT DISTINCT SnapshotDateKey FROM Fact_InventorySnapshot) s JOIN Dim_Calendar c ON c.DateKey = s.SnapshotDateKey),
        m AS (SELECT DISTINCT c.Year * 100 + c.Month AS MonthKey, CAST(date_trunc('month', c.FullDate) AS DATE) AS MonthStartDate FROM Dim_Calendar c)
        SELECT m.MonthKey, m.MonthStartDate, CAST(last_day(m.MonthStartDate) AS DATE) AS MonthEndDate,
               CAST(strftime(last_day(m.MonthStartDate), '%Y%m%d') AS INT) AS MonthEndDateKey,
               CAST(m.MonthKey / 100 AS INT) AS Year, CAST((m.MonthKey % 100 + 2) / 3 AS INT) AS Quarter, CAST(m.MonthKey % 100 AS INT) AS Month,
               strftime(m.MonthStartDate, '%B') AS MonthName, strftime(m.MonthStartDate, '%Y-%m') AS YearMonth,
               CAST(date_diff('day', m.MonthStartDate, last_day(m.MonthStartDate)) + 1 AS INT) AS DaysInMonth
        FROM m, h WHERE m.MonthKey BETWEEN h.a AND h.b""")
    n_months = con.execute("SELECT COUNT(*) FROM Dim_Month").fetchone()[0]
    _step(f"Dim_Month built: {n_months} months", t0)

    # ------------------------------------------------------------------ Dim_HospitalServing (bridge hospital -> serving warehouse)
    t0 = time.time()
    hosp = con.execute("SELECT HospitalID AS hid, HospitalName AS hname, State AS st FROM Dim_Hospital ORDER BY HospitalID").df()
    wh = con.execute("SELECT WarehouseKey AS wkey, WarehouseID AS wid, State AS st FROM Dim_Warehouse ORDER BY WarehouseID").df()
    wh["code"] = wh["st"].map(lambda s: (str(s).strip().upper() if str(s).strip().upper() in STATES else NAME_TO_CODE.get(str(s).strip().upper(), "")))
    wh["Region"] = wh["code"].map(lambda c: STATES[c][1] if c in STATES else "Unknown")
    rows, unknown = [], []
    for h in hosp.itertuples(index=False):
        raw = str(h.st).strip().upper()
        code = raw if raw in STATES else NAME_TO_CODE.get(raw)
        region = STATES[code][1] if code else "Unknown"
        if not code:
            unknown.append(h.st)
        same = wh[wh["code"] == (code or "?")]
        if len(same):
            w, rule = same.iloc[0], "SameState"
        else:
            reg = wh[wh["Region"] == region]
            if len(reg):
                w, rule = reg.iloc[0], "SameRegion"
            else:
                w, rule = wh.iloc[0], "Default (no warehouse in the region)"
        rows.append(dict(HospitalID=h.hid, HospitalName=h.hname, State=h.st, Region=region, ServingWarehouseKey=int(w.wkey), ServingWarehouseID=w.wid, LinkRule=rule))
    df_serv = pd.DataFrame(rows)
    con.register("df_serv", df_serv)
    con.execute("CREATE TABLE Dim_HospitalServing AS SELECT * FROM df_serv")
    con.unregister("df_serv")
    rules = df_serv.LinkRule.value_counts().to_dict()
    _step(f"Dim_HospitalServing built: {len(df_serv)} hospitals, link rules {rules}" + (f", unrecognised states {unknown}" if unknown else ""), t0)

    # ------------------------------------------------------------------ Dim_RiskProfile (junk dimension)
    t0 = time.time()
    con.execute("""
        CREATE TABLE Dim_RiskProfile AS
        WITH st(StockStatus, sp) AS (VALUES ('Stockout', 3), ('Critical or Low', 2), ('Overstock', 1), ('Healthy', 0), ('No stock data', 0)),
             sb(SupplyBalance, bp) AS (VALUES ('Shortfall', 2), ('Balanced', 0), ('Surplus', 0), ('No demand', 0)),
             cc(ColdChainRisk, cp) AS (VALUES ('Confirmed alert', 3), ('Possible exposure', 1), ('Clean', 0), ('No sensor data', 0)),
             ex(ExpiryRisk, ep) AS (VALUES ('Near expiry', 2), ('OK', 0))
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY sp DESC, bp DESC, cp DESC, ep DESC, StockStatus, SupplyBalance, ColdChainRisk, ExpiryRisk) AS INT) AS RiskProfileKey,
               StockStatus, SupplyBalance, ColdChainRisk, ExpiryRisk, CAST(sp + bp + cp + ep AS INT) AS RiskScore,
               CASE WHEN sp + bp + cp + ep >= 6 THEN 'High' WHEN sp + bp + cp + ep >= 3 THEN 'Medium' ELSE 'Low' END AS RiskBand
        FROM st, sb, cc, ex""")
    _step(f"Dim_RiskProfile built: {con.execute('SELECT COUNT(*) FROM Dim_RiskProfile').fetchone()[0]} profiles (junk dimension)", t0)

    # ------------------------------------------------------------------ shared month keys
    con.execute("DROP TABLE IF EXISTS _ai_lastday")
    con.execute("""
        CREATE TEMP TABLE _ai_lastday AS
        SELECT c.Year * 100 + c.Month AS MonthKey, MAX(s.SnapshotDateKey) AS d
        FROM (SELECT DISTINCT SnapshotDateKey FROM Fact_StockCoverDaily) s JOIN Dim_Calendar c ON c.DateKey = s.SnapshotDateKey GROUP BY 1""")
    con.execute("""
        CREATE TEMP TABLE _ai_sensor_months AS
        SELECT DISTINCT c.Year * 100 + c.Month AS MonthKey FROM Fact_ThermalExposureHourly h JOIN Dim_Calendar c ON c.DateKey = h.EventDateKey""")
    T = THR

    # ------------------------------------------------------------------ Fact_Enterprise360_Monthly (medicine x month)
    t0 = time.time()
    con.execute(f"""
        CREATE TABLE Fact_Enterprise360_Monthly AS
        WITH med AS (SELECT DISTINCT MedicineID FROM Dim_Medicine),
        grid AS (SELECT m.MonthKey, m.MonthEndDate, m.MonthEndDateKey, m.DaysInMonth, x.MedicineID FROM Dim_Month m CROSS JOIN med x),
        sales AS (SELECT c.Year * 100 + c.Month AS MonthKey, f.MedicineID, COUNT(*) AS SalesTransactions, SUM(f.QuantitySoldPacks) AS SalesPacks, SUM(f.NetSalesAmountUSD) AS NetSalesUSD,
                         SUM(f.GrossMarginUSD) AS GrossMarginUSD, SUM(CASE WHEN f.HospitalID IS NOT NULL THEN f.QuantitySoldPacks ELSE 0 END) AS HospitalSalesPacks
                  FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey GROUP BY 1, 2),
        hosp AS (SELECT c.Year * 100 + c.Month AS MonthKey, f.MedicineID, SUM(f.ForecastDemandPacks) AS HospitalForecastPacks, SUM(f.RequestedQuantityPacks) AS HospitalRequestedPacks,
                        SUM(f.ConsumedQuantityPacks) AS HospitalConsumedPacks, SUM(f.UnfulfilledDemandPacks) AS HospitalUnfulfilledPacks, AVG(f.ServiceLevelPct) AS AvgServiceLevelPct
                 FROM Fact_HospitalDemand f JOIN Dim_Calendar c ON c.DateKey = f.DateKey GROUP BY 1, 2),
        mfg AS (SELECT c.Year * 100 + c.Month AS MonthKey, f.MedicineID, COUNT(*) AS BatchesReleased, SUM(f.ReleasedQuantityPacks) AS ReleasedPacks, SUM(f.RejectedQuantityPacks) AS RejectedPacks,
                       SUM(f.TotalManufacturingCostUSD) AS ManufacturingCostUSD
                FROM Fact_ManufacturingBatch f JOIN Dim_Calendar c ON c.DateKey = f.ReleaseDateKey GROUP BY 1, 2),
        dlv AS (SELECT c.Year * 100 + c.Month AS MonthKey, f.MedicineID, COUNT(*) AS DeliveryLines, SUM(f.ShippedQuantityPacks) AS ShippedPacks, SUM(f.ReceivedQuantityPacks) AS ReceivedPacks,
                       SUM(f.DamagedQuantityPacks) AS DamagedPacks, SUM(f.ShortQuantityPacks) AS ShortPacks, SUM(CASE WHEN f.OTIFFlag = 'Y' THEN 1 ELSE 0 END) AS OTIFLines, SUM(f.FreightCostUSD) AS FreightCostUSD
                FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DispatchDateKey GROUP BY 1, 2),
        stock AS (SELECT l.MonthKey, s.MedicineID, SUM(s.ClosingStockPacks) AS ClosingStockPacks, SUM(s.StockValueCostUSD) AS StockValueCostUSD,
                         SUM(CASE WHEN s.CoverStatus = 'Stockout' THEN 1 ELSE 0 END) AS PairsStockout, SUM(CASE WHEN s.CoverStatus IN ('Critical', 'Low') THEN 1 ELSE 0 END) AS PairsCriticalLow,
                         SUM(CASE WHEN s.CoverStatus = 'Healthy' THEN 1 ELSE 0 END) AS PairsHealthy, SUM(CASE WHEN s.CoverStatus = 'Overstock' THEN 1 ELSE 0 END) AS PairsOverstock
                  FROM Fact_StockCoverDaily s JOIN _ai_lastday l ON l.d = s.SnapshotDateKey GROUP BY 1, 2),
        nexp AS (SELECT l.MonthKey, i.MedicineID, SUM(CASE WHEN i.DaysToExpiry <= 90 AND i.ClosingQuantityPacks > 0 THEN i.StockValueCostUSD ELSE 0 END) AS NearExpiryValue90USD
                 FROM Fact_InventorySnapshot i JOIN _ai_lastday l ON l.d = i.SnapshotDateKey GROUP BY 1, 2),
        lots AS (SELECT c.Year * 100 + c.Month AS MonthKey, dm.MedicineID, COUNT(*) AS LotsStarted, SUM(CASE WHEN t.SensorLinkType = 'Direct' THEN 1 ELSE 0 END) AS LotsDirectSensor,
                        SUM(CASE WHEN (t.SensorLinkType = 'Direct' AND t.StorageExcursionFlag = 'Y') OR t.TransitShockAlerts > 0 THEN 1 ELSE 0 END) AS LotsConfirmedAlert,
                        SUM(CASE WHEN t.SensorLinkType = 'Proxy' AND t.StorageExcursionFlag = 'Y' AND t.TransitShockAlerts = 0 THEN 1 ELSE 0 END) AS LotsPossibleExposure,
                        SUM(CASE WHEN t.TransitShockAlerts > 0 THEN 1 ELSE 0 END) AS LotsTransitShock,
                        SUM(CASE WHEN t.SensorLinkType = 'Direct' THEN t.StorageDegreeHoursOutside ELSE 0 END) AS ConfirmedDegreeHours
                 FROM Fact_LotTrace t JOIN Dim_Medicine dm ON dm.MedicineSK = t.MedicineSK JOIN Dim_Calendar c ON c.DateKey = t.FirstSnapshotDateKey GROUP BY 1, 2),
        base AS (
            SELECT g.MonthKey, g.MonthEndDateKey, g.MedicineID, dm.MedicineSK, g.DaysInMonth,
                   COALESCE(s.SalesTransactions, 0) AS SalesTransactions, COALESCE(s.SalesPacks, 0) AS SalesPacks, COALESCE(s.NetSalesUSD, 0) AS NetSalesUSD, COALESCE(s.GrossMarginUSD, 0) AS GrossMarginUSD,
                   COALESCE(s.HospitalSalesPacks, 0) AS HospitalSalesPacks,
                   COALESCE(h.HospitalForecastPacks, 0) AS HospitalForecastPacks, COALESCE(h.HospitalRequestedPacks, 0) AS HospitalRequestedPacks, COALESCE(h.HospitalConsumedPacks, 0) AS HospitalConsumedPacks,
                   COALESCE(h.HospitalUnfulfilledPacks, 0) AS HospitalUnfulfilledPacks, h.AvgServiceLevelPct,
                   COALESCE(m.BatchesReleased, 0) AS BatchesReleased, COALESCE(m.ReleasedPacks, 0) AS ReleasedPacks, COALESCE(m.RejectedPacks, 0) AS RejectedPacks, COALESCE(m.ManufacturingCostUSD, 0) AS ManufacturingCostUSD,
                   COALESCE(d.DeliveryLines, 0) AS DeliveryLines, COALESCE(d.ShippedPacks, 0) AS ShippedPacks, COALESCE(d.ReceivedPacks, 0) AS ReceivedPacks, COALESCE(d.DamagedPacks, 0) AS DamagedPacks,
                   COALESCE(d.ShortPacks, 0) AS ShortPacks, COALESCE(d.OTIFLines, 0) AS OTIFLines, COALESCE(d.FreightCostUSD, 0) AS FreightCostUSD,
                   COALESCE(k.ClosingStockPacks, 0) AS ClosingStockPacks, COALESCE(k.StockValueCostUSD, 0) AS StockValueCostUSD, COALESCE(k.PairsStockout, 0) AS PairsStockout,
                   COALESCE(k.PairsCriticalLow, 0) AS PairsCriticalLow, COALESCE(k.PairsHealthy, 0) AS PairsHealthy, COALESCE(k.PairsOverstock, 0) AS PairsOverstock,
                   COALESCE(e.NearExpiryValue90USD, 0) AS NearExpiryValue90USD,
                   COALESCE(l.LotsStarted, 0) AS LotsStarted, COALESCE(l.LotsDirectSensor, 0) AS LotsDirectSensor, COALESCE(l.LotsConfirmedAlert, 0) AS LotsConfirmedAlert,
                   COALESCE(l.LotsPossibleExposure, 0) AS LotsPossibleExposure, COALESCE(l.LotsTransitShock, 0) AS LotsTransitShock, COALESCE(l.ConfirmedDegreeHours, 0) AS ConfirmedDegreeHours,
                   CASE WHEN sm.MonthKey IS NULL THEN 0 ELSE 1 END AS HasSensorData
            FROM grid g
            JOIN Dim_Medicine dm ON dm.MedicineID = g.MedicineID AND g.MonthEndDate BETWEEN dm.RowEffectiveDate AND dm.RowExpiryDate
            LEFT JOIN sales s ON s.MonthKey = g.MonthKey AND s.MedicineID = g.MedicineID
            LEFT JOIN hosp h ON h.MonthKey = g.MonthKey AND h.MedicineID = g.MedicineID
            LEFT JOIN mfg m ON m.MonthKey = g.MonthKey AND m.MedicineID = g.MedicineID
            LEFT JOIN dlv d ON d.MonthKey = g.MonthKey AND d.MedicineID = g.MedicineID
            LEFT JOIN stock k ON k.MonthKey = g.MonthKey AND k.MedicineID = g.MedicineID
            LEFT JOIN nexp e ON e.MonthKey = g.MonthKey AND e.MedicineID = g.MedicineID
            LEFT JOIN lots l ON l.MonthKey = g.MonthKey AND l.MedicineID = g.MedicineID
            LEFT JOIN _ai_sensor_months sm ON sm.MonthKey = g.MonthKey),
        scored AS (
            SELECT *, SalesPacks + HospitalConsumedPacks AS DemandPacks, ReceivedPacks - (SalesPacks + HospitalConsumedPacks) AS SupplyDemandGapPacks,
                   PairsStockout + PairsCriticalLow + PairsHealthy + PairsOverstock AS PairsActive,
                   CASE WHEN PairsStockout + PairsCriticalLow + PairsHealthy + PairsOverstock = 0 THEN 'No stock data'
                        WHEN PairsStockout * 1.0 / (PairsStockout + PairsCriticalLow + PairsHealthy + PairsOverstock) >= {T['stockout_share']} THEN 'Stockout'
                        WHEN (PairsStockout + PairsCriticalLow) * 1.0 / (PairsStockout + PairsCriticalLow + PairsHealthy + PairsOverstock) >= {T['low_share']} THEN 'Critical or Low'
                        WHEN PairsOverstock * 1.0 / (PairsStockout + PairsCriticalLow + PairsHealthy + PairsOverstock) >= {T['over_share']} THEN 'Overstock' ELSE 'Healthy' END AS StockStatus,
                   CASE WHEN SalesPacks + HospitalConsumedPacks = 0 THEN 'No demand'
                        WHEN (ReceivedPacks - (SalesPacks + HospitalConsumedPacks)) * 1.0 / (SalesPacks + HospitalConsumedPacks) < {T['shortfall']} THEN 'Shortfall'
                        WHEN (ReceivedPacks - (SalesPacks + HospitalConsumedPacks)) * 1.0 / (SalesPacks + HospitalConsumedPacks) > {T['surplus']} THEN 'Surplus' ELSE 'Balanced' END AS SupplyBalance,
                   CASE WHEN HasSensorData = 0 THEN 'No sensor data' WHEN LotsConfirmedAlert > 0 THEN 'Confirmed alert' WHEN LotsPossibleExposure > 0 THEN 'Possible exposure' ELSE 'Clean' END AS ColdChainRisk,
                   CASE WHEN StockValueCostUSD > 0 AND NearExpiryValue90USD * 1.0 / StockValueCostUSD >= {T['near_expiry']} THEN 'Near expiry' ELSE 'OK' END AS ExpiryRisk
            FROM base)
        SELECT s.MonthKey, s.MonthEndDateKey, s.MedicineSK, s.MedicineID, r.RiskProfileKey,
               s.SalesTransactions, s.SalesPacks, s.HospitalSalesPacks, s.NetSalesUSD, s.GrossMarginUSD,
               s.HospitalForecastPacks, s.HospitalRequestedPacks, s.HospitalConsumedPacks, s.HospitalUnfulfilledPacks, ROUND(s.AvgServiceLevelPct, 2) AS AvgServiceLevelPct,
               s.DemandPacks,
               s.BatchesReleased, s.ReleasedPacks, s.RejectedPacks, s.ManufacturingCostUSD,
               s.DeliveryLines, s.ShippedPacks, s.ReceivedPacks, s.DamagedPacks, s.ShortPacks, s.OTIFLines, s.FreightCostUSD,
               s.SupplyDemandGapPacks,
               s.ClosingStockPacks, s.StockValueCostUSD, s.PairsActive, s.PairsStockout, s.PairsCriticalLow, s.PairsHealthy, s.PairsOverstock, s.NearExpiryValue90USD,
               ROUND(CASE WHEN s.DemandPacks > 0 THEN s.ClosingStockPacks / (s.DemandPacks * 1.0 / s.DaysInMonth) END, 1) AS DaysOfCoverEnd,
               s.LotsStarted, s.LotsDirectSensor, s.LotsConfirmedAlert, s.LotsPossibleExposure, s.LotsTransitShock, ROUND(s.ConfirmedDegreeHours, 2) AS ConfirmedDegreeHours, s.HasSensorData
        FROM scored s JOIN Dim_RiskProfile r ON r.StockStatus = s.StockStatus AND r.SupplyBalance = s.SupplyBalance AND r.ColdChainRisk = s.ColdChainRisk AND r.ExpiryRisk = s.ExpiryRisk
        ORDER BY s.MonthKey, s.MedicineID""")
    n1 = con.execute("SELECT COUNT(*) FROM Fact_Enterprise360_Monthly").fetchone()[0]
    _step(f"Fact_Enterprise360_Monthly built: {n1:,} rows (medicine x month)", t0)

    # ------------------------------------------------------------------ Fact_Inventory360_WarehouseMonthly (warehouse x medicine x month)
    t0 = time.time()
    con.execute(f"""
        CREATE TABLE Fact_Inventory360_WarehouseMonthly AS
        WITH med AS (SELECT DISTINCT MedicineID FROM Dim_Medicine),
        grid AS (SELECT m.MonthKey, m.MonthEndDate, m.MonthEndDateKey, m.DaysInMonth, w.WarehouseKey, x.MedicineID FROM Dim_Month m CROSS JOIN Dim_Warehouse w CROSS JOIN med x),
        inb AS (SELECT c.Year * 100 + c.Month AS MonthKey, f.WarehouseKey, f.MedicineID, COUNT(*) AS InboundLines, SUM(f.ReceivedQuantityPacks) AS ReceivedPacks, SUM(f.DamagedQuantityPacks) AS DamagedPacks,
                       SUM(CASE WHEN f.OTIFFlag = 'Y' THEN 1 ELSE 0 END) AS OTIFLines
                FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DeliveryDateKey GROUP BY 1, 2, 3),
        flow AS (SELECT c.Year * 100 + c.Month AS MonthKey, s.WarehouseKey, s.MedicineID, SUM(s.ShippedPacks) AS OutboundPacks,
                        SUM(CASE WHEN s.CoverStatus = 'Stockout' THEN 1 ELSE 0 END) AS StockoutDays, SUM(CASE WHEN s.CoverStatus = 'Overstock' THEN 1 ELSE 0 END) AS OverstockDays
                 FROM Fact_StockCoverDaily s JOIN Dim_Calendar c ON c.DateKey = s.SnapshotDateKey GROUP BY 1, 2, 3),
        stock AS (SELECT l.MonthKey, s.WarehouseKey, s.MedicineID, s.ClosingStockPacks, s.StockValueCostUSD, s.CoverStatus, s.DaysOfCoverCapped, s.SafetyStockDays
                  FROM Fact_StockCoverDaily s JOIN _ai_lastday l ON l.d = s.SnapshotDateKey),
        nexp AS (SELECT l.MonthKey, i.WarehouseKey, i.MedicineID, SUM(CASE WHEN i.DaysToExpiry <= 90 AND i.ClosingQuantityPacks > 0 THEN i.StockValueCostUSD ELSE 0 END) AS NearExpiryValue90USD
                 FROM Fact_InventorySnapshot i JOIN _ai_lastday l ON l.d = i.SnapshotDateKey GROUP BY 1, 2, 3),
        hdem AS (SELECT c.Year * 100 + c.Month AS MonthKey, sv.ServingWarehouseKey AS WarehouseKey, f.MedicineID, SUM(f.ForecastDemandPacks) AS ServedForecastPacks,
                        SUM(f.ConsumedQuantityPacks) AS ServedConsumedPacks, SUM(f.UnfulfilledDemandPacks) AS ServedUnfulfilledPacks
                 FROM Fact_HospitalDemand f JOIN Dim_HospitalServing sv ON sv.HospitalID = f.HospitalID JOIN Dim_Calendar c ON c.DateKey = f.DateKey GROUP BY 1, 2, 3),
        hsal AS (SELECT c.Year * 100 + c.Month AS MonthKey, sv.ServingWarehouseKey AS WarehouseKey, f.MedicineID, SUM(f.QuantitySoldPacks) AS ServedSalesPacks
                 FROM Fact_Sales f JOIN Dim_HospitalServing sv ON sv.HospitalID = f.HospitalID JOIN Dim_Calendar c ON c.DateKey = f.DateKey GROUP BY 1, 2, 3),
        lots AS (SELECT c.Year * 100 + c.Month AS MonthKey, t.WarehouseKey, dm.MedicineID, COUNT(*) AS LotsStarted,
                        SUM(CASE WHEN (t.SensorLinkType = 'Direct' AND t.StorageExcursionFlag = 'Y') OR t.TransitShockAlerts > 0 THEN 1 ELSE 0 END) AS LotsConfirmedAlert,
                        SUM(CASE WHEN t.SensorLinkType = 'Proxy' AND t.StorageExcursionFlag = 'Y' AND t.TransitShockAlerts = 0 THEN 1 ELSE 0 END) AS LotsPossibleExposure,
                        SUM(CASE WHEN t.SensorLinkType = 'Direct' THEN t.StorageTempBreaches ELSE 0 END) AS ConfirmedStorageBreaches,
                        SUM(CASE WHEN t.SensorLinkType = 'Direct' THEN t.StorageDegreeHoursOutside ELSE 0 END) AS ConfirmedDegreeHours
                 FROM Fact_LotTrace t JOIN Dim_Medicine dm ON dm.MedicineSK = t.MedicineSK JOIN Dim_Calendar c ON c.DateKey = t.FirstSnapshotDateKey GROUP BY 1, 2, 3),
        base AS (
            SELECT g.MonthKey, g.MonthEndDateKey, g.WarehouseKey, g.MedicineID, dm.MedicineSK,
                   COALESCE(i.InboundLines, 0) AS InboundLines, COALESCE(i.ReceivedPacks, 0) AS ReceivedPacks, COALESCE(i.DamagedPacks, 0) AS DamagedPacks, COALESCE(i.OTIFLines, 0) AS OTIFLines,
                   COALESCE(f.OutboundPacks, 0) AS OutboundPacks, COALESCE(f.StockoutDays, 0) AS StockoutDays, COALESCE(f.OverstockDays, 0) AS OverstockDays,
                   COALESCE(k.ClosingStockPacks, 0) AS ClosingStockPacks, COALESCE(k.StockValueCostUSD, 0) AS StockValueCostUSD, k.CoverStatus, k.DaysOfCoverCapped, k.SafetyStockDays,
                   COALESCE(e.NearExpiryValue90USD, 0) AS NearExpiryValue90USD,
                   COALESCE(h.ServedForecastPacks, 0) AS ServedForecastPacks, COALESCE(h.ServedConsumedPacks, 0) AS ServedConsumedPacks, COALESCE(h.ServedUnfulfilledPacks, 0) AS ServedUnfulfilledPacks,
                   COALESCE(hs.ServedSalesPacks, 0) AS ServedSalesPacks,
                   COALESCE(l.LotsStarted, 0) AS LotsStarted, COALESCE(l.LotsConfirmedAlert, 0) AS LotsConfirmedAlert, COALESCE(l.LotsPossibleExposure, 0) AS LotsPossibleExposure,
                   COALESCE(l.ConfirmedStorageBreaches, 0) AS ConfirmedStorageBreaches, COALESCE(l.ConfirmedDegreeHours, 0) AS ConfirmedDegreeHours,
                   CASE WHEN sm.MonthKey IS NULL THEN 0 ELSE 1 END AS HasSensorData
            FROM grid g
            JOIN Dim_Medicine dm ON dm.MedicineID = g.MedicineID AND g.MonthEndDate BETWEEN dm.RowEffectiveDate AND dm.RowExpiryDate
            LEFT JOIN inb i ON i.MonthKey = g.MonthKey AND i.WarehouseKey = g.WarehouseKey AND i.MedicineID = g.MedicineID
            LEFT JOIN flow f ON f.MonthKey = g.MonthKey AND f.WarehouseKey = g.WarehouseKey AND f.MedicineID = g.MedicineID
            LEFT JOIN stock k ON k.MonthKey = g.MonthKey AND k.WarehouseKey = g.WarehouseKey AND k.MedicineID = g.MedicineID
            LEFT JOIN nexp e ON e.MonthKey = g.MonthKey AND e.WarehouseKey = g.WarehouseKey AND e.MedicineID = g.MedicineID
            LEFT JOIN hdem h ON h.MonthKey = g.MonthKey AND h.WarehouseKey = g.WarehouseKey AND h.MedicineID = g.MedicineID
            LEFT JOIN hsal hs ON hs.MonthKey = g.MonthKey AND hs.WarehouseKey = g.WarehouseKey AND hs.MedicineID = g.MedicineID
            LEFT JOIN lots l ON l.MonthKey = g.MonthKey AND l.WarehouseKey = g.WarehouseKey AND l.MedicineID = g.MedicineID
            LEFT JOIN _ai_sensor_months sm ON sm.MonthKey = g.MonthKey),
        scored AS (
            SELECT *, CASE WHEN CoverStatus = 'Stockout' THEN 'Stockout' WHEN CoverStatus IN ('Critical', 'Low') THEN 'Critical or Low' WHEN CoverStatus = 'Healthy' THEN 'Healthy'
                           WHEN CoverStatus = 'Overstock' THEN 'Overstock' ELSE 'No stock data' END AS StockStatus,
                   CASE WHEN OutboundPacks = 0 AND ReceivedPacks = 0 THEN 'No demand' WHEN OutboundPacks = 0 THEN 'Surplus'
                        WHEN (ReceivedPacks - OutboundPacks) * 1.0 / OutboundPacks < {T['shortfall']} THEN 'Shortfall'
                        WHEN (ReceivedPacks - OutboundPacks) * 1.0 / OutboundPacks > {T['surplus']} THEN 'Surplus' ELSE 'Balanced' END AS SupplyBalance,
                   CASE WHEN HasSensorData = 0 THEN 'No sensor data' WHEN LotsConfirmedAlert > 0 THEN 'Confirmed alert' WHEN LotsPossibleExposure > 0 THEN 'Possible exposure' ELSE 'Clean' END AS ColdChainRisk,
                   CASE WHEN StockValueCostUSD > 0 AND NearExpiryValue90USD * 1.0 / StockValueCostUSD >= {T['near_expiry']} THEN 'Near expiry' ELSE 'OK' END AS ExpiryRisk
            FROM base)
        SELECT s.MonthKey, s.MonthEndDateKey, s.WarehouseKey, s.MedicineSK, s.MedicineID, r.RiskProfileKey,
               s.InboundLines, s.ReceivedPacks, s.DamagedPacks, s.OTIFLines, s.OutboundPacks,
               s.ClosingStockPacks, s.StockValueCostUSD, s.CoverStatus, s.DaysOfCoverCapped, s.SafetyStockDays, s.StockoutDays, s.OverstockDays, s.NearExpiryValue90USD,
               s.ServedForecastPacks, s.ServedConsumedPacks, s.ServedUnfulfilledPacks, s.ServedSalesPacks,
               s.LotsStarted, s.LotsConfirmedAlert, s.LotsPossibleExposure, s.ConfirmedStorageBreaches, ROUND(s.ConfirmedDegreeHours, 2) AS ConfirmedDegreeHours, s.HasSensorData
        FROM scored s JOIN Dim_RiskProfile r ON r.StockStatus = s.StockStatus AND r.SupplyBalance = s.SupplyBalance AND r.ColdChainRisk = s.ColdChainRisk AND r.ExpiryRisk = s.ExpiryRisk
        ORDER BY s.MonthKey, s.WarehouseKey, s.MedicineID""")
    n2 = con.execute("SELECT COUNT(*) FROM Fact_Inventory360_WarehouseMonthly").fetchone()[0]
    _step(f"Fact_Inventory360_WarehouseMonthly built: {n2:,} rows (warehouse x medicine x month)", t0)

    # ------------------------------------------------------------------ checks printed at every build
    print("    -> Integrity checks (all must be 0):")
    bad = 0

    def chk(name, sql):
        nonlocal bad
        v = con.execute(sql).fetchone()[0]
        v = 0 if v is None else v
        bad += 1 if v else 0
        print(f"       {'OK  ' if not v else 'FAIL'} {name}: {v}")

    for fact in ("Fact_Enterprise360_Monthly", "Fact_Inventory360_WarehouseMonthly"):
        chk(f"{fact}: orphan MonthKey", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN Dim_Month d ON d.MonthKey = f.MonthKey WHERE d.MonthKey IS NULL")
        chk(f"{fact}: orphan MonthEndDateKey", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN Dim_Calendar d ON d.DateKey = f.MonthEndDateKey WHERE d.DateKey IS NULL")
        chk(f"{fact}: orphan MedicineSK", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN Dim_Medicine d ON d.MedicineSK = f.MedicineSK WHERE d.MedicineSK IS NULL")
        chk(f"{fact}: orphan RiskProfileKey", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN Dim_RiskProfile d ON d.RiskProfileKey = f.RiskProfileKey WHERE d.RiskProfileKey IS NULL")
    chk("Fact_Inventory360_WarehouseMonthly: orphan WarehouseKey", "SELECT COUNT(*) FROM Fact_Inventory360_WarehouseMonthly f LEFT JOIN Dim_Warehouse d ON d.WarehouseKey = f.WarehouseKey WHERE d.WarehouseKey IS NULL")
    chk("Dim_HospitalServing: hospital without serving warehouse", "SELECT COUNT(*) FROM Dim_HospitalServing s LEFT JOIN Dim_Warehouse w ON w.WarehouseKey = s.ServingWarehouseKey WHERE w.WarehouseKey IS NULL")
    chk("Fact_Enterprise360_Monthly: duplicate grain (month x medicine)", "SELECT COUNT(*) FROM (SELECT MonthKey, MedicineID FROM Fact_Enterprise360_Monthly GROUP BY 1, 2 HAVING COUNT(*) > 1)")
    chk("Fact_Inventory360_WarehouseMonthly: duplicate grain", "SELECT COUNT(*) FROM (SELECT MonthKey, WarehouseKey, MedicineID FROM Fact_Inventory360_WarehouseMonthly GROUP BY 1, 2, 3 HAVING COUNT(*) > 1)")
    chk("SCD2: medicine version not valid at month end", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly f JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK JOIN Dim_Month d ON d.MonthKey = f.MonthKey WHERE d.MonthEndDate NOT BETWEEN m.RowEffectiveDate AND m.RowExpiryDate")
    horizon = "(SELECT MIN(MonthKey) FROM Dim_Month) AND (SELECT MAX(MonthKey) FROM Dim_Month)"
    chk("Reconciliation: sales packs (source facts vs AI fact)", f"SELECT (SELECT SUM(f.QuantitySoldPacks) FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month BETWEEN {horizon}) - (SELECT SUM(SalesPacks) FROM Fact_Enterprise360_Monthly)")
    chk("Reconciliation: hospital consumed packs", f"SELECT (SELECT SUM(f.ConsumedQuantityPacks) FROM Fact_HospitalDemand f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month BETWEEN {horizon}) - (SELECT SUM(HospitalConsumedPacks) FROM Fact_Enterprise360_Monthly)")
    chk("Reconciliation: released packs", f"SELECT (SELECT SUM(f.ReleasedQuantityPacks) FROM Fact_ManufacturingBatch f JOIN Dim_Calendar c ON c.DateKey = f.ReleaseDateKey WHERE c.Year * 100 + c.Month BETWEEN {horizon}) - (SELECT SUM(ReleasedPacks) FROM Fact_Enterprise360_Monthly)")
    chk("Reconciliation: received packs (dispatch month)", f"SELECT (SELECT SUM(f.ReceivedQuantityPacks) FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DispatchDateKey WHERE c.Year * 100 + c.Month BETWEEN {horizon}) - (SELECT SUM(ReceivedPacks) FROM Fact_Enterprise360_Monthly)")
    chk("Reconciliation: lots started", f"SELECT (SELECT COUNT(*) FROM Fact_LotTrace f JOIN Dim_Calendar c ON c.DateKey = f.FirstSnapshotDateKey WHERE c.Year * 100 + c.Month BETWEEN {horizon}) - (SELECT SUM(LotsStarted) FROM Fact_Enterprise360_Monthly)")
    chk("Reconciliation: lots started, warehouse fact = medicine fact", "SELECT (SELECT SUM(LotsStarted) FROM Fact_Inventory360_WarehouseMonthly) - (SELECT SUM(LotsStarted) FROM Fact_Enterprise360_Monthly)")
    chk("Reconciliation: closing stock of the last month, warehouse fact = medicine fact",
        "SELECT (SELECT SUM(ClosingStockPacks) FROM Fact_Inventory360_WarehouseMonthly WHERE MonthKey = (SELECT MAX(MonthKey) FROM Dim_Month)) - (SELECT SUM(ClosingStockPacks) FROM Fact_Enterprise360_Monthly WHERE MonthKey = (SELECT MAX(MonthKey) FROM Dim_Month))")
    chk("Reconciliation: hospital demand served by warehouses = hospital consumed (all hospitals have a serving warehouse)",
        "SELECT (SELECT SUM(ServedConsumedPacks) FROM Fact_Inventory360_WarehouseMonthly) - (SELECT SUM(HospitalConsumedPacks) FROM Fact_Enterprise360_Monthly)")
    out = con.execute(f"""
        SELECT (SELECT COUNT(*) FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month > (SELECT MAX(MonthKey) FROM Dim_Month)) AS sales_after,
               (SELECT COUNT(*) FROM Fact_HospitalDemand f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month > (SELECT MAX(MonthKey) FROM Dim_Month)) AS demand_after,
               (SELECT MIN(YearMonth) FROM Dim_Month) AS first_month, (SELECT MAX(YearMonth) FROM Dim_Month) AS last_month""").fetchone()
    print(f"    -> Horizon {out[2]} to {out[3]} ({n_months} months). Left out because they are after the last stock month: {out[0]:,} sales rows, {out[1]:,} hospital demand rows.")
    sm = con.execute("SELECT COUNT(*) FROM _ai_sensor_months").fetchone()[0]
    print(f"    -> Months with sensor data: {sm} of {n_months} (other months get the risk label 'No sensor data').")
    print(f"    -> Conformed dimensions shared by all marts: Dim_Medicine, Dim_Calendar, Dim_Warehouse, Dim_Plant, Dim_Lot, Dim_Carrier, Dim_Hospital, Dim_Channel; new: Dim_Month, Dim_HospitalServing, Dim_RiskProfile")
    con.close()
    if bad:
        raise RuntimeError(f"AI mart built, but {bad} integrity check(s) failed; see the lines marked FAIL above")
    print("Done.")


if __name__ == "__main__":
    build_ai_star_schema()
