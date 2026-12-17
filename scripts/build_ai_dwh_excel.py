"""
Milestone.5.AI.DWH.Excel - documentation and evidence of the Phase 4 (All Integrated) data warehouse.

Reads DuckDB (read-only) and the Postgres staging / operations tables and writes ONE workbook:
  data/bi_exports/Milestone.5.AI.DWH.Excel.xlsx
Sheets: README, Bus_Matrix, Star_Schema, Data_Dictionary, Row_Counts, Integrity_Checks, DW_Techniques, Master_Run_SLA, Gate_Log, Generator, Query_Log, Assumptions
Run (Docker running, no DAG running, Excel file closed):   python scripts\\build_ai_dwh_excel.py
"""
import os
from datetime import datetime

import duckdb
import pandas as pd
import psycopg2

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
EXCEL_PATH = os.path.join(BASE_DIR, "data", "bi_exports", "Milestone.5.AI.DWH.Excel.xlsx")
IN_DOCKER = os.path.exists("/.dockerenv")
PG = {"host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
      "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)), "dbname": "staging", "user": "dwh", "password": "dwh123"}

# name -> (type, grain, technique, keys, source, description)
TABLES = {
    "Fact_Enterprise360_Monthly": ("Fact (integrated)", "1 medicine x 1 month", "PERIODIC SNAPSHOT / aggregate fact built from the facts of 3 marts", "FK MonthKey, MonthEndDateKey, MedicineSK (SCD2 point in time), RiskProfileKey; natural key MedicineID",
                                   "Fact_Sales, Fact_HospitalDemand, Fact_ManufacturingBatch, Fact_DeliveryLine, Fact_StockCoverDaily, Fact_InventorySnapshot, Fact_LotTrace, Fact_ThermalExposureHourly",
                                   "Demand (sales + hospital), supply, stock, expiry and cold chain risk of one medicine in one month."),
    "Fact_Inventory360_WarehouseMonthly": ("Fact (integrated)", "1 warehouse x 1 medicine x 1 month", "PERIODIC SNAPSHOT / aggregate fact", "FK MonthKey, MonthEndDateKey, WarehouseKey, MedicineSK, RiskProfileKey; natural key MedicineID",
                                           "Fact_DeliveryLine, Fact_StockCoverDaily, Fact_InventorySnapshot, Fact_HospitalDemand + Dim_HospitalServing, Fact_Sales, Fact_LotTrace, Fact_ThermalExposureHourly",
                                           "The enterprise 360 inventory fact: stock, inbound and outbound flow, served hospital demand, expiry and cold chain risk per warehouse and medicine."),
    "Dim_Month": ("Dimension (conformed)", "1 calendar month", "Conformed month dimension (rolled up from Dim_Calendar)", "PK MonthKey (YYYYMM); MonthEndDateKey joins Dim_Calendar", "Dim_Calendar + horizon of the stock data", "Months from the first to the last month that has inventory snapshots."),
    "Dim_HospitalServing": ("Bridge / outrigger", "1 hospital", "BRIDGE hospital -> serving warehouse (assumption: same state, else same census region)", "PK HospitalID; FK ServingWarehouseKey", "Dim_Hospital + Dim_Warehouse",
                            "Sales and hospital demand have no warehouse in the source. This table assigns each hospital to the warehouse that serves it."),
    "Dim_RiskProfile": ("Dimension (junk)", "1 combination of 4 risk labels", "JUNK dimension (stock status x supply balance x cold chain risk x expiry risk) with a risk score and band", "PK RiskProfileKey", "generated", "160 combinations replace 4 text columns in every fact row and give a risk score from 0 to 10."),
}
CONFORMED = {"Dim_Medicine": "Phase 1, SCD Type 2 (MedicineSK, RowEffectiveDate, RowExpiryDate)", "Dim_Calendar": "Phase 2, 2023-2031, role-playing through views", "Dim_Warehouse": "Phase 2", "Dim_Plant": "Phase 2",
             "Dim_Lot": "Phase 2", "Dim_Carrier": "Phase 3", "Dim_Hospital": "Phase 1", "Dim_Channel": "Phase 1"}
FACTS = {"Fact_Sales": "Phase 1", "Fact_HospitalDemand": "Phase 1", "Fact_ManufacturingBatch": "Phase 2", "Fact_DeliveryLine": "Phase 2", "Fact_InventorySnapshot": "Phase 2", "Fact_StockCoverDaily": "Phase 2",
         "Fact_SensorReading": "Phase 3", "Fact_ThermalExposureHourly": "Phase 3", "Fact_ShipmentTrace": "Phase 3", "Fact_LotTrace": "Phase 3", "Fact_Enterprise360_Monthly": "Phase 4", "Fact_Inventory360_WarehouseMonthly": "Phase 4"}
for t, p in CONFORMED.items():
    TABLES[t] = (f"Dimension (conformed, {p.split(',')[0]})", "see Star_Schema of the phase", p, "-", p.split(",")[0], "Shared by the marts of all phases; the AI mart reuses it and never rebuilds it.")
for t, p in FACTS.items():
    if t not in TABLES:
        TABLES[t] = (f"Fact ({p})", "see the DWH Excel of the phase", "existing fact, unchanged", "-", p, "Part of the fact constellation; read by the AI mart, never changed.")

DESC = {
    "MonthKey": "FK to Dim_Month (YYYYMM)", "MonthEndDateKey": "FK to Dim_Calendar: last day of the month (YYYYMMDD)", "MedicineSK": "FK to Dim_Medicine: version valid at month end (SCD2 point in time)", "MedicineID": "Natural key of the medicine",
    "RiskProfileKey": "FK to Dim_RiskProfile (junk dimension)", "WarehouseKey": "FK to Dim_Warehouse", "SalesTransactions": "Pharmacy sales rows in the month", "SalesPacks": "Pharmacy sales packs", "HospitalSalesPacks": "Sales packs with a hospital id",
    "NetSalesUSD": "Net sales amount, USD", "GrossMarginUSD": "Gross margin, USD", "HospitalForecastPacks": "Hospital forecast demand packs", "HospitalRequestedPacks": "Hospital requested packs", "HospitalConsumedPacks": "Hospital consumed packs",
    "HospitalUnfulfilledPacks": "Hospital unfulfilled packs", "AvgServiceLevelPct": "Average hospital service level, percent", "DemandPacks": "SalesPacks + HospitalConsumedPacks", "BatchesReleased": "Production batches released in the month",
    "ReleasedPacks": "Packs released by the plants", "RejectedPacks": "Packs rejected in quality control", "ManufacturingCostUSD": "Total manufacturing cost, USD", "DeliveryLines": "Delivery lines dispatched in the month", "ShippedPacks": "Packs shipped",
    "ReceivedPacks": "Packs received in the warehouses (by dispatch month)", "DamagedPacks": "Packs damaged", "ShortPacks": "Packs short", "OTIFLines": "Delivery lines on time and in full", "FreightCostUSD": "Freight cost, USD",
    "SupplyDemandGapPacks": "ReceivedPacks - DemandPacks", "ClosingStockPacks": "Closing stock on the last snapshot day of the month, packs", "StockValueCostUSD": "Closing stock value at cost, USD", "PairsActive": "Warehouse x medicine pairs with a stock status",
    "PairsStockout": "Pairs in Stockout", "PairsCriticalLow": "Pairs in Critical or Low", "PairsHealthy": "Pairs in Healthy", "PairsOverstock": "Pairs in Overstock", "NearExpiryValue90USD": "Stock value expiring within 90 days, USD",
    "DaysOfCoverEnd": "Closing stock / (demand per day of the month)", "LotsStarted": "Lots whose first warehouse day is in the month", "LotsDirectSensor": "Lots stored in a zone with its own sensor", "LotsConfirmedAlert": "Lots with an own-zone breach or a transit shock",
    "LotsPossibleExposure": "Proxy lots with a breach in sensors of the same warehouse and band (estimate)", "LotsTransitShock": "Lots whose inbound shipment had a shock alert", "ConfirmedDegreeHours": "Degree-hours outside limits in the own zone (Direct lots)",
    "HasSensorData": "1 if sensor readings exist in the month", "InboundLines": "Delivery lines received (by delivery month)", "OutboundPacks": "Packs shipped out of the warehouse", "CoverStatus": "Stock cover status of the pair on the last snapshot day",
    "DaysOfCoverCapped": "Days of cover (capped)", "SafetyStockDays": "Safety stock days of the medicine", "StockoutDays": "Days in Stockout during the month", "OverstockDays": "Days in Overstock during the month",
    "ServedForecastPacks": "Forecast packs of hospitals served by this warehouse", "ServedConsumedPacks": "Consumed packs of hospitals served by this warehouse", "ServedUnfulfilledPacks": "Unfulfilled packs of hospitals served by this warehouse",
    "ServedSalesPacks": "Sales packs with a hospital id, attached to the serving warehouse", "ConfirmedStorageBreaches": "Breach readings in the own zone (Direct lots)", "StartDate": "-",
    "MonthStartDate": "First day of the month", "MonthEndDate": "Last day of the month", "Year": "Year", "Quarter": "Quarter 1 to 4", "Month": "Month 1 to 12", "MonthName": "Month name", "YearMonth": "YYYY-MM", "DaysInMonth": "Days in the month",
    "HospitalID": "Hospital (business key)", "HospitalName": "Hospital name", "State": "Hospital state", "Region": "US census region of the hospital state", "ServingWarehouseKey": "FK to Dim_Warehouse: warehouse that serves the hospital",
    "ServingWarehouseID": "Warehouse id that serves the hospital", "LinkRule": "SameState, SameRegion or Default", "StockStatus": "Stockout, Critical or Low, Healthy, Overstock or No stock data", "SupplyBalance": "Shortfall, Balanced, Surplus or No demand",
    "ColdChainRisk": "Confirmed alert, Possible exposure, Clean or No sensor data", "ExpiryRisk": "Near expiry (>= 2% of stock value expires within 90 days) or OK", "RiskScore": "Points 0 to 10: stock 0-3, supply 0-2, cold chain 0-3, expiry 0-2",
    "RiskBand": "High (6 or more), Medium (3 to 5), Low (0 to 2)",
}

ASSUMPTIONS = [
    ("Scope", "The AI mart is built only from the facts of the three marts, never from staging. It never drops or changes a Phase 1, 2 or 3 object. The master DAG runs the phases first, so the AI mart always sees consistent marts."),
    ("Grain", "The marts share medicine, month and (for 3 of 5 sources) warehouse, so the integrated facts have month grain: medicine x month and warehouse x medicine x month."),
    ("Horizon", "The horizon is the months that have inventory snapshots (2023-01 to 2026-12). Sales and hospital demand reach 2027, but stock stops in 2026-12, so later rows are counted and left out (the build prints how many)."),
    ("Demand", "Demand = pharmacy sales packs + hospital consumed packs. The generated data does not reconcile the two: supply is about 1.3 to 1.5 times demand in every year, which matches the overstock found in Phase 2."),
    ("Supply", "Supply = packs received in the warehouses, by dispatch month of the delivery line (conformed with the Phase 2 delivery fact)."),
    ("Hospital to warehouse", "The data has no link between hospitals and warehouses. Dim_HospitalServing assigns each hospital to the warehouse of the same state, else of the same US census region. 8 of 12 hospitals matched by state, 4 by region."),
    ("Risk", "The risk score and the thresholds of the labels (stockout share 25%, low share 50%, overstock share 50%, shortfall below -10%, surplus above +25%, near-expiry 2%) are our assumptions. Months without sensor data get 'No sensor data', never 'Clean'."),
    ("Cold chain", "A lot counts as having a confirmed alert only for a breach in its own zone (Direct link) or a shock on its inbound shipment. Proxy lots are shown as possible exposure. Lots are attributed to the month of their first warehouse day."),
    ("SCD2", "Dim_Medicine has two versions of MED001. Facts store the version valid on the last day of the month (point in time)."),
    ("Generators", "All data after 2025-12 is generated. The multi-threaded generator runs one thread per source family (sales + hospital, Phase 2 files, IoT); one cycle adds one new 30-day business period per stream. The IoT thread waits for the shipments thread of the same cycle."),
    ("Orchestration", "The master DAG has the parameter scope: full (generator + SDI + IER + EET + AI) or integrate_only (AI only). Gates between the marts wait until each fact has exactly the rows of its staging table. SLA budgets, retry delays and timeouts are assumptions."),
    ("Platform", "All tasks that open warehouse.duckdb use the Airflow pool duckdb_writer (1 slot). The pipeline is started by hand from Airflow (no ingestion API and no file watcher)."),
]


def pg_df(sql):
    c = psycopg2.connect(**PG)
    try:
        return pd.read_sql(sql, c)
    finally:
        c.close()


def build():
    print("=" * 65)
    print("BUILDING Milestone.5.AI.DWH.Excel")
    print("=" * 65)
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    names = {r[0]: r[1] for r in con.execute("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'main'").fetchall()}
    cols = {t: [c[1] for c in con.execute(f'PRAGMA table_info("{t}")').fetchall()] for t in names}

    star, counts, dd = [], [], []
    for t, (typ, grain, tech, keys, src, desc) in TABLES.items():
        if t not in names:
            continue
        n = con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
        star.append({"table": t, "type": typ, "grain": grain, "technique": tech, "keys": keys, "source": src, "rows": n, "description": desc})
        counts.append({"layer": "AI mart" if t in ("Fact_Enterprise360_Monthly", "Fact_Inventory360_WarehouseMonthly", "Dim_Month", "Dim_HospitalServing", "Dim_RiskProfile") else ("conformed dimension" if t.startswith("Dim_") else "fact (phase 1-3)"), "table": t, "rows": n})
        if t in ("Fact_Enterprise360_Monthly", "Fact_Inventory360_WarehouseMonthly", "Dim_Month", "Dim_HospitalServing", "Dim_RiskProfile"):
            dm = {k.lower(): v for k, v in DESC.items()}
            for c in cols[t]:
                dd.append({"table": t, "column": c, "description": dm.get(c.lower(), "")})
    star_df, dd_df = pd.DataFrame(star), pd.DataFrame(dd)
    bi_tabs = pg_df("SELECT table_name FROM information_schema.tables WHERE table_schema = 'bi' AND table_name LIKE 'ai\\_%' ORDER BY 1")["table_name"].tolist()
    bi_rows = [{"layer": "bi (Postgres, Grafana)", "table": t, "rows": int(pg_df(f"SELECT COUNT(*) FROM bi.{t}").iloc[0, 0])} for t in bi_tabs]
    counts_df = pd.concat([pd.DataFrame(counts), pd.DataFrame(bi_rows)], ignore_index=True)

    # ---- bus matrix: which fact uses which conformed dimension (from the real columns)
    dims = [("Dim_Medicine", ["medicinesk", "medicineid"]), ("Dim_Calendar", ["datekey", "datekey_any"]), ("Dim_Month", ["monthkey"]), ("Dim_Warehouse", ["warehousekey", "destinationwarehousekey", "servingwarehousekey"]),
            ("Dim_Plant", ["plantkey"]), ("Dim_Lot", ["lotkey"]), ("Dim_Carrier", ["carrierkey"]), ("Dim_Hospital", ["hospitalid"]), ("Dim_Channel", ["channelkey"]), ("Dim_RiskProfile", ["riskprofilekey"])]
    bus = []
    for f, ph in FACTS.items():
        if f not in cols:
            continue
        lc = [c.lower() for c in cols[f]]
        row = {"fact": f, "phase": ph}
        for d, keys in dims:
            hit = any(k in lc for k in keys if k != "datekey_any") or (d == "Dim_Calendar" and any(c.endswith("datekey") for c in lc))
            row[d] = "X" if hit else ""
        bus.append(row)
    bus_df = pd.DataFrame(bus)

    # ---- integrity checks
    checks = []

    def add(group, name, sql, expected=0, source="duckdb"):
        try:
            val = con.execute(sql).fetchall()[0][0] if source == "duckdb" else pg_df(sql).iloc[0, 0]
            val = int(val) if val is not None else 0
            status = "PASS" if val == expected else "FAIL"
        except Exception as e:
            val, status = str(e)[:90], "ERROR"
        checks.append({"group": group, "check": name, "result": val, "expected": expected, "status": status})

    for fact in ("Fact_Enterprise360_Monthly", "Fact_Inventory360_WarehouseMonthly"):
        for col, dim, dcol in [("MonthKey", "Dim_Month", "MonthKey"), ("MonthEndDateKey", "Dim_Calendar", "DateKey"), ("MedicineSK", "Dim_Medicine", "MedicineSK"), ("RiskProfileKey", "Dim_RiskProfile", "RiskProfileKey")]:
            add("Referential integrity", f"{fact}.{col} has no orphan in {dim}", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN {dim} d ON d.{dcol} = f.{col} WHERE d.{dcol} IS NULL")
    add("Referential integrity", "Fact_Inventory360_WarehouseMonthly.WarehouseKey has no orphan in Dim_Warehouse", "SELECT COUNT(*) FROM Fact_Inventory360_WarehouseMonthly f LEFT JOIN Dim_Warehouse d ON d.WarehouseKey = f.WarehouseKey WHERE d.WarehouseKey IS NULL")
    add("Referential integrity", "Dim_HospitalServing.ServingWarehouseKey has no orphan in Dim_Warehouse", "SELECT COUNT(*) FROM Dim_HospitalServing s LEFT JOIN Dim_Warehouse w ON w.WarehouseKey = s.ServingWarehouseKey WHERE w.WarehouseKey IS NULL")
    add("Referential integrity", "Every hospital of Dim_Hospital has a serving warehouse", "SELECT COUNT(*) FROM Dim_Hospital h LEFT JOIN Dim_HospitalServing s ON s.HospitalID = h.HospitalID WHERE s.HospitalID IS NULL")
    add("Referential integrity", "Every hospital of Fact_HospitalDemand is in Dim_HospitalServing", "SELECT COUNT(DISTINCT f.HospitalID) FROM Fact_HospitalDemand f LEFT JOIN Dim_HospitalServing s ON s.HospitalID = f.HospitalID WHERE s.HospitalID IS NULL")
    add("Mandatory keys", "Fact_Enterprise360_Monthly: no empty key", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly WHERE MonthKey IS NULL OR MedicineSK IS NULL OR RiskProfileKey IS NULL OR MonthEndDateKey IS NULL")
    add("Mandatory keys", "Fact_Inventory360_WarehouseMonthly: no empty key", "SELECT COUNT(*) FROM Fact_Inventory360_WarehouseMonthly WHERE MonthKey IS NULL OR WarehouseKey IS NULL OR MedicineSK IS NULL OR RiskProfileKey IS NULL")
    add("Uniqueness of the grain", "Fact_Enterprise360_Monthly: one row per medicine and month", "SELECT COUNT(*) FROM (SELECT MonthKey, MedicineID FROM Fact_Enterprise360_Monthly GROUP BY 1, 2 HAVING COUNT(*) > 1)")
    add("Uniqueness of the grain", "Fact_Inventory360_WarehouseMonthly: one row per warehouse, medicine and month", "SELECT COUNT(*) FROM (SELECT MonthKey, WarehouseKey, MedicineID FROM Fact_Inventory360_WarehouseMonthly GROUP BY 1, 2, 3 HAVING COUNT(*) > 1)")
    add("Uniqueness of the grain", "Dim_Month: one row per MonthKey", "SELECT COUNT(*) - COUNT(DISTINCT MonthKey) FROM Dim_Month")
    add("Uniqueness of the grain", "Dim_HospitalServing: one row per hospital", "SELECT COUNT(*) - COUNT(DISTINCT HospitalID) FROM Dim_HospitalServing")
    add("Uniqueness of the grain", "Dim_RiskProfile: one row per label combination", "SELECT COUNT(*) - COUNT(DISTINCT StockStatus || SupplyBalance || ColdChainRisk || ExpiryRisk) FROM Dim_RiskProfile")
    add("Completeness", "Fact_Enterprise360_Monthly has a row for every medicine and every month", "SELECT (SELECT COUNT(DISTINCT MedicineID) FROM Dim_Medicine) * (SELECT COUNT(*) FROM Dim_Month) - COUNT(*) FROM Fact_Enterprise360_Monthly")
    add("Completeness", "Fact_Inventory360_WarehouseMonthly has a row for every warehouse, medicine and month", "SELECT (SELECT COUNT(*) FROM Dim_Warehouse) * (SELECT COUNT(DISTINCT MedicineID) FROM Dim_Medicine) * (SELECT COUNT(*) FROM Dim_Month) - COUNT(*) FROM Fact_Inventory360_WarehouseMonthly")
    add("Completeness", "Dim_Month has no gap (months are consecutive)", "SELECT (SELECT COUNT(*) FROM Dim_Month) - ((SELECT MAX(Year * 12 + Month) FROM Dim_Month) - (SELECT MIN(Year * 12 + Month) FROM Dim_Month) + 1)")
    add("SCD Type 2 (point in time)", "Medicine version not valid at the month end", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly f JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK JOIN Dim_Month d ON d.MonthKey = f.MonthKey WHERE d.MonthEndDate NOT BETWEEN m.RowEffectiveDate AND m.RowExpiryDate")
    add("SCD Type 2 (point in time)", "Dim_Medicine: one current version per MedicineID", "SELECT COUNT(*) FROM (SELECT MedicineID FROM Dim_Medicine WHERE IsCurrent GROUP BY 1 HAVING COUNT(*) <> 1)")
    H = "(SELECT MIN(MonthKey) FROM Dim_Month) AND (SELECT MAX(MonthKey) FROM Dim_Month)"
    add("Reconciliation with the source facts (horizon)", "Sales packs: Fact_Sales = Fact_Enterprise360_Monthly", f"SELECT (SELECT SUM(f.QuantitySoldPacks) FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month BETWEEN {H}) - (SELECT SUM(SalesPacks) FROM Fact_Enterprise360_Monthly)")
    add("Reconciliation with the source facts (horizon)", "Net sales USD (rounded): Fact_Sales = AI fact", f"SELECT CAST(ABS(ROUND((SELECT SUM(f.NetSalesAmountUSD) FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month BETWEEN {H}) - (SELECT SUM(NetSalesUSD) FROM Fact_Enterprise360_Monthly), 0)) AS BIGINT)")
    add("Reconciliation with the source facts (horizon)", "Hospital consumed packs", f"SELECT (SELECT SUM(f.ConsumedQuantityPacks) FROM Fact_HospitalDemand f JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.Year * 100 + c.Month BETWEEN {H}) - (SELECT SUM(HospitalConsumedPacks) FROM Fact_Enterprise360_Monthly)")
    add("Reconciliation with the source facts (horizon)", "Released packs", f"SELECT (SELECT SUM(f.ReleasedQuantityPacks) FROM Fact_ManufacturingBatch f JOIN Dim_Calendar c ON c.DateKey = f.ReleaseDateKey WHERE c.Year * 100 + c.Month BETWEEN {H}) - (SELECT SUM(ReleasedPacks) FROM Fact_Enterprise360_Monthly)")
    add("Reconciliation with the source facts (horizon)", "Received packs (dispatch month)", f"SELECT (SELECT SUM(f.ReceivedQuantityPacks) FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DispatchDateKey WHERE c.Year * 100 + c.Month BETWEEN {H}) - (SELECT SUM(ReceivedPacks) FROM Fact_Enterprise360_Monthly)")
    add("Reconciliation with the source facts (horizon)", "Lots started", f"SELECT (SELECT COUNT(*) FROM Fact_LotTrace f JOIN Dim_Calendar c ON c.DateKey = f.FirstSnapshotDateKey WHERE c.Year * 100 + c.Month BETWEEN {H}) - (SELECT SUM(LotsStarted) FROM Fact_Enterprise360_Monthly)")
    add("Reconciliation with the source facts (horizon)", "Inbound received packs (delivery month) are consistent: warehouse fact total = delivery facts in the horizon",
        f"SELECT (SELECT SUM(f.ReceivedQuantityPacks) FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DeliveryDateKey WHERE c.Year * 100 + c.Month BETWEEN {H}) - (SELECT SUM(ReceivedPacks) FROM Fact_Inventory360_WarehouseMonthly)")
    add("Reconciliation between the two AI facts", "Lots started: warehouse fact = medicine fact", "SELECT (SELECT SUM(LotsStarted) FROM Fact_Inventory360_WarehouseMonthly) - (SELECT SUM(LotsStarted) FROM Fact_Enterprise360_Monthly)")
    add("Reconciliation between the two AI facts", "Closing stock of the last month: warehouse fact = medicine fact",
        "SELECT (SELECT SUM(ClosingStockPacks) FROM Fact_Inventory360_WarehouseMonthly WHERE MonthKey = (SELECT MAX(MonthKey) FROM Dim_Month)) - (SELECT SUM(ClosingStockPacks) FROM Fact_Enterprise360_Monthly WHERE MonthKey = (SELECT MAX(MonthKey) FROM Dim_Month))")
    add("Reconciliation between the two AI facts", "Hospital demand served by warehouses = hospital consumed packs", "SELECT (SELECT SUM(ServedConsumedPacks) FROM Fact_Inventory360_WarehouseMonthly) - (SELECT SUM(HospitalConsumedPacks) FROM Fact_Enterprise360_Monthly)")
    add("Business rules", "DemandPacks = SalesPacks + HospitalConsumedPacks", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly WHERE DemandPacks <> SalesPacks + HospitalConsumedPacks")
    add("Business rules", "SupplyDemandGapPacks = ReceivedPacks - DemandPacks", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly WHERE SupplyDemandGapPacks <> ReceivedPacks - DemandPacks")
    add("Business rules", "No negative packs or values", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly WHERE SalesPacks < 0 OR HospitalConsumedPacks < 0 OR ReceivedPacks < 0 OR ClosingStockPacks < 0 OR StockValueCostUSD < 0")
    add("Business rules", "Active pairs = sum of the four stock status counts", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly WHERE PairsActive <> PairsStockout + PairsCriticalLow + PairsHealthy + PairsOverstock")
    add("Business rules", "Near-expiry value never exceeds the stock value", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly WHERE NearExpiryValue90USD > StockValueCostUSD + 0.01")
    add("Business rules", "Confirmed alert lots never exceed lots started", "SELECT COUNT(*) FROM Fact_Enterprise360_Monthly WHERE LotsConfirmedAlert > LotsStarted")
    add("Business rules", "Risk score = sum of the label points (junk dimension is consistent)",
        "SELECT COUNT(*) FROM Dim_RiskProfile WHERE RiskScore <> (CASE StockStatus WHEN 'Stockout' THEN 3 WHEN 'Critical or Low' THEN 2 WHEN 'Overstock' THEN 1 ELSE 0 END) + (CASE SupplyBalance WHEN 'Shortfall' THEN 2 ELSE 0 END) + (CASE ColdChainRisk WHEN 'Confirmed alert' THEN 3 WHEN 'Possible exposure' THEN 1 ELSE 0 END) + (CASE ExpiryRisk WHEN 'Near expiry' THEN 2 ELSE 0 END)")
    add("Business rules", "Risk band follows the score (High >= 6, Medium 3-5, Low <= 2)", "SELECT COUNT(*) FROM Dim_RiskProfile WHERE RiskBand <> CASE WHEN RiskScore >= 6 THEN 'High' WHEN RiskScore >= 3 THEN 'Medium' ELSE 'Low' END")
    add("Business rules", "A month without sensor data never has the label Clean or Confirmed alert", "SELECT COUNT(*) FROM Fact_Inventory360_WarehouseMonthly f JOIN Dim_RiskProfile r ON r.RiskProfileKey = f.RiskProfileKey WHERE f.HasSensorData = 0 AND r.ColdChainRisk <> 'No sensor data'")
    add("Business rules", "Hospitals: all link rules are SameState or SameRegion (no hospital left on the default)", "SELECT COUNT(*) FROM Dim_HospitalServing WHERE LinkRule NOT IN ('SameState', 'SameRegion')")
    for f, s in [("Fact_Sales", "stg_pharmacy_sales"), ("Fact_HospitalDemand", "stg_hospital_demand"), ("Fact_ManufacturingBatch", "stg_manufacturing"), ("Fact_DeliveryLine", "stg_delivery"),
                 ("Fact_InventorySnapshot", "stg_warehouse_snapshot"), ("Fact_SensorReading", "stg_iot_readings")]:
        n = con.execute(f"SELECT COUNT(*) FROM {f}").fetchone()[0]
        add("Phase 1 to 3 untouched (rows = staging)", f"{f} rows = staging.{s} rows", f"SELECT {n} - COUNT(*) FROM staging.{s}", source="pg")
    add("Phase 1 to 3 untouched (rows = staging)", "Fact_StockCoverDaily still exists and is not empty", "SELECT CASE WHEN COUNT(*) > 0 THEN 0 ELSE 1 END FROM Fact_StockCoverDaily")
    add("Phase 1 to 3 untouched (rows = staging)", "Fact_LotTrace rows = Dim_Lot rows", "SELECT (SELECT COUNT(*) FROM Fact_LotTrace) - (SELECT COUNT(*) FROM Dim_Lot)")
    checks_df = pd.DataFrame(checks)

    n_ent = con.execute("SELECT COUNT(*) FROM Fact_Enterprise360_Monthly").fetchone()[0]
    n_wh = con.execute("SELECT COUNT(*) FROM Fact_Inventory360_WarehouseMonthly").fetchone()[0]
    n_months = con.execute("SELECT COUNT(*) FROM Dim_Month").fetchone()[0]
    fm, lm = con.execute("SELECT MIN(YearMonth), MAX(YearMonth) FROM Dim_Month").fetchone()
    sm = con.execute("SELECT COUNT(DISTINCT MonthKey) FROM Fact_Enterprise360_Monthly WHERE HasSensorData = 1").fetchone()[0]
    tech = pd.DataFrame([
        ("Fact constellation", "12 facts of 4 phases share the conformed dimensions Dim_Medicine, Dim_Calendar, Dim_Warehouse, Dim_Plant, Dim_Lot, Dim_Carrier, Dim_Hospital, Dim_Channel (see Bus_Matrix); 2 integrated facts sit on top", f"{len(bus_df)} facts on the bus matrix"),
        ("Conformed dimensions", "Reused, never rebuilt by the AI mart; the surrogate keys of Phase 2 are rebuilt by the Phase 2 DAG, so the master DAG always runs SDI, IER, EET before AI", "8 conformed dimensions"),
        ("Aggregate / periodic snapshot facts", "Month grain facts pre-aggregate 6 base facts, so a drill-across over 4 marts becomes one table read", "see Query_Log: base facts vs integrated fact"),
        ("SCD Type 2 point in time", "MedicineSK = the Dim_Medicine version valid on the last day of the month", "0 rows with an invalid version (Integrity_Checks)"),
        ("Junk dimension", "Dim_RiskProfile combines 4 labels (stock, supply balance, cold chain, expiry) with a score and band", "160 combinations"),
        ("Bridge table", "Dim_HospitalServing assigns hospitals to a serving warehouse so hospital demand can be shown per warehouse", "12 hospitals: 8 SameState, 4 SameRegion"),
        ("Conformed month dimension", "Dim_Month rolled up from Dim_Calendar; MonthEndDateKey keeps the link to the date dimension", f"{n_months} months, {fm} to {lm}"),
        ("Honest gaps", "Months without sensor data get 'No sensor data', not 'Clean'", f"{sm} of {n_months} months have sensor data"),
        ("Orchestration", "Master DAG master_ai_pipeline: generator, SDI, IER, EET, AI as task groups; parameter scope (full or integrate_only)", "see Master_Run_SLA"),
        ("Cross-mart sensors", "Gate sensors poll the metrics tables until each mart has exactly the rows of its staging table", "see Gate_Log"),
        ("SLA monitoring and retry policy", "Each task logs duration against an SLA budget (MET / BREACHED / FAILED); retries and timeouts per task class", "see Master_Run_SLA"),
        ("Multi-threaded generator", "One thread per source family plus a heartbeat thread; dependency IoT after shipments; retries with back-off; 24/7 mode with a stop file", "see Generator"),
    ], columns=["technique", "where_and_how", "evidence"])

    sla = pg_df("SELECT run_id, task_id, mart, try_number, started_at, duration_s, sla_s, status, error FROM staging.sla_monitoring ORDER BY id DESC LIMIT 300")
    gates = pg_df("SELECT run_id, gate, checked_at, ready, detail FROM staging.gate_log ORDER BY id DESC LIMIT 200")
    gen = pg_df("SELECT started_at, cycle, stream, thread_name, attempt, seconds, new_files, new_rows, status, error FROM staging.generator_log ORDER BY log_id DESC LIMIT 200")
    gst = pg_df("SELECT * FROM staging.generator_status ORDER BY stream")
    gen_sheet = pd.concat([gst.assign(section="status"), gen.assign(section="log")], ignore_index=True, sort=False) if len(gst) or len(gen) else pd.DataFrame({"note": ["generator not run yet"]})
    ql = con.execute("SELECT query_name, ROUND(execution_time_ms, 2) AS execution_time_ms, rows_returned, executed_at FROM Query_Execution_Log WHERE query_name LIKE 'AI %' ORDER BY executed_at, log_id").df()
    con.close()

    readme = pd.DataFrame({"Item": ["Project", "Deliverable", "Mart", "Generated at", "Scope", "Sheets", "How to refresh"], "Description": [
        "Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI (Narin Nadeem 29167, Ayesha Salahuddin 29157)",
        "Milestone 5 (bonus) - Milestone.5.AI.DWH.Excel",
        "Phase 4: All Integrated (AI) - enterprise fact constellation over the SDI, IER and EET marts, solving the inventory management problem (supply, demand, stock, expiry, cold chain risk)",
        datetime.now().strftime("%Y-%m-%d %H:%M"),
        f"{len(bus_df)} facts on the bus matrix; 2 integrated facts ({n_ent:,} and {n_wh:,} rows); horizon {fm} to {lm}",
        "Bus_Matrix, Star_Schema, Data_Dictionary, Row_Counts, Integrity_Checks, DW_Techniques, Master_Run_SLA, Gate_Log, Generator, Query_Log, Assumptions",
        "Trigger master_ai_pipeline in Airflow (scope full or integrate_only); when it is green, run python scripts\\build_ai_dwh_excel.py."]})
    sheets = {"README": readme, "Bus_Matrix": bus_df, "Star_Schema": star_df, "Data_Dictionary": dd_df, "Row_Counts": counts_df, "Integrity_Checks": checks_df, "DW_Techniques": tech,
              "Master_Run_SLA": sla, "Gate_Log": gates, "Generator": gen_sheet, "Query_Log": ql, "Assumptions": pd.DataFrame(ASSUMPTIONS, columns=["area", "assumption"])}

    from openpyxl.chart import BarChart, Reference
    from openpyxl.formatting.rule import CellIsRule
    from openpyxl.styles import Alignment, Font, PatternFill
    os.makedirs(os.path.dirname(EXCEL_PATH), exist_ok=True)
    with pd.ExcelWriter(EXCEL_PATH, engine="openpyxl", datetime_format="yyyy-mm-dd hh:mm", date_format="yyyy-mm-dd") as xw:
        for name, df in sheets.items():
            df.to_excel(xw, sheet_name=name, index=False)
        wb = xw.book
        for ws in wb.worksheets:
            for c in ws[1]:
                c.font, c.fill, c.alignment = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="1F4E78"), Alignment(horizontal="center")
            for cc in ws.columns:
                w = max(len(str(c.value)) if c.value is not None else 0 for c in cc[:60])
                ws.column_dimensions[cc[0].column_letter].width = min(max(12, w + 2), 60)
            ws.freeze_panes = "A2"
            for row in ws.iter_rows(min_row=2):
                for c in row:
                    if isinstance(c.value, str) and len(c.value) > 60:
                        c.alignment = Alignment(wrap_text=True, vertical="top")
        ws = wb["Integrity_Checks"]
        for val, color in (("PASS", "C6EFCE"), ("FAIL", "FFC7CE"), ("ERROR", "FFC7CE")):
            ws.conditional_formatting.add(f"E2:E{ws.max_row}", CellIsRule(operator="equal", formula=[f'"{val}"'], fill=PatternFill("solid", bgColor=color)))
        ws = wb["Row_Counts"]
        ch = BarChart(); ch.type = "bar"; ch.title, ch.width, ch.height = "Rows per table (facts, dimensions, bi)", 18, 14
        ch.add_data(Reference(ws, min_col=3, min_row=1, max_row=len(counts_df) + 1), titles_from_data=True)
        ch.set_categories(Reference(ws, min_col=2, min_row=2, max_row=len(counts_df) + 1))
        ws.add_chart(ch, "E2")
        if len(ql):
            ws = wb["Query_Log"]
            ch = BarChart(); ch.title, ch.width, ch.height = "AI query times (ms, all runs)", 20, 10
            ch.add_data(Reference(ws, min_col=2, min_row=1, max_row=len(ql) + 1), titles_from_data=True)
            ch.set_categories(Reference(ws, min_col=1, min_row=2, max_row=len(ql) + 1))
            ws.add_chart(ch, "G2")
    n_pass = int((checks_df.status == "PASS").sum())
    print(f"  objects documented : {len(star_df)} | AI columns documented: {int((dd_df.description != '').sum())} of {len(dd_df)}")
    for _, r in dd_df[dd_df.description == ""].head(10).iterrows():
        print(f"     undocumented: {r['table']}.{r['column']}")
    print(f"  bus matrix         : {len(bus_df)} facts x {len(dims)} dimensions")
    print(f"  integrity checks   : {n_pass} PASS of {len(checks_df)}" + ("" if n_pass == len(checks_df) else "  <-- LOOK AT THE FAIL / ERROR ROWS"))
    for _, r in checks_df[checks_df.status != "PASS"].iterrows():
        print(f"     {r['status']}: {r['check']} -> {r['result']}")
    print(f"  SLA rows: {len(sla)} | gate checks: {len(gates)} | generator log rows: {len(gen)} | AI queries logged: {len(ql)}")
    print("  Excel              :", EXCEL_PATH)


if __name__ == "__main__":
    build()
