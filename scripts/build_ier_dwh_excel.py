"""
Milestone.3.IER.DWH.Excel - documentation and evidence of the Phase 2 (IER) data warehouse.

Reads the DuckDB star schema (read-only) and the Postgres staging/metrics tables, and writes ONE workbook:
  data/bi_exports/Milestone.3.IER.DWH.Excel.xlsx

Sheets: README, Star_Schema, Data_Dictionary, Row_Counts, Integrity_Checks, DW_Techniques, Pipeline_Metrics,
        Query_Log, Oversampling_Log, Assumptions     (2 native charts: row counts and query times)

Run by hand (Docker running, no DAG running):   python scripts\\build_ier_dwh_excel.py
"""
import os
from datetime import datetime

import duckdb
import pandas as pd
import psycopg2

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
OVERSAMPLING_LOG = os.path.join(BASE_DIR, "data", "oversampling_log.csv")
EXCEL_PATH = os.path.join(BASE_DIR, "data", "bi_exports", "Milestone.3.IER.DWH.Excel.xlsx")
IN_DOCKER = os.path.exists("/.dockerenv")
PG = {"host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
      "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)), "dbname": "staging", "user": "dwh", "password": "dwh123"}

# name -> (type, grain, kind / technique, keys, source, description)
TABLES = {
    "Fact_InventorySnapshot": ("Fact", "1 lot x 1 day", "Periodic snapshot fact (physically sorted by SnapshotDate; Parquet copy partitioned by year/month)",
                               "PK InventorySnapshotID (degenerate); FK SnapshotDateKey, ExpiryDateKey, WarehouseKey, LotKey, MedicineSK, FlagsKey, ExpiryBucketKey",
                               "04_warehouse_data.csv -> staging.stg_warehouse_snapshot", "Daily stock position of every warehouse lot: quantities, value at cost, days to expiry."),
    "Fact_ManufacturingBatch": ("Fact", "1 production batch", "Transaction fact", "PK ManufacturingOrderID (degenerate); FK OrderDateKey, CompletionDateKey, ReleaseDateKey, ExpiryDateKey, PlantKey, MedicineSK",
                                "02_manufacturing_data.csv -> staging.stg_manufacturing", "Production batches: quantities, yield, cost, quality status."),
    "Fact_DeliveryLine": ("Fact", "1 shipment line (plant to warehouse)", "Transaction fact", "PK ShipmentID + ShipmentLineNumber (degenerate); FK DispatchDateKey, PromisedDateKey, DeliveryDateKey, PlantKey, WarehouseKey, MedicineSK",
                          "03_manufacturer_delivery_data.csv -> staging.stg_delivery", "Replenishment deliveries: quantities, on time / in full flags, freight."),
    "Fact_StockCoverDaily": ("Fact", "1 warehouse x 1 medicine x 1 day", "Derived periodic snapshot fact (days of cover, stock status)", "FK SnapshotDateKey, WarehouseKey, MedicineSK",
                             "Built from 04 (all lots of a medicine summed per warehouse)", "Stockout Risk: stock, 30-day demand, days of cover and status (Stockout, Critical, Low, Healthy, Overstock, Inactive)."),
    "Dim_Calendar": ("Dimension", "1 calendar day (2023-01-01 to 2031-12-31)", "Conformed date dimension; ROLE-PLAYING through 6 views", "PK DateKey (YYYYMMDD)", "generated", "Full calendar, because the Phase 1 Dim_Date only holds dates found in sales and demand data."),
    "Dim_Warehouse": ("Dimension", "1 regional warehouse", "Type 1 dimension (attributes do not change in the source)", "PK WarehouseKey; business key WarehouseID", "04 + 03", "Warehouse name, location and total capacity."),
    "Dim_Plant": ("Dimension", "1 manufacturing plant", "Type 1 dimension", "PK PlantKey; business key PlantID", "02 + 03", "Plant name and GLN."),
    "Dim_Lot": ("Dimension", "1 warehouse lot", "Type 1 dimension", "PK LotKey; business key WarehouseLotID", "04", "Lot attributes: batch, shipment, medicine, storage condition, expiry."),
    "Dim_InventoryFlags": ("Dimension (junk)", "1 distinct combination of status and flags", "JUNK dimension", "PK FlagsKey", "04", "Combines inventory status and five Y/N flags so the fact table stays narrow."),
    "Dim_ExpiryBucket": ("Dimension (banding)", "1 days-to-expiry band", "Banding dimension", "PK ExpiryBucketKey", "defined in code", "Expired, 0-30, 31-60, 61-90, 91-180, over 180 days."),
    "Dim_MedicinePolicy": ("Dimension", "1 medicine", "Type 1 dimension (inventory policy)", "PK MedicineID", "01_master_data.csv -> staging.stg_master_data", "Safety stock days, review cycle, shelf life."),
    "Dim_Medicine": ("Dimension (conformed, from Phase 1)", "1 medicine version", "SCD Type 2 (MedicineSK, RowEffectiveDate, RowExpiryDate, IsCurrent)", "PK MedicineSK; business key MedicineID", "Phase 1 (01_master_data.csv)",
                     "Shared with the Phase 1 sales mart. IER facts join it at a POINT IN TIME: snapshot date between RowEffectiveDate and RowExpiryDate."),
    "Summary_IER_Stock_Status": ("Summary view", "warehouse x status (latest day)", "Pre-aggregated view for reporting", "-", "Fact_StockCoverDaily", "Fast read for the stock status dashboards."),
}
for role in ("Snapshot", "Expiry", "Order", "Release", "Dispatch", "Delivery"):
    TABLES[f"Dim_{role}Date"] = ("Dimension (role-playing view)", "1 calendar day", f"ROLE-PLAYING view of Dim_Calendar ({role.lower()} date)", f"PK {role}DateKey", "Dim_Calendar", f"The calendar used in the role of the {role.lower()} date.")

COLS = {
    "Fact_InventorySnapshot": {
        "InventorySnapshotID": "Snapshot identifier (grain: one lot on one day)", "SnapshotDateKey": "FK to Dim_SnapshotDate (YYYYMMDD)", "ExpiryDateKey": "FK to Dim_ExpiryDate (batch expiry date)",
        "WarehouseKey": "FK to Dim_Warehouse", "LotKey": "FK to Dim_Lot", "MedicineSK": "FK to Dim_Medicine (version valid on the snapshot date)", "MedicineID": "Medicine business key",
        "FlagsKey": "FK to Dim_InventoryFlags (junk)", "ExpiryBucketKey": "FK to Dim_ExpiryBucket", "DaysToExpiry": "Days from the snapshot date to the batch expiry date",
        "OpeningQuantityPacks": "Stock at start of day, packs", "ReceivedQuantityPacks": "Packs received that day", "QuarantineQuantityPacks": "Packs in quarantine",
        "AvailableQuantityPacks": "Packs free to pick", "ReservedQuantityPacks": "Packs reserved for orders", "PickedQuantityPacks": "Packs picked that day", "ShippedQuantityPacks": "Packs shipped that day",
        "DamagedQuantityPacks": "Packs damaged that day", "ExpiredQuantityPacks": "Packs written off as expired", "ClosingQuantityPacks": "Stock at end of day, packs",
        "StockValueCostUSD": "Closing packs x unit manufacturing cost valid on that date (SCD2), USD", "StockValueWholesaleUSD": "Closing packs x wholesale price valid on that date, USD",
        "AllocatedBinCapacityPacks": "Bin capacity allocated to the lot, packs", "DockToStockHours": "Hours from dock to stock (receipt day only)", "OrderPickingAccuracyPct": "Picking accuracy of the day, percent"},
    "Fact_ManufacturingBatch": {
        "ManufacturingOrderID": "Manufacturing order identifier (grain)", "ProductionBatchID": "Production batch identifier", "OrderDateKey": "FK to Dim_OrderDate", "CompletionDateKey": "FK to Dim_Calendar (actual completion)",
        "ReleaseDateKey": "FK to Dim_ReleaseDate", "ExpiryDateKey": "FK to Dim_ExpiryDate", "PlantKey": "FK to Dim_Plant", "MedicineSK": "FK to Dim_Medicine (version valid on the order date)", "MedicineID": "Medicine business key",
        "BatchStatus": "Released or Rejected", "QualityTestStatus": "Quality test result", "DeviationFlag": "Y if a deviation was recorded", "PlannedQuantityPacks": "Planned quantity", "ActualQuantityPacks": "Produced quantity",
        "RejectedQuantityPacks": "Rejected by quality", "ReleasedQuantityPacks": "Released to sale", "YieldPct": "Released / actual x 100", "DelayDays": "Days late against plan",
        "TotalManufacturingCostUSD": "Labor + material + overhead, USD", "CostPerReleasedPackUSD": "Total cost / released packs, USD"},
    "Fact_DeliveryLine": {
        "ShipmentID": "Shipment identifier (part of the grain)", "ShipmentLineNumber": "Line within the shipment (part of the grain)", "ProductionBatchID": "Batch the line was filled from",
        "DispatchDateKey": "FK to Dim_DispatchDate", "PromisedDateKey": "FK to Dim_Calendar (promised delivery)", "DeliveryDateKey": "FK to Dim_DeliveryDate (actual delivery)", "PlantKey": "FK to Dim_Plant (origin)",
        "WarehouseKey": "FK to Dim_Warehouse (destination)", "MedicineSK": "FK to Dim_Medicine (version valid on dispatch date)", "MedicineID": "Medicine business key",
        "OnTimeDeliveryFlag": "Y if delivered on or before the promised date", "InFullDeliveryFlag": "Y if nothing was short or damaged", "OTIFFlag": "Y if on time and in full", "ColdChainRequiredFlag": "Y if 2-8 C transport",
        "ShippedQuantityPacks": "Packs shipped", "ReceivedQuantityPacks": "Packs received", "DamagedQuantityPacks": "Packs damaged in transit", "ShortQuantityPacks": "Packs short",
        "TransitHours": "Transit time, hours", "DistanceMiles": "Distance, miles", "FreightCostUSD": "Freight cost, USD"},
    "Fact_StockCoverDaily": {
        "SnapshotDateKey": "FK to Dim_SnapshotDate", "WarehouseKey": "FK to Dim_Warehouse", "MedicineSK": "FK to Dim_Medicine (point in time)", "MedicineID": "Medicine business key",
        "ClosingStockPacks": "Stock of the medicine in the warehouse, all lots, packs", "ShippedPacks": "Packs shipped that day", "ShippedLast30dPacks": "Packs shipped in the last 30 days",
        "AvgDailyShippedPacks": "ShippedLast30dPacks / 30", "SafetyStockDays": "Safety stock target of the medicine (Dim_MedicinePolicy)", "DaysOfCover": "Stock / average daily shipped; blank if no demand",
        "DaysOfCoverCapped": "Days of cover capped at 365 for display", "CoverStatus": "Stockout, Critical, Low, Healthy, Overstock, Inactive", "RecentDemandFlag": "Y if packs were shipped in the last 30 days", "StockValueCostUSD": "Stock x unit cost (point in time), USD"},
    "Dim_Calendar": {"DateKey": "Date key YYYYMMDD", "FullDate": "Calendar date", "Year": "Year", "Quarter": "Quarter 1-4", "Month": "Month 1-12", "MonthName": "Month name", "YearMonth": "YYYY-MM", "Day": "Day of month", "DayName": "Weekday name", "IsWeekend": "True on Saturday and Sunday"},
    "Dim_Warehouse": {"WarehouseKey": "Surrogate key", "WarehouseID": "Business key", "WarehouseGLN": "GS1 location number", "WarehouseName": "Name", "City": "City", "State": "State", "CountryCode": "Country", "TotalCapacityPacks": "Total capacity, packs"},
    "Dim_Plant": {"PlantKey": "Surrogate key", "PlantID": "Business key", "PlantGLN": "GS1 location number", "PlantName": "Name"},
    "Dim_Lot": {"LotKey": "Surrogate key", "WarehouseLotID": "Business key", "ProductionBatchID": "Batch of the lot", "InboundShipmentID": "Inbound shipment", "InboundShipmentLineNumber": "Inbound shipment line",
                "MedicineID": "Medicine", "GTIN14": "Product barcode", "WarehouseID": "Warehouse holding the lot", "StorageZoneID": "Storage zone", "StorageCondition": "2-8 C or 15-25 C", "BatchExpiryDate": "Expiry date of the batch",
                "FirstSnapshotDate": "Date of the first snapshot (receipt)", "AllocatedBinCapacityPacks": "Bin capacity, packs"},
    "Dim_InventoryFlags": {"FlagsKey": "Surrogate key", "InventoryStatus": "Available, Near expiry, Quarantined, Depleted or Expired", "StockoutFlag": "Y if the lot is empty or expired", "NearExpiryFlag": "Y if the status is Near expiry (180 days or less)",
                           "FEFOComplianceFlag": "Y if dispatch followed first-expiry-first-out", "CycleCountPerformedFlag": "Y if a cycle count was done", "WarehouseActivityStatus": "Main warehouse activity of the day"},
    "Dim_ExpiryBucket": {"ExpiryBucketKey": "Surrogate key", "BucketName": "Band name", "MinDays": "Lowest days to expiry in the band", "MaxDays": "Highest days to expiry in the band", "SortOrder": "Sort order"},
    "Dim_MedicinePolicy": {"MedicineID": "Business key", "SafetyStockDays": "Safety stock target, days of demand", "ReorderReviewCycleDays": "Days between reorder reviews", "ShelfLifeMonths": "Shelf life in months",
                           "MinimumRemainingShelfLifeDays": "Minimum remaining shelf life at delivery, days", "ManufacturingLeadTimeDays": "Manufacturing lead time, days"},
    "Dim_Medicine": {"MedicineSK": "Surrogate key of the medicine version (SCD Type 2)", "MedicineID": "Business identifier of the medicine", "InternalSKU": "Internal stock keeping unit code",
                     "GTIN14": "14-digit GS1 trade item number", "GenericName": "Generic drug name", "FictionalBrandName": "Fictional brand name", "DiseaseCategory": "Disease area",
                     "TherapeuticClass": "Therapeutic drug class", "DosageForm": "Pharmaceutical form", "Strength": "Dose strength", "ColdChainFlag": "Y if the medicine needs cold-chain storage",
                     "StorageMinTempC": "Minimum storage temperature, C", "StorageMaxTempC": "Maximum storage temperature, C", "UnitManufacturingCostUSD": "Manufacturing cost per pack, USD (changes between versions)",
                     "WholesalePriceUSD": "Wholesale price per pack, USD (changes between versions)", "RecommendedRetailPriceUSD": "Recommended retail price per pack, USD",
                     "RowEffectiveDate": "SCD2: first date this version is valid", "RowExpiryDate": "SCD2: last date this version is valid (9999-12-31 = open)", "IsCurrent": "SCD2: true for the current version"},
    "Summary_IER_Stock_Status": {"WarehouseID": "Warehouse", "WarehouseName": "Warehouse name", "CoverStatus": "Stock status", "PairCount": "Warehouse x medicine pairs", "StockPacks": "Packs", "StockValueCostUSD": "Value at cost, USD"},
}

ASSUMPTIONS = [
    ("Data", "Source files 02, 03 and 04 are synthetic. Everything after 2025-12-31 is generated by our oversampling step (30 days per batch, 2 batches per DAG run), so step changes after 2025-12 come from the generator, not from business performance."),
    ("Data", "The 5 Rejected batches in file 02 have no delivery line. We keep them in Fact_ManufacturingBatch and never create deliveries for them."),
    ("Oversampling", "A new batch adds 16 Released production batches, 1 to 3 delivery lines per batch to different warehouses (all lines get ShipmentLineNumber 1), and the next 30 days of warehouse snapshots. Logistics fields (carrier, distance, transit) are copied from a real line of the same medicine."),
    ("Oversampling", "Warehouse lots follow the rules of the real file: closing = opening + received - damaged - shipped - transfer out - expired; 2 quarantine days; Near expiry at 180 days or less; a lot ends when it is Depleted or Expired; FEFO breaches happen in 3.5% of snapshots."),
    ("Metric", "Demand of a warehouse x medicine pair = packs shipped in the last 30 days / 30. Days of cover = stock / demand, shown capped at 365."),
    ("Metric", "Safety stock days come from the master data (21 to 49 days). Stockout = zero stock with demand; Critical < 0.5 x safety stock; Low < 1 x; Healthy 1 to 3 x; Overstock > 3 x, or stock with no shipment in 30 days; Inactive = no stock and no demand (excluded from shares)."),
    ("Metric", "The StockoutFlag of file 04 only marks empty or expired LOTS, so it is not used as stockout risk. NearExpiryFlag equals the status Near expiry (180 days or less); our 30/60/90 buckets come from DaysToExpiry."),
    ("Metric", "Value at risk uses the unit manufacturing cost valid on the snapshot date (SCD2 point in time); wholesale value is stored as well."),
    ("Metric", "Targets (stockout 10%, overstock 25%, near-expiry 2%, FEFO 98%, utilisation 60%) are our assumptions because the data set has none."),
    ("Model", "Dim_Medicine is the conformed SCD Type 2 dimension of Phase 1 and is not rebuilt in Phase 2. Only MED001 has a second version (from 2024-07-01)."),
    ("Model", "Dim_Calendar covers 2023-2031 because expiry dates reach 2029 and beyond. The IER mart is rebuilt from staging on every run, so surrogate keys are consistent inside one build."),
    ("Platform", "The pipeline is started by hand from the Airflow UI (no API, no file watcher). Both DAGs share the Airflow pool duckdb_writer (1 slot), so only one task opens warehouse.duckdb at a time."),
    ("Platform", "The Parquet copy of Fact_InventorySnapshot demonstrates partitioning by SnapshotDate. At about 120k rows the sorted table is already fast, and Parquet is slowest inside the Airflow container (many small files over the Windows shared folder)."),
]


def pg_df(sql):
    c = psycopg2.connect(**PG)
    try:
        return pd.read_sql(sql, c)
    finally:
        c.close()


def build():
    print("=" * 65)
    print("BUILDING Milestone.3.IER.DWH.Excel")
    print("=" * 65)
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    names = {r[0]: r[1] for r in con.execute("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'main'").fetchall()}

    # ---- Star_Schema + Row_Counts + Data_Dictionary
    star, counts, dd = [], [], []
    for t, (typ, grain, kind, keys, source, desc) in TABLES.items():
        if t not in names:
            continue
        n = con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
        star.append({"table": t, "type": typ, "grain": grain, "kind_or_technique": kind, "keys": keys, "source": source, "rows": n, "description": desc})
        if names[t] == "BASE TABLE":
            counts.append({"layer": "mart", "table": t, "rows": n})
        for cid, col, ctype, *_ in con.execute(f'PRAGMA table_info("{t}")').fetchall():
            d = {k.lower(): v for k, v in COLS.get(t, {}).items()}.get(col.lower(), "")
            if not d and t.startswith("Dim_") and t.endswith("Date") and t != "Dim_Calendar":
                d = f"Role-playing copy of the Dim_Calendar column {col.replace(t[4:-4], '', 1) or col}"
            dd.append({"table": t, "column": col, "type": ctype, "description": d})
    star_df, dd_df = pd.DataFrame(star), pd.DataFrame(dd)

    stg = pg_df("SELECT 'staging' AS layer, 'stg_manufacturing' AS table, COUNT(*) AS rows FROM staging.stg_manufacturing UNION ALL "
                "SELECT 'staging', 'stg_delivery', COUNT(*) FROM staging.stg_delivery UNION ALL "
                "SELECT 'staging', 'stg_warehouse_snapshot', COUNT(*) FROM staging.stg_warehouse_snapshot")
    counts_df = pd.concat([stg, pd.DataFrame(counts)], ignore_index=True)

    # ---- Integrity_Checks (live)
    checks = []
    def add(group, name, sql, expected=0, source="duckdb"):
        val = con.execute(sql).fetchone()[0] if source == "duckdb" else pg_df(sql).iloc[0, 0]
        val = int(val) if val is not None else None
        checks.append({"group": group, "check": name, "result": val, "expected": expected, "status": "PASS" if val == expected else "FAIL"})
    for fact, col, dim in [("Fact_InventorySnapshot", "WarehouseKey", "Dim_Warehouse"), ("Fact_InventorySnapshot", "LotKey", "Dim_Lot"), ("Fact_InventorySnapshot", "MedicineSK", "Dim_Medicine"),
                           ("Fact_InventorySnapshot", "FlagsKey", "Dim_InventoryFlags"), ("Fact_InventorySnapshot", "ExpiryBucketKey", "Dim_ExpiryBucket"),
                           ("Fact_ManufacturingBatch", "PlantKey", "Dim_Plant"), ("Fact_ManufacturingBatch", "MedicineSK", "Dim_Medicine"),
                           ("Fact_DeliveryLine", "WarehouseKey", "Dim_Warehouse"), ("Fact_DeliveryLine", "PlantKey", "Dim_Plant"), ("Fact_DeliveryLine", "MedicineSK", "Dim_Medicine"),
                           ("Fact_StockCoverDaily", "WarehouseKey", "Dim_Warehouse"), ("Fact_StockCoverDaily", "MedicineSK", "Dim_Medicine")]:
        add("Referential integrity", f"{fact}.{col} has no orphan in {dim}", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN {dim} d ON d.{col} = f.{col} WHERE d.{col} IS NULL")
    for fact, col in [("Fact_InventorySnapshot", "SnapshotDateKey"), ("Fact_InventorySnapshot", "ExpiryDateKey"), ("Fact_ManufacturingBatch", "OrderDateKey"), ("Fact_ManufacturingBatch", "ReleaseDateKey"),
                      ("Fact_ManufacturingBatch", "ExpiryDateKey"), ("Fact_DeliveryLine", "DispatchDateKey"), ("Fact_DeliveryLine", "DeliveryDateKey"), ("Fact_StockCoverDaily", "SnapshotDateKey")]:
        add("Referential integrity (role-playing dates)", f"{fact}.{col} exists in Dim_Calendar", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN Dim_Calendar d ON d.DateKey = f.{col} WHERE d.DateKey IS NULL")
    add("Uniqueness of the grain", "Fact_InventorySnapshot: one row per InventorySnapshotID", "SELECT COUNT(*) - COUNT(DISTINCT InventorySnapshotID) FROM Fact_InventorySnapshot")
    add("Uniqueness of the grain", "Fact_InventorySnapshot: one row per lot and day", "SELECT COUNT(*) FROM (SELECT LotKey, SnapshotDateKey FROM Fact_InventorySnapshot GROUP BY LotKey, SnapshotDateKey HAVING COUNT(*) > 1)")
    add("Uniqueness of the grain", "Fact_ManufacturingBatch: one row per ManufacturingOrderID", "SELECT COUNT(*) - COUNT(DISTINCT ManufacturingOrderID) FROM Fact_ManufacturingBatch")
    add("Uniqueness of the grain", "Fact_DeliveryLine: one row per ShipmentID + ShipmentLineNumber", "SELECT COUNT(*) - COUNT(DISTINCT ShipmentID || '-' || ShipmentLineNumber) FROM Fact_DeliveryLine")
    add("Uniqueness of the grain", "Fact_StockCoverDaily: one row per warehouse, medicine and day", "SELECT COUNT(*) FROM (SELECT SnapshotDateKey, WarehouseKey, MedicineID FROM Fact_StockCoverDaily GROUP BY SnapshotDateKey, WarehouseKey, MedicineID HAVING COUNT(*) > 1)")
    add("SCD Type 2 (point in time)", "Fact_InventorySnapshot rows whose Dim_Medicine version does not cover the snapshot date",
        "SELECT COUNT(*) FROM Fact_InventorySnapshot f JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey WHERE c.FullDate NOT BETWEEN m.RowEffectiveDate AND m.RowExpiryDate")
    add("SCD Type 2 (point in time)", "Fact_DeliveryLine rows whose Dim_Medicine version does not cover the dispatch date",
        "SELECT COUNT(*) FROM Fact_DeliveryLine f JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK JOIN Dim_Calendar c ON c.DateKey = f.DispatchDateKey WHERE c.FullDate NOT BETWEEN m.RowEffectiveDate AND m.RowExpiryDate")
    add("Business rules", "Fact_ManufacturingBatch: released quantity above actual quantity", "SELECT COUNT(*) FROM Fact_ManufacturingBatch WHERE ReleasedQuantityPacks > ActualQuantityPacks")
    add("Business rules", "Fact_InventorySnapshot: negative closing stock", "SELECT COUNT(*) FROM Fact_InventorySnapshot WHERE ClosingQuantityPacks < 0")
    add("Business rules", "Fact_DeliveryLine: received quantity above shipped quantity", "SELECT COUNT(*) FROM Fact_DeliveryLine WHERE ReceivedQuantityPacks > ShippedQuantityPacks")
    for fact, stg_t in [("Fact_InventorySnapshot", "stg_warehouse_snapshot"), ("Fact_ManufacturingBatch", "stg_manufacturing"), ("Fact_DeliveryLine", "stg_delivery")]:
        n_f = con.execute(f"SELECT COUNT(*) FROM {fact}").fetchone()[0]
        add("Reconciliation staging vs mart", f"{fact} rows = staging.{stg_t} rows", f"SELECT {n_f} - COUNT(*) FROM staging.{stg_t}", source="pg")
    sum_f = con.execute("SELECT SUM(ClosingQuantityPacks) FROM Fact_InventorySnapshot").fetchone()[0]
    add("Reconciliation staging vs mart", "Sum of closing packs: mart = staging", f"SELECT {int(sum_f)} - SUM(closingquantitypacks) FROM staging.stg_warehouse_snapshot", source="pg")
    add("Source data quality (staging)", "Snapshots where closing <> opening + in - out",
        "SELECT COUNT(*) FROM staging.stg_warehouse_snapshot WHERE openingquantitypacks + receivedquantitypacks + transferinquantitypacks - damagedquantitypacks - shippedquantitypacks "
        "- transferoutquantitypacks - expiredquantitypacks + adjustmentquantitypacks <> closingquantitypacks", source="pg")
    add("Source data quality (staging)", "Rejected rows of the IER files (stg_rejected_records)",
        "SELECT COUNT(*) FROM staging.stg_rejected_records WHERE source_file ~ '^(02_|03_|04_|incremental_(mfg|ship|wh)_)'", source="pg")
    checks_df = pd.DataFrame(checks)

    # ---- DW_Techniques (numbers are live)
    n_flags = con.execute("SELECT COUNT(*) FROM Dim_InventoryFlags").fetchone()[0]
    n_snap = con.execute("SELECT COUNT(*) FROM Fact_InventorySnapshot").fetchone()[0]
    n_med = con.execute("SELECT COUNT(*) FROM Dim_Medicine").fetchone()[0]
    d0, d1 = con.execute("SELECT MIN(c.FullDate), MAX(c.FullDate) FROM Fact_InventorySnapshot f JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey").fetchone()
    tech = pd.DataFrame([
        ("Fact table types", "Periodic snapshot (Fact_InventorySnapshot, Fact_StockCoverDaily) and transaction facts (Fact_ManufacturingBatch, Fact_DeliveryLine)", f"{n_snap:,} lot-day snapshots from {d0} to {d1}"),
        ("Slowly changing dimension Type 2", "Conformed Dim_Medicine from Phase 1; facts join with the version valid on the event date", f"{n_med} rows for 63 medicines; 0 facts point to a version that was not valid (see Integrity_Checks)"),
        ("Role-playing dimension", "Dim_Calendar used as snapshot, expiry, order, release, dispatch and delivery date (6 views)", "Fact_InventorySnapshot uses 2 roles, Fact_ManufacturingBatch 4, Fact_DeliveryLine 3"),
        ("Junk dimension", "Dim_InventoryFlags holds inventory status and 5 flags together", f"{n_flags} combinations replace 6 columns in {n_snap:,} fact rows"),
        ("Banding dimension", "Dim_ExpiryBucket (0-30, 31-60, 61-90, 91-180, over 180 days)", "Used for the Near-Expiry Risk Matrix"),
        ("Degenerate dimensions", "InventorySnapshotID, ManufacturingOrderID, ShipmentID + ShipmentLineNumber stay in the facts as identifiers", "No separate dimension tables"),
        ("Surrogate keys", "WarehouseKey, LotKey, PlantKey, FlagsKey, ExpiryBucketKey, MedicineSK", "Facts store keys only, not names"),
        ("Conformed dimension", "Dim_Medicine is shared by the sales mart (Phase 1) and the IER mart", "Same MedicineSK / MedicineID in both marts"),
        ("Partitioning / physical design", "Fact_InventorySnapshot is sorted by SnapshotDate; a Parquet copy is partitioned by SnapshotYear / SnapshotMonth", "See Query_Log: optimisation queries"),
        ("Query optimisation", "Pre-aggregated view Summary_IER_Stock_Status; derived fact Fact_StockCoverDaily so dashboards do not recompute 30-day windows", "See Query_Log"),
        ("Staging with validation", "Postgres staging, COPY bulk load, rejected rows with rule name, file registry so no file loads twice", "See Pipeline_Metrics"),
        ("Orchestration", "Airflow DAG phase2_ier_pipeline, 6 tasks, one function per task; shared pool duckdb_writer with the Phase 1 DAG", "6 tasks: synthesize, stage, transform, queries, metrics, publish"),
    ], columns=["technique", "where_and_how", "evidence"])

    # ---- Pipeline_Metrics, Query_Log, Oversampling_Log
    pm = pg_df("SELECT source_file, rows_processed, duration_seconds, status, created_at FROM staging.pipeline_metrics_batch "
               "WHERE source_file ~ '^(02_|03_|04_|incremental_(mfg|ship|wh)_)' ORDER BY created_at")
    ql = con.execute("SELECT query_name, ROUND(execution_time_ms, 2) AS execution_time_ms, rows_returned, executed_at FROM Query_Execution_Log "
                     "WHERE query_name LIKE 'IER%' ORDER BY executed_at").df()
    if os.path.exists(OVERSAMPLING_LOG):
        ol = pd.read_csv(OVERSAMPLING_LOG)
        ol = ol[ol["source"].isin(["manufacturing", "delivery", "warehouse_snapshot"])]
    else:
        ol = pd.DataFrame(columns=["generated_at", "source", "file", "rows", "period_start", "period_end", "total_value"])
    con.close()

    readme = pd.DataFrame({"Item": ["Project", "Deliverable", "Mart", "Generated at", "Scope", "Sheets", "How to refresh"], "Description": [
        "Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI (Narin Nadeem 29167, Ayesha Salahuddin 29157)",
        "Milestone 3 - Milestone.3.IER.DWH.Excel",
        "Phase 2: Inventory, Expiry and Replenishment (IER). Objective: fewer stockouts, less overstock, less expiry waste.",
        datetime.now().strftime("%Y-%m-%d %H:%M"),
        f"{len(star_df)} objects ({int((star_df.type.str.startswith('Fact')).sum())} facts, dimensions, 6 role-playing views, 1 summary view); latest snapshot date {d1}",
        "Star_Schema, Data_Dictionary, Row_Counts, Integrity_Checks, DW_Techniques, Pipeline_Metrics, Query_Log, Oversampling_Log, Assumptions",
        "Trigger phase2_ier_pipeline in Airflow; then run python scripts\\build_ier_dwh_excel.py to refresh this file."]})
    assum = pd.DataFrame(ASSUMPTIONS, columns=["area", "assumption"])
    sheets = {"README": readme, "Star_Schema": star_df, "Data_Dictionary": dd_df, "Row_Counts": counts_df, "Integrity_Checks": checks_df, "DW_Techniques": tech,
              "Pipeline_Metrics": pm, "Query_Log": ql, "Oversampling_Log": ol, "Assumptions": assum}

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
        for ws, col in ((wb["Integrity_Checks"], "E"),):
            ws.conditional_formatting.add(f"{col}2:{col}{ws.max_row}", CellIsRule(operator="equal", formula=['"PASS"'], fill=PatternFill("solid", bgColor="C6EFCE")))
            ws.conditional_formatting.add(f"{col}2:{col}{ws.max_row}", CellIsRule(operator="equal", formula=['"FAIL"'], fill=PatternFill("solid", bgColor="FFC7CE")))
        ws = wb["Row_Counts"]
        ch = BarChart(); ch.type = "bar"; ch.title, ch.width, ch.height = "Rows per table (staging and mart)", 18, 11
        ch.add_data(Reference(ws, min_col=3, min_row=1, max_row=len(counts_df) + 1), titles_from_data=True)
        ch.set_categories(Reference(ws, min_col=2, min_row=2, max_row=len(counts_df) + 1))
        ws.add_chart(ch, "E2")
        if len(ql):
            ws = wb["Query_Log"]
            ch = BarChart(); ch.title, ch.width, ch.height = "IER query times (ms, all runs)", 20, 10
            ch.add_data(Reference(ws, min_col=2, min_row=1, max_row=len(ql) + 1), titles_from_data=True)
            ch.set_categories(Reference(ws, min_col=1, min_row=2, max_row=len(ql) + 1))
            ws.add_chart(ch, "G2")
    n_pass = int((checks_df.status == "PASS").sum())
    print(f"  objects documented : {len(star_df)} | columns: {len(dd_df)} | undocumented columns: {int((dd_df.description == '').sum())}")
    print(f"  integrity checks   : {n_pass} PASS of {len(checks_df)}" + ("" if n_pass == len(checks_df) else "  <-- LOOK AT THE FAIL ROWS"))
    for _, r in checks_df[checks_df.status == "FAIL"].iterrows():
        print(f"     FAIL: {r['check']} -> {r['result']}")
    print("  Excel              :", EXCEL_PATH)


if __name__ == "__main__":
    build()
