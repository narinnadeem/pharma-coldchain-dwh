"""
Phase 2 (IER) star schema in DuckDB: Inventory, Expiry and Replenishment.

Reads the three IER staging tables (Postgres) and builds, inside data/warehouse.duckdb:

  Facts      Fact_InventorySnapshot   periodic snapshot, grain = 1 lot x 1 day, physically sorted by SnapshotDate
             Fact_ManufacturingBatch  transaction fact, grain = 1 production batch
             Fact_DeliveryLine        transaction fact, grain = 1 shipment line
             Fact_StockCoverDaily     derived periodic snapshot, grain = 1 warehouse x 1 medicine x 1 day
                                      (days of cover and status: Stockout, Critical, Low, Healthy, Overstock, Inactive;
                                      Overstock also covers DORMANT stock = stock on hand but no shipment in 30 days;
                                      Inactive = no stock and no demand, excluded from all shares)
  Dimensions Dim_Calendar             one full calendar (2023-2031), used as ROLE-PLAYING dimension through the views
                                      Dim_SnapshotDate, Dim_ExpiryDate, Dim_OrderDate, Dim_ReleaseDate,
                                      Dim_DispatchDate, Dim_DeliveryDate
             Dim_Warehouse, Dim_Plant, Dim_Lot
             Dim_InventoryFlags       JUNK dimension (status + Y/N flags combined)
             Dim_ExpiryBucket         banding dimension (Expired, 0-30, 31-60, 61-90, 91-180, over 180 days)
             Dim_MedicinePolicy       safety stock days etc. per medicine
             Dim_Medicine             CONFORMED from Phase 1 (SCD Type 2) - NOT rebuilt here; facts use a
                                      POINT-IN-TIME join (date between RowEffectiveDate and RowExpiryDate)

Phase 1 tables are never touched. Run after the Phase 1 DAG has built Dim_Medicine at least once.
Tables are rebuilt from staging on every run (same approach as build_datamart.py); surrogate keys are
therefore consistent inside one build.
"""
import os
import time

import duckdb
import pandas as pd
import psycopg2

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
PARQUET_DIR = os.path.join(BASE_DIR, "data", "parquet", "fact_inventory_snapshot")
IN_DOCKER = os.path.exists("/.dockerenv")
PG_CONFIG = {
    "host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
    "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)),
    "dbname": "staging", "user": "dwh", "password": "dwh123",
}

# ---- business rules (assumptions, also written in the report and in the BI metric contracts)
COVER_WINDOW_DAYS = 30        # demand = average daily shipped packs over the last 30 days
CRITICAL_MULTIPLE = 0.5       # cover below 0.5 x safety stock days  -> Critical
OVERSTOCK_MULTIPLE = 3.0      # cover above 3 x safety stock days    -> Overstock
COVER_CAP_DAYS = 365          # display cap, because shipping is lumpy (raw maximum is 44,614 days)

PIT = ("LEFT JOIN Dim_Medicine m ON m.MedicineID = {a}.MedicineID "
       "AND CAST({d} AS DATE) BETWEEN m.RowEffectiveDate AND m.RowExpiryDate")


def _t(label, t0):
    print(f"    -> {label} ({time.time() - t0:.1f}s)")


def build_ier_star_schema():
    print("=" * 65)
    print("BUILDING IER STAR SCHEMA (inventory, expiry, replenishment)")
    print("=" * 65)
    pg = psycopg2.connect(**PG_CONFIG)
    df_wh = pd.read_sql("SELECT * FROM staging.stg_warehouse_snapshot", pg)
    df_ship = pd.read_sql("SELECT * FROM staging.stg_delivery", pg)
    df_mfg = pd.read_sql("SELECT * FROM staging.stg_manufacturing", pg)
    df_pol = pd.read_sql("SELECT medicineid, safetystockdays, reorderreviewcycledays, shelflifemonths, "
                         "minimumremainingshelflifedays, manufacturingleadtimedays FROM staging.stg_master_data", pg)
    pg.close()
    print(f"    staging read: snapshots={len(df_wh):,} delivery lines={len(df_ship):,} batches={len(df_mfg):,}")

    con = duckdb.connect(DUCKDB_PATH)
    have = {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()}
    if "Dim_Medicine" not in have:
        con.close()
        raise RuntimeError("Dim_Medicine (Phase 1) not found. Run the Phase 1 DAG once first.")

    for v in ("Dim_SnapshotDate", "Dim_ExpiryDate", "Dim_OrderDate", "Dim_ReleaseDate", "Dim_DispatchDate", "Dim_DeliveryDate"):
        con.execute(f"DROP VIEW IF EXISTS {v};")
    for t in ("Dim_Calendar", "Dim_Warehouse", "Dim_Plant", "Dim_Lot", "Dim_InventoryFlags", "Dim_ExpiryBucket",
              "Dim_MedicinePolicy", "Fact_InventorySnapshot", "Fact_ManufacturingBatch", "Fact_DeliveryLine", "Fact_StockCoverDaily"):
        con.execute(f"DROP TABLE IF EXISTS {t};")

    # ---------------------------------------------------------------- dimensions
    t0 = time.time()
    con.execute("""
        CREATE TABLE Dim_Calendar AS
        SELECT CAST(strftime(d, '%Y%m%d') AS INT) AS DateKey, CAST(d AS DATE) AS FullDate,
               EXTRACT(YEAR FROM d) AS Year, EXTRACT(QUARTER FROM d) AS Quarter, EXTRACT(MONTH FROM d) AS Month,
               strftime(d, '%B') AS MonthName, strftime(d, '%Y-%m') AS YearMonth, EXTRACT(DAY FROM d) AS Day,
               strftime(d, '%A') AS DayName, EXTRACT(ISODOW FROM d) IN (6, 7) AS IsWeekend
        FROM generate_series(DATE '2023-01-01', DATE '2031-12-31', INTERVAL 1 DAY) AS t(d);
    """)
    # role-playing dimension: the same calendar used under different names / roles
    for view, role in [("Dim_SnapshotDate", "Snapshot"), ("Dim_ExpiryDate", "Expiry"), ("Dim_OrderDate", "Order"),
                       ("Dim_ReleaseDate", "Release"), ("Dim_DispatchDate", "Dispatch"), ("Dim_DeliveryDate", "Delivery")]:
        con.execute(f"""CREATE VIEW {view} AS SELECT DateKey AS {role}DateKey, FullDate AS {role}Date,
                        Year AS {role}Year, Quarter AS {role}Quarter, Month AS {role}Month, YearMonth AS {role}YearMonth
                        FROM Dim_Calendar;""")
    _t("Dim_Calendar + 6 role-playing date views", t0)

    t0 = time.time()
    con.execute("""
        CREATE TABLE Dim_Warehouse AS
        WITH ids AS (SELECT DISTINCT WarehouseID AS id FROM df_wh UNION SELECT DISTINCT DestinationWarehouseID FROM df_ship),
        snap AS (SELECT WarehouseID, MAX(WarehouseGLN) AS gln, MAX(WarehouseName) AS nm,
                        MAX(WarehouseTotalCapacityPacks) AS cap FROM df_wh GROUP BY WarehouseID),
        loc AS (SELECT DestinationWarehouseID AS id, MAX(DestinationCity) AS city, MAX(DestinationState) AS st,
                       MAX(DestinationCountryCode) AS cc FROM df_ship GROUP BY DestinationWarehouseID)
        SELECT ROW_NUMBER() OVER (ORDER BY ids.id) AS WarehouseKey, ids.id AS WarehouseID, snap.gln AS WarehouseGLN,
               snap.nm AS WarehouseName, loc.city AS City, loc.st AS State, loc.cc AS CountryCode,
               CAST(snap.cap AS BIGINT) AS TotalCapacityPacks
        FROM ids LEFT JOIN snap ON snap.WarehouseID = ids.id LEFT JOIN loc ON loc.id = ids.id;
    """)
    con.execute("""
        CREATE TABLE Dim_Plant AS
        WITH ids AS (SELECT DISTINCT PlantID AS id FROM df_mfg UNION SELECT DISTINCT OriginPlantID FROM df_ship),
        nm AS (SELECT OriginPlantID AS id, MAX(OriginPlantGLN) AS gln, MAX(OriginPlantName) AS name
               FROM df_ship GROUP BY OriginPlantID)
        SELECT ROW_NUMBER() OVER (ORDER BY ids.id) AS PlantKey, ids.id AS PlantID, nm.gln AS PlantGLN, nm.name AS PlantName
        FROM ids LEFT JOIN nm ON nm.id = ids.id;
    """)
    con.execute("""
        CREATE TABLE Dim_Lot AS
        SELECT ROW_NUMBER() OVER (ORDER BY WarehouseLotID) AS LotKey, WarehouseLotID,
               MAX(ProductionBatchID) AS ProductionBatchID, MAX(InboundShipmentID) AS InboundShipmentID,
               MAX(InboundShipmentLineNumber) AS InboundShipmentLineNumber, MAX(MedicineID) AS MedicineID,
               MAX(GTIN14) AS GTIN14, MAX(WarehouseID) AS WarehouseID, MAX(StorageZoneID) AS StorageZoneID,
               MAX(StorageCondition) AS StorageCondition, CAST(MAX(BatchExpiryDate) AS DATE) AS BatchExpiryDate,
               CAST(MIN(SnapshotDate) AS DATE) AS FirstSnapshotDate, MAX(AllocatedBinCapacityPacks) AS AllocatedBinCapacityPacks
        FROM df_wh GROUP BY WarehouseLotID;
    """)
    # JUNK dimension: low-cardinality status and flags that would otherwise bloat the fact table
    con.execute("""
        CREATE TABLE Dim_InventoryFlags AS
        SELECT ROW_NUMBER() OVER (ORDER BY InventoryStatus, StockoutFlag, NearExpiryFlag, FEFOComplianceFlag,
                                  CycleCountPerformedFlag, WarehouseActivityStatus) AS FlagsKey, *
        FROM (SELECT DISTINCT InventoryStatus, StockoutFlag, NearExpiryFlag, FEFOComplianceFlag,
                     CycleCountPerformedFlag, WarehouseActivityStatus FROM df_wh);
    """)
    con.execute("""
        CREATE TABLE Dim_ExpiryBucket AS
        SELECT * FROM (VALUES (1, 'Expired', -999999, 0, 1), (2, '0-30 days', 1, 30, 2), (3, '31-60 days', 31, 60, 3),
                              (4, '61-90 days', 61, 90, 4), (5, '91-180 days', 91, 180, 5), (6, 'Over 180 days', 181, 999999, 6))
        AS t(ExpiryBucketKey, BucketName, MinDays, MaxDays, SortOrder);
    """)
    con.execute("""
        CREATE TABLE Dim_MedicinePolicy AS
        SELECT medicineid AS MedicineID, CAST(safetystockdays AS INT) AS SafetyStockDays,
               CAST(reorderreviewcycledays AS INT) AS ReorderReviewCycleDays, CAST(shelflifemonths AS INT) AS ShelfLifeMonths,
               CAST(minimumremainingshelflifedays AS INT) AS MinimumRemainingShelfLifeDays,
               CAST(manufacturingleadtimedays AS INT) AS ManufacturingLeadTimeDays
        FROM df_pol;
    """)
    _t("Dim_Warehouse, Dim_Plant, Dim_Lot, Dim_InventoryFlags (junk), Dim_ExpiryBucket, Dim_MedicinePolicy", t0)

    # ---------------------------------------------------------------- facts
    t0 = time.time()
    con.execute(f"""
        CREATE TABLE Fact_InventorySnapshot AS
        SELECT w.InventorySnapshotID,
               CAST(strftime(CAST(w.SnapshotDate AS DATE), '%Y%m%d') AS INT) AS SnapshotDateKey,
               CAST(strftime(CAST(w.BatchExpiryDate AS DATE), '%Y%m%d') AS INT) AS ExpiryDateKey,
               dw.WarehouseKey, dl.LotKey, m.MedicineSK, w.MedicineID, fl.FlagsKey, eb.ExpiryBucketKey,
               w.DaysToExpiry,
               w.OpeningQuantityPacks, w.ReceivedQuantityPacks, w.QuarantineQuantityPacks, w.AvailableQuantityPacks,
               w.ReservedQuantityPacks, w.PickedQuantityPacks, w.ShippedQuantityPacks, w.DamagedQuantityPacks,
               w.ExpiredQuantityPacks, w.ClosingQuantityPacks,
               ROUND(w.ClosingQuantityPacks * m.UnitManufacturingCostUSD, 2) AS StockValueCostUSD,
               ROUND(w.ClosingQuantityPacks * m.WholesalePriceUSD, 2) AS StockValueWholesaleUSD,
               CAST(w.AllocatedBinCapacityPacks AS BIGINT) AS AllocatedBinCapacityPacks,
               CAST(w.DockToStockHours AS DOUBLE) AS DockToStockHours,
               CAST(w.OrderPickingAccuracyPct AS DOUBLE) AS OrderPickingAccuracyPct
        FROM df_wh w
        LEFT JOIN Dim_Warehouse dw ON dw.WarehouseID = w.WarehouseID
        LEFT JOIN Dim_Lot dl ON dl.WarehouseLotID = w.WarehouseLotID
        {PIT.format(a='w', d='w.SnapshotDate')}
        LEFT JOIN Dim_InventoryFlags fl ON fl.InventoryStatus = w.InventoryStatus AND fl.StockoutFlag = w.StockoutFlag
             AND fl.NearExpiryFlag = w.NearExpiryFlag AND fl.FEFOComplianceFlag = w.FEFOComplianceFlag
             AND fl.CycleCountPerformedFlag = w.CycleCountPerformedFlag AND fl.WarehouseActivityStatus = w.WarehouseActivityStatus
        LEFT JOIN Dim_ExpiryBucket eb ON w.DaysToExpiry BETWEEN eb.MinDays AND eb.MaxDays
        ORDER BY SnapshotDateKey, dw.WarehouseKey, dl.LotKey;
    """)
    _t("Fact_InventorySnapshot (sorted by SnapshotDate = date-partition pruning)", t0)

    t0 = time.time()
    con.execute(f"""
        CREATE TABLE Fact_ManufacturingBatch AS
        SELECT b.ManufacturingOrderID, b.ProductionBatchID,
               CAST(strftime(CAST(b.OrderDate AS DATE), '%Y%m%d') AS INT) AS OrderDateKey,
               CAST(strftime(CAST(b.ActualCompletionDate AS DATE), '%Y%m%d') AS INT) AS CompletionDateKey,
               CAST(strftime(CAST(b.BatchReleaseDate AS DATE), '%Y%m%d') AS INT) AS ReleaseDateKey,
               CAST(strftime(CAST(b.ExpiryDate AS DATE), '%Y%m%d') AS INT) AS ExpiryDateKey,
               p.PlantKey, m.MedicineSK, b.MedicineID, b.BatchStatus, b.QualityTestStatus, b.DeviationFlag,
               b.PlannedQuantityPacks, b.ActualQuantityPacks, b.RejectedQuantityPacks, b.ReleasedQuantityPacks,
               CAST(b.YieldPct AS DOUBLE) AS YieldPct, b.DelayDays,
               CAST(b.TotalManufacturingCostUSD AS DOUBLE) AS TotalManufacturingCostUSD,
               CAST(b.CostPerReleasedPackUSD AS DOUBLE) AS CostPerReleasedPackUSD
        FROM df_mfg b
        LEFT JOIN Dim_Plant p ON p.PlantID = b.PlantID
        {PIT.format(a='b', d='b.OrderDate')};
    """)
    con.execute(f"""
        CREATE TABLE Fact_DeliveryLine AS
        SELECT s.ShipmentID, s.ShipmentLineNumber, s.ProductionBatchID,
               CAST(strftime(CAST(s.DispatchDate AS DATE), '%Y%m%d') AS INT) AS DispatchDateKey,
               CAST(strftime(CAST(s.PromisedDeliveryDate AS DATE), '%Y%m%d') AS INT) AS PromisedDateKey,
               CAST(strftime(CAST(s.ActualDeliveryDate AS DATE), '%Y%m%d') AS INT) AS DeliveryDateKey,
               p.PlantKey, dw.WarehouseKey, m.MedicineSK, s.MedicineID,
               s.OnTimeDeliveryFlag, s.InFullDeliveryFlag, s.OTIFFlag, s.ColdChainRequiredFlag,
               s.ShippedQuantityPacks, s.ReceivedQuantityPacks, s.DamagedQuantityPacks, s.ShortQuantityPacks,
               s.TransitHours, s.DistanceMiles, CAST(s.FreightCostUSD AS DOUBLE) AS FreightCostUSD
        FROM df_ship s
        LEFT JOIN Dim_Plant p ON p.PlantID = s.OriginPlantID
        LEFT JOIN Dim_Warehouse dw ON dw.WarehouseID = s.DestinationWarehouseID
        {PIT.format(a='s', d='s.DispatchDate')};
    """)
    _t("Fact_ManufacturingBatch, Fact_DeliveryLine", t0)

    # ---- derived periodic snapshot: warehouse x medicine x day, with days of cover
    t0 = time.time()
    w = COVER_WINDOW_DAYS - 1
    con.execute(f"""
        CREATE TABLE Fact_StockCoverDaily AS
        WITH pair_day AS (
            SELECT WarehouseID, MedicineID, CAST(SnapshotDate AS DATE) AS d,
                   SUM(ClosingQuantityPacks) AS stock, SUM(ShippedQuantityPacks) AS shipped
            FROM df_wh GROUP BY WarehouseID, MedicineID, CAST(SnapshotDate AS DATE)),
        pairs AS (SELECT WarehouseID, MedicineID, MIN(d) AS first_d FROM pair_day GROUP BY WarehouseID, MedicineID),
        days AS (SELECT DISTINCT d FROM pair_day),
        grid AS (SELECT p.WarehouseID, p.MedicineID, dd.d FROM pairs p JOIN days dd ON dd.d >= p.first_d),
        filled AS (
            SELECT g.WarehouseID, g.MedicineID, g.d, COALESCE(pd.stock, 0) AS stock, COALESCE(pd.shipped, 0) AS shipped
            FROM grid g LEFT JOIN pair_day pd ON pd.WarehouseID = g.WarehouseID AND pd.MedicineID = g.MedicineID AND pd.d = g.d),
        win AS (
            SELECT *, SUM(shipped) OVER (PARTITION BY WarehouseID, MedicineID ORDER BY d
                                         RANGE BETWEEN INTERVAL {w} DAYS PRECEDING AND CURRENT ROW) AS shipped_window
            FROM filled),
        calc AS (
            SELECT x.*, pol.SafetyStockDays,
                   CASE WHEN x.shipped_window > 0 THEN x.stock / (x.shipped_window / {COVER_WINDOW_DAYS}.0) END AS cover
            FROM win x LEFT JOIN Dim_MedicinePolicy pol ON pol.MedicineID = x.MedicineID)
        SELECT CAST(strftime(c.d, '%Y%m%d') AS INT) AS SnapshotDateKey, dw.WarehouseKey, m.MedicineSK, c.MedicineID,
               c.stock AS ClosingStockPacks, c.shipped AS ShippedPacks, c.shipped_window AS ShippedLast{COVER_WINDOW_DAYS}dPacks,
               ROUND(c.shipped_window / {COVER_WINDOW_DAYS}.0, 2) AS AvgDailyShippedPacks,
               c.SafetyStockDays, ROUND(c.cover, 1) AS DaysOfCover,
               ROUND(LEAST(c.cover, {COVER_CAP_DAYS}), 1) AS DaysOfCoverCapped,
               CASE WHEN c.shipped_window = 0 AND c.stock = 0 THEN 'Inactive'          -- no stock, no demand: not monitored
                    WHEN c.shipped_window = 0 THEN 'Overstock'                         -- dormant stock: stock but no shipment in the window
                    WHEN c.stock = 0 THEN 'Stockout'
                    WHEN c.cover < {CRITICAL_MULTIPLE} * c.SafetyStockDays THEN 'Critical'
                    WHEN c.cover < c.SafetyStockDays THEN 'Low'
                    WHEN c.cover <= {OVERSTOCK_MULTIPLE} * c.SafetyStockDays THEN 'Healthy'
                    ELSE 'Overstock' END AS CoverStatus,
               CASE WHEN c.shipped_window = 0 THEN 'N' ELSE 'Y' END AS RecentDemandFlag,
               ROUND(c.stock * m.UnitManufacturingCostUSD, 2) AS StockValueCostUSD
        FROM calc c
        LEFT JOIN Dim_Warehouse dw ON dw.WarehouseID = c.WarehouseID
        {PIT.format(a='c', d='c.d')}
        ORDER BY SnapshotDateKey, dw.WarehouseKey;
    """)
    _t("Fact_StockCoverDaily (days of cover, Stockout Risk)", t0)

    # ---- partitioned Parquet copy of the snapshot fact (Hive layout: year=/month=) for partition pruning
    t0 = time.time()
    os.makedirs(os.path.dirname(PARQUET_DIR), exist_ok=True)
    con.execute(f"""
        COPY (SELECT f.*, c.Year AS SnapshotYear, c.Month AS SnapshotMonth
              FROM Fact_InventorySnapshot f JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey)
        TO '{PARQUET_DIR.replace(os.sep, '/')}' (FORMAT PARQUET, PARTITION_BY (SnapshotYear, SnapshotMonth), OVERWRITE_OR_IGNORE 1);
    """)
    _t("Parquet copy partitioned by SnapshotYear / SnapshotMonth", t0)

    # ---------------------------------------------------------------- integrity checks (printed as evidence)
    print("\n    REFERENTIAL INTEGRITY (orphan foreign keys, must be 0):")
    checks = {
        "Fact_InventorySnapshot.WarehouseKey": "SELECT COUNT(*) FROM Fact_InventorySnapshot WHERE WarehouseKey IS NULL",
        "Fact_InventorySnapshot.LotKey": "SELECT COUNT(*) FROM Fact_InventorySnapshot WHERE LotKey IS NULL",
        "Fact_InventorySnapshot.MedicineSK": "SELECT COUNT(*) FROM Fact_InventorySnapshot WHERE MedicineSK IS NULL",
        "Fact_InventorySnapshot.FlagsKey": "SELECT COUNT(*) FROM Fact_InventorySnapshot WHERE FlagsKey IS NULL",
        "Fact_InventorySnapshot.ExpiryBucketKey": "SELECT COUNT(*) FROM Fact_InventorySnapshot WHERE ExpiryBucketKey IS NULL",
        "Fact_InventorySnapshot.ExpiryDateKey": "SELECT COUNT(*) FROM Fact_InventorySnapshot f LEFT JOIN Dim_Calendar c ON c.DateKey = f.ExpiryDateKey WHERE c.DateKey IS NULL",
        "Fact_ManufacturingBatch.MedicineSK": "SELECT COUNT(*) FROM Fact_ManufacturingBatch WHERE MedicineSK IS NULL",
        "Fact_DeliveryLine.WarehouseKey": "SELECT COUNT(*) FROM Fact_DeliveryLine WHERE WarehouseKey IS NULL",
        "Fact_StockCoverDaily.SafetyStockDays": "SELECT COUNT(*) FROM Fact_StockCoverDaily WHERE SafetyStockDays IS NULL",
    }
    for name, sql in checks.items():
        print(f"      {name:<42} {con.execute(sql).fetchone()[0]}")
    print("\n    TABLE ROW COUNTS:")
    for t in ("Fact_InventorySnapshot", "Fact_ManufacturingBatch", "Fact_DeliveryLine", "Fact_StockCoverDaily", "Dim_Calendar",
              "Dim_Warehouse", "Dim_Plant", "Dim_Lot", "Dim_InventoryFlags", "Dim_ExpiryBucket", "Dim_MedicinePolicy"):
        print(f"      {t:<26} {con.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0]:>10,}")
    mn, mx = con.execute("SELECT MIN(c.FullDate), MAX(c.FullDate) FROM Fact_InventorySnapshot f JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey").fetchone()
    print(f"      snapshot dates {mn} -> {mx}")
    con.close()


if __name__ == "__main__":
    build_ier_star_schema()
