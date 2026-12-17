"""
Read-only profile of the three marts (Phase 1 SDI, Phase 2 IER, Phase 3 EET) BEFORE designing the All Integrated (AI) mart.
It answers: do the marts share medicines, months, warehouses and hospitals? Are the units comparable?
Writes data/profile_ai.txt and prints the same text. Run while NO DAG runs:  python scripts\\profile_ai.py
"""
import os
import sys

import duckdb

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
OUT = os.path.join(BASE_DIR, "data", "profile_ai.txt")
lines = []


def say(t=""):
    print(t)
    lines.append(str(t))


def show(con, title, sql, maxrows=40):
    say(f"\n--- {title}")
    try:
        df = con.execute(sql).df()
        say(df.head(maxrows).to_string(index=False) if len(df) else "(no rows)")
        if len(df) > maxrows:
            say(f"... {len(df) - maxrows} more rows")
    except Exception as e:                                   # a failing section is shown, never hidden
        say(f"ERROR in this section: {str(e)[:300]}")


def main():
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    have = {r[0]: r[1] for r in con.execute("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema='main'").fetchall()}
    say("=" * 70)
    say("PROFILE FOR THE ALL INTEGRATED (AI) MART")
    say("=" * 70)
    need = ["Fact_Sales", "Fact_HospitalDemand", "Fact_ManufacturingBatch", "Fact_DeliveryLine", "Fact_InventorySnapshot", "Fact_StockCoverDaily", "Fact_SensorReading",
            "Fact_ThermalExposureHourly", "Fact_ShipmentTrace", "Fact_LotTrace", "Dim_Medicine", "Dim_Hospital", "Dim_Channel", "Dim_Date", "Dim_Calendar", "Dim_Warehouse", "Dim_Plant", "Dim_Lot", "Dim_Carrier"]
    say("\n1. TABLES")
    for t in need:
        n = con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0] if t in have else None
        say(f"  {t:<28} {'MISSING' if n is None else f'{n:,}'}")

    say("\n2. COLUMNS OF THE TABLES THE AI MART WILL JOIN (name type)")
    for t in ["Fact_Sales", "Fact_HospitalDemand", "Dim_Hospital", "Dim_Channel", "Dim_Medicine", "Dim_Warehouse", "Dim_Carrier"]:
        if t in have:
            say(f"  {t}: " + ", ".join(f"{r[1]}" for r in con.execute(f'PRAGMA table_info("{t}")').fetchall()))

    show(con, "3. DATE COVERAGE PER FACT (first day, last day, distinct months)", """
        SELECT 'Fact_Sales' AS fact, MIN(c.FullDate) AS first_day, MAX(c.FullDate) AS last_day, COUNT(DISTINCT c.YearMonth) AS months FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey
        UNION ALL SELECT 'Fact_HospitalDemand', MIN(c.FullDate), MAX(c.FullDate), COUNT(DISTINCT c.YearMonth) FROM Fact_HospitalDemand f JOIN Dim_Calendar c ON c.DateKey = f.DateKey
        UNION ALL SELECT 'Fact_ManufacturingBatch (release)', MIN(c.FullDate), MAX(c.FullDate), COUNT(DISTINCT c.YearMonth) FROM Fact_ManufacturingBatch f JOIN Dim_Calendar c ON c.DateKey = f.ReleaseDateKey
        UNION ALL SELECT 'Fact_DeliveryLine (dispatch)', MIN(c.FullDate), MAX(c.FullDate), COUNT(DISTINCT c.YearMonth) FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DispatchDateKey
        UNION ALL SELECT 'Fact_InventorySnapshot', MIN(c.FullDate), MAX(c.FullDate), COUNT(DISTINCT c.YearMonth) FROM Fact_InventorySnapshot f JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey
        UNION ALL SELECT 'Fact_SensorReading', MIN(c.FullDate), MAX(c.FullDate), COUNT(DISTINCT c.YearMonth) FROM Fact_SensorReading f JOIN Dim_Calendar c ON c.DateKey = f.EventDateKey
        UNION ALL SELECT 'Fact_LotTrace (first snapshot)', MIN(c.FullDate), MAX(c.FullDate), COUNT(DISTINCT c.YearMonth) FROM Fact_LotTrace f JOIN Dim_Calendar c ON c.DateKey = f.FirstSnapshotDateKey""")

    show(con, "4. MEDICINES PER SOURCE (distinct MedicineID) AND WHAT IS IN THE MASTER", """
        SELECT 'Dim_Medicine (master)' AS source, COUNT(DISTINCT MedicineID) AS medicines FROM Dim_Medicine
        UNION ALL SELECT 'Fact_Sales', COUNT(DISTINCT MedicineID) FROM Fact_Sales
        UNION ALL SELECT 'Fact_HospitalDemand', COUNT(DISTINCT MedicineID) FROM Fact_HospitalDemand
        UNION ALL SELECT 'Fact_ManufacturingBatch', COUNT(DISTINCT MedicineID) FROM Fact_ManufacturingBatch
        UNION ALL SELECT 'Fact_DeliveryLine', COUNT(DISTINCT MedicineID) FROM Fact_DeliveryLine
        UNION ALL SELECT 'Fact_InventorySnapshot', COUNT(DISTINCT MedicineID) FROM Fact_InventorySnapshot""")
    show(con, "5. MEDICINES IN THE MASTER THAT HAVE NO SALES / NO MANUFACTURING / NO STOCK (counts)", """
        SELECT SUM(CASE WHEN s.MedicineID IS NULL THEN 1 ELSE 0 END) AS no_sales, SUM(CASE WHEN m.MedicineID IS NULL THEN 1 ELSE 0 END) AS no_manufacturing,
               SUM(CASE WHEN i.MedicineID IS NULL THEN 1 ELSE 0 END) AS no_stock, SUM(CASE WHEN d.MedicineID IS NULL THEN 1 ELSE 0 END) AS no_delivery
        FROM (SELECT DISTINCT MedicineID FROM Dim_Medicine) x
        LEFT JOIN (SELECT DISTINCT MedicineID FROM Fact_Sales) s USING (MedicineID)
        LEFT JOIN (SELECT DISTINCT MedicineID FROM Fact_ManufacturingBatch) m USING (MedicineID)
        LEFT JOIN (SELECT DISTINCT MedicineID FROM Fact_InventorySnapshot) i USING (MedicineID)
        LEFT JOIN (SELECT DISTINCT MedicineID FROM Fact_DeliveryLine) d USING (MedicineID)""")

    show(con, "6. YEARLY PACKS PER SOURCE (are the units comparable?)", """
        WITH s AS (SELECT c.Year AS y, SUM(f.QuantitySoldPacks) AS sales_packs FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey GROUP BY 1),
        h AS (SELECT c.Year AS y, SUM(f.ConsumedQuantityPacks) AS hospital_consumed, SUM(f.ForecastDemandPacks) AS hospital_forecast FROM Fact_HospitalDemand f JOIN Dim_Calendar c ON c.DateKey = f.DateKey GROUP BY 1),
        m AS (SELECT c.Year AS y, SUM(f.ReleasedQuantityPacks) AS released_packs FROM Fact_ManufacturingBatch f JOIN Dim_Calendar c ON c.DateKey = f.ReleaseDateKey GROUP BY 1),
        d AS (SELECT c.Year AS y, SUM(f.ShippedQuantityPacks) AS shipped_packs, SUM(f.ReceivedQuantityPacks) AS received_packs FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DispatchDateKey GROUP BY 1),
        w AS (SELECT c.Year AS y, SUM(f.ShippedQuantityPacks) AS warehouse_shipped FROM Fact_InventorySnapshot f JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey GROUP BY 1)
        SELECT COALESCE(s.y, h.y, m.y, d.y, w.y) AS year, sales_packs, hospital_consumed, hospital_forecast, released_packs, shipped_packs, received_packs, warehouse_shipped
        FROM s FULL JOIN h ON s.y = h.y FULL JOIN m ON COALESCE(s.y, h.y) = m.y FULL JOIN d ON COALESCE(s.y, h.y, m.y) = d.y FULL JOIN w ON COALESCE(s.y, h.y, m.y, d.y) = w.y ORDER BY 1""")

    show(con, "7. PACK TOTALS PER MEDICINE, ALL TIME (first 12 medicines): sales vs hospital vs released vs shipped", """
        WITH s AS (SELECT MedicineID, SUM(QuantitySoldPacks) AS sales_packs FROM Fact_Sales GROUP BY 1),
        h AS (SELECT MedicineID, SUM(ConsumedQuantityPacks) AS hospital_consumed FROM Fact_HospitalDemand GROUP BY 1),
        m AS (SELECT MedicineID, SUM(ReleasedQuantityPacks) AS released_packs FROM Fact_ManufacturingBatch GROUP BY 1),
        d AS (SELECT MedicineID, SUM(ShippedQuantityPacks) AS shipped_packs FROM Fact_DeliveryLine GROUP BY 1)
        SELECT x.MedicineID, sales_packs, hospital_consumed, released_packs, shipped_packs
        FROM (SELECT DISTINCT MedicineID FROM Dim_Medicine) x LEFT JOIN s USING (MedicineID) LEFT JOIN h USING (MedicineID) LEFT JOIN m USING (MedicineID) LEFT JOIN d USING (MedicineID) ORDER BY 1""", 12)

    show(con, "8. WAREHOUSES: in the dimension, in stock, in deliveries, in lot trace, with sensors", """
        SELECT w.WarehouseID, w.City, w.State,
               (SELECT COUNT(*) FROM Fact_InventorySnapshot f WHERE f.WarehouseKey = w.WarehouseKey) AS stock_rows,
               (SELECT COUNT(*) FROM Fact_DeliveryLine f WHERE f.WarehouseKey = w.WarehouseKey) AS delivery_lines,
               (SELECT COUNT(*) FROM Fact_LotTrace f WHERE f.WarehouseKey = w.WarehouseKey) AS lots,
               (SELECT COUNT(*) FROM Dim_SensorZone z WHERE z.WarehouseKey = w.WarehouseKey AND z.HasSensor = 'Y') AS sensor_zones
        FROM Dim_Warehouse w ORDER BY 1""")

    show(con, "9. HOSPITALS -> WAREHOUSES: do hospital and warehouse share a State or City? (possible link)", """
        SELECT COUNT(DISTINCT h.HospitalID) AS hospitals,
               COUNT(DISTINCT CASE WHEN w.WarehouseKey IS NOT NULL THEN h.HospitalID END) AS hospitals_in_a_warehouse_state,
               COUNT(DISTINCT h.State) AS hospital_states, (SELECT COUNT(DISTINCT State) FROM Dim_Warehouse) AS warehouse_states
        FROM Dim_Hospital h LEFT JOIN (SELECT DISTINCT State, MIN(WarehouseKey) AS WarehouseKey FROM Dim_Warehouse GROUP BY State) w ON w.State = h.State""")
    show(con, "10. SALES KEYS: orphan checks across marts (must be 0)", """
        SELECT (SELECT COUNT(*) FROM Fact_Sales f LEFT JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK WHERE m.MedicineSK IS NULL) AS sales_without_medicine_version,
               (SELECT COUNT(*) FROM Fact_Sales f LEFT JOIN Dim_Calendar c ON c.DateKey = f.DateKey WHERE c.DateKey IS NULL) AS sales_date_not_in_calendar,
               (SELECT COUNT(*) FROM Fact_Sales f LEFT JOIN Dim_Hospital h ON h.HospitalID = f.HospitalID WHERE f.HospitalID IS NOT NULL AND h.HospitalID IS NULL) AS sales_unknown_hospital,
               (SELECT COUNT(*) FROM Fact_HospitalDemand f LEFT JOIN Dim_Hospital h ON h.HospitalID = f.HospitalID WHERE h.HospitalID IS NULL) AS demand_unknown_hospital,
               (SELECT COUNT(*) FROM Fact_Sales WHERE HospitalID IS NULL) AS sales_without_hospital,
               (SELECT COUNT(*) FROM Dim_Medicine WHERE IsCurrent) AS current_medicine_versions,
               (SELECT COUNT(*) FROM Dim_Medicine) AS all_medicine_versions""")

    show(con, "11. MONTHS WITH DATA IN ALL FIVE SOURCES (sales, hospital, manufacturing, delivery, stock) - first/last/count", """
        WITH s AS (SELECT DISTINCT c.YearMonth ym FROM Fact_Sales f JOIN Dim_Calendar c ON c.DateKey = f.DateKey),
        h AS (SELECT DISTINCT c.YearMonth ym FROM Fact_HospitalDemand f JOIN Dim_Calendar c ON c.DateKey = f.DateKey),
        m AS (SELECT DISTINCT c.YearMonth ym FROM Fact_ManufacturingBatch f JOIN Dim_Calendar c ON c.DateKey = f.ReleaseDateKey),
        d AS (SELECT DISTINCT c.YearMonth ym FROM Fact_DeliveryLine f JOIN Dim_Calendar c ON c.DateKey = f.DispatchDateKey),
        i AS (SELECT DISTINCT c.YearMonth ym FROM Fact_InventorySnapshot f JOIN Dim_Calendar c ON c.DateKey = f.SnapshotDateKey),
        t AS (SELECT DISTINCT c.YearMonth ym FROM Fact_SensorReading f JOIN Dim_Calendar c ON c.DateKey = f.EventDateKey)
        SELECT MIN(s.ym) AS first_common_month, MAX(s.ym) AS last_common_month, COUNT(*) AS common_months,
               (SELECT COUNT(*) FROM i) AS months_with_stock, (SELECT COUNT(*) FROM t) AS months_with_sensors
        FROM s JOIN h USING (ym) JOIN m USING (ym) JOIN d USING (ym) JOIN i USING (ym)""")

    show(con, "12. LOT TRACE vs STOCK: lots, medicines and warehouses (join keys for the 360 view)", """
        SELECT (SELECT COUNT(*) FROM Fact_LotTrace) AS lots, (SELECT COUNT(DISTINCT LotKey) FROM Fact_InventorySnapshot) AS lots_with_stock_rows,
               (SELECT COUNT(DISTINCT MedicineSK) FROM Fact_LotTrace) AS medicine_versions_in_lot_trace,
               (SELECT COUNT(*) FROM Fact_LotTrace WHERE SensorLinkType = 'Direct') AS direct_lots, (SELECT COUNT(*) FROM Fact_LotTrace WHERE StorageExcursionFlag = 'Y' AND SensorLinkType = 'Direct') AS confirmed_storage_lots""")

    con.close()
    with open(OUT, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))
    say(f"\nWritten: {OUT}")


if __name__ == "__main__":
    sys.exit(main())
