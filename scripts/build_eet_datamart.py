"""
Phase 3 (EET) star schema in DuckDB: End-to-End Traceability and Cold Chain Performance.

Reads staging (Postgres): stg_iot_readings (07, loaded by Phase 3), stg_delivery (03) and stg_warehouse_snapshot (04)
(both loaded by Phase 2), and builds, inside data/warehouse.duckdb:

  Facts      Fact_SensorReading          TRANSACTION fact, grain = 1 sensor reading, physically sorted by event date
             Fact_ThermalExposureHourly  PERIODIC SNAPSHOT, grain = 1 device x 1 hour (pre-aggregated, degree-hours outside limits)
             Fact_ShipmentTrace          ACCUMULATING SNAPSHOT, grain = 1 shipment (dispatch -> first reading -> last reading -> delivery)
             Fact_LotTrace               TRACE fact, grain = 1 warehouse lot: lot -> inbound shipment -> batch -> plant,
                                         transit alerts and storage exposure (sensor link Direct or Proxy)
  Dimensions Dim_Device                  sensor loggers (SCD Type 1: attributes are overwritten, nothing in the data changes)
             Dim_SensorZone              warehouse zones of file 04 + sensor zones of file 07 (HasSensor Y/N)
             Dim_Vehicle                 transport unit = one shipment with its GPS logger and carrier (assumption: no vehicle id in the data)
             Dim_Carrier, Dim_TimeOfDay
             Dim_AlertProfile            JUNK dimension (severity, quality, door, temperature, humidity, shock, late flags)
             Dim_EventDate, Dim_IngestionDate, Dim_PromisedDate   ROLE-PLAYING views of Dim_Calendar
  Reused     Dim_Calendar, Dim_Warehouse, Dim_Plant, Dim_Lot (Phase 2), Dim_Medicine (Phase 1, SCD Type 2, point-in-time join),
             Dim_DispatchDate, Dim_DeliveryDate (Phase 2 views)

Phase 1 and Phase 2 tables are NEVER dropped or changed here. Only the objects listed above are rebuilt from staging on every run.
Run after the Phase 2 DAG has built the shared dimensions at least once.
"""
import os
import time

import duckdb
import pandas as pd
import psycopg2

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
IN_DOCKER = os.path.exists("/.dockerenv")
PG_CONFIG = {
    "host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
    "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)),
    "dbname": "staging", "user": "dwh", "password": "dwh123",
}

ZONE_STEP_HOURS = 3.0      # a warehouse zone logger reports every 3 hours (real file)
SHIP_STEP_HOURS = 0.5      # a shipment GPS logger reports every 30 minutes (real file)
REQUIRED = ("Dim_Calendar", "Dim_Warehouse", "Dim_Plant", "Dim_Lot", "Dim_Medicine")
OWN_TABLES = ("Fact_LotTrace", "Fact_ShipmentTrace", "Fact_ThermalExposureHourly", "Fact_SensorReading",
              "Dim_AlertProfile", "Dim_TimeOfDay", "Dim_Vehicle", "Dim_Carrier", "Dim_SensorZone", "Dim_Device")
OWN_VIEWS = ("Dim_EventDate", "Dim_IngestionDate", "Dim_PromisedDate")
PIT = ("LEFT JOIN Dim_Medicine m ON m.MedicineID = {a}.MedicineID "
       "AND CAST({d} AS DATE) BETWEEN m.RowEffectiveDate AND m.RowExpiryDate")


def _t(label, t0):
    print(f"    -> {label} ({time.time() - t0:.1f}s)")


def _key(col):
    return f"CAST(strftime(CAST({col} AS DATE), '%Y%m%d') AS INT)"


def build_eet_star_schema():
    print("=" * 65)
    print("BUILDING EET STAR SCHEMA (traceability and cold chain performance)")
    print("=" * 65)
    pg = psycopg2.connect(**PG_CONFIG)
    iot = pd.read_sql("""
        SELECT sensorreadingid, deviceid, devicetype, assettype, shipmentid, sscc18, warehouseid, storagezoneid,
               eventtimestamputc AS eventts, ingestiontimestamputc AS ingestts, eventsequencenumber,
               temperaturec::float8 AS temperaturec, relativehumiditypct::float8 AS humiditypct, latitude::float8 AS latitude,
               longitude::float8 AS longitude, dooropenflag, shockg::float8 AS shockg, batterylevelpct::float8 AS batterypct,
               signalstrengthdbm, storagemintempc::float8 AS mintemp, storagemaxtempc::float8 AS maxtemp,
               maxhumiditypct::float8 AS maxhum, temperaturebreachflag, humiditybreachflag, thresholdbreachflag,
               alertseverity, readingquality, datalatencyseconds, latearrivalflag, sourcestream
        FROM staging.stg_iot_readings""", pg)
    df_ship = pd.read_sql("""
        SELECT shipmentid, shipmentlinenumber, sscc18, productionbatchid, medicineid, originplantid, destinationwarehouseid,
               carrierid, carriername, transportmode, coldchainrequiredflag, dispatchdate, promiseddeliverydate, actualdeliverydate,
               shippedquantitypacks, receivedquantitypacks, damagedquantitypacks, shortquantitypacks, distancemiles, transithours,
               ontimedeliveryflag, infulldeliveryflag, otifflag, freightcostusd::float8 AS freightcostusd, sealnumber,
               temperaturemonitoringrequiredflag
        FROM staging.stg_delivery""", pg)
    df_zone = pd.read_sql("SELECT DISTINCT warehouseid, storagezoneid, storagecondition FROM staging.stg_warehouse_snapshot", pg)
    df_lot = pd.read_sql("""
        SELECT warehouselotid, MAX(inboundshipmentid) AS inboundshipmentid, MAX(inboundshipmentlinenumber) AS inboundlineno,
               MAX(productionbatchid) AS productionbatchid, MAX(medicineid) AS medicineid, MAX(warehouseid) AS warehouseid,
               MAX(storagezoneid) AS storagezoneid, MAX(storagecondition) AS storagecondition,
               MAX(batchexpirydate) AS batchexpirydate, MIN(snapshotdate) AS first_snap, MAX(snapshotdate) AS last_snap
        FROM staging.stg_warehouse_snapshot GROUP BY warehouselotid""", pg)
    pg.close()
    print(f"    staging read: sensor readings={len(iot):,} delivery lines={len(df_ship):,} lots={len(df_lot):,} zones={len(df_zone)}")

    con = duckdb.connect(DUCKDB_PATH)
    have = {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()}
    missing = [t for t in REQUIRED if t not in have]
    if missing:
        con.close()
        raise RuntimeError(f"Shared dimension(s) not found: {', '.join(missing)}. Run the Phase 1 and Phase 2 DAGs once first.")
    for v in OWN_VIEWS:
        con.execute(f"DROP VIEW IF EXISTS {v};")
    for t in OWN_TABLES:
        con.execute(f"DROP TABLE IF EXISTS {t};")

    # ---------------------------------------------------------------- dimensions
    t0 = time.time()
    for view, role in [("Dim_EventDate", "Event"), ("Dim_IngestionDate", "Ingestion"), ("Dim_PromisedDate", "Promised")]:
        con.execute(f"""CREATE VIEW {view} AS SELECT DateKey AS {role}DateKey, FullDate AS {role}Date, Year AS {role}Year,
                        Quarter AS {role}Quarter, Month AS {role}Month, YearMonth AS {role}YearMonth FROM Dim_Calendar;""")
    con.execute("""
        CREATE TABLE Dim_TimeOfDay AS
        SELECT h AS TimeKey, h AS HourOfDay, printf('%02d:00', h) AS HourLabel,
               CASE WHEN h < 6 THEN '1 Night (00-05)' WHEN h < 12 THEN '2 Morning (06-11)'
                    WHEN h < 18 THEN '3 Afternoon (12-17)' ELSE '4 Evening (18-23)' END AS DayPart
        FROM range(0, 24) AS t(h);""")
    con.execute("""
        CREATE TABLE Dim_Device AS
        SELECT ROW_NUMBER() OVER (ORDER BY deviceid) AS DeviceKey, deviceid AS DeviceID, MAX(devicetype) AS DeviceType,
               MAX(assettype) AS AssetType, MAX(sourcestream) AS SourceStream,
               MIN(eventts) AS FirstEventTimestamp, MAX(eventts) AS LastEventTimestamp
        FROM iot GROUP BY deviceid;""")
    con.execute("""
        CREATE TABLE Dim_SensorZone AS
        WITH z07 AS (SELECT storagezoneid AS id, MAX(warehouseid) AS wid, MAX(mintemp) AS mn, MAX(maxtemp) AS mx, MAX(maxhum) AS hm
                     FROM iot WHERE assettype = 'WarehouseZone' GROUP BY storagezoneid),
             z04 AS (SELECT storagezoneid AS id, MAX(warehouseid) AS wid, MAX(storagecondition) AS band FROM df_zone GROUP BY storagezoneid),
             allz AS (SELECT COALESCE(z07.id, z04.id) AS id, COALESCE(z07.wid, z04.wid) AS wid, z04.band, z07.mn, z07.mx, z07.hm,
                             z07.id IS NOT NULL AS has_sensor, z04.id IS NOT NULL AS in_04
                      FROM z07 FULL OUTER JOIN z04 ON z04.id = z07.id)
        SELECT ROW_NUMBER() OVER (ORDER BY a.id) AS ZoneKey, a.id AS StorageZoneID, a.wid AS WarehouseID, dw.WarehouseKey,
               CASE WHEN a.id LIKE '%-COLD-%' THEN 'Cold' ELSE 'Ambient' END AS ZoneType,
               COALESCE(a.band, CAST(CAST(a.mn AS INT) AS VARCHAR) || '-' || CAST(CAST(a.mx AS INT) AS VARCHAR) || ' C') AS StorageBand,
               a.mn AS MinTempC, a.mx AS MaxTempC, a.hm AS MaxHumidityPct,
               CASE WHEN a.has_sensor THEN 'Y' ELSE 'N' END AS HasSensor,
               CASE WHEN a.in_04 THEN 'Y' ELSE 'N' END AS UsedInWarehouseFile
        FROM allz a LEFT JOIN Dim_Warehouse dw ON dw.WarehouseID = a.wid;""")
    con.execute("""
        CREATE TABLE Dim_Carrier AS
        SELECT ROW_NUMBER() OVER (ORDER BY carrierid) AS CarrierKey, carrierid AS CarrierID, MAX(carriername) AS CarrierName
        FROM df_ship GROUP BY carrierid;""")
    con.execute("""
        CREATE TABLE Dim_Vehicle AS
        WITH s AS (SELECT shipmentid, MAX(sscc18) AS sscc, MAX(carrierid) AS carrierid, MAX(transportmode) AS mode,
                          MAX(sealnumber) AS seal FROM df_ship GROUP BY shipmentid),
             d AS (SELECT shipmentid, MAX(deviceid) AS deviceid FROM iot WHERE assettype = 'Shipment' GROUP BY shipmentid)
        SELECT ROW_NUMBER() OVER (ORDER BY s.shipmentid) AS VehicleKey, s.shipmentid AS ShipmentID, s.sscc AS SSCC18,
               d.deviceid AS LoggerDeviceID, c.CarrierKey, s.carrierid AS CarrierID, s.mode AS TransportMode, s.seal AS SealNumber,
               CASE WHEN d.deviceid IS NULL THEN 'N' ELSE 'Y' END AS HasLogger
        FROM s LEFT JOIN d ON d.shipmentid = s.shipmentid LEFT JOIN Dim_Carrier c ON c.CarrierID = s.carrierid;""")
    # JUNK dimension: severity, quality and the Y/N flags of a reading, plus the alert type derived from them
    con.execute("""
        CREATE TABLE Dim_AlertProfile AS
        SELECT ROW_NUMBER() OVER (ORDER BY alertseverity, readingquality, dooropenflag, temperaturebreachflag, humiditybreachflag,
                                  thresholdbreachflag, latearrivalflag) AS AlertProfileKey,
               alertseverity AS AlertSeverity, readingquality AS ReadingQuality, dooropenflag AS DoorOpenFlag,
               temperaturebreachflag AS TemperatureBreachFlag, humiditybreachflag AS HumidityBreachFlag,
               thresholdbreachflag AS ThresholdBreachFlag, latearrivalflag AS LateArrivalFlag,
               CASE WHEN temperaturebreachflag = 'Y' AND humiditybreachflag = 'Y' THEN 'Temperature + humidity'
                    WHEN temperaturebreachflag = 'Y' THEN 'Temperature' WHEN humiditybreachflag = 'Y' THEN 'Humidity'
                    WHEN thresholdbreachflag = 'Y' THEN 'Shock' ELSE 'None' END AS AlertType
        FROM (SELECT DISTINCT alertseverity, readingquality, dooropenflag, temperaturebreachflag, humiditybreachflag,
                     thresholdbreachflag, latearrivalflag FROM iot);""")
    _t("role-playing date views, Dim_TimeOfDay, Dim_Device, Dim_SensorZone, Dim_Carrier, Dim_Vehicle, Dim_AlertProfile (junk)", t0)

    # ---------------------------------------------------------------- facts
    t0 = time.time()
    con.execute(f"""
        CREATE TABLE Fact_SensorReading AS
        SELECT i.sensorreadingid AS SensorReadingID, {_key('i.eventts')} AS EventDateKey,
               CAST(EXTRACT(HOUR FROM i.eventts) AS INT) AS TimeKey, {_key('i.ingestts')} AS IngestionDateKey,
               i.eventts AS EventTimestamp, i.ingestts AS IngestionTimestamp,
               dd.DeviceKey, dz.ZoneKey, dv.VehicleKey, dw.WarehouseKey, ap.AlertProfileKey,
               i.eventsequencenumber AS EventSequenceNumber,
               i.temperaturec AS TemperatureC, i.humiditypct AS RelativeHumidityPct, i.shockg AS ShockG, i.batterypct AS BatteryLevelPct,
               i.signalstrengthdbm AS SignalStrengthDbm, i.latitude AS Latitude, i.longitude AS Longitude,
               i.mintemp AS StorageMinTempC, i.maxtemp AS StorageMaxTempC, i.maxhum AS MaxHumidityPct,
               i.datalatencyseconds AS DataLatencySeconds,
               ROUND(GREATEST(i.mintemp - i.temperaturec, i.temperaturec - i.maxtemp, 0), 2) AS TempExcessC,
               ROUND(GREATEST(i.humiditypct - i.maxhum, 0), 2) AS HumidityExcessPct,
               ROUND(GREATEST(i.mintemp - i.temperaturec, i.temperaturec - i.maxtemp, 0) *
                     CASE WHEN i.assettype = 'WarehouseZone' THEN {ZONE_STEP_HOURS} ELSE {SHIP_STEP_HOURS} END, 3) AS DegreeHoursOutside,
               CASE WHEN i.temperaturebreachflag = 'Y' THEN 1 ELSE 0 END AS TempBreach,
               CASE WHEN i.humiditybreachflag = 'Y' THEN 1 ELSE 0 END AS HumidityBreach,
               CASE WHEN i.thresholdbreachflag = 'Y' AND i.temperaturebreachflag = 'N' AND i.humiditybreachflag = 'N' THEN 1 ELSE 0 END AS ShockBreach,
               CASE WHEN i.thresholdbreachflag = 'Y' THEN 1 ELSE 0 END AS AnyBreach,
               CASE WHEN i.dooropenflag = 'Y' THEN 1 ELSE 0 END AS DoorOpen,
               CASE WHEN i.latearrivalflag = 'Y' THEN 1 ELSE 0 END AS LateArrival,
               CASE WHEN i.readingquality = 'Suspect' THEN 1 ELSE 0 END AS SuspectReading
        FROM iot i
        LEFT JOIN Dim_Device dd ON dd.DeviceID = i.deviceid
        LEFT JOIN Dim_SensorZone dz ON dz.StorageZoneID = i.storagezoneid
        LEFT JOIN Dim_Vehicle dv ON dv.ShipmentID = i.shipmentid
        LEFT JOIN Dim_Warehouse dw ON dw.WarehouseID = i.warehouseid
        LEFT JOIN Dim_AlertProfile ap ON ap.AlertSeverity = i.alertseverity AND ap.ReadingQuality = i.readingquality
             AND ap.DoorOpenFlag = i.dooropenflag AND ap.TemperatureBreachFlag = i.temperaturebreachflag
             AND ap.HumidityBreachFlag = i.humiditybreachflag AND ap.ThresholdBreachFlag = i.thresholdbreachflag
             AND ap.LateArrivalFlag = i.latearrivalflag
        ORDER BY EventDateKey, TimeKey, dd.DeviceKey;""")
    _t("Fact_SensorReading (transaction fact, sorted by event date = zone-map pruning)", t0)

    t0 = time.time()
    con.execute("""
        CREATE TABLE Fact_ThermalExposureHourly AS
        SELECT EventDateKey, TimeKey, DATE_TRUNC('hour', EventTimestamp) AS HourStart, DeviceKey, ZoneKey, VehicleKey, WarehouseKey,
               COUNT(*) AS ReadingCount, ROUND(AVG(TemperatureC), 2) AS AvgTempC, MIN(TemperatureC) AS MinTempC,
               MAX(TemperatureC) AS MaxTempC, ROUND(AVG(RelativeHumidityPct), 2) AS AvgHumidityPct,
               MAX(RelativeHumidityPct) AS MaxHumidityPctSeen, MAX(ShockG) AS MaxShockG,
               SUM(TempBreach) AS TempBreachReadings, SUM(HumidityBreach) AS HumidityBreachReadings,
               SUM(ShockBreach) AS ShockBreachReadings, SUM(DoorOpen) AS DoorOpenReadings, SUM(LateArrival) AS LateReadings,
               ROUND(SUM(DegreeHoursOutside), 3) AS DegreeHoursOutside
        FROM Fact_SensorReading
        GROUP BY EventDateKey, TimeKey, DATE_TRUNC('hour', EventTimestamp), DeviceKey, ZoneKey, VehicleKey, WarehouseKey
        ORDER BY HourStart, DeviceKey;""")
    _t("Fact_ThermalExposureHourly (periodic snapshot, device x hour)", t0)

    t0 = time.time()
    con.execute(f"""
        CREATE TABLE Fact_ShipmentTrace AS
        WITH l AS (
            SELECT shipmentid, MIN(CAST(dispatchdate AS DATE)) AS disp, MIN(CAST(promiseddeliverydate AS DATE)) AS prom,
                   MAX(CAST(actualdeliverydate AS DATE)) AS deliv, COUNT(*) AS lines, COUNT(DISTINCT medicineid) AS meds,
                   SUM(shippedquantitypacks) AS shipped, SUM(receivedquantitypacks) AS received, SUM(damagedquantitypacks) AS damaged,
                   SUM(shortquantitypacks) AS short, ROUND(SUM(freightcostusd), 2) AS freight, MAX(transithours) AS transit_h,
                   MAX(distancemiles) AS miles, MIN(ontimedeliveryflag) AS ontime, MIN(infulldeliveryflag) AS infull,
                   MIN(otifflag) AS otif, MAX(coldchainrequiredflag) AS cold, MAX(temperaturemonitoringrequiredflag) AS monitored,
                   MAX(originplantid) AS plant, MAX(destinationwarehouseid) AS wh
            FROM df_ship GROUP BY shipmentid),
        r AS (
            SELECT VehicleKey, COUNT(*) AS readings, MIN(EventTimestamp) AS first_ts, MAX(EventTimestamp) AS last_ts,
                   MIN(TemperatureC) AS min_t, MAX(TemperatureC) AS max_t, MAX(ShockG) AS max_shock,
                   SUM(ShockBreach) AS shock_alerts, SUM(TempBreach) AS temp_breaches, SUM(DoorOpen) AS door_open,
                   SUM(LateArrival) AS late, SUM(SuspectReading) AS suspect
            FROM Fact_SensorReading WHERE VehicleKey IS NOT NULL GROUP BY VehicleKey)
        SELECT l.shipmentid AS ShipmentID, {_key('l.disp')} AS DispatchDateKey, {_key('l.prom')} AS PromisedDateKey,
               {_key('l.deliv')} AS DeliveryDateKey,
               CASE WHEN r.first_ts IS NULL THEN NULL ELSE {_key('r.first_ts')} END AS FirstReadingDateKey,
               CASE WHEN r.last_ts IS NULL THEN NULL ELSE {_key('r.last_ts')} END AS LastReadingDateKey,
               p.PlantKey, dw.WarehouseKey AS DestinationWarehouseKey, v.CarrierKey, v.VehicleKey, v.HasLogger,
               l.cold AS ColdChainRequiredFlag, l.monitored AS TemperatureMonitoringRequiredFlag,
               l.lines AS LineCount, l.meds AS MedicineCount, l.shipped AS ShippedPacks, l.received AS ReceivedPacks,
               l.damaged AS DamagedPacks, l.short AS ShortPacks, l.freight AS FreightCostUSD,
               CASE WHEN l.shipped > 0 THEN ROUND(l.freight / l.shipped, 4) END AS FreightCostPerPackUSD,
               l.transit_h AS TransitHours, l.miles AS DistanceMiles, l.ontime AS OnTimeFlag, l.infull AS InFullFlag, l.otif AS OTIFFlag,
               COALESCE(r.readings, 0) AS ReadingCount, ROUND(COALESCE(r.readings, 0) * {SHIP_STEP_HOURS}, 1) AS LoggerHours,
               r.min_t AS MinTempC, r.max_t AS MaxTempC, r.max_shock AS MaxShockG,
               COALESCE(r.shock_alerts, 0) AS ShockAlerts, COALESCE(r.temp_breaches, 0) AS TempBreachReadings,
               COALESCE(r.door_open, 0) AS DoorOpenReadings, COALESCE(r.late, 0) AS LateReadings, COALESCE(r.suspect, 0) AS SuspectReadings,
               CASE WHEN v.HasLogger = 'N' THEN 'No logger' WHEN COALESCE(r.shock_alerts, 0) > 0 OR COALESCE(r.temp_breaches, 0) > 0
                    THEN 'Alert in transit' ELSE 'Clean' END AS TraceStatus
        FROM l
        LEFT JOIN Dim_Vehicle v ON v.ShipmentID = l.shipmentid
        LEFT JOIN r ON r.VehicleKey = v.VehicleKey
        LEFT JOIN Dim_Plant p ON p.PlantID = l.plant
        LEFT JOIN Dim_Warehouse dw ON dw.WarehouseID = l.wh
        ORDER BY DispatchDateKey, ShipmentID;""")
    _t("Fact_ShipmentTrace (accumulating snapshot, one row per shipment)", t0)

    t0 = time.time()
    con.execute(f"""
        CREATE TABLE Fact_LotTrace AS
        WITH lots AS (
            SELECT d.*, CAST(d.first_snap AS DATE) AS d0, CAST(d.last_snap AS DATE) AS d1,
                   CASE WHEN z.HasSensor = 'Y' THEN 'Direct' ELSE 'Proxy' END AS SensorLinkType
            FROM df_lot d LEFT JOIN Dim_SensorZone z ON z.StorageZoneID = d.storagezoneid),
        zone_day AS (
            SELECT z.StorageZoneID, z.WarehouseID, z.StorageBand, CAST(f.EventTimestamp AS DATE) AS d, COUNT(*) AS readings,
                   SUM(f.TempBreach) AS breaches, SUM(f.DegreeHoursOutside) AS degree_hours
            FROM Fact_SensorReading f JOIN Dim_SensorZone z ON z.ZoneKey = f.ZoneKey GROUP BY 1, 2, 3, 4),
        expo AS (
            SELECT l.warehouselotid, SUM(zd.readings) AS readings, SUM(zd.breaches) AS breaches,
                   ROUND(SUM(zd.degree_hours), 3) AS degree_hours, COUNT(DISTINCT zd.d) AS days_observed
            FROM lots l JOIN zone_day zd ON zd.d BETWEEN l.d0 AND l.d1
                 AND ((l.SensorLinkType = 'Direct' AND zd.StorageZoneID = l.storagezoneid)
                   OR (l.SensorLinkType = 'Proxy' AND zd.WarehouseID = l.warehouseid AND zd.StorageBand = l.storagecondition))
            GROUP BY l.warehouselotid)
        SELECT dl.LotKey, l.warehouselotid AS WarehouseLotID, m.MedicineSK, dw.WarehouseKey, sz.ZoneKey, p.PlantKey, v.CarrierKey, v.VehicleKey,
               l.productionbatchid AS ProductionBatchID, l.inboundshipmentid AS InboundShipmentID, l.inboundlineno AS InboundShipmentLineNumber,
               {_key('s.dispatchdate')} AS DispatchDateKey, {_key('s.actualdeliverydate')} AS DeliveryDateKey,
               {_key('l.d0')} AS FirstSnapshotDateKey, {_key('l.d1')} AS LastSnapshotDateKey, {_key('l.batchexpirydate')} AS ExpiryDateKey,
               l.SensorLinkType, COALESCE(st.ReadingCount, 0) AS TransitReadings, COALESCE(st.ShockAlerts, 0) AS TransitShockAlerts,
               st.MaxShockG AS TransitMaxShockG, COALESCE(st.TraceStatus, 'No logger') AS TransitStatus,
               DATE_DIFF('day', l.d0, l.d1) + 1 AS StorageDays, COALESCE(e.days_observed, 0) AS StorageDaysObserved,
               ROUND(100.0 * COALESCE(e.days_observed, 0) / (DATE_DIFF('day', l.d0, l.d1) + 1), 1) AS SensorCoveragePct,
               COALESCE(e.readings, 0) AS StorageReadings, COALESCE(e.breaches, 0) AS StorageTempBreaches,
               COALESCE(e.degree_hours, 0) AS StorageDegreeHoursOutside,
               CASE WHEN COALESCE(e.breaches, 0) > 0 THEN 'Y' ELSE 'N' END AS StorageExcursionFlag
        FROM lots l
        LEFT JOIN Dim_Lot dl ON dl.WarehouseLotID = l.warehouselotid
        {PIT.format(a='l', d='l.d0')}
        LEFT JOIN Dim_Warehouse dw ON dw.WarehouseID = l.warehouseid
        LEFT JOIN Dim_SensorZone sz ON sz.StorageZoneID = l.storagezoneid
        LEFT JOIN (SELECT shipmentid, shipmentlinenumber, MAX(originplantid) AS plant, MAX(dispatchdate) AS dispatchdate,
                          MAX(actualdeliverydate) AS actualdeliverydate FROM df_ship GROUP BY 1, 2) s
             ON s.shipmentid = l.inboundshipmentid AND s.shipmentlinenumber = l.inboundlineno
        LEFT JOIN Dim_Plant p ON p.PlantID = s.plant
        LEFT JOIN Dim_Vehicle v ON v.ShipmentID = l.inboundshipmentid
        LEFT JOIN Fact_ShipmentTrace st ON st.ShipmentID = l.inboundshipmentid
        LEFT JOIN expo e ON e.warehouselotid = l.warehouselotid
        ORDER BY dl.LotKey;""")
    _t("Fact_LotTrace (lot -> shipment -> batch -> plant, transit alerts, storage exposure)", t0)

    # ---------------------------------------------------------------- integrity checks (printed as evidence)
    print("\n    REFERENTIAL INTEGRITY (orphan foreign keys, must be 0):")
    checks = {
        "Fact_SensorReading.DeviceKey": "SELECT COUNT(*) FROM Fact_SensorReading WHERE DeviceKey IS NULL",
        "Fact_SensorReading.AlertProfileKey": "SELECT COUNT(*) FROM Fact_SensorReading WHERE AlertProfileKey IS NULL",
        "Fact_SensorReading.ZoneKey (zone rows)": "SELECT COUNT(*) FROM Fact_SensorReading f JOIN Dim_Device d ON d.DeviceKey = f.DeviceKey WHERE d.AssetType = 'WarehouseZone' AND (f.ZoneKey IS NULL OR f.WarehouseKey IS NULL)",
        "Fact_SensorReading.VehicleKey (shipment rows)": "SELECT COUNT(*) FROM Fact_SensorReading f JOIN Dim_Device d ON d.DeviceKey = f.DeviceKey WHERE d.AssetType = 'Shipment' AND f.VehicleKey IS NULL",
        "Fact_SensorReading.EventDateKey": "SELECT COUNT(*) FROM Fact_SensorReading f LEFT JOIN Dim_Calendar c ON c.DateKey = f.EventDateKey WHERE c.DateKey IS NULL",
        "Fact_ShipmentTrace.PlantKey": "SELECT COUNT(*) FROM Fact_ShipmentTrace WHERE PlantKey IS NULL",
        "Fact_ShipmentTrace.CarrierKey": "SELECT COUNT(*) FROM Fact_ShipmentTrace WHERE CarrierKey IS NULL",
        "Fact_ShipmentTrace.DestinationWarehouseKey": "SELECT COUNT(*) FROM Fact_ShipmentTrace WHERE DestinationWarehouseKey IS NULL",
        "Fact_LotTrace.LotKey": "SELECT COUNT(*) FROM Fact_LotTrace WHERE LotKey IS NULL",
        "Fact_LotTrace.MedicineSK": "SELECT COUNT(*) FROM Fact_LotTrace WHERE MedicineSK IS NULL",
        "Fact_LotTrace.PlantKey / VehicleKey": "SELECT COUNT(*) FROM Fact_LotTrace WHERE PlantKey IS NULL OR VehicleKey IS NULL",
    }
    for name, sql in checks.items():
        print(f"      {name:<48} {con.execute(sql).fetchone()[0]}")
    n_f = con.execute("SELECT COUNT(*) FROM Fact_SensorReading").fetchone()[0]
    n_h = con.execute("SELECT SUM(ReadingCount) FROM Fact_ThermalExposureHourly").fetchone()[0]
    n_u = con.execute("SELECT COUNT(DISTINCT SensorReadingID) FROM Fact_SensorReading").fetchone()[0]
    print("\n    RECONCILIATION:")
    print(f"      staging readings {len(iot):,} = Fact_SensorReading {n_f:,} = unique IDs {n_u:,} = hourly sum {n_h:,}  -> "
          f"{'OK' if len(iot) == n_f == n_u == n_h else 'MISMATCH'}")
    bad = con.execute("""
        SELECT COUNT(*) FROM Fact_SensorReading f JOIN Dim_Vehicle v ON v.VehicleKey = f.VehicleKey
        JOIN (SELECT shipmentid, MIN(medicineid) AS mid FROM df_ship GROUP BY shipmentid HAVING COUNT(DISTINCT medicineid) = 1) s
             ON s.shipmentid = v.ShipmentID
        JOIN Dim_Medicine m ON m.MedicineID = s.mid AND m.IsCurrent
        WHERE f.TemperatureC < m.storagemintempc OR f.TemperatureC > m.storagemaxtempc""").fetchone()[0]
    print(f"      transit readings outside the limits of their own medicine (single-medicine shipments): {bad}")
    print("\n    TABLE ROW COUNTS:")
    for t in ("Fact_SensorReading", "Fact_ThermalExposureHourly", "Fact_ShipmentTrace", "Fact_LotTrace", "Dim_Device", "Dim_SensorZone",
              "Dim_Vehicle", "Dim_Carrier", "Dim_TimeOfDay", "Dim_AlertProfile"):
        print(f"      {t:<28} {con.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0]:>10,}")
    mn, mx = con.execute("SELECT MIN(EventTimestamp), MAX(EventTimestamp) FROM Fact_SensorReading").fetchone()
    print(f"      event time {mn} -> {mx}")
    con.close()


if __name__ == "__main__":
    build_eet_star_schema()
