"""
Milestone.4.EET.DWH.Excel - documentation and evidence of the Phase 3 (EET) data warehouse.

Reads the DuckDB star schema (read-only) and the Postgres staging / metrics tables, and writes ONE workbook:
  data/bi_exports/Milestone.4.EET.DWH.Excel.xlsx

Sheets: README, Star_Schema, Data_Dictionary, Row_Counts, Integrity_Checks, DW_Techniques, Pipeline_Metrics, Stream_Metrics,
        Query_Log, Oversampling_Log, Assumptions     (2 native charts: row counts and query times)

Run by hand (Docker running, no DAG running):   python scripts\\build_eet_dwh_excel.py
"""
import os
from datetime import datetime

import duckdb
import pandas as pd
import psycopg2

try:                                    # descriptions of the shared dimensions are reused from the Phase 2 workbook script
    from build_ier_dwh_excel import COLS as IER_COLS
except Exception:                       # the Phase 2 script is not on the path: shared dimension columns stay undocumented (and are reported)
    IER_COLS = {}

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DUCKDB_PATH = os.path.join(BASE_DIR, "data", "warehouse.duckdb")
OVERSAMPLING_LOG = os.path.join(BASE_DIR, "data", "oversampling_log.csv")
EXCEL_PATH = os.path.join(BASE_DIR, "data", "bi_exports", "Milestone.4.EET.DWH.Excel.xlsx")
IN_DOCKER = os.path.exists("/.dockerenv")
PG = {"host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
      "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)), "dbname": "staging", "user": "dwh", "password": "dwh123"}
IOT_FILES = "(07_|streaming|incremental_iot_)"

# name -> (type, grain, kind / technique, keys, source, description)
TABLES = {
    "Fact_SensorReading": ("Fact", "1 sensor reading", "TRANSACTION fact (physically sorted by event date)",
                           "PK SensorReadingID (degenerate); FK EventDateKey, IngestionDateKey, TimeKey, DeviceKey, ZoneKey, VehicleKey, WarehouseKey, AlertProfileKey",
                           "07_streaming_data.csv -> staging.stg_iot_readings", "Every temperature, humidity, shock and door reading of a warehouse zone logger or a shipment GPS logger, with the excess over the limits and the breach flags."),
    "Fact_ThermalExposureHourly": ("Fact", "1 device x 1 hour", "PERIODIC SNAPSHOT fact (pre-aggregated from Fact_SensorReading)",
                                   "FK EventDateKey, TimeKey, DeviceKey, ZoneKey, VehicleKey, WarehouseKey", "Fact_SensorReading",
                                   "Hourly thermal exposure per device: min / avg / max temperature, breach readings and degree-hours outside the limits."),
    "Fact_ShipmentTrace": ("Fact", "1 shipment", "ACCUMULATING SNAPSHOT fact (dispatch -> first reading -> last reading -> delivery)",
                           "PK ShipmentID (degenerate); FK DispatchDateKey, PromisedDateKey, DeliveryDateKey, FirstReadingDateKey, LastReadingDateKey, PlantKey, DestinationWarehouseKey, CarrierKey, VehicleKey",
                           "03_manufacturer_delivery_data.csv -> staging.stg_delivery + Fact_SensorReading", "One row per shipment: delivery performance (OTIF, freight) joined with what the GPS logger measured in transit."),
    "Fact_LotTrace": ("Fact", "1 warehouse lot", "TRACE fact (lot -> inbound shipment -> batch -> plant)",
                      "PK WarehouseLotID (degenerate); FK LotKey, MedicineSK, WarehouseKey, ZoneKey, PlantKey, CarrierKey, VehicleKey, DispatchDateKey, DeliveryDateKey, FirstSnapshotDateKey, LastSnapshotDateKey, ExpiryDateKey",
                      "04_warehouse_data.csv -> staging.stg_warehouse_snapshot + 03 + Fact_SensorReading", "End-to-end traceability of a lot: where it was made, how it travelled, how it was stored (own-zone sensor = Direct, same warehouse and band = Proxy)."),
    "Dim_Device": ("Dimension", "1 sensor logger", "Type 1 dimension (SCD1: attributes are overwritten; nothing changes in the data)", "PK DeviceKey; business key DeviceID", "staging.stg_iot_readings", "Warehouse zone loggers and shipment GPS loggers."),
    "Dim_SensorZone": ("Dimension", "1 storage zone", "Type 1 dimension", "PK ZoneKey; business key StorageZoneID; FK WarehouseKey", "07 + 04 (staging)",
                       "Storage zones of file 04 plus the sensor zones of file 07. HasSensor says whether the zone has its own logger."),
    "Dim_Vehicle": ("Dimension", "1 transport unit (shipment + GPS logger + carrier)", "Type 1 dimension (ASSUMPTION: the data has no vehicle id)", "PK VehicleKey; business key ShipmentID; FK CarrierKey", "03 + 07 (staging)",
                    "A transport unit is one shipment with its logger and carrier."),
    "Dim_Carrier": ("Dimension", "1 carrier", "Type 1 dimension", "PK CarrierKey; business key CarrierID", "03 (staging)", "The five freight carriers."),
    "Dim_TimeOfDay": ("Dimension", "1 hour of the day", "Time-of-day dimension (separate from the date dimension)", "PK TimeKey (0-23)", "generated", "Hour, label and day part, for the breach-by-hour analysis."),
    "Dim_AlertProfile": ("Dimension (junk)", "1 distinct combination of alert flags", "JUNK dimension", "PK AlertProfileKey", "07 (staging)", "Severity, quality and Y/N flags of a reading in one small table, so the fact stays narrow."),
    "Dim_Calendar": ("Dimension (conformed, Phase 2)", "1 calendar day (2023-2031)", "Conformed date dimension; ROLE-PLAYING through views", "PK DateKey (YYYYMMDD)", "Phase 2", "Reused, not rebuilt by Phase 3."),
    "Dim_Warehouse": ("Dimension (conformed, Phase 2)", "1 regional warehouse", "Type 1 dimension", "PK WarehouseKey; business key WarehouseID", "Phase 2", "Reused, not rebuilt by Phase 3."),
    "Dim_Plant": ("Dimension (conformed, Phase 2)", "1 manufacturing plant", "Type 1 dimension", "PK PlantKey; business key PlantID", "Phase 2", "Reused, not rebuilt by Phase 3."),
    "Dim_Lot": ("Dimension (conformed, Phase 2)", "1 warehouse lot", "Type 1 dimension", "PK LotKey; business key WarehouseLotID", "Phase 2", "Reused, not rebuilt by Phase 3."),
    "Dim_Medicine": ("Dimension (conformed, Phase 1)", "1 medicine version", "SCD Type 2 (MedicineSK, RowEffectiveDate, RowExpiryDate, IsCurrent)", "PK MedicineSK; business key MedicineID", "Phase 1",
                     "Fact_LotTrace joins it at a POINT IN TIME: first storage day between RowEffectiveDate and RowExpiryDate."),
    "Summary_EET_Zone_Exposure": ("Summary view", "zone (aggregated)", "Pre-aggregated view for reporting", "-", "Fact_ThermalExposureHourly", "Fast read of the exposure per zone."),
}
for role, base in (("Event", "event"), ("Ingestion", "ingestion"), ("Promised", "promised")):
    TABLES[f"Dim_{role}Date"] = ("Dimension (role-playing view)", "1 calendar day", f"ROLE-PLAYING view of Dim_Calendar ({base} date)", f"PK {role}DateKey", "Dim_Calendar", f"The calendar used in the role of the {base} date.")
for role in ("Dispatch", "Delivery"):
    TABLES[f"Dim_{role}Date"] = ("Dimension (role-playing view, Phase 2)", "1 calendar day", f"ROLE-PLAYING view of Dim_Calendar ({role.lower()} date)", f"PK {role}DateKey", "Dim_Calendar", f"Reused in the role of the {role.lower()} date.")

COLS = {
    "Fact_SensorReading": {
        "SensorReadingID": "Reading identifier (grain: one reading)", "EventDateKey": "FK to Dim_EventDate (day of the measurement)", "TimeKey": "FK to Dim_TimeOfDay (hour of the measurement)",
        "IngestionDateKey": "FK to Dim_IngestionDate (day the reading reached the broker)", "EventTimestamp": "Time of the measurement (UTC)", "IngestionTimestamp": "Time the reading arrived (UTC)",
        "DeviceKey": "FK to Dim_Device", "ZoneKey": "FK to Dim_SensorZone (zone readings only, blank for shipment readings)", "VehicleKey": "FK to Dim_Vehicle (shipment readings only)",
        "WarehouseKey": "FK to Dim_Warehouse (zone readings only)", "AlertProfileKey": "FK to Dim_AlertProfile (junk dimension)", "EventSequenceNumber": "Sequence number from the source",
        "TemperatureC": "Measured temperature, C", "RelativeHumidityPct": "Measured relative humidity, percent", "ShockG": "Measured shock, g", "BatteryLevelPct": "Logger battery level, percent",
        "SignalStrengthDbm": "Logger signal strength, dBm", "Latitude": "GPS latitude", "Longitude": "GPS longitude", "StorageMinTempC": "Lowest allowed temperature of the asset, C (comes with the reading)",
        "StorageMaxTempC": "Highest allowed temperature of the asset, C (comes with the reading)", "MaxHumidityPct": "Highest allowed humidity, percent", "DataLatencySeconds": "Seconds between measurement and arrival",
        "TempExcessC": "Degrees outside the temperature limits (0 if inside)", "HumidityExcessPct": "Humidity points above the limit (0 if inside)",
        "DegreeHoursOutside": "TempExcessC x hours the reading represents (zone reading = 3 h, shipment reading = 0.5 h)",
        "TempBreach": "1 if TemperatureBreachFlag = Y", "HumidityBreach": "1 if HumidityBreachFlag = Y", "ShockBreach": "1 if the threshold flag is Y but neither temperature nor humidity is breached (a shock alert)",
        "AnyBreach": "1 if ThresholdBreachFlag = Y", "DoorOpen": "1 if the door was open", "LateArrival": "1 if the data latency is above 300 seconds", "SuspectReading": "1 if the source marks the reading quality as Suspect"},
    "Fact_ThermalExposureHourly": {
        "EventDateKey": "FK to Dim_EventDate", "TimeKey": "FK to Dim_TimeOfDay", "HourStart": "Start of the hour (grain with DeviceKey)", "DeviceKey": "FK to Dim_Device", "ZoneKey": "FK to Dim_SensorZone",
        "VehicleKey": "FK to Dim_Vehicle", "WarehouseKey": "FK to Dim_Warehouse", "ReadingCount": "Readings in the hour", "AvgTempC": "Average temperature, C", "MinTempC": "Lowest temperature, C",
        "MaxTempC": "Highest temperature, C", "AvgHumidityPct": "Average humidity, percent", "MaxHumidityPctSeen": "Highest humidity seen, percent", "MaxShockG": "Highest shock, g",
        "TempBreachReadings": "Readings outside the temperature limits", "HumidityBreachReadings": "Readings above the humidity limit", "ShockBreachReadings": "Shock alert readings",
        "DoorOpenReadings": "Readings with the door open", "LateReadings": "Late-arriving readings", "DegreeHoursOutside": "Sum of degree-hours outside the limits"},
    "Fact_ShipmentTrace": {
        "ShipmentID": "Shipment identifier (grain)", "DispatchDateKey": "FK to Dim_DispatchDate", "PromisedDateKey": "FK to Dim_PromisedDate", "DeliveryDateKey": "FK to Dim_DeliveryDate (actual delivery)",
        "FirstReadingDateKey": "FK to Dim_Calendar: day of the first logger reading (blank without logger)", "LastReadingDateKey": "FK to Dim_Calendar: day of the last logger reading",
        "PlantKey": "FK to Dim_Plant (origin)", "DestinationWarehouseKey": "FK to Dim_Warehouse (destination)", "CarrierKey": "FK to Dim_Carrier", "VehicleKey": "FK to Dim_Vehicle", "HasLogger": "Y if a GPS logger travelled with the shipment",
        "ColdChainRequiredFlag": "Y if 2-8 C transport", "TemperatureMonitoringRequiredFlag": "Y if temperature monitoring is required", "LineCount": "Delivery lines in the shipment", "MedicineCount": "Different medicines in the shipment",
        "ShippedPacks": "Packs shipped", "ReceivedPacks": "Packs received", "DamagedPacks": "Packs damaged in transit", "ShortPacks": "Packs short", "FreightCostUSD": "Freight cost, USD",
        "FreightCostPerPackUSD": "Freight cost / packs shipped, USD", "TransitHours": "Transit time, hours", "DistanceMiles": "Distance, miles", "OnTimeFlag": "Y if all lines are on time", "InFullFlag": "Y if all lines are in full",
        "OTIFFlag": "Y if all lines are on time and in full", "ReadingCount": "Logger readings in transit", "LoggerHours": "Hours covered by the logger (readings x 0.5)", "MinTempC": "Lowest transit temperature, C",
        "MaxTempC": "Highest transit temperature, C", "MaxShockG": "Highest shock in transit, g", "ShockAlerts": "Shock alert readings (above 2.5 g)", "TempBreachReadings": "Transit readings outside the temperature limits",
        "DoorOpenReadings": "Readings with the door open", "LateReadings": "Late-arriving readings", "SuspectReadings": "Suspect readings", "TraceStatus": "No logger, Clean, or Alert in transit"},
    "Fact_LotTrace": {
        "LotKey": "FK to Dim_Lot", "WarehouseLotID": "Warehouse lot (grain)", "MedicineSK": "FK to Dim_Medicine (version valid on the first storage day)", "WarehouseKey": "FK to Dim_Warehouse", "ZoneKey": "FK to Dim_SensorZone",
        "PlantKey": "FK to Dim_Plant (plant that made the batch)", "CarrierKey": "FK to Dim_Carrier (inbound shipment)", "VehicleKey": "FK to Dim_Vehicle (inbound shipment)", "ProductionBatchID": "Production batch of the lot",
        "InboundShipmentID": "Inbound shipment", "InboundShipmentLineNumber": "Inbound shipment line", "DispatchDateKey": "FK to Dim_DispatchDate", "DeliveryDateKey": "FK to Dim_DeliveryDate",
        "FirstSnapshotDateKey": "FK to Dim_Calendar: first day in the warehouse", "LastSnapshotDateKey": "FK to Dim_Calendar: last day in the warehouse", "ExpiryDateKey": "FK to Dim_Calendar: batch expiry",
        "SensorLinkType": "Direct = own-zone sensor, Proxy = sensors of the same warehouse and temperature band", "TransitReadings": "Logger readings of the inbound shipment", "TransitShockAlerts": "Shock alerts on the inbound shipment",
        "TransitMaxShockG": "Highest shock on the inbound shipment, g", "TransitStatus": "Trace status of the inbound shipment", "StorageDays": "Days from first to last snapshot", "StorageDaysObserved": "Storage days with at least one linked sensor reading",
        "SensorCoveragePct": "StorageDaysObserved / StorageDays x 100", "StorageReadings": "Linked sensor readings during the stay", "StorageTempBreaches": "Breach readings in the linked sensors during the stay",
        "StorageDegreeHoursOutside": "Degree-hours outside the limits in the linked sensors", "StorageExcursionFlag": "Y if StorageTempBreaches > 0 (confirmed if Direct, estimate if Proxy)"},
    "Dim_Device": {"DeviceKey": "Surrogate key", "DeviceID": "Business key (logger id)", "DeviceType": "Logger type", "AssetType": "WarehouseZone or Shipment", "SourceStream": "Source stream name",
                   "FirstEventTimestamp": "First reading of the device", "LastEventTimestamp": "Latest reading of the device"},
    "Dim_SensorZone": {"ZoneKey": "Surrogate key", "StorageZoneID": "Business key (zone id)", "WarehouseID": "Warehouse of the zone", "WarehouseKey": "FK to Dim_Warehouse", "ZoneType": "Cold or Ambient",
                       "StorageBand": "Temperature band, 2-8 C or 15-25 C", "MinTempC": "Lowest allowed temperature, C", "MaxTempC": "Highest allowed temperature, C", "MaxHumidityPct": "Highest allowed humidity, percent",
                       "HasSensor": "Y if the zone has its own logger in file 07", "UsedInWarehouseFile": "Y if the zone appears in file 04"},
    "Dim_Vehicle": {"VehicleKey": "Surrogate key", "ShipmentID": "Business key (one transport unit per shipment)", "SSCC18": "Shipping container code", "LoggerDeviceID": "GPS logger travelling with the shipment",
                    "CarrierKey": "FK to Dim_Carrier", "CarrierID": "Carrier business key", "TransportMode": "Road, air, ...", "SealNumber": "Seal number", "HasLogger": "Y if a logger travelled with the shipment"},
    "Dim_Carrier": {"CarrierKey": "Surrogate key", "CarrierID": "Business key", "CarrierName": "Carrier name"},
    "Dim_TimeOfDay": {"TimeKey": "Surrogate key = hour 0-23", "HourOfDay": "Hour 0-23", "HourLabel": "Hour as text, 00:00", "DayPart": "Night, Morning, Afternoon or Evening"},
    "Dim_AlertProfile": {"AlertProfileKey": "Surrogate key", "AlertSeverity": "Severity of the alert", "ReadingQuality": "Good or Suspect", "DoorOpenFlag": "Door open (Y/N)", "TemperatureBreachFlag": "Temperature breach (Y/N)",
                         "HumidityBreachFlag": "Humidity breach (Y/N)", "ThresholdBreachFlag": "Any threshold breach, including shock (Y/N)", "LateArrivalFlag": "Late arrival (Y/N)",
                         "AlertType": "None, Temperature, Humidity, Temperature + humidity or Shock"},
}
for _t in ("Dim_Calendar", "Dim_Warehouse", "Dim_Plant", "Dim_Lot", "Dim_Medicine", "Dim_DispatchDate", "Dim_DeliveryDate"):
    COLS[_t] = IER_COLS.get(_t, {})

ASSUMPTIONS = [
    ("Data", "File 07 (IoT readings) has 293,425 real rows from 2023-01-01 to 2025-12-31: zone loggers (24 zones, every 3 hours) and shipment GPS loggers (every 30 minutes). Everything after 2025-12-31 is generated by our oversampling step (30 days per batch, 2 batches per DAG run), so step changes after 2025-12 come from the generator, not from business performance."),
    ("Data", "In the real data no shipment left its temperature limits. The only transit alerts are shocks above 2.5 g. The flags do not mean the same for every asset, so we derive the breach type: ShockBreach = threshold flag Y without a temperature or humidity breach."),
    ("Oversampling", "Each batch adds 30 days of zone readings (24 zones, 8 readings per day) and a GPS logger for every shipment dispatched in that period that has none yet. Measures are copied from real readings of the same temperature band, so the flags stay consistent. IDs continue from the last ID. The rules (temperature flag, humidity flag, late flag = latency above 300 seconds, unique IDs) are checked after generation and must give 0 violations."),
    ("Ingestion", "Micro-batch = 5,000 readings of one file in event-time order. This simulates a polling cycle. There is no live message broker and no ingestion API: the DAG is started by hand from Airflow."),
    ("Model", "Sensors cover only 24 of the 84+ storage zones of file 04. A lot in a zone with a sensor is linked DIRECT; the others are linked PROXY (sensors of the same warehouse and temperature band). Only Direct breaches count as a confirmed storage excursion; Proxy results are an estimate."),
    ("Model", "The data has no vehicle id. Dim_Vehicle defines a transport unit as one shipment with its GPS logger and carrier."),
    ("Model", "Dim_Calendar, Dim_Warehouse, Dim_Plant and Dim_Lot are rebuilt by the Phase 2 DAG on every run (surrogate keys by ROW_NUMBER). The Phase 3 mart is rebuilt from staging after Phase 2 in the same order, so keys stay consistent inside one build. Phase 3 never drops or changes a Phase 1 or Phase 2 object."),
    ("Model", "Dim_Medicine is the conformed SCD Type 2 dimension of Phase 1. Fact_LotTrace uses the version valid on the first storage day of the lot."),
    ("Metric", "Zone temperature breach rate is judged over the last 30 days of zone data. Degree-hours = degrees outside the limit x hours the reading represents (zone reading 3 h, shipment reading 0.5 h)."),
    ("Metric", "Targets (breach rate 0.5%, OTIF 90%, shipments with shock alert 10%, logger coverage 95%, trace completeness 95%, direct sensor link 80%) are our assumptions because the data set has none."),
    ("Metric", "A lot counts as having a confirmed alert only for a breach measured in its own zone (Direct) or a shock on its inbound shipment. Proxy lots are shown separately as possible exposure (estimate)."),
    ("Platform", "The Phase 1, 2 and 3 DAGs share the Airflow pool duckdb_writer (1 slot), so only one task opens warehouse.duckdb at a time."),
    ("Platform", "Query optimisation: Fact_SensorReading is sorted by event date. The hourly table has about as many rows as the readings because zone loggers report every 3 hours, so at this size pre-aggregation gains nothing; sorting by date halves the time. We report this honestly (see Query_Log)."),
]


def pg_df(sql):
    c = psycopg2.connect(**PG)
    try:
        return pd.read_sql(sql, c)
    finally:
        c.close()


def build():
    print("=" * 65)
    print("BUILDING Milestone.4.EET.DWH.Excel")
    print("=" * 65)
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    names = {r[0]: r[1] for r in con.execute("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'main'").fetchall()}

    # ---- Star_Schema + Data_Dictionary + mart row counts
    star, counts, dd = [], [], []
    for t, (typ, grain, kind, keys, source, desc) in TABLES.items():
        if t not in names:
            continue
        n = con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
        star.append({"table": t, "type": typ, "grain": grain, "kind_or_technique": kind, "keys": keys, "source": source, "rows": n, "description": desc})
        if names[t] == "BASE TABLE":
            counts.append({"layer": "mart (Phase 3)" if "Phase" not in typ else "mart (reused)", "table": t, "rows": n})
        for cid, col, ctype, *_ in con.execute(f'PRAGMA table_info("{t}")').fetchall():
            d = {k.lower(): v for k, v in COLS.get(t, {}).items()}.get(col.lower(), "")
            if not d and t.startswith("Dim_") and t.endswith("Date") and t != "Dim_Calendar" and (t[4:-4] in ("Event", "Ingestion", "Promised", "Dispatch", "Delivery")):
                d = f"Role-playing copy of the Dim_Calendar column {col.replace(t[4:-4], '', 1) or col}"
            if not d and t == "Summary_EET_Zone_Exposure":
                d = f"Aggregated value '{col}' of the summary view"
            dd.append({"table": t, "column": col, "type": ctype, "description": d})
    star_df, dd_df = pd.DataFrame(star), pd.DataFrame(dd)

    stg = pg_df("SELECT 'staging' AS layer, 'stg_iot_readings' AS table, COUNT(*) AS rows FROM staging.stg_iot_readings UNION ALL "
                "SELECT 'staging', 'stg_delivery', COUNT(*) FROM staging.stg_delivery UNION ALL "
                "SELECT 'staging', 'stg_warehouse_snapshot', COUNT(*) FROM staging.stg_warehouse_snapshot UNION ALL "
                "SELECT 'staging', 'stream_batch_metrics', COUNT(*) FROM staging.stream_batch_metrics")
    bi_tabs = pg_df("SELECT table_name FROM information_schema.tables WHERE table_schema = 'bi' AND table_name LIKE 'eet\\_%' ORDER BY 1")["table_name"].tolist()
    bi_rows = [{"layer": "bi (Postgres, Grafana)", "table": t, "rows": int(pg_df(f"SELECT COUNT(*) FROM bi.{t}").iloc[0, 0])} for t in bi_tabs]
    counts_df = pd.concat([stg, pd.DataFrame(counts), pd.DataFrame(bi_rows)], ignore_index=True)

    # ---- Integrity_Checks (live)
    checks = []

    def add(group, name, sql, expected=0, source="duckdb"):
        try:
            val = con.execute(sql).fetchall()[0][0] if source == "duckdb" else pg_df(sql).iloc[0, 0]
            val = int(val) if val is not None else None
            status = "PASS" if val == expected else "FAIL"
        except Exception as e:                                     # a broken check is shown as ERROR, never hidden
            val, status = str(e)[:90], "ERROR"
        checks.append({"group": group, "check": name, "result": val, "expected": expected, "status": status})

    fks = [("Fact_SensorReading", "DeviceKey", "Dim_Device"), ("Fact_SensorReading", "AlertProfileKey", "Dim_AlertProfile"), ("Fact_SensorReading", "TimeKey", "Dim_TimeOfDay"),
           ("Fact_SensorReading", "ZoneKey", "Dim_SensorZone"), ("Fact_SensorReading", "VehicleKey", "Dim_Vehicle"), ("Fact_SensorReading", "WarehouseKey", "Dim_Warehouse"),
           ("Fact_ThermalExposureHourly", "DeviceKey", "Dim_Device"), ("Fact_ThermalExposureHourly", "TimeKey", "Dim_TimeOfDay"), ("Fact_ThermalExposureHourly", "ZoneKey", "Dim_SensorZone"),
           ("Fact_ShipmentTrace", "PlantKey", "Dim_Plant"), ("Fact_ShipmentTrace", "CarrierKey", "Dim_Carrier"), ("Fact_ShipmentTrace", "DestinationWarehouseKey", "Dim_Warehouse"),
           ("Fact_ShipmentTrace", "VehicleKey", "Dim_Vehicle"), ("Fact_LotTrace", "LotKey", "Dim_Lot"), ("Fact_LotTrace", "MedicineSK", "Dim_Medicine"),
           ("Fact_LotTrace", "WarehouseKey", "Dim_Warehouse"), ("Fact_LotTrace", "PlantKey", "Dim_Plant"), ("Fact_LotTrace", "CarrierKey", "Dim_Carrier"),
           ("Fact_LotTrace", "VehicleKey", "Dim_Vehicle"), ("Fact_LotTrace", "ZoneKey", "Dim_SensorZone"), ("Dim_Vehicle", "CarrierKey", "Dim_Carrier"), ("Dim_SensorZone", "WarehouseKey", "Dim_Warehouse")]
    for fact, col, dim in fks:        # an optional key may be empty (a shipment reading has no zone), but when it is set it must exist
        dcol = "WarehouseKey" if col == "DestinationWarehouseKey" else col
        add("Referential integrity", f"{fact}.{col} has no orphan in {dim}", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN {dim} d ON d.{dcol} = f.{col} WHERE f.{col} IS NOT NULL AND d.{dcol} IS NULL")
    dates = [("Fact_SensorReading", "EventDateKey"), ("Fact_SensorReading", "IngestionDateKey"), ("Fact_ThermalExposureHourly", "EventDateKey"), ("Fact_ShipmentTrace", "DispatchDateKey"),
             ("Fact_ShipmentTrace", "PromisedDateKey"), ("Fact_ShipmentTrace", "DeliveryDateKey"), ("Fact_LotTrace", "DispatchDateKey"), ("Fact_LotTrace", "DeliveryDateKey"),
             ("Fact_LotTrace", "FirstSnapshotDateKey"), ("Fact_LotTrace", "ExpiryDateKey")]
    for fact, col in dates:
        add("Referential integrity (role-playing dates)", f"{fact}.{col} exists in Dim_Calendar", f"SELECT COUNT(*) FROM {fact} f LEFT JOIN Dim_Calendar d ON d.DateKey = f.{col} WHERE f.{col} IS NOT NULL AND d.DateKey IS NULL")
    add("Mandatory keys", "Zone readings always have ZoneKey and WarehouseKey",
        "SELECT COUNT(*) FROM Fact_SensorReading f JOIN Dim_Device d ON d.DeviceKey = f.DeviceKey WHERE d.AssetType = 'WarehouseZone' AND (f.ZoneKey IS NULL OR f.WarehouseKey IS NULL)")
    add("Mandatory keys", "Shipment readings always have VehicleKey",
        "SELECT COUNT(*) FROM Fact_SensorReading f JOIN Dim_Device d ON d.DeviceKey = f.DeviceKey WHERE d.AssetType = 'Shipment' AND f.VehicleKey IS NULL")
    add("Mandatory keys", "Fact_LotTrace: LotKey, MedicineSK, PlantKey and VehicleKey are never empty",
        "SELECT COUNT(*) FROM Fact_LotTrace WHERE LotKey IS NULL OR MedicineSK IS NULL OR PlantKey IS NULL OR VehicleKey IS NULL")
    add("Mandatory keys", "Fact_ShipmentTrace: PlantKey, CarrierKey and DestinationWarehouseKey are never empty",
        "SELECT COUNT(*) FROM Fact_ShipmentTrace WHERE PlantKey IS NULL OR CarrierKey IS NULL OR DestinationWarehouseKey IS NULL")
    add("Mandatory keys", "Fact_SensorReading: DeviceKey and AlertProfileKey are never empty", "SELECT COUNT(*) FROM Fact_SensorReading WHERE DeviceKey IS NULL OR AlertProfileKey IS NULL")

    add("Uniqueness of the grain", "Fact_SensorReading: one row per SensorReadingID", "SELECT COUNT(*) - COUNT(DISTINCT SensorReadingID) FROM Fact_SensorReading")
    add("Uniqueness of the grain", "Fact_ThermalExposureHourly: one row per device and hour", "SELECT COUNT(*) FROM (SELECT DeviceKey, HourStart FROM Fact_ThermalExposureHourly GROUP BY 1, 2 HAVING COUNT(*) > 1)")
    add("Uniqueness of the grain", "Fact_ShipmentTrace: one row per ShipmentID", "SELECT COUNT(*) - COUNT(DISTINCT ShipmentID) FROM Fact_ShipmentTrace")
    add("Uniqueness of the grain", "Fact_LotTrace: one row per warehouse lot", "SELECT COUNT(*) - COUNT(DISTINCT WarehouseLotID) FROM Fact_LotTrace")
    for dim, bk in [("Dim_Device", "DeviceID"), ("Dim_SensorZone", "StorageZoneID"), ("Dim_Vehicle", "ShipmentID"), ("Dim_Carrier", "CarrierID")]:
        add("Uniqueness of the grain", f"{dim}: one row per {bk}", f"SELECT COUNT(*) - COUNT(DISTINCT {bk}) FROM {dim}")
    add("Uniqueness of the grain", "Dim_AlertProfile: one row per flag combination (junk dimension)",
        "SELECT COUNT(*) - COUNT(DISTINCT AlertSeverity || ReadingQuality || DoorOpenFlag || TemperatureBreachFlag || HumidityBreachFlag || ThresholdBreachFlag || LateArrivalFlag) FROM Dim_AlertProfile")

    add("SCD Type 2 (point in time)", "Fact_LotTrace rows whose Dim_Medicine version does not cover the first storage day",
        "SELECT COUNT(*) FROM Fact_LotTrace f JOIN Dim_Medicine m ON m.MedicineSK = f.MedicineSK JOIN Dim_Calendar c ON c.DateKey = f.FirstSnapshotDateKey WHERE c.FullDate NOT BETWEEN m.RowEffectiveDate AND m.RowExpiryDate")
    add("SCD Type 2 (point in time)", "Dim_Medicine: exactly one current version per MedicineID", "SELECT COUNT(*) FROM (SELECT MedicineID FROM Dim_Medicine WHERE IsCurrent GROUP BY 1 HAVING COUNT(*) <> 1)")

    add("Business rules (flags mean what the name says)", "Zone readings: TempBreach = 1 exactly when the temperature is outside its limits",
        "SELECT COUNT(*) FROM Fact_SensorReading WHERE ZoneKey IS NOT NULL AND ((TemperatureC < StorageMinTempC OR TemperatureC > StorageMaxTempC) <> (TempBreach = 1))")
    add("Business rules (flags mean what the name says)", "Zone readings: HumidityBreach = 1 exactly when humidity is above its limit",
        "SELECT COUNT(*) FROM Fact_SensorReading WHERE ZoneKey IS NOT NULL AND MaxHumidityPct IS NOT NULL AND ((RelativeHumidityPct > MaxHumidityPct) <> (HumidityBreach = 1))")
    add("Business rules (flags mean what the name says)", "LateArrival = 1 exactly when DataLatencySeconds is above 300", "SELECT COUNT(*) FROM Fact_SensorReading WHERE (DataLatencySeconds > 300) <> (LateArrival = 1)")
    add("Business rules (flags mean what the name says)", "ShockBreach = 1 only when ShockG is above 2.5 g", "SELECT COUNT(*) FROM Fact_SensorReading WHERE ShockBreach = 1 AND ShockG <= 2.5")
    add("Business rules (flags mean what the name says)", "Readings inside the temperature limits have 0 degree-hours", "SELECT COUNT(*) FROM Fact_SensorReading WHERE ZoneKey IS NOT NULL AND TempBreach = 0 AND DegreeHoursOutside > 0")
    add("Business rules (flags mean what the name says)", "Shipment readings with a temperature breach (finding of the real data: none)", "SELECT COALESCE(SUM(TempBreach), 0) FROM Fact_SensorReading WHERE VehicleKey IS NOT NULL")
    single = pg_df("SELECT shipmentid, MIN(medicineid) AS mid FROM staging.stg_delivery GROUP BY shipmentid HAVING COUNT(DISTINCT medicineid) = 1")
    con.register("single_med", single)
    add("Business rules (flags mean what the name says)", "Transit readings outside the limits of their own medicine (single-medicine shipments)",
        "SELECT COUNT(*) FROM Fact_SensorReading f JOIN Dim_Vehicle v ON v.VehicleKey = f.VehicleKey JOIN single_med s ON s.shipmentid = v.ShipmentID "
        "JOIN Dim_Medicine m ON m.MedicineID = s.mid AND m.IsCurrent WHERE f.TemperatureC < m.StorageMinTempC OR f.TemperatureC > m.StorageMaxTempC")
    add("Business rules (trace logic)", "Fact_ShipmentTrace: TraceStatus 'No logger' exactly when HasLogger = N", "SELECT COUNT(*) FROM Fact_ShipmentTrace WHERE (TraceStatus = 'No logger') <> (HasLogger = 'N')")
    add("Business rules (trace logic)", "Fact_ShipmentTrace: logger readings add up to the shipment readings of Fact_SensorReading",
        "SELECT (SELECT COALESCE(SUM(ReadingCount), 0) FROM Fact_ShipmentTrace) - (SELECT COUNT(*) FROM Fact_SensorReading WHERE VehicleKey IS NOT NULL)")
    add("Business rules (trace logic)", "Fact_LotTrace: sensor coverage is between 0 and 100", "SELECT COUNT(*) FROM Fact_LotTrace WHERE SensorCoveragePct < 0 OR SensorCoveragePct > 100")
    add("Business rules (trace logic)", "Fact_LotTrace: observed storage days never exceed storage days", "SELECT COUNT(*) FROM Fact_LotTrace WHERE StorageDaysObserved > StorageDays")
    add("Business rules (trace logic)", "Fact_LotTrace: a Direct lot always sits in a zone with HasSensor = Y",
        "SELECT COUNT(*) FROM Fact_LotTrace f LEFT JOIN Dim_SensorZone z ON z.ZoneKey = f.ZoneKey WHERE f.SensorLinkType = 'Direct' AND COALESCE(z.HasSensor, 'N') <> 'Y'")

    add("Reconciliation staging vs mart", "Fact_SensorReading rows = staging.stg_iot_readings rows",
        f"SELECT {con.execute('SELECT COUNT(*) FROM Fact_SensorReading').fetchone()[0]} - COUNT(*) FROM staging.stg_iot_readings", source="pg")
    add("Reconciliation staging vs mart", "Staging has no duplicate SensorReadingID", "SELECT COUNT(*) - COUNT(DISTINCT sensorreadingid) FROM staging.stg_iot_readings", source="pg")
    add("Reconciliation staging vs mart", "Hourly snapshot: sum of ReadingCount = Fact_SensorReading rows",
        "SELECT (SELECT SUM(ReadingCount) FROM Fact_ThermalExposureHourly) - (SELECT COUNT(*) FROM Fact_SensorReading)")
    add("Reconciliation staging vs mart", "Hourly snapshot: sum of temperature breach readings = sum of TempBreach",
        "SELECT (SELECT SUM(TempBreachReadings) FROM Fact_ThermalExposureHourly) - (SELECT SUM(TempBreach) FROM Fact_SensorReading)")
    add("Reconciliation staging vs mart", "Hourly snapshot: degree-hours equal the readings total (rounded to whole hours)",
        "SELECT CAST(ABS(ROUND((SELECT SUM(DegreeHoursOutside) FROM Fact_ThermalExposureHourly) - (SELECT SUM(DegreeHoursOutside) FROM Fact_SensorReading), 0)) AS BIGINT)")
    n_tb = con.execute("SELECT SUM(TempBreach) FROM Fact_SensorReading").fetchone()[0]
    add("Reconciliation staging vs mart", "Temperature breach readings: mart = staging flag Y", f"SELECT {int(n_tb)} - COUNT(*) FROM staging.stg_iot_readings WHERE temperaturebreachflag = 'Y'", source="pg")
    n_late = con.execute("SELECT SUM(LateArrival) FROM Fact_SensorReading").fetchone()[0]
    add("Reconciliation staging vs mart", "Late arrivals: mart = staging flag Y", f"SELECT {int(n_late)} - COUNT(*) FROM staging.stg_iot_readings WHERE latearrivalflag = 'Y'", source="pg")
    n_dev = con.execute("SELECT COUNT(*) FROM Dim_Device").fetchone()[0]
    add("Reconciliation staging vs mart", "Dim_Device rows = distinct DeviceID in staging", f"SELECT {n_dev} - COUNT(DISTINCT deviceid) FROM staging.stg_iot_readings", source="pg")
    n_sh = con.execute("SELECT COUNT(*) FROM Fact_ShipmentTrace").fetchone()[0]
    add("Reconciliation staging vs mart", "Fact_ShipmentTrace rows = distinct shipments in staging.stg_delivery", f"SELECT {n_sh} - COUNT(DISTINCT shipmentid) FROM staging.stg_delivery", source="pg")
    n_lt = con.execute("SELECT COUNT(*) FROM Fact_LotTrace").fetchone()[0]
    add("Reconciliation staging vs mart", "Fact_LotTrace rows = distinct lots in staging.stg_warehouse_snapshot", f"SELECT {n_lt} - COUNT(DISTINCT warehouselotid) FROM staging.stg_warehouse_snapshot", source="pg")
    add("Reconciliation staging vs mart", "Micro-batch log: rows loaded (SUCCESS) = rows in staging.stg_iot_readings",
        "SELECT (SELECT COALESCE(SUM(rows_loaded), 0) FROM staging.stream_batch_metrics WHERE status = 'SUCCESS') - (SELECT COUNT(*) FROM staging.stg_iot_readings)", source="pg")

    add("Phase 2 and Phase 1 objects untouched", "Fact_DeliveryLine rows = staging.stg_delivery rows", f"SELECT {con.execute('SELECT COUNT(*) FROM Fact_DeliveryLine').fetchone()[0]} - COUNT(*) FROM staging.stg_delivery", source="pg")
    add("Phase 2 and Phase 1 objects untouched", "Fact_InventorySnapshot rows = staging.stg_warehouse_snapshot rows",
        f"SELECT {con.execute('SELECT COUNT(*) FROM Fact_InventorySnapshot').fetchone()[0]} - COUNT(*) FROM staging.stg_warehouse_snapshot", source="pg")
    add("Phase 2 and Phase 1 objects untouched", "Fact_ManufacturingBatch rows = staging.stg_manufacturing rows",
        f"SELECT {con.execute('SELECT COUNT(*) FROM Fact_ManufacturingBatch').fetchone()[0]} - COUNT(*) FROM staging.stg_manufacturing", source="pg")
    add("Phase 2 and Phase 1 objects untouched", "Fact_StockCoverDaily still exists and is not empty", "SELECT CASE WHEN COUNT(*) > 0 THEN 0 ELSE 1 END FROM Fact_StockCoverDaily")

    add("Source data quality (staging)", "Rejected rows of file 07 (stg_rejected_records)", f"SELECT COUNT(*) FROM staging.stg_rejected_records WHERE source_file ~ '{IOT_FILES}'", source="pg")
    add("Source data quality (staging)", "Micro-batches with status FAILED", "SELECT COUNT(*) FROM staging.stream_batch_metrics WHERE status <> 'SUCCESS'", source="pg")
    add("Source data quality (staging)", "Malformed rows in all micro-batches", "SELECT COALESCE(SUM(rows_malformed), 0) FROM staging.stream_batch_metrics", source="pg")
    checks_df = pd.DataFrame(checks)

    # ---- DW_Techniques (numbers are live)
    n_aps = con.execute("SELECT COUNT(*) FROM Dim_AlertProfile").fetchone()[0]
    n_read = con.execute("SELECT COUNT(*) FROM Fact_SensorReading").fetchone()[0]
    n_hour = con.execute("SELECT COUNT(*) FROM Fact_ThermalExposureHourly").fetchone()[0]
    n_veh = con.execute("SELECT COUNT(*) FROM Dim_Vehicle").fetchone()[0]
    n_dir, n_prx = con.execute("SELECT SUM(CASE WHEN SensorLinkType = 'Direct' THEN 1 ELSE 0 END), SUM(CASE WHEN SensorLinkType = 'Proxy' THEN 1 ELSE 0 END) FROM Fact_LotTrace").fetchone()
    d0, d1 = con.execute("SELECT MIN(EventTimestamp), MAX(EventTimestamp) FROM Fact_SensorReading").fetchone()
    tech = pd.DataFrame([
        ("Fact table types", "Transaction (Fact_SensorReading), periodic snapshot (Fact_ThermalExposureHourly), accumulating snapshot (Fact_ShipmentTrace) and a trace fact (Fact_LotTrace)", f"{n_read:,} readings from {d0} to {d1}; {n_hour:,} device-hours; {n_sh:,} shipments; {n_lt:,} lots"),
        ("Slowly changing dimension Type 1", "Dim_Device, Dim_SensorZone, Dim_Vehicle, Dim_Carrier: attributes are overwritten at every rebuild (nothing changes in the data)", f"{n_dev:,} devices, {n_veh:,} transport units"),
        ("Slowly changing dimension Type 2", "Conformed Dim_Medicine from Phase 1; Fact_LotTrace joins the version valid on the first storage day", "0 facts point to a version that was not valid (see Integrity_Checks)"),
        ("Role-playing dimension", "Dim_Calendar used as event, ingestion, promised, dispatch and delivery date (5 views)", "Fact_SensorReading uses 2 roles, Fact_ShipmentTrace 3, Fact_LotTrace 2"),
        ("Junk dimension", "Dim_AlertProfile holds alert severity, reading quality and 5 Y/N flags", f"{n_aps} combinations replace 7 columns in {n_read:,} fact rows"),
        ("Time-of-day dimension", "Dim_TimeOfDay (24 hours with day part), separate from the date dimension", "Used for the breach rate by hour of day"),
        ("Degenerate dimensions", "SensorReadingID, ShipmentID and WarehouseLotID stay in the facts as identifiers", "No separate dimension tables"),
        ("Surrogate keys", "DeviceKey, ZoneKey, VehicleKey, CarrierKey, AlertProfileKey, TimeKey, MedicineSK, LotKey, WarehouseKey, PlantKey", "Facts store keys only, not names"),
        ("Conformed dimensions", "Dim_Medicine (Phase 1), Dim_Calendar, Dim_Warehouse, Dim_Plant, Dim_Lot (Phase 2) are reused, not copied", "Same keys in all three marts"),
        ("Bridging two grains of sensor and stock", "Sensors cover few zones, so a lot is linked Direct (own zone) or Proxy (same warehouse and band)", f"{n_dir:,} Direct lots, {n_prx:,} Proxy lots"),
        ("Physical design / query optimisation", "Fact_SensorReading sorted by event date (zone-map pruning); hourly snapshot as a pre-aggregated alternative; summary view Summary_EET_Zone_Exposure", "See Query_Log: same question answered 3 ways (unsorted, sorted, pre-aggregated)"),
        ("Staging with validation (micro-batches)", "Postgres staging, COPY bulk load, 11 validation rules, rejected rows with rule name, file registry; each file is cut into micro-batches of 5,000 readings", "See Pipeline_Metrics and Stream_Metrics"),
        ("Orchestration", "Airflow DAG phase3_eet_pipeline, 6 tasks, one function per task; shared pool duckdb_writer with the Phase 1 and Phase 2 DAGs", "6 tasks: synthesize, stage, transform, queries, metrics, publish"),
    ], columns=["technique", "where_and_how", "evidence"])

    # ---- Pipeline_Metrics, Stream_Metrics, Query_Log, Oversampling_Log
    pm = pg_df(f"SELECT source_file, rows_processed, duration_seconds, status, created_at FROM staging.pipeline_metrics_batch WHERE source_file ~ '{IOT_FILES}' ORDER BY created_at")
    sm = pg_df("SELECT micro_batch_id, micro_batch_no, source_file, rows_received, rows_loaded, rows_malformed, load_seconds, events_per_sec, avg_source_latency_s, p95_source_latency_s, "
               "late_events, e2e_latency_s, status, run_ts FROM staging.stream_batch_metrics ORDER BY micro_batch_id")
    ql = con.execute("SELECT query_name, ROUND(execution_time_ms, 2) AS execution_time_ms, rows_returned, executed_at FROM Query_Execution_Log WHERE query_name LIKE 'EET%' ORDER BY executed_at").df()
    if os.path.exists(OVERSAMPLING_LOG):
        ol = pd.read_csv(OVERSAMPLING_LOG)
        ol = ol[ol["source"] == "iot_streaming"]
    else:
        ol = pd.DataFrame(columns=["generated_at", "source", "file", "rows", "period_start", "period_end", "total_value"])
    con.close()

    readme = pd.DataFrame({"Item": ["Project", "Deliverable", "Mart", "Generated at", "Scope", "Sheets", "How to refresh"], "Description": [
        "Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI (Narin Nadeem 29167, Ayesha Salahuddin 29157)",
        "Milestone 4 - Milestone.4.EET.DWH.Excel",
        "Phase 3: End-to-End Traceability (EET) and cold chain performance. Objective: trace every lot from plant to shelf and see where the cold chain breaks.",
        datetime.now().strftime("%Y-%m-%d %H:%M"),
        f"{len(star_df)} objects ({int(star_df.type.str.startswith('Fact').sum())} facts, Phase 3 and reused dimensions, role-playing views, 1 summary view); sensor readings from {d0} to {d1}",
        "Star_Schema, Data_Dictionary, Row_Counts, Integrity_Checks, DW_Techniques, Pipeline_Metrics, Stream_Metrics, Query_Log, Oversampling_Log, Assumptions",
        "Trigger phase3_eet_pipeline in Airflow; when it is green, run python scripts\\build_eet_dwh_excel.py to refresh this file."]})
    assum = pd.DataFrame(ASSUMPTIONS, columns=["area", "assumption"])
    sheets = {"README": readme, "Star_Schema": star_df, "Data_Dictionary": dd_df, "Row_Counts": counts_df, "Integrity_Checks": checks_df, "DW_Techniques": tech,
              "Pipeline_Metrics": pm, "Stream_Metrics": sm, "Query_Log": ql, "Oversampling_Log": ol, "Assumptions": assum}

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
        ws.conditional_formatting.add(f"E2:E{ws.max_row}", CellIsRule(operator="equal", formula=['"PASS"'], fill=PatternFill("solid", bgColor="C6EFCE")))
        ws.conditional_formatting.add(f"E2:E{ws.max_row}", CellIsRule(operator="equal", formula=['"FAIL"'], fill=PatternFill("solid", bgColor="FFC7CE")))
        ws.conditional_formatting.add(f"E2:E{ws.max_row}", CellIsRule(operator="equal", formula=['"ERROR"'], fill=PatternFill("solid", bgColor="FFC7CE")))
        ws = wb["Row_Counts"]
        ch = BarChart(); ch.type = "bar"; ch.title, ch.width, ch.height = "Rows per table (staging, mart, bi)", 18, 13
        ch.add_data(Reference(ws, min_col=3, min_row=1, max_row=len(counts_df) + 1), titles_from_data=True)
        ch.set_categories(Reference(ws, min_col=2, min_row=2, max_row=len(counts_df) + 1))
        ws.add_chart(ch, "E2")
        if len(ql):
            ws = wb["Query_Log"]
            ch = BarChart(); ch.title, ch.width, ch.height = "EET query times (ms, all runs)", 20, 10
            ch.add_data(Reference(ws, min_col=2, min_row=1, max_row=len(ql) + 1), titles_from_data=True)
            ch.set_categories(Reference(ws, min_col=1, min_row=2, max_row=len(ql) + 1))
            ws.add_chart(ch, "G2")
    n_pass = int((checks_df.status == "PASS").sum())
    print(f"  objects documented : {len(star_df)} | columns: {len(dd_df)} | undocumented columns: {int((dd_df.description == '').sum())}")
    for _, r in dd_df[dd_df.description == ""].head(15).iterrows():
        print(f"     undocumented: {r['table']}.{r['column']}")
    print(f"  integrity checks   : {n_pass} PASS of {len(checks_df)}" + ("" if n_pass == len(checks_df) else "  <-- LOOK AT THE FAIL / ERROR ROWS"))
    for _, r in checks_df[checks_df.status != "PASS"].iterrows():
        print(f"     {r['status']}: {r['check']} -> {r['result']}")
    print(f"  EET queries logged : {len(ql)} | micro-batches: {len(sm)} | oversampling rows: {len(ol)}")
    print("  Excel              :", EXCEL_PATH)


if __name__ == "__main__":
    build()
