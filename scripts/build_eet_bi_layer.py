"""
BI layer for the Phase 3 EET mart (Milestone 4).  Last task of the DAG phase3_eet_pipeline: publish_eet_bi_tables.

Same pattern as build_ier_bi_layer.py (Milestone 3):
  1. Open the DuckDB star schema READ-ONLY (Grafana cannot read DuckDB, and DuckDB allows one writer).
  2. Run small aggregate queries - one per business question.
  3. Write the results into Postgres schema "bi" (tables eet_*). Snapshot tables are replaced every run;
     bi.eet_refresh_history gets ONE NEW ROW per run, so the dashboards visibly change and show "vs previous refresh".
  4. Export the same tables to Excel: data/bi_exports/Milestone.4.EET.BI.Excel.xlsx  (native charts + Metric_Definitions).

Run by hand (needs only the warehouse-db container):   python scripts\\build_eet_bi_layer.py
Only rebuild the Excel file:                           python scripts\\build_eet_bi_layer.py --excel-only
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
EXCEL_PATH = os.path.join(BASE_DIR, "data", "bi_exports", "Milestone.4.EET.BI.Excel.xlsx")
IN_DOCKER = os.path.exists("/.dockerenv")
DB_CONFIG = {
    "host": os.getenv("WAREHOUSE_HOST", "warehouse-db" if IN_DOCKER else "localhost"),
    "port": int(os.getenv("WAREHOUSE_PORT", 5432 if IN_DOCKER else 5433)),
    "dbname": "staging", "user": "dwh", "password": "dwh123",
}
SCHEMA = "bi"
WINDOW_DAYS = 30        # zone excursions are judged over the last 30 days of sensor data

# Targets are OUR assumptions (the data set has no targets). Change here, re-run generate_grafana_eet_dashboards.py.
TARGETS = {"breach_rate_max_pct": 0.5, "otif_min_pct": 90.0, "shock_shipments_max_pct": 10.0,
           "logger_coverage_min_pct": 95.0, "trace_complete_min_pct": 95.0, "direct_link_min_pct": 80.0}

# "Metric contract" (Lecture 11): every KPI is defined before it is drawn.
METRICS = [
    ("Temperature breach rate", "Zone sensor readings outside the temperature limits of their zone / all zone readings x 100. Limits come with every reading: 2-8 C for cold zones, 15-25 C for ambient zones",
     "Percent; reading of a warehouse zone logger (one reading every 3 hours)", "Last 30 days of sensor data", "<= 0.5% (assumed)",
     "Shipment loggers are not included (they never left their limits in the data); Suspect readings are included", "Data engineering; every DAG run"),
    ("Degree-hours outside limits", "Sum over readings of (degrees outside the limit x hours the reading represents). One zone reading = 3 hours, one shipment reading = 0.5 hours",
     "Degree-hours; zone or device", "Last 30 days of sensor data", "n/a", "Readings inside the limits add 0", "Data engineering; every DAG run"),
    ("Zones above limit", "Sensor zones whose temperature breach rate of the last 30 days is above the limit / sensor zones with readings in that window",
     "Count of the 24 sensor zones", "Last 30 days of sensor data", "0 zones (assumed)", "Zones without a sensor cannot be judged (see sensor link quality)", "Data engineering; every DAG run"),
    ("OTIF", "Shipments delivered on time AND in full (all of their delivery lines) / all shipments x 100",
     "Percent; shipment", "All history", ">= 90% (assumed)", "A shipment with several lines counts once; it is OTIF only if every line is OTIF", "Data engineering; every DAG run"),
    ("Freight cost per pack", "Freight cost of the shipments / packs shipped",
     "USD per pack; carrier", "All history", "n/a", "Cost is split by the carrier of the shipment", "Data engineering; every DAG run"),
    ("Shipments with shock alert", "Shipments with at least one reading above 2.5 g (ThresholdBreachFlag = Y, no temperature breach) / shipments that have a logger x 100",
     "Percent; shipment with a GPS logger (one reading every 30 minutes)", "All history", "<= 10% (assumed)",
     "Shipments without a logger are not in the denominator", "Data engineering; every DAG run"),
    ("Logger coverage", "Shipments with transit readings / shipments dispatched on or before the latest sensor reading date x 100",
     "Percent; shipment", "Up to the latest sensor reading date", ">= 95% (assumed)",
     "Shipments dispatched after the latest sensor reading are not yet expected to have a logger (our generator adds sensors batch by batch)", "Data engineering; every DAG run"),
    ("Trace completeness", "Lots whose inbound shipment, production batch, plant AND transit logger readings are all found / lots dispatched on or before the latest sensor reading date x 100",
     "Percent; warehouse lot", "Up to the latest sensor reading date", ">= 95% (assumed)", "Same date rule as logger coverage", "Data engineering; every DAG run"),
    ("Sensor link: Direct or Proxy", "Direct = the lot's own storage zone has a sensor. Proxy = no sensor in that zone, so we use the sensors of the same warehouse and the same temperature band (2-8 C or 15-25 C)",
     "Label per lot", "n/a", "Direct share >= 80% (assumed)", "A Proxy reading is an estimate of the lot's exposure, not a measurement. Only Direct lots count as a confirmed storage excursion", "Data engineering; every DAG run"),
    ("Sensor coverage of storage days", "Days of the lot's stay in the warehouse that have at least one sensor reading (own zone or proxy) / days in storage x 100",
     "Percent; lot", "Lot stay = first to last warehouse snapshot", "n/a", "Days after the last sensor reading count as not covered", "Data engineering; every DAG run"),
    ("Lots with a confirmed alert", "Lots with a storage temperature breach measured by the sensor of their OWN zone (Direct link) OR a shock alert on the inbound shipment / all lots x 100",
     "Percent; warehouse lot", "All history", "n/a", "Lots without an own-zone sensor are not counted here (see Possible exposure)", "Data engineering; every DAG run"),
    ("Possible exposure (Proxy)", "Lots without an own-zone sensor for which a sensor of the same warehouse and temperature band had at least one breach reading during the lot's stay / all lots x 100",
     "Percent; warehouse lot", "All history", "n/a", "An ESTIMATE, not a measurement: a breach in another zone does not prove that this lot was exposed. Long stays make it likely by chance", "Data engineering; every DAG run"),
    ("Change vs previous refresh", "Value after the latest BI refresh minus value after the refresh before it",
     "Same unit as the KPI", "Between two consecutive DAG runs", "n/a", "First refresh has no previous value", "BI layer"),
]
LIMITS_NOTE = ("Sensor readings from 2026-01 onward are synthetic refresh batches made by our oversampling step (30 days of new zone readings "
               "per batch, plus a logger for every shipment dispatched in that period). Step changes after 2025-12 come from that generator, "
               "not from business performance. In the real data no shipment ever left its temperature limits: the only transit alerts are shocks. "
               "Targets are assumptions.")

SPEC = {
    "eet_zone_status": [
        ("zone_id", "TEXT", "Storage zone with a sensor"), ("warehouse_id", "TEXT", "Warehouse identifier"), ("zone_type", "TEXT", "Cold (2-8 C) or Ambient (15-25 C)"),
        ("readings_30d", "BIGINT", "Sensor readings in the last 30 days"), ("breaches_30d", "BIGINT", "Readings outside the temperature limits, last 30 days"),
        ("breach_rate_30d", "NUMERIC(8,3)", "Breaches / readings x 100, last 30 days"), ("degree_hours_30d", "NUMERIC(14,2)", "Degree-hours outside the limits, last 30 days"),
        ("readings_all", "BIGINT", "All sensor readings of the zone"), ("breaches_all", "BIGINT", "All temperature breach readings of the zone"),
        ("breach_rate_all", "NUMERIC(8,3)", "Breaches / readings x 100, all history"), ("degree_hours_all", "NUMERIC(14,2)", "Degree-hours outside the limits, all history"),
        ("window_start", "DATE", "First day of the 30-day window"), ("window_end", "DATE", "Last day of the 30-day window (latest zone reading)"),
    ],
    "eet_excursion_monthly": [
        ("month", "DATE", "First day of the month"), ("warehouse_id", "TEXT", "Warehouse identifier"), ("zone_type", "TEXT", "Cold or Ambient"),
        ("readings", "BIGINT", "Zone sensor readings"), ("temp_breaches", "BIGINT", "Temperature breach readings"),
        ("humidity_breaches", "BIGINT", "Humidity breach readings"), ("degree_hours", "NUMERIC(14,2)", "Degree-hours outside the temperature limits"),
    ],
    "eet_excursion_hour": [
        ("hour_of_day", "INT", "Hour of the reading (zone loggers report at 0, 3, 6 ... 21)"), ("zone_type", "TEXT", "Cold or Ambient"),
        ("readings", "BIGINT", "Zone sensor readings"), ("temp_breaches", "BIGINT", "Temperature breach readings"),
        ("breach_rate", "NUMERIC(8,3)", "Breaches / readings x 100"),
    ],
    "eet_door_effect": [
        ("door_open", "TEXT", "Y if the door was open at the reading"), ("readings", "BIGINT", "Zone sensor readings"),
        ("temp_breaches", "BIGINT", "Temperature breach readings"), ("breach_rate", "NUMERIC(8,3)", "Breaches / readings x 100"),
    ],
    "eet_carrier": [
        ("carrier_id", "TEXT", "Carrier identifier"), ("carrier_name", "TEXT", "Carrier name"), ("shipments", "BIGINT", "Shipments"),
        ("otif_shipments", "BIGINT", "Shipments on time and in full"), ("otif_pct", "NUMERIC(8,2)", "OTIF shipments / shipments x 100"),
        ("freight_per_pack_usd", "NUMERIC(12,4)", "Freight cost / packs shipped, USD"), ("shipments_logged", "BIGINT", "Shipments with a GPS logger"),
        ("shipments_with_shock", "BIGINT", "Logged shipments with at least one shock alert"), ("shock_alerts", "BIGINT", "Shock alert readings"),
        ("shock_shipments_pct", "NUMERIC(8,2)", "Shipments with shock / logged shipments x 100"), ("avg_transit_hours", "NUMERIC(10,1)", "Average transit time, hours"),
    ],
    "eet_transit_monthly": [
        ("month", "DATE", "Dispatch month"), ("shipments", "BIGINT", "Shipments dispatched"), ("otif_pct", "NUMERIC(8,2)", "OTIF shipments / shipments x 100"),
        ("shipments_logged", "BIGINT", "Shipments with a logger"), ("shipments_with_shock", "BIGINT", "Logged shipments with a shock alert"),
    ],
    "eet_shipment_alerts": [
        ("shipment_id", "TEXT", "Shipment identifier"), ("carrier_name", "TEXT", "Carrier"), ("plant_id", "TEXT", "Origin plant"),
        ("dispatch_date", "DATE", "Dispatch date"), ("delivery_date", "DATE", "Delivery date"), ("cold_chain_flag", "TEXT", "Cold chain required (Y/N)"),
        ("max_shock_g", "NUMERIC(8,3)", "Highest shock reading, g"), ("shock_alerts", "BIGINT", "Readings above 2.5 g"),
        ("door_open_readings", "BIGINT", "Readings with the door open"), ("logger_hours", "NUMERIC(10,1)", "Hours covered by the logger"), ("otif_flag", "TEXT", "On time and in full (Y/N)"),
    ],
    "eet_transit_by_cold": [
        ("cold_chain_flag", "TEXT", "Cold chain required (Y/N)"), ("shipments", "BIGINT", "Shipments"), ("shipments_logged", "BIGINT", "Shipments with a logger"),
        ("temp_breach_readings", "BIGINT", "Transit readings outside the temperature limits"), ("shipments_with_shock", "BIGINT", "Logged shipments with a shock alert"),
        ("min_temp_c", "NUMERIC(8,2)", "Lowest transit temperature"), ("max_temp_c", "NUMERIC(8,2)", "Highest transit temperature"),
    ],
    "eet_lot_by_warehouse": [
        ("warehouse_id", "TEXT", "Warehouse identifier"), ("lots", "BIGINT", "Warehouse lots"), ("lots_direct", "BIGINT", "Lots with a sensor in their own zone"),
        ("lots_proxy", "BIGINT", "Lots linked by warehouse and temperature band"),
        ("lots_storage_excursion", "BIGINT", "Direct lots with a storage temperature breach measured in their own zone (confirmed)"),
        ("lots_possible_excursion", "BIGINT", "Proxy lots with a breach in a sensor of the same warehouse and band (estimate)"),
        ("lots_transit_shock", "BIGINT", "Lots whose inbound shipment had a shock alert"), ("lots_any_alert", "BIGINT", "Lots with a confirmed alert (own-zone breach or transit shock)"),
        ("any_alert_pct", "NUMERIC(8,2)", "Lots with a confirmed alert / lots x 100"), ("avg_sensor_coverage_pct", "NUMERIC(8,1)", "Average sensor coverage of storage days"),
    ],
    "eet_lot_link_quality": [
        ("sensor_link_type", "TEXT", "Direct or Proxy"), ("lots", "BIGINT", "Lots"), ("avg_coverage_pct", "NUMERIC(8,1)", "Average sensor coverage of storage days"),
        ("lots_storage_excursion", "BIGINT", "Lots with a breach reading in the linked sensors (Direct = confirmed, Proxy = estimate)"), ("excursion_pct", "NUMERIC(8,2)", "Lots with a breach / lots x 100"),
    ],
    "eet_lot_trace_top": [
        ("warehouse_lot_id", "TEXT", "Warehouse lot"), ("generic_name", "TEXT", "Medicine (version valid at first storage day)"), ("warehouse_id", "TEXT", "Warehouse"),
        ("storage_zone_id", "TEXT", "Storage zone"), ("sensor_link_type", "TEXT", "Direct or Proxy"), ("production_batch_id", "TEXT", "Production batch"),
        ("plant_id", "TEXT", "Plant that made the batch"), ("carrier_name", "TEXT", "Carrier of the inbound shipment"), ("shipment_id", "TEXT", "Inbound shipment"),
        ("storage_temp_breaches", "BIGINT", "Breach readings during storage"), ("storage_degree_hours", "NUMERIC(14,2)", "Degree-hours outside limits during storage"),
        ("transit_shock_alerts", "BIGINT", "Shock alerts on the inbound shipment"), ("transit_max_shock_g", "NUMERIC(8,3)", "Highest shock on the inbound shipment, g"),
        ("sensor_coverage_pct", "NUMERIC(8,1)", "Sensor coverage of storage days"), ("expiry_date", "DATE", "Batch expiry date"),
    ],
    "eet_trace_funnel": [
        ("stage_order", "INT", "Order of the stage"), ("stage", "TEXT", "Trace stage"), ("lots", "BIGINT", "Lots that reach this stage"),
        ("pct", "NUMERIC(8,2)", "Lots at this stage / eligible lots x 100"),
    ],
    "eet_refresh_history": [
        ("refresh_no", "INT", "Running number of the EET BI refresh"), ("refreshed_at", "TIMESTAMP", "UTC time of the refresh"),
        ("data_to", "DATE", "Latest sensor reading date in the mart"), ("sensor_readings", "BIGINT", "Rows in Fact_SensorReading"),
        ("shipments", "BIGINT", "Rows in Fact_ShipmentTrace"), ("shipments_logged", "BIGINT", "Shipments with a logger"), ("lots", "BIGINT", "Rows in Fact_LotTrace"),
        ("zone_readings_30d", "BIGINT", "Zone readings in the last 30 days"), ("breaches_30d", "BIGINT", "Temperature breach readings, last 30 days"),
        ("breach_rate_30d_pct", "NUMERIC(8,3)", "Breaches / readings x 100, last 30 days"), ("degree_hours_30d", "NUMERIC(14,2)", "Degree-hours outside limits, last 30 days"),
        ("zones_above_target", "INT", "Zones above the breach-rate limit, last 30 days"), ("otif_pct", "NUMERIC(8,2)", "OTIF, all shipments"),
        ("logger_coverage_pct", "NUMERIC(8,2)", "Shipments with readings / shipments dispatched up to the latest reading date"),
        ("shock_shipments_pct", "NUMERIC(8,2)", "Logged shipments with a shock alert"), ("shock_alerts", "BIGINT", "Shock alert readings"),
        ("lots_any_alert", "BIGINT", "Lots with a confirmed alert (own-zone breach or transit shock)"), ("lots_any_alert_pct", "NUMERIC(8,2)", "Lots with a confirmed alert / lots x 100"),
        ("lots_possible_excursion", "BIGINT", "Proxy lots with a possible exposure (estimate)"),
        ("direct_link_pct", "NUMERIC(8,2)", "Lots with a sensor in their own zone"), ("avg_sensor_coverage_pct", "NUMERIC(8,1)", "Average sensor coverage of storage days"),
        ("trace_complete_pct", "NUMERIC(8,2)", "Eligible lots with the full chain found"),
    ],
}
SNAPSHOT_TABLES = [t for t in SPEC if t != "eet_refresh_history"]


def _d(key):
    return datetime.strptime(str(key), "%Y%m%d").date()


def build_frames(con):
    """Run the aggregate queries on the DuckDB star schema; returns {table: DataFrame}."""
    F = {}
    last_zone = con.execute("SELECT CAST(MAX(EventTimestamp) AS DATE) FROM Fact_SensorReading WHERE ZoneKey IS NOT NULL").fetchone()[0]
    last_any = con.execute("SELECT CAST(MAX(EventTimestamp) AS DATE) FROM Fact_SensorReading").fetchone()[0]
    last_key = int(last_any.strftime("%Y%m%d"))
    win_start = last_zone - timedelta(days=WINDOW_DAYS - 1)
    win_key = int(win_start.strftime("%Y%m%d"))

    # ---- BI 7: cold chain excursions
    F["eet_zone_status"] = con.execute(f"""
        SELECT z.StorageZoneID AS zone_id, z.WarehouseID AS warehouse_id, z.ZoneType AS zone_type,
               CAST(COALESCE(SUM(h.ReadingCount) FILTER (WHERE h.EventDateKey >= {win_key}), 0) AS BIGINT) AS readings_30d,
               CAST(COALESCE(SUM(h.TempBreachReadings) FILTER (WHERE h.EventDateKey >= {win_key}), 0) AS BIGINT) AS breaches_30d,
               ROUND(CAST(COALESCE(100.0 * SUM(h.TempBreachReadings) FILTER (WHERE h.EventDateKey >= {win_key}) /
                     NULLIF(SUM(h.ReadingCount) FILTER (WHERE h.EventDateKey >= {win_key}), 0), 0) AS DOUBLE), 3) AS breach_rate_30d,
               ROUND(CAST(COALESCE(SUM(h.DegreeHoursOutside) FILTER (WHERE h.EventDateKey >= {win_key}), 0) AS DOUBLE), 2) AS degree_hours_30d,
               CAST(SUM(h.ReadingCount) AS BIGINT) AS readings_all, CAST(SUM(h.TempBreachReadings) AS BIGINT) AS breaches_all,
               ROUND(CAST(100.0 * SUM(h.TempBreachReadings) / SUM(h.ReadingCount) AS DOUBLE), 3) AS breach_rate_all,
               ROUND(CAST(SUM(h.DegreeHoursOutside) AS DOUBLE), 2) AS degree_hours_all
        FROM Fact_ThermalExposureHourly h JOIN Dim_SensorZone z ON z.ZoneKey = h.ZoneKey
        GROUP BY z.StorageZoneID, z.WarehouseID, z.ZoneType ORDER BY z.StorageZoneID""").df()
    F["eet_zone_status"].insert(len(F["eet_zone_status"].columns), "window_start", win_start)
    F["eet_zone_status"].insert(len(F["eet_zone_status"].columns), "window_end", last_zone)

    F["eet_excursion_monthly"] = con.execute("""
        SELECT CAST(date_trunc('month', c.FullDate) AS DATE) AS month, z.WarehouseID AS warehouse_id, z.ZoneType AS zone_type,
               CAST(SUM(h.ReadingCount) AS BIGINT) AS readings, CAST(SUM(h.TempBreachReadings) AS BIGINT) AS temp_breaches,
               CAST(SUM(h.HumidityBreachReadings) AS BIGINT) AS humidity_breaches,
               ROUND(CAST(SUM(h.DegreeHoursOutside) AS DOUBLE), 2) AS degree_hours
        FROM Fact_ThermalExposureHourly h JOIN Dim_SensorZone z ON z.ZoneKey = h.ZoneKey JOIN Dim_Calendar c ON c.DateKey = h.EventDateKey
        GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""").df()
    F["eet_excursion_hour"] = con.execute("""
        SELECT CAST(h.TimeKey AS INT) AS hour_of_day, z.ZoneType AS zone_type, CAST(SUM(h.ReadingCount) AS BIGINT) AS readings,
               CAST(SUM(h.TempBreachReadings) AS BIGINT) AS temp_breaches,
               ROUND(CAST(100.0 * SUM(h.TempBreachReadings) / SUM(h.ReadingCount) AS DOUBLE), 3) AS breach_rate
        FROM Fact_ThermalExposureHourly h JOIN Dim_SensorZone z ON z.ZoneKey = h.ZoneKey GROUP BY 1, 2 ORDER BY 1, 2""").df()
    F["eet_door_effect"] = con.execute("""
        SELECT CASE WHEN DoorOpen = 1 THEN 'Y' ELSE 'N' END AS door_open, CAST(COUNT(*) AS BIGINT) AS readings,
               CAST(SUM(TempBreach) AS BIGINT) AS temp_breaches, ROUND(CAST(100.0 * SUM(TempBreach) / COUNT(*) AS DOUBLE), 3) AS breach_rate
        FROM Fact_SensorReading WHERE ZoneKey IS NOT NULL GROUP BY 1 ORDER BY 1""").df()

    # ---- BI 8: transit and carrier performance
    F["eet_carrier"] = con.execute("""
        SELECT c.CarrierID AS carrier_id, c.CarrierName AS carrier_name, CAST(COUNT(*) AS BIGINT) AS shipments,
               CAST(SUM(CASE WHEN s.OTIFFlag = 'Y' THEN 1 ELSE 0 END) AS BIGINT) AS otif_shipments,
               ROUND(CAST(100.0 * SUM(CASE WHEN s.OTIFFlag = 'Y' THEN 1 ELSE 0 END) / COUNT(*) AS DOUBLE), 2) AS otif_pct,
               ROUND(CAST(SUM(s.FreightCostUSD) / NULLIF(SUM(s.ShippedPacks), 0) AS DOUBLE), 4) AS freight_per_pack_usd,
               CAST(SUM(CASE WHEN s.HasLogger = 'Y' THEN 1 ELSE 0 END) AS BIGINT) AS shipments_logged,
               CAST(SUM(CASE WHEN s.ShockAlerts > 0 THEN 1 ELSE 0 END) AS BIGINT) AS shipments_with_shock,
               CAST(SUM(s.ShockAlerts) AS BIGINT) AS shock_alerts,
               ROUND(CAST(100.0 * SUM(CASE WHEN s.ShockAlerts > 0 THEN 1 ELSE 0 END) / NULLIF(SUM(CASE WHEN s.HasLogger = 'Y' THEN 1 ELSE 0 END), 0) AS DOUBLE), 2) AS shock_shipments_pct,
               ROUND(CAST(AVG(s.TransitHours) AS DOUBLE), 1) AS avg_transit_hours
        FROM Fact_ShipmentTrace s JOIN Dim_Carrier c ON c.CarrierKey = s.CarrierKey GROUP BY 1, 2 ORDER BY 1""").df()
    F["eet_transit_monthly"] = con.execute("""
        SELECT CAST(date_trunc('month', c.FullDate) AS DATE) AS month, CAST(COUNT(*) AS BIGINT) AS shipments,
               ROUND(CAST(100.0 * SUM(CASE WHEN s.OTIFFlag = 'Y' THEN 1 ELSE 0 END) / COUNT(*) AS DOUBLE), 2) AS otif_pct,
               CAST(SUM(CASE WHEN s.HasLogger = 'Y' THEN 1 ELSE 0 END) AS BIGINT) AS shipments_logged,
               CAST(SUM(CASE WHEN s.ShockAlerts > 0 THEN 1 ELSE 0 END) AS BIGINT) AS shipments_with_shock
        FROM Fact_ShipmentTrace s JOIN Dim_Calendar c ON c.DateKey = s.DispatchDateKey GROUP BY 1 ORDER BY 1""").df()
    F["eet_shipment_alerts"] = con.execute("""
        SELECT s.ShipmentID AS shipment_id, c.CarrierName AS carrier_name, p.PlantID AS plant_id,
               CAST(d.FullDate AS DATE) AS dispatch_date, CAST(dl.FullDate AS DATE) AS delivery_date, s.ColdChainRequiredFlag AS cold_chain_flag,
               ROUND(CAST(s.MaxShockG AS DOUBLE), 3) AS max_shock_g, CAST(s.ShockAlerts AS BIGINT) AS shock_alerts,
               CAST(s.DoorOpenReadings AS BIGINT) AS door_open_readings, ROUND(CAST(s.LoggerHours AS DOUBLE), 1) AS logger_hours, s.OTIFFlag AS otif_flag
        FROM Fact_ShipmentTrace s JOIN Dim_Carrier c ON c.CarrierKey = s.CarrierKey JOIN Dim_Plant p ON p.PlantKey = s.PlantKey
        JOIN Dim_Calendar d ON d.DateKey = s.DispatchDateKey JOIN Dim_Calendar dl ON dl.DateKey = s.DeliveryDateKey
        WHERE s.ShockAlerts > 0 ORDER BY s.MaxShockG DESC, s.ShockAlerts DESC, s.ShipmentID LIMIT 30""").df()
    F["eet_transit_by_cold"] = con.execute("""
        SELECT ColdChainRequiredFlag AS cold_chain_flag, CAST(COUNT(*) AS BIGINT) AS shipments,
               CAST(SUM(CASE WHEN HasLogger = 'Y' THEN 1 ELSE 0 END) AS BIGINT) AS shipments_logged,
               CAST(SUM(TempBreachReadings) AS BIGINT) AS temp_breach_readings,
               CAST(SUM(CASE WHEN ShockAlerts > 0 THEN 1 ELSE 0 END) AS BIGINT) AS shipments_with_shock,
               ROUND(CAST(MIN(MinTempC) AS DOUBLE), 2) AS min_temp_c, ROUND(CAST(MAX(MaxTempC) AS DOUBLE), 2) AS max_temp_c
        FROM Fact_ShipmentTrace GROUP BY 1 ORDER BY 1 DESC""").df()

    # ---- BI 9: end-to-end lot traceability
    lots = con.execute(f"""
        SELECT t.*, w.WarehouseID AS wh_id, z.StorageZoneID AS zone_id, p.PlantID AS plant_id, c.CarrierName AS carrier_name, m.genericname AS generic_name,
               CAST(e.FullDate AS DATE) AS expiry_date
        FROM Fact_LotTrace t
        LEFT JOIN Dim_Warehouse w ON w.WarehouseKey = t.WarehouseKey LEFT JOIN Dim_SensorZone z ON z.ZoneKey = t.ZoneKey
        LEFT JOIN Dim_Plant p ON p.PlantKey = t.PlantKey LEFT JOIN Dim_Carrier c ON c.CarrierKey = t.CarrierKey
        LEFT JOIN Dim_Medicine m ON m.MedicineSK = t.MedicineSK LEFT JOIN Dim_Calendar e ON e.DateKey = t.ExpiryDateKey""").df()
    lots["confirmed"] = (lots.SensorLinkType == "Direct") & (lots.StorageExcursionFlag == "Y")
    lots["possible"] = (lots.SensorLinkType == "Proxy") & (lots.StorageExcursionFlag == "Y")
    lots["any_alert"] = lots.confirmed | (lots.TransitShockAlerts > 0)
    g = lots.groupby("wh_id")
    by_wh = pd.DataFrame({
        "lots": g.size(), "lots_direct": g.apply(lambda d: int((d.SensorLinkType == "Direct").sum())),
        "lots_proxy": g.apply(lambda d: int((d.SensorLinkType == "Proxy").sum())),
        "lots_storage_excursion": g.apply(lambda d: int(d.confirmed.sum())), "lots_possible_excursion": g.apply(lambda d: int(d.possible.sum())),
        "lots_transit_shock": g.apply(lambda d: int((d.TransitShockAlerts > 0).sum())),
        "lots_any_alert": g.apply(lambda d: int(d.any_alert.sum())), "avg_sensor_coverage_pct": g.SensorCoveragePct.mean().round(1)}).reset_index()
    by_wh = by_wh.rename(columns={"wh_id": "warehouse_id"})
    by_wh["any_alert_pct"] = (by_wh.lots_any_alert * 100.0 / by_wh.lots).round(2)
    F["eet_lot_by_warehouse"] = by_wh[[c for c, _, _ in SPEC["eet_lot_by_warehouse"]]]
    lq = lots.groupby("SensorLinkType").agg(lots=("WarehouseLotID", "size"), avg_coverage_pct=("SensorCoveragePct", "mean"),
                                           lots_storage_excursion=("StorageExcursionFlag", lambda s: int((s == "Y").sum()))).reset_index()
    lq = lq.rename(columns={"SensorLinkType": "sensor_link_type"})
    lq["avg_coverage_pct"] = lq.avg_coverage_pct.round(1)
    lq["excursion_pct"] = (lq.lots_storage_excursion * 100.0 / lq.lots).round(2)
    F["eet_lot_link_quality"] = lq[[c for c, _, _ in SPEC["eet_lot_link_quality"]]]
    lots["_conf_breaches"] = lots.StorageTempBreaches.where(lots.confirmed, 0)
    top = lots[lots.any_alert].sort_values(["_conf_breaches", "TransitShockAlerts", "WarehouseLotID"], ascending=[False, False, True]).head(30)
    F["eet_lot_trace_top"] = pd.DataFrame({
        "warehouse_lot_id": top.WarehouseLotID, "generic_name": top.generic_name, "warehouse_id": top.wh_id, "storage_zone_id": top.zone_id,
        "sensor_link_type": top.SensorLinkType, "production_batch_id": top.ProductionBatchID, "plant_id": top.plant_id, "carrier_name": top.carrier_name,
        "shipment_id": top.InboundShipmentID, "storage_temp_breaches": top.StorageTempBreaches.astype(int),
        "storage_degree_hours": top.StorageDegreeHoursOutside.astype(float).round(2), "transit_shock_alerts": top.TransitShockAlerts.astype(int),
        "transit_max_shock_g": top.TransitMaxShockG.astype(float).round(3), "sensor_coverage_pct": top.SensorCoveragePct, "expiry_date": top.expiry_date}).reset_index(drop=True)

    elig = lots[lots.DispatchDateKey <= last_key]
    n = len(elig)
    chain = elig[elig.InboundShipmentID.notna() & elig.VehicleKey.notna() & elig.ProductionBatchID.notna() & elig.PlantKey.notna() & (elig.TransitReadings > 0)]
    stages = [("1 Lots in scope", n),
              ("2 Shipment found", int((elig.InboundShipmentID.notna() & elig.VehicleKey.notna()).sum())),
              ("3 Batch + plant found", int((elig.ProductionBatchID.notna() & elig.PlantKey.notna()).sum())),
              ("4 Transit logger found", int((elig.TransitReadings > 0).sum())),
              ("5 Own-zone sensor", int((elig.SensorLinkType == "Direct").sum())),
              ("6 Full chain (2+3+4)", len(chain))]
    F["eet_trace_funnel"] = pd.DataFrame([(i + 1, s, c, round(c * 100.0 / n, 2) if n else None) for i, (s, c) in enumerate(stages)],
                                         columns=["stage_order", "stage", "lots", "pct"])

    # ---- refresh history row (one per run), derived from the frames above
    zs, cr = F["eet_zone_status"], F["eet_carrier"]
    zact = zs[zs.readings_30d > 0]
    r30, b30 = int(zs.readings_30d.sum()), int(zs.breaches_30d.sum())
    ship = con.execute(f"""SELECT COUNT(*), SUM(CASE WHEN HasLogger = 'Y' THEN 1 ELSE 0 END),
                                  SUM(CASE WHEN DispatchDateKey <= {last_key} THEN 1 ELSE 0 END),
                                  SUM(CASE WHEN DispatchDateKey <= {last_key} AND HasLogger = 'Y' THEN 1 ELSE 0 END),
                                  SUM(CASE WHEN OTIFFlag = 'Y' THEN 1 ELSE 0 END), SUM(CASE WHEN ShockAlerts > 0 THEN 1 ELSE 0 END), SUM(ShockAlerts)
                           FROM Fact_ShipmentTrace""").fetchone()
    cnt = lambda t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
    F["eet_refresh_history"] = pd.DataFrame([{
        "refresh_no": None, "refreshed_at": datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0), "data_to": last_any,
        "sensor_readings": cnt("Fact_SensorReading"), "shipments": int(ship[0]), "shipments_logged": int(ship[1]), "lots": cnt("Fact_LotTrace"),
        "zone_readings_30d": r30, "breaches_30d": b30, "breach_rate_30d_pct": round(b30 * 100.0 / r30, 3) if r30 else None,
        "degree_hours_30d": round(float(zs.degree_hours_30d.sum()), 2), "zones_above_target": int((zact.breach_rate_30d > TARGETS["breach_rate_max_pct"]).sum()),
        "otif_pct": round(ship[4] * 100.0 / ship[0], 2), "logger_coverage_pct": round(ship[3] * 100.0 / ship[2], 2) if ship[2] else None,
        "shock_shipments_pct": round(ship[5] * 100.0 / ship[1], 2) if ship[1] else None, "shock_alerts": int(ship[6]),
        "lots_any_alert": int(lots.any_alert.sum()), "lots_any_alert_pct": round(lots.any_alert.mean() * 100.0, 2), "lots_possible_excursion": int(lots.possible.sum()),
        "direct_link_pct": round((lots.SensorLinkType == "Direct").mean() * 100.0, 2), "avg_sensor_coverage_pct": round(float(lots.SensorCoveragePct.mean()), 1),
        "trace_complete_pct": round(len(chain) * 100.0 / n, 2) if n else None}])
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
            for t in SNAPSHOT_TABLES:                          # snapshots are replaced every run, so their columns may change
                cur.execute(f"DROP TABLE IF EXISTS {SCHEMA}.{t}")
            for t, cols in SPEC.items():
                ddl = ", ".join(f"{c} {typ}" for c, typ, _ in cols)
                cur.execute(f"CREATE TABLE IF NOT EXISTS {SCHEMA}.{t} ({ddl})")
            for c, typ, _ in SPEC["eet_refresh_history"]:     # history is never dropped: add columns that a newer version needs
                cur.execute(f"ALTER TABLE {SCHEMA}.eet_refresh_history ADD COLUMN IF NOT EXISTS {c} {typ}")
            cur.execute(f"SELECT COALESCE(MAX(refresh_no), 0) + 1 FROM {SCHEMA}.eet_refresh_history")
            F["eet_refresh_history"].loc[:, "refresh_no"] = cur.fetchone()[0]
            for t, cols in SPEC.items():
                names = [c for c, _, _ in cols]
                execute_values(cur, f"INSERT INTO {SCHEMA}.{t} ({', '.join(names)}) VALUES %s", _rows(F[t], names), page_size=2000)
            cur.execute(f"SELECT * FROM {SCHEMA}.eet_refresh_history ORDER BY refresh_no")
            hist = pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])
    finally:
        conn.close()
    return hist


def export_excel(F, hist, path=EXCEL_PATH):
    from openpyxl.chart import BarChart, LineChart, Reference
    from openpyxl.styles import Alignment, Font, PatternFill
    os.makedirs(os.path.dirname(path), exist_ok=True)
    zs = F["eet_zone_status"]
    latest = hist.iloc[-1]
    readme = pd.DataFrame({"Item": ["Project", "Mart", "Refresh number", "Refreshed at (UTC)", "Source", "Sheets", "Excursions", "Transit", "Traceability", "Limits"], "Description": [
        "Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI (Narin Nadeem 29167, Ayesha Salahuddin 29157)",
        "Phase 3: End-to-End Traceability (EET) - BI layer",
        str(latest["refresh_no"]), str(latest["refreshed_at"]),
        "DuckDB star schema (Fact_SensorReading, Fact_ThermalExposureHourly, Fact_ShipmentTrace, Fact_LotTrace, Dim_*) -> Airflow task publish_eet_bi_tables -> Postgres schema bi -> Grafana + this file",
        "Metric_Definitions, Refresh_History, Zone_Status, Excursion_Monthly, Excursion_ByHour, Door_Effect, Carrier_Scorecard, Transit_Monthly, Shipment_Alerts, Transit_ByColdChain, Lot_ByWarehouse, Lot_LinkQuality, Lot_Trace_Top, Trace_Funnel, BI_Data_Dictionary",
        "Temperature breach = zone reading outside the limits of the zone (2-8 C cold, 15-25 C ambient). Judged over the last 30 days of sensor data. Degree-hours = degrees outside the limit x hours the reading represents.",
        "Shipments with a GPS logger (one reading per 30 minutes). In the data no shipment left its temperature limits; transit alerts are shocks above 2.5 g. OTIF = on time and in full for all lines of the shipment.",
        "A lot is traced to its inbound shipment, production batch, plant and carrier. Storage exposure uses the sensor of the lot's own zone (Direct) or the sensors of the same warehouse and temperature band (Proxy, an estimate).",
        LIMITS_NOTE + " Targets are assumptions: " + str(TARGETS)]})
    dd = pd.DataFrame([(t, c, typ, desc) for t, cols in SPEC.items() for c, typ, desc in cols], columns=["bi_table", "column", "type", "description"])
    metric_df = pd.DataFrame(METRICS, columns=["metric", "definition", "unit_and_grain", "time_rule", "target", "exclusions", "owner_and_refresh"])
    sheets = {"README": readme, "Metric_Definitions": metric_df, "Refresh_History": hist, "Zone_Status": zs, "Excursion_Monthly": F["eet_excursion_monthly"],
              "Excursion_ByHour": F["eet_excursion_hour"], "Door_Effect": F["eet_door_effect"], "Carrier_Scorecard": F["eet_carrier"],
              "Transit_Monthly": F["eet_transit_monthly"], "Shipment_Alerts": F["eet_shipment_alerts"], "Transit_ByColdChain": F["eet_transit_by_cold"],
              "Lot_ByWarehouse": F["eet_lot_by_warehouse"], "Lot_LinkQuality": F["eet_lot_link_quality"], "Lot_Trace_Top": F["eet_lot_trace_top"],
              "Trace_Funnel": F["eet_trace_funnel"], "BI_Data_Dictionary": dd}

    def col(df, name):
        return list(df.columns).index(name) + 1

    def chart(kind, title, ws, df, ycols, xcol, anchor, stacked=False, w=17, hgt=8.5):
        c = LineChart() if kind == "line" else BarChart()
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
        chart("bar", "Temperature breach rate % by zone (last 30 days)", wb["Zone_Status"], zs, ["breach_rate_30d"], "zone_id", "O2", w=24)
        chart("bar", "Breach rate % by hour of day (cold vs ambient zones)", wb["Excursion_ByHour"], F["eet_excursion_hour"], ["breach_rate"], "hour_of_day", "G2", w=13)
        chart("bar", "OTIF % by carrier", wb["Carrier_Scorecard"], F["eet_carrier"], ["otif_pct"], "carrier_name", "M2", w=13)
        chart("bar", "Shipments with a shock alert % by carrier", wb["Carrier_Scorecard"], F["eet_carrier"], ["shock_shipments_pct"], "carrier_name", "M20", w=13)
        chart("bar", "Lots with an alert by warehouse (confirmed storage, possible storage, transit)", wb["Lot_ByWarehouse"], F["eet_lot_by_warehouse"],
              ["lots_storage_excursion", "lots_possible_excursion", "lots_transit_shock"], "warehouse_id", "L2", w=14)
        chart("line", "Breach rate % of the last 30 days per EET refresh", wb["Refresh_History"], hist, ["breach_rate_30d_pct"], "refresh_no", "Z2", w=13)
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
        hist = pd.read_sql(f"SELECT * FROM {SCHEMA}.eet_refresh_history ORDER BY refresh_no", conn)
    finally:
        conn.close()
    print("Excel   :", export_excel(F, hist))


def run_eet_bi_layer():
    print("=" * 65)
    print("BUILDING EET BI LAYER (DuckDB star schema -> Postgres schema bi + Excel)")
    print("=" * 65)
    t0 = time.time()
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        F = build_frames(con)
        n_fact = con.execute("SELECT COUNT(*) FROM Fact_SensorReading WHERE ZoneKey IS NOT NULL").fetchone()[0]
        n_ship = con.execute("SELECT COUNT(*) FROM Fact_ShipmentTrace").fetchone()[0]
    finally:
        con.close()
    for t, df in F.items():
        print(f"  {t:<24}: {len(df):>6,} rows")

    # reconciliation checks (printed as evidence for the report)
    zs, cr, fu, h = F["eet_zone_status"], F["eet_carrier"], F["eet_trace_funnel"], F["eet_refresh_history"].iloc[0]
    print(f"  check: zone readings in BI table {int(zs.readings_all.sum()):,} vs Fact_SensorReading zone rows {n_fact:,} "
          f"-> {'OK' if int(zs.readings_all.sum()) == n_fact else 'MISMATCH'}")
    print(f"  check: shipments by carrier {int(cr.shipments.sum()):,} vs Fact_ShipmentTrace {n_ship:,} "
          f"-> {'OK' if int(cr.shipments.sum()) == n_ship else 'MISMATCH'}")
    print(f"  check: lots by warehouse {int(F['eet_lot_by_warehouse'].lots.sum()):,} vs refresh history lots {int(h.lots):,} "
          f"-> {'OK' if int(F['eet_lot_by_warehouse'].lots.sum()) == int(h.lots) else 'MISMATCH'}")
    print(f"  data to {h.data_to} | last 30 days: {int(h.breaches_30d)} of {int(h.zone_readings_30d):,} zone readings outside limits "
          f"({h.breach_rate_30d_pct}%), {int(h.zones_above_target)} zone(s) above the {TARGETS['breach_rate_max_pct']}% limit")
    print(f"  OTIF {h.otif_pct}% | logger coverage {h.logger_coverage_pct}% | shipments with shock alert {h.shock_shipments_pct}% | "
          f"lots with an alert {h.lots_any_alert_pct}% | direct sensor link {h.direct_link_pct}% | trace complete {h.trace_complete_pct}%")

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
        run_eet_bi_layer()
