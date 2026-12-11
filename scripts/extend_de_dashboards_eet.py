"""Adds Phase 3 (EET) panels to the three data engineering dashboards (DE 1, DE 2, DE 3).

Same idea as extend_de_dashboards.py of Phase 2: the existing DE panels are generic (all files, all tables, all queries), so the
IoT data already shows up there. This script only ADDS a few EET-specific panels at the bottom of each dashboard. It copies the
look of a panel that is already in the dashboard, and it can be run many times (old EET panels are replaced).
It also teaches the two Phase 2 "per dataset" panels in DE 1 about the new file 07 (otherwise it would be counted as 'other').

Run from the project root:  python scripts\\extend_de_dashboards_eet.py
"""
import copy
import json
import os

DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "grafana", "dashboards")
MARK = "[EET extension]"
IER_OTHER = "ELSE 'other' END"
IER_OTHER_NEW = ("WHEN source_file LIKE '07\\_%' OR source_file LIKE 'incremental\\_iot\\_%' THEN 'EET 07 IoT sensor readings' "
                 "ELSE 'other' END")
EET_TABLES = ("'Fact_SensorReading','Fact_ThermalExposureHourly','Fact_ShipmentTrace','Fact_LotTrace','Dim_Device','Dim_SensorZone',"
              "'Dim_Vehicle','Dim_Carrier','Dim_TimeOfDay','Dim_AlertProfile'")
IOT_FILE = "(source_file LIKE '07\\_%' OR source_file LIKE 'incremental\\_iot\\_%')"

ADD = {
    "01_batch_ingestion.json": [
        ("barchart", "Rows processed per file (latest load)", "IoT sensor readings loaded per file (latest 10 files)",
         "SELECT COALESCE(substring(source_file from 'iot_(.*)\\.csv'), 'raw file 07') AS file, rows_processed AS readings_loaded "
         f"FROM staging.pipeline_metrics_batch WHERE status = 'SUCCESS' AND {IOT_FILE} ORDER BY metric_id DESC LIMIT 10",
         12, 9, "Phase 3 (EET): readings loaded from the IoT file 07 (the first bar is the real 2023-2025 file, then one bar per synthetic batch)."),
        ("barchart", "Rows processed per file (latest load)", "IoT load duration per file (seconds, latest 10 files)",
         "SELECT COALESCE(substring(source_file from 'iot_(.*)\\.csv'), 'raw file 07') AS file, duration_seconds AS seconds "
         f"FROM staging.pipeline_metrics_batch WHERE status = 'SUCCESS' AND {IOT_FILE} ORDER BY metric_id DESC LIMIT 10",
         12, 9, "Phase 3 (EET): load time of every IoT file (validation + micro-batch loading). See DE 4 for the micro-batch detail."),
    ],
    "02_storage.json": [
        ("stat", "Postgres staging DB size (MB)", "IoT readings in staging (latest snapshot)",
         "SELECT row_count FROM staging.metrics_storage WHERE layer = 'staging' AND table_name = 'stg_iot_readings' ORDER BY snapshot_ts DESC LIMIT 1",
         6, 4, "Rows in staging.stg_iot_readings after the latest refresh (Phase 3)."),
        ("table", "Data mart table row counts (latest snapshot)", "EET mart tables: rows (latest snapshot)",
         f"SELECT table_name, row_count FROM staging.metrics_storage WHERE layer = 'mart' AND table_name IN ({EET_TABLES}) "
         "AND snapshot_ts = (SELECT MAX(snapshot_ts) FROM staging.metrics_storage) ORDER BY row_count DESC",
         9, 11, "Star schema of Phase 3: 4 fact tables (reading, hourly exposure, shipment trace, lot trace) and 6 dimensions."),
        ("timeseries", "Row count growth per refresh - fact tables", "IoT reading growth per refresh (staging vs mart)",
         "SELECT snapshot_ts AS time, layer || ': ' || table_name AS metric, row_count AS value FROM staging.metrics_storage "
         "WHERE table_name IN ('stg_iot_readings','Fact_SensorReading') AND $__timeFilter(snapshot_ts) ORDER BY 1",
         9, 11, "Staging and mart row counts of the sensor readings must grow together. Lines appear after two or more refreshes."),
    ],
    "03_query_performance.json": [
        ("stat", "Queries executed", "EET queries executed",
         "SELECT COUNT(*) AS eet_queries FROM staging.metrics_query_log WHERE query_name LIKE 'EET%'",
         6, 4, "Analytical queries of Phase 3 that were timed and logged."),
        ("barchart", "Average execution time per query (ms)", "EET query optimisation: same question, three ways (ms, latest run)",
         "SELECT replace(query_name, 'EET Optimisation: latest month, ', '') AS variant, ROUND(execution_time_ms::numeric, 2) AS ms FROM "
         "(SELECT query_name, execution_time_ms, executed_at FROM staging.metrics_query_log WHERE query_name LIKE 'EET Optimisation%' "
         "ORDER BY executed_at DESC LIMIT 3) t ORDER BY 1",
         18, 8, "Totals of the latest month of sensor readings: unsorted copy vs table sorted by event date vs the pre-aggregated hourly table. "
                "Zone loggers report every 3 hours, so the hourly table has almost as many rows as the readings table and gains little at this size."),
    ],
}


def pick(panels, typ, title):
    for p in panels:
        if p["type"] == typ and p.get("title") == title:
            return p
    for p in panels:
        if p["type"] == typ:
            return p
    raise SystemExit(f"no template panel of type {typ}")


def run():
    for fn, specs in ADD.items():
        path = os.path.join(DIR, fn)
        d = json.load(open(path, encoding="utf-8-sig"))
        d["panels"] = [p for p in d["panels"] if MARK not in (p.get("description") or "")]      # idempotent
        patched = 0
        for p in d["panels"]:                                                                    # teach the IER 'per dataset' panels about file 07
            for t in p.get("targets", []):
                if "rawSql" in t and IER_OTHER in t["rawSql"] and "07\\_%" not in t["rawSql"]:
                    t["rawSql"] = t["rawSql"].replace(IER_OTHER, IER_OTHER_NEW)
                    patched += 1
        y = max(p["gridPos"]["y"] + p["gridPos"]["h"] for p in d["panels"])
        x, row_h, next_id = 0, 0, max(p["id"] for p in d["panels"]) + 1
        for typ, tpl_title, title, sql, w, h, desc in specs:
            p = copy.deepcopy(pick(d["panels"], typ, tpl_title))
            if x + w > 24:
                x, y, row_h = 0, y + row_h, 0
            p.update(id=next_id, title=title, description=f"{desc} {MARK}", gridPos={"x": x, "y": y, "w": w, "h": h})
            p["targets"] = [dict(p["targets"][0], rawSql=sql, rawQuery=True, editorMode="code", format="table" if typ != "timeseries" else "time_series")]
            if typ == "stat":
                p.setdefault("options", {}).setdefault("reduceOptions", {})["fields"] = ""
            p.setdefault("fieldConfig", {})["overrides"] = []
            d["panels"].append(p)
            x, row_h, next_id = x + w, max(row_h, h), next_id + 1
        d["version"] = int(d.get("version", 1)) + 1
        with open(path, "w", encoding="utf-8") as f:
            json.dump(d, f, indent=1, ensure_ascii=False)
        print(f"{fn}: now {len(d['panels'])} panels (+{len(specs)} EET panels, {patched} Phase 2 dataset query(ies) updated for file 07)")


if __name__ == "__main__":
    run()
