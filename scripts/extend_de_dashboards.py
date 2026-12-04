"""Adds Phase 2 (IER) panels to the three data engineering dashboards (DE 1, DE 2, DE 3).

The existing DE panels are generic (they read all files, all tables, all queries), so IER data already shows up there.
This script only ADDS a few IER-specific panels at the bottom of each dashboard. It copies the look of a panel that
is already in the dashboard (same datasource, same style), and it can be run many times (old IER panels are replaced).

Run from the project root:  python scripts\\extend_de_dashboards.py
"""
import copy
import json
import os

DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "grafana", "dashboards")
MARK = "[IER extension]"

DATASET = ("CASE WHEN source_file LIKE '02\\_%' OR source_file LIKE 'incremental\\_mfg\\_%' THEN 'IER 02 manufacturing' "
           "WHEN source_file LIKE '03\\_%' OR source_file LIKE 'incremental\\_ship\\_%' THEN 'IER 03 delivery' "
           "WHEN source_file LIKE '04\\_%' OR source_file LIKE 'incremental\\_wh\\_%' THEN 'IER 04 warehouse snapshot' "
           "WHEN source_file LIKE '05\\_%' OR source_file LIKE 'incremental\\_sales\\_%' THEN 'SDI 05 pharmacy sales' "
           "WHEN source_file LIKE '06\\_%' OR source_file LIKE 'incremental\\_hosp\\_%' THEN 'SDI 06 hospital demand' "
           "WHEN source_file LIKE '01\\_%' THEN 'SDI 01 master data' ELSE 'other' END")
IER_TABLES = ("'Fact_InventorySnapshot','Fact_ManufacturingBatch','Fact_DeliveryLine','Fact_StockCoverDaily','Dim_Calendar',"
              "'Dim_Warehouse','Dim_Plant','Dim_Lot','Dim_InventoryFlags','Dim_ExpiryBucket','Dim_MedicinePolicy'")

# file -> list of (template panel type, template title (or None = first of that type), new title, sql, w, h, description)
ADD = {
    "01_batch_ingestion.json": [
        ("barchart", "Rows processed per file (latest load)", "Rows loaded per dataset (SDI vs IER)",
         f"SELECT {DATASET} AS dataset, SUM(rows_processed) AS rows_loaded FROM staging.pipeline_metrics_batch WHERE status = 'SUCCESS' GROUP BY 1 ORDER BY 2 DESC",
         12, 9, "All successful loads, grouped by source dataset. SDI = Phase 1 files, IER = Phase 2 files (02, 03, 04)."),
        ("barchart", "Rows processed per file (latest load)", "Files loaded per dataset (SDI vs IER)",
         f"SELECT {DATASET} AS dataset, COUNT(*) AS files FROM staging.pipeline_metrics_batch WHERE status = 'SUCCESS' GROUP BY 1 ORDER BY 2 DESC",
         12, 9, "Number of file loads per dataset. Every DAG run adds new IER batch files."),
    ],
    "02_storage.json": [
        ("stat", "Postgres staging DB size (MB)", "Parquet partitions size (MB)",
         "SELECT size_mb FROM staging.metrics_footprint WHERE component = 'parquet_partitions' ORDER BY snapshot_ts DESC LIMIT 1",
         6, 4, "Size of the Parquet copy of Fact_InventorySnapshot, partitioned by SnapshotYear / SnapshotMonth."),
        ("table", "Data mart table row counts (latest snapshot)", "IER mart tables: rows (latest snapshot)",
         f"SELECT table_name, row_count FROM staging.metrics_storage WHERE layer = 'mart' AND table_name IN ({IER_TABLES}) "
         "AND snapshot_ts = (SELECT MAX(snapshot_ts) FROM staging.metrics_storage) ORDER BY row_count DESC",
         9, 11, "Star schema of Phase 2: 4 fact tables and 7 dimensions."),
        ("timeseries", "Row count growth per refresh - fact tables", "IER snapshot growth per refresh (staging vs mart)",
         "SELECT snapshot_ts AS time, layer || ': ' || table_name AS metric, row_count AS value FROM staging.metrics_storage "
         "WHERE table_name IN ('stg_warehouse_snapshot','Fact_InventorySnapshot') AND $__timeFilter(snapshot_ts) ORDER BY 1",
         9, 11, "Staging and mart row counts of the daily warehouse snapshots must grow together. Lines appear after two or more refreshes."),
    ],
    "03_query_performance.json": [
        ("stat", "Queries executed", "IER queries executed",
         "SELECT COUNT(*) AS ier_queries FROM staging.metrics_query_log WHERE query_name LIKE 'IER%'",
         6, 4, "Analytical queries of Phase 2 that were timed and logged."),
        ("barchart", "Average execution time per query (ms)", "Query optimisation: same question, three ways (ms, latest run)",
         "SELECT replace(query_name, 'IER Optimisation: latest month, ', '') AS variant, ROUND(execution_time_ms::numeric, 2) AS ms FROM "
         "(SELECT query_name, execution_time_ms, executed_at FROM staging.metrics_query_log WHERE query_name LIKE 'IER Optimisation%' "
         "ORDER BY executed_at DESC LIMIT 3) t ORDER BY 1",
         18, 8, "Totals of the latest month: unsorted copy vs table sorted by SnapshotDate vs Parquet partitioned by month. At about 120k rows all are fast; the Parquet files are slowest inside the Airflow container because opening many small files over the Windows shared folder is slow; partition pruning pays off at larger volumes."),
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
        print(f"{fn}: now {len(d['panels'])} panels (+{len(specs)} IER panels)")


if __name__ == "__main__":
    run()
