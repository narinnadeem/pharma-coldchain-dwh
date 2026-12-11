"""Writes the Phase 3 (EET) dashboards as Grafana provisioning JSON.

  BI 7  Cold Chain Excursions                      (decision-maker: Warehouse Quality Manager)       10_bi_coldchain.json
  BI 8  Transit and Carrier Performance            (decision-maker: Logistics Manager)               11_bi_transit.json
  BI 9  End-to-End Lot Traceability                (decision-maker: Head of Quality / recall owner)  12_bi_traceability.json
  DE 4  Streaming Ingestion Monitoring             (data engineering: micro-batches of IoT readings)  16_de_streaming.json

Same design rules as the Milestone 2 and 3 dashboards: a Question & Action box, a live SQL-generated Key Takeaway banner,
four KPI cards with change vs previous refresh, honest zero-baseline bars, semantic colours, metric contracts in
panel tooltips and a governance banner at the bottom. No bar gauges; vertical bars; table heights fit all rows.

Self-contained on purpose. Run from the project root:  python scripts\\generate_grafana_eet_dashboards.py
"""
import json
import os

from build_eet_bi_layer import TARGETS, METRICS, LIMITS_NOTE

DS = {"type": "grafana-postgresql-datasource", "uid": "warehouse-pg"}
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "grafana", "dashboards")
_id = [300]
HDR = 4
UP, DOWN = "\u25B2", "\u25BC"

BMAX, OMIN, SMAX = TARGETS["breach_rate_max_pct"], TARGETS["otif_min_pct"], TARGETS["shock_shipments_max_pct"]
LMIN, TMIN, DMIN = TARGETS["logger_coverage_min_pct"], TARGETS["trace_complete_min_pct"], TARGETS["direct_link_min_pct"]
GREEN, RED, AMBER, ORANGE, BLUE, GREY, TEAL = "#15803D", "#B91C1C", "#F59E0B", "#EA580C", "#2563EB", "#64748B", "#0F766E"

METRIC_DESC = {m[0]: f"{m[1]} | Grain: {m[2]} | Target: {m[4]} | Exclusions: {m[5]}" for m in METRICS}
RH = "bi.eet_refresh_history"
LATEST = f"(SELECT * FROM {RH} ORDER BY refresh_no DESC LIMIT 1)"
REFRESH = ("SELECT 'Refresh #' || refresh_no || ' | ' || to_char(refreshed_at, 'YYYY-MM-DD HH24:MI') || ' UTC | Data to ' || "
           f"to_char(data_to, 'YYYY-MM-DD') AS refreshed FROM {RH} ORDER BY refresh_no DESC LIMIT 1")


# ---------------------------------------------------------------- building blocks (same look as Milestones 2 and 3)
def _panel(typ, title, x, y, w, h, targets=None, defaults=None, options=None, overrides=None, desc=""):
    _id[0] += 1
    p = {"id": _id[0], "type": typ, "title": title, "description": desc, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "fieldConfig": {"defaults": defaults or {}, "overrides": overrides or []}, "options": options or {}}
    if targets:
        p["datasource"] = DS
        p["targets"] = [{"refId": chr(65 + i), "datasource": DS, "editorMode": "code", "format": f, "rawQuery": True, "rawSql": q}
                        for i, (q, f) in enumerate(targets)]
    return p


def ov(name, props):
    return {"matcher": {"id": "byName", "options": name}, "properties": [{"id": k, "value": v} for k, v in props.items()]}


def fixed(c):
    return {"mode": "fixed", "fixedColor": c}


def thresh_steps(steps):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in steps]}


def text(title, md, x, y, w, h):
    return _panel("text", title, x, y, w, h, options={"mode": "markdown", "content": md})


def banner_stat(title, sql, x, y, w, h=3, size=15, bg_color="#1E3A8A", desc=""):
    return _panel("stat", title, x, y, w, h, [(sql, "table")], {"unit": "none", "color": fixed(bg_color)},
                  {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/", "values": False}, "colorMode": "background",
                   "graphMode": "none", "textMode": "value", "justifyMode": "center", "orientation": "auto", "text": {"valueSize": size}}, desc=desc)


def stat(title, sql, x, y, w, unit="short", dec=0, steps=None, base_color="#1E40AF", desc=""):
    """Single-number card without a refresh history (used by the DE 4 dashboard)."""
    d = {"unit": unit, "decimals": dec, "color": {"mode": "thresholds"} if steps else fixed(base_color)}
    if steps:
        d["thresholds"] = thresh_steps(steps)
    return _panel("stat", title, x, y, w, 3, [(sql, "table")], d,
                  {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}, "colorMode": "background", "graphMode": "none",
                   "textMode": "value", "orientation": "horizontal", "justifyMode": "center", "text": {"valueSize": 28, "titleSize": 12}}, desc=desc)


def kpi(title, col, unit, dec, x, w=6, y=4, steps=None, base_color="#1E40AF", desc=""):
    sql = (f'SELECT {col} AS "Now", {col} - LAG({col}) OVER (ORDER BY refresh_no) AS "vs Prev Refresh" '
           f"FROM {RH} ORDER BY refresh_no DESC LIMIT 1")
    defaults = {"unit": unit, "decimals": dec, "color": {"mode": "thresholds"} if steps else fixed(base_color)}
    if steps:
        defaults["thresholds"] = thresh_steps(steps)
    return _panel("stat", title, x, y, w, 3, [(sql, "table")], defaults,
                  {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}, "colorMode": "background", "graphMode": "none",
                   "textMode": "value_and_name", "orientation": "horizontal", "justifyMode": "center", "text": {"valueSize": 28, "titleSize": 12}},
                  [ov("vs Prev Refresh", {"unit": unit, "decimals": dec, "color": fixed("#1E293B")})], desc=desc)


def ts(title, targets, x, y, w, h, unit="short", axis_label=None, min_=None, max_=None, overrides=None, desc="", fill=16, points=False):
    custom = {"drawStyle": "line", "lineInterpolation": "smooth", "lineWidth": 2.5, "showPoints": "always" if points else "never", "pointSize": 6,
              "fillOpacity": fill, "gradientMode": "opacity"}
    if axis_label:
        custom["axisLabel"] = axis_label
    d = {"unit": unit, "custom": custom}
    if min_ is not None:
        d["min"] = min_
    if max_ is not None:
        d["max"] = max_
    return _panel("timeseries", title, x, y, w, h, targets, d,
                  {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True}, "tooltip": {"mode": "multi"}}, overrides, desc)


def bars(title, sql, x, y, w, h, unit="short", dec=None, overrides=None, legend=False, stacked=False, color=BLUE, desc="", steps=None, max_=None):
    d = {"unit": unit, "min": 0, "color": fixed(color), "custom": {"fillOpacity": 88, "gradientMode": "none"}}
    if steps:                                       # colour each bar by threshold (green ok / red breached)
        d["color"] = {"mode": "thresholds"}
        d["thresholds"] = thresh_steps(steps)
    if max_ is not None:
        d["max"] = max_
    if dec is not None:
        d["decimals"] = dec
    return _panel("barchart", title, x, y, w, h, [(sql, "table")], d,
                  {"orientation": "vertical", "showValue": "auto" if stacked else "always",
                   "stacking": "normal" if stacked else "none", "legend": {"showLegend": legend, "displayMode": "list", "placement": "bottom"},
                   "tooltip": {"mode": "single"}, "barWidth": 0.65, "groupWidth": 0.7, "xTickLabelRotation": 0}, overrides, desc)


STATUS_MAP_DEFAULT = {f"{UP} On target": "dark-green", f"{DOWN} Below target": "dark-red",
                      f"{UP} Within limit": "dark-green", f"{DOWN} Above limit": "dark-red"}


def table(title, sql, x, y, w, h, units=None, status_col=None, status_map=None, col_widths=None, cell_colors=None, desc=""):
    ovs = [ov(c, {"unit": u, "decimals": dec}) for c, (u, dec) in (units or {}).items()]
    for c, cw in (col_widths or {}).items():
        ovs.append(ov(c, {"custom.width": cw}))
    for c, steps in (cell_colors or {}).items():            # coloured cells (heat table)
        ovs.append(ov(c, {"custom.cellOptions": {"type": "color-background", "mode": "basic"}, "color": {"mode": "thresholds"},
                          "thresholds": thresh_steps(steps)}))
    if status_col:
        m = status_map or STATUS_MAP_DEFAULT
        ovs.append(ov(status_col, {"custom.width": 130, "custom.cellOptions": {"type": "color-background", "mode": "basic"},
                                   "mappings": [{"type": "value", "options": {k: {"color": v, "index": i} for i, (k, v) in enumerate(m.items())}}]}))
    return _panel("table", title, x, y, w, h, [(sql, "table")], {"unit": "locale"}, {"showHeader": True, "cellHeight": "sm"}, ovs, desc)


def reflow(panels, heights, start=HDR + 3):
    """Re-stack all panels after the 3 header + 4 KPI panels. Panels that shared a y keep sharing a row; row height =
    tallest panel in that row (heights = list of (title prefix, rows))."""
    body = panels[7:]

    def h_of(p):
        for prefix, h in heights:
            if p["title"].startswith(prefix):
                return h
        return p["gridPos"]["h"]
    cursor = start
    for oy in sorted({p["gridPos"]["y"] for p in body}):
        row = [p for p in body if p["gridPos"]["y"] == oy]
        rh = max(h_of(p) for p in row)
        for p in row:
            p["gridPos"]["y"], p["gridPos"]["h"] = cursor, h_of(p) if len(row) == 1 else rh
        cursor += rh
    return panels


def dash(uid, title, desc, panels, tags=("pharma", "bi", "eet"), time_from="2022-12-15T00:00:00.000Z", time_to="2026-12-31T00:00:00.000Z"):
    return {"uid": uid, "title": title, "description": desc, "tags": list(tags), "timezone": "browser", "schemaVersion": 39,
            "version": 1, "refresh": "30s", "time": {"from": time_from, "to": time_to}, "editable": True,
            "graphTooltip": 1, "panels": panels, "templating": {"list": []}, "annotations": {"list": []}}


def header(question, decision, takeaway_sql):
    return [text("Purpose & Decision", f"**Q:** {question}  \n**Action:** {decision}", 0, 0, 9, HDR),
            banner_stat("Key Takeaway (Auto-Updated on Refresh)", takeaway_sql, 9, 0, 9, HDR, size=14, bg_color="#1E3A8A"),
            banner_stat("Pipeline Refresh Status", REFRESH, 18, 0, 6, HDR, size=14, bg_color="#0F766E")]


def footer(metric_names, y):
    contracts = " | ".join(f"**{n}**: {METRIC_DESC[n]}" for n in metric_names if n in METRIC_DESC)
    md = f"**Governance & Data Lineage:** {LIMITS_NOTE}  \n**Metric Contracts (hover `(i)` on panels for details):** {contracts}"
    return text("Data Governance & Metric Contracts", md, 0, y, 24, 3)


# ================================================================ BI 7  Cold chain excursions
ZS, EM, EH, DE = "bi.eet_zone_status", "bi.eet_excursion_monthly", "bi.eet_excursion_hour", "bi.eet_door_effect"
t7 = (
    "SELECT 'Last 30 days (to ' || to_char(k.data_to, 'YYYY-MM-DD') || '): ' || k.breaches_30d || ' of ' || TO_CHAR(k.zone_readings_30d, 'FM999,999,999') || "
    f"' zone readings were outside their temperature limits (' || ROUND(k.breach_rate_30d_pct::numeric, 3) || '%, ' || CASE WHEN k.breach_rate_30d_pct <= {BMAX} THEN 'within' ELSE 'above' END || "
    f"' the {BMAX:g}% limit). ' || k.zones_above_target || ' of ' || (SELECT COUNT(*) FROM {ZS} WHERE readings_30d > 0) || ' zones are above the limit. Worst zone: ' || "
    f"COALESCE((SELECT zone_id || ' (' || breaches_30d || ' breaches, ' || ROUND(degree_hours_30d::numeric, 1) || ' degree-hours)' FROM {ZS} "
    f"WHERE breaches_30d > 0 ORDER BY breaches_30d DESC, degree_hours_30d DESC, zone_id LIMIT 1), 'none - no breaches') || '.' AS takeaway FROM {LATEST} k"
)
wh_cols = ", ".join(f"COALESCE(SUM(temp_breaches) FILTER (WHERE warehouse_id = 'WH00{i}'), 0) AS \"WH00{i}\"" for i in range(1, 7))
HEAT = [(None, "#14532D"), (1, "#B45309"), (6, "#B91C1C")]


def _rate(tbl, num, den, flt, alias):
    return f"ROUND(100.0 * SUM({num}) FILTER (WHERE {flt}) / NULLIF(SUM({den}) FILTER (WHERE {flt}), 0), 3) AS \"{alias}\""


p7 = header(
    "Which warehouse zones go outside their temperature limits, how badly, and is it getting worse?",
    "Inspect the worst zones first (cooling, door seals, probe calibration), escalate any zone that stays above the limit after the next refresh, and check the stock held in that zone.",
    t7,
) + [
    kpi(f"Temperature Breach Rate, Last 30 Days (Limit <= {BMAX:g}%)", "breach_rate_30d_pct", "percent", 3, 0, steps=[(None, GREEN), (BMAX + 0.0001, RED)], desc=METRIC_DESC["Temperature breach rate"]),
    kpi("Breach Readings, Last 30 Days (Count)", "breaches_30d", "short", 0, 6, base_color="#B45309", desc=METRIC_DESC["Temperature breach rate"]),
    kpi("Degree-Hours Outside Limits, Last 30 Days", "degree_hours_30d", "short", 1, 12, base_color="#991B1B", desc=METRIC_DESC["Degree-hours outside limits"]),
    kpi("Zones Above the Limit (Count, Target 0)", "zones_above_target", "short", 0, 18, steps=[(None, GREEN), (1, RED)], desc=METRIC_DESC["Zones above limit"]),
    bars(f"Temperature Breach Rate by Warehouse and Zone Type (% of Readings, Last 30 Days, Limit <= {BMAX:g}%)",
         f'SELECT warehouse_id AS "Warehouse", {_rate(ZS, "breaches_30d", "readings_30d", "zone_type = \'Ambient\'", "Ambient zones (15-25 C)")}, '
         f'{_rate(ZS, "breaches_30d", "readings_30d", "zone_type = \'Cold\'", "Cold zones (2-8 C)")} FROM {ZS} GROUP BY 1 ORDER BY 1',
         0, 6, 12, 8, unit="percent", dec=2, legend=True,
         overrides=[ov("Ambient zones (15-25 C)", {"color": fixed(BLUE)}), ov("Cold zones (2-8 C)", {"color": fixed(TEAL)})],
         desc=METRIC_DESC["Temperature breach rate"] + " | Bars start at zero."),
    ts(f"Monthly Temperature Breach Rate vs Limit ({BMAX:g}%)",
       [(f'SELECT month::timestamp AS time, {_rate(EM, "temp_breaches", "readings", "zone_type = \'Ambient\'", "Ambient zones (%)")} FROM {EM} GROUP BY 1 HAVING SUM(readings) >= 5000 ORDER BY 1', "time_series"),
        (f'SELECT month::timestamp AS time, {_rate(EM, "temp_breaches", "readings", "zone_type = \'Cold\'", "Cold zones (%)")} FROM {EM} GROUP BY 1 HAVING SUM(readings) >= 5000 ORDER BY 1', "time_series"),
        (f'SELECT month::timestamp AS time, {BMAX} AS "Limit ({BMAX:g}%)" FROM {EM} GROUP BY 1 HAVING SUM(readings) >= 5000 ORDER BY 1', "time_series")],
       12, 6, 12, 8, "percent", "% of readings outside limits", 0, None,
       [ov("Ambient zones (%)", {"color": fixed(BLUE)}), ov("Cold zones (%)", {"color": fixed(TEAL)}),
        ov(f"Limit ({BMAX:g}%)", {"color": fixed(RED), "custom.lineStyle": {"fill": "dash", "dash": [8, 6]}, "custom.fillOpacity": 0})],
       "Solid = share of zone readings outside the temperature limits; dashed = assumed limit. Months with fewer than 5,000 zone readings (the edges of the data) are hidden because they are partial.", points=True),
    table("Worst Zones, Last 30 Days (Top 10 by Breach Readings)",
          f'SELECT zone_id AS "Zone", warehouse_id AS "Warehouse", zone_type AS "Type", readings_30d AS "Readings", breaches_30d AS "Breaches", '
          f'breach_rate_30d AS "Breach Rate (%)", degree_hours_30d AS "Degree-Hours", '
          f"CASE WHEN breach_rate_30d > {BMAX} THEN '{DOWN} Above limit' ELSE '{UP} Within limit' END AS \"Status\" "
          f"FROM {ZS} ORDER BY breaches_30d DESC, degree_hours_30d DESC, zone_id LIMIT 10",
          0, 14, 15, 11, {"Breach Rate (%)": ("percent", 2), "Degree-Hours": ("short", 1), "Readings": ("short", 0)}, "Status", col_widths={"Zone": 130}, desc=METRIC_DESC["Degree-hours outside limits"]),
    bars("Breach Rate by Hour of Day (% of Readings, All History)",
         f'SELECT lpad(hour_of_day::text, 2, \'0\') || \':00\' AS "Hour", {_rate(EH, "temp_breaches", "readings", "zone_type = \'Ambient\'", "Ambient (%)")}, '
         f'{_rate(EH, "temp_breaches", "readings", "zone_type = \'Cold\'", "Cold (%)")} FROM {EH} GROUP BY hour_of_day ORDER BY hour_of_day',
         15, 14, 9, 11, unit="percent", dec=2, legend=True, overrides=[ov("Ambient (%)", {"color": fixed(BLUE)}), ov("Cold (%)", {"color": fixed(TEAL)})],
         desc="Zone loggers report every 3 hours (00:00, 03:00 ... 21:00). Shows whether excursions cluster at certain times of the day."),
    table("Temperature Breach Readings by Month and Warehouse (Last 12 Months; the Latest Month May Be Partial)",
          f'SELECT to_char(month, \'YYYY-MM\') AS "Month", {wh_cols}, SUM(temp_breaches) AS "All Warehouses" FROM {EM} '
          f"WHERE month > (SELECT MAX(month) FROM {EM}) - INTERVAL '12 months' GROUP BY month ORDER BY month DESC",
          0, 25, 24, 14, {"All Warehouses": ("short", 0)}, col_widths={"Month": 100},
          cell_colors={f"WH00{i}": HEAT for i in range(1, 7)},
          desc="Cell colour: dark green = no breach reading, amber = 1 to 5, red = 6 or more breach readings in the month."),
    table("Does an Open Door Explain the Excursions? (Zone Readings, All History)",
          f'SELECT door_open AS "Door Open", readings AS "Readings", temp_breaches AS "Breach Readings", breach_rate AS "Breach Rate (%)" FROM {DE} ORDER BY door_open',
          0, 40, 12, 6, {"Breach Rate (%)": ("percent", 3), "Readings": ("short", 0)}, col_widths={"Door Open": 110},
          desc="If an open door caused the excursions, the breach rate in the Y row would be clearly higher than in the N row."),
    bars("Degree-Hours Outside Limits by Warehouse (Last 30 Days)",
         f'SELECT warehouse_id AS "Warehouse", ROUND(SUM(degree_hours_30d)::numeric, 1) AS "Degree-Hours (30 days)" FROM {ZS} GROUP BY 1 ORDER BY 1',
         12, 40, 12, 6, dec=1, color=ORANGE, desc=METRIC_DESC["Degree-hours outside limits"]),
    footer(["Temperature breach rate", "Degree-hours outside limits", "Zones above limit", "Change vs previous refresh"], 46),
]
p7 = reflow(p7, [("Temperature Breach Rate by", 9), ("Monthly Temperature", 9), ("Worst Zones", 11), ("Breach Rate by Hour", 11),
                 ("Temperature Breach Readings by Month", 14), ("Does an Open Door", 7), ("Degree-Hours Outside", 7), ("Data Governance", 5)])

# ================================================================ BI 8  Transit and carrier performance
CR, TM, SA, TC = "bi.eet_carrier", "bi.eet_transit_monthly", "bi.eet_shipment_alerts", "bi.eet_transit_by_cold"
t8 = (
    f"SELECT 'OTIF is ' || ROUND(k.otif_pct::numeric, 1) || '% (' || CASE WHEN k.otif_pct >= {OMIN} THEN 'on target' ELSE 'below the {OMIN:g}% target' END || '); best carrier ' || "
    f"(SELECT carrier_name || ' ' || ROUND(otif_pct::numeric, 1) || '%' FROM {CR} ORDER BY otif_pct DESC, carrier_name LIMIT 1) || ', weakest ' || "
    f"(SELECT carrier_name || ' ' || ROUND(otif_pct::numeric, 1) || '%' FROM {CR} ORDER BY otif_pct, carrier_name LIMIT 1) || '. ' || ROUND(k.shock_shipments_pct::numeric, 1) || '% of logged shipments had a shock alert (' || "
    f"CASE WHEN k.shock_shipments_pct <= {SMAX} THEN 'within' ELSE 'above' END || ' the {SMAX:g}% limit). Temperature breach readings in transit: ' || COALESCE((SELECT SUM(temp_breach_readings) FROM {TC}), 0) || '.' AS takeaway FROM {LATEST} k"
)
p8 = header(
    "Which carriers deliver on time and in full, at what freight cost, and how safe is the cargo while it travels?",
    "Move volume to carriers above the OTIF target, open a damage review with carriers whose shipments carry shock alerts, and keep cold chain shipments on carriers with a clean record.",
    t8,
) + [
    kpi(f"OTIF, All Shipments (Target >= {OMIN:g}%)", "otif_pct", "percent", 1, 0, steps=[(None, RED), (OMIN, GREEN)], desc=METRIC_DESC["OTIF"]),
    kpi(f"Shipments With a Shock Alert (Limit <= {SMAX:g}%)", "shock_shipments_pct", "percent", 1, 6, steps=[(None, GREEN), (SMAX + 0.01, RED)], desc=METRIC_DESC["Shipments with shock alert"]),
    kpi(f"Logger Coverage (Target >= {LMIN:g}%)", "logger_coverage_pct", "percent", 1, 12, steps=[(None, RED), (LMIN, GREEN)], desc=METRIC_DESC["Logger coverage"]),
    kpi("Shock Alert Readings (Count)", "shock_alerts", "short", 0, 18, base_color="#B45309", desc=METRIC_DESC["Shipments with shock alert"]),
    bars(f"OTIF by Carrier (%, Zero-Baseline, Target >= {OMIN:g}%)", f'SELECT split_part(carrier_name, \' \', 1) AS "Carrier", otif_pct AS "OTIF (%)" FROM {CR} ORDER BY carrier_id',
         0, 6, 8, 8, unit="percent", dec=1, steps=[(None, RED), (OMIN, GREEN)], max_=110, desc=METRIC_DESC["OTIF"] + " | The scale runs to 110% only to leave room for the value label."),
    bars("Freight Cost per Pack by Carrier (USD)", f'SELECT split_part(carrier_name, \' \', 1) AS "Carrier", freight_per_pack_usd AS "USD per Pack" FROM {CR} ORDER BY carrier_id',
         8, 6, 8, 8, unit="currencyUSD", dec=3, color=BLUE, desc=METRIC_DESC["Freight cost per pack"]),
    bars(f"Logged Shipments With a Shock Alert by Carrier (%, Limit <= {SMAX:g}%)",
         f'SELECT split_part(carrier_name, \' \', 1) AS "Carrier", shock_shipments_pct AS "With Shock Alert (%)" FROM {CR} ORDER BY carrier_id',
         16, 6, 8, 8, unit="percent", dec=1, steps=[(None, GREEN), (SMAX + 0.01, RED)], desc=METRIC_DESC["Shipments with shock alert"]),
    ts(f"Monthly OTIF by Dispatch Month vs Target ({OMIN:g}%)",
       [(f'SELECT month::timestamp AS time, otif_pct AS "OTIF (%)" FROM {TM} WHERE shipments >= 15 ORDER BY 1', "time_series"),
        (f'SELECT month::timestamp AS time, {OMIN} AS "Target ({OMIN:g}%)" FROM {TM} WHERE shipments >= 15 ORDER BY 1', "time_series")],
       0, 14, 14, 8, "percent", "% shipments OTIF", 0, 100,
       [ov("OTIF (%)", {"color": fixed(BLUE)}), ov(f"Target ({OMIN:g}%)", {"color": fixed(GREEN), "custom.lineStyle": {"fill": "dash", "dash": [8, 6]}, "custom.fillOpacity": 0})],
       "Dispatch months with fewer than 15 shipments are hidden (too few shipments for a stable percentage).", points=True),
    table("Transit Safety: Cold Chain vs Ambient Shipments",
          f'SELECT CASE WHEN cold_chain_flag = \'Y\' THEN \'Cold chain (2-8 C)\' ELSE \'Ambient (15-25 C)\' END AS "Shipment Type", shipments AS "Shipments", shipments_logged AS "With Logger", '
          f'temp_breach_readings AS "Temperature Breach Readings", shipments_with_shock AS "With Shock Alert", min_temp_c AS "Lowest Temp (C)", max_temp_c AS "Highest Temp (C)" FROM {TC} ORDER BY cold_chain_flag DESC',
          14, 14, 10, 8, {"Lowest Temp (C)": ("short", 1), "Highest Temp (C)": ("short", 1)}, col_widths={"Shipment Type": 150},
          desc="Temperature breach readings count GPS logger readings outside the limits that travel with each shipment."),
    table("Carrier Scorecard",
          f'SELECT carrier_name AS "Carrier", shipments AS "Shipments", otif_pct AS "OTIF (%)", freight_per_pack_usd AS "Freight per Pack (USD)", shipments_logged AS "With Logger", '
          f'shipments_with_shock AS "With Shock Alert", shock_shipments_pct AS "Shock Alert (%)", avg_transit_hours AS "Avg Transit (h)", '
          f"CASE WHEN otif_pct >= {OMIN} AND COALESCE(shock_shipments_pct, 0) <= {SMAX} THEN '{UP} On target' ELSE '{DOWN} Below target' END AS \"Status\" FROM {CR} ORDER BY otif_pct DESC, carrier_id",
          0, 22, 24, 9, {"OTIF (%)": ("percent", 1), "Shock Alert (%)": ("percent", 1), "Freight per Pack (USD)": ("currencyUSD", 3), "Avg Transit (h)": ("short", 1)}, "Status",
          col_widths={"Carrier": 230}),
    table("Top 10 Shipments by Shock (g): Which Cargo to Inspect First",
          f'SELECT shipment_id AS "Shipment", carrier_name AS "Carrier", plant_id AS "Plant", to_char(dispatch_date, \'YYYY-MM-DD\') AS "Dispatched", '
          f'to_char(delivery_date, \'YYYY-MM-DD\') AS "Delivered", cold_chain_flag AS "Cold Chain", max_shock_g AS "Max Shock (g)", shock_alerts AS "Shock Readings", '
          f'door_open_readings AS "Door Open Readings", logger_hours AS "Logger Hours", otif_flag AS "OTIF" FROM {SA} ORDER BY max_shock_g DESC, shock_alerts DESC, shipment_id LIMIT 10',
          0, 31, 24, 11, {"Max Shock (g)": ("short", 2), "Logger Hours": ("short", 1)}, col_widths={"Shipment": 170, "Carrier": 230}),
    footer(["OTIF", "Freight cost per pack", "Shipments with shock alert", "Logger coverage", "Change vs previous refresh"], 42),
]
p8 = reflow(p8, [("OTIF by Carrier", 9), ("Freight Cost", 9), ("Logged Shipments With", 9), ("Monthly OTIF", 9), ("Transit Safety", 9),
                 ("Carrier Scorecard", 9), ("Top 10 Shipments", 11), ("Data Governance", 5)])

# ================================================================ BI 9  End-to-end lot traceability
LW, LQ, LT, FU = "bi.eet_lot_by_warehouse", "bi.eet_lot_link_quality", "bi.eet_lot_trace_top", "bi.eet_trace_funnel"
t9 = (
    f"SELECT (SELECT lots FROM {FU} WHERE stage_order = 6) || ' of ' || (SELECT lots FROM {FU} WHERE stage_order = 1) || ' lots dispatched so far have the full chain (shipment, batch, plant, transit logger) = ' || "
    f"ROUND(k.trace_complete_pct::numeric, 1) || '% (' || CASE WHEN k.trace_complete_pct >= {TMIN} THEN 'on target' ELSE 'below the {TMIN:g}% target' END || '). ' || ROUND(k.lots_any_alert_pct::numeric, 1) || '% of all lots had a CONFIRMED alert (a breach in their own zone or a shock on the way in). Only ' || "
    f"ROUND(k.direct_link_pct::numeric, 1) || '% of lots sit in a zone with its own sensor (' || CASE WHEN k.direct_link_pct >= {DMIN} THEN 'on target' ELSE 'target is {DMIN:g}%' END || '); for the other lots ' || k.lots_possible_excursion || ' show a POSSIBLE exposure, which is only an estimate.' AS takeaway FROM {LATEST} k"
)
p9 = header(
    "If a lot is recalled or an alert hits, can we trace where it came from, how it travelled and how it was stored, and which lots are touched?",
    "Put lots with a storage excursion or a transit shock on quality hold, follow them through batch and plant to the carrier, and close the sensor gaps in zones that have no sensor of their own.",
    t9,
) + [
    kpi(f"Trace Completeness (Target >= {TMIN:g}%)", "trace_complete_pct", "percent", 1, 0, steps=[(None, RED), (TMIN, GREEN)], desc=METRIC_DESC["Trace completeness"]),
    kpi("Lots With a Confirmed Alert (% of Lots)", "lots_any_alert_pct", "percent", 1, 6, base_color="#B45309", desc=METRIC_DESC["Lots with a confirmed alert"]),
    kpi(f"Lots With Own-Zone Sensor (Target >= {DMIN:g}%)", "direct_link_pct", "percent", 1, 12, steps=[(None, RED), (DMIN, GREEN)], desc=METRIC_DESC["Sensor link: Direct or Proxy"]),
    kpi("Average Sensor Coverage of Storage Days (%)", "avg_sensor_coverage_pct", "percent", 1, 18, base_color="#1E40AF", desc=METRIC_DESC["Sensor coverage of storage days"]),
    bars("Trace Chain: Lots at Each Stage (Only Lots Dispatched up to the Latest Sensor Reading; Tables Show All Lots)",
         f'SELECT stage AS "Stage", lots AS "Lots" FROM {FU} ORDER BY stage_order', 0, 6, 14, 9, color=TEAL, desc=METRIC_DESC["Trace completeness"]),
    table("Sensor Link Quality: Own-Zone Sensor (Direct) vs Estimate (Proxy)",
          f'SELECT sensor_link_type AS "Link", lots AS "Lots", avg_coverage_pct AS "Avg Coverage (%)", lots_storage_excursion AS "Lots With Breach", '
          f'excursion_pct AS "Lots With Breach (%)" FROM {LQ} ORDER BY sensor_link_type',
          14, 6, 10, 9, {"Avg Coverage (%)": ("percent", 1), "Lots With Breach (%)": ("percent", 2)}, col_widths={"Link": 90},
          desc=METRIC_DESC["Sensor link: Direct or Proxy"]),
    bars("Lots With an Alert by Warehouse (Confirmed Storage, Possible Storage, Transit Shock)",
         f'SELECT warehouse_id AS "Warehouse", lots_storage_excursion AS "Confirmed storage excursion", lots_possible_excursion AS "Possible exposure (estimate)", lots_transit_shock AS "Transit shock" FROM {LW} ORDER BY warehouse_id',
         0, 15, 9, 9, legend=True, overrides=[ov("Confirmed storage excursion", {"color": fixed(RED)}), ov("Possible exposure (estimate)", {"color": fixed("#94A3B8")}), ov("Transit shock", {"color": fixed(ORANGE)})],
         desc="Confirmed = breach measured by the sensor of the lot's own zone. Possible = lot has no own-zone sensor; a sensor of the same warehouse and band had a breach during its stay (estimate only). A lot can have a transit shock and a storage excursion."),
    table("Lot Scorecard by Warehouse",
          f'SELECT warehouse_id AS "Warehouse", lots AS "Lots", lots_direct AS "Direct", lots_proxy AS "Proxy", lots_storage_excursion AS "Storage Breach", lots_possible_excursion AS "Possible", lots_transit_shock AS "Transit Shock", '
          f'lots_any_alert AS "Alert", any_alert_pct AS "Alert (%)" FROM {LW} ORDER BY warehouse_id',
          9, 15, 15, 9, {"Alert (%)": ("percent", 1)}, col_widths={"Warehouse": 100},
          desc="Alert = lots with a confirmed alert (own-zone storage breach or transit shock). Possible = estimate for lots without an own-zone sensor."),
    table("Lots With a Confirmed Alert: Trace to Medicine, Batch, Plant and Carrier (Top 10)",
          f'SELECT warehouse_lot_id AS "Lot", generic_name AS "Medicine", warehouse_id AS "Wh", storage_zone_id AS "Zone", sensor_link_type AS "Link", production_batch_id AS "Batch", '
          f'plant_id AS "Plant", carrier_name AS "Carrier", shipment_id AS "Shipment", storage_temp_breaches AS "Storage Breaches", storage_degree_hours AS "Degree-Hours", '
          f'transit_shock_alerts AS "Shocks", transit_max_shock_g AS "Max Shock (g)", sensor_coverage_pct AS "Coverage (%)", to_char(expiry_date, \'YYYY-MM-DD\') AS "Expiry" FROM {LT} LIMIT 10',
          0, 24, 24, 11, {"Degree-Hours": ("short", 1), "Max Shock (g)": ("short", 2), "Coverage (%)": ("percent", 0)},
          col_widths={"Lot": 130, "Medicine": 150, "Batch": 170, "Carrier": 200, "Shipment": 150, "Zone": 120},
          desc="Confirmed alerts only, sorted by breach readings measured in the own zone, then shocks. Follow the row left to right: where the lot is, which batch and plant it came from, which carrier brought it."),
    footer(["Trace completeness", "Lots with a confirmed alert", "Possible exposure (Proxy)", "Sensor link: Direct or Proxy", "Sensor coverage of storage days", "Change vs previous refresh"], 35),
]
p9 = reflow(p9, [("Trace Chain", 10), ("Sensor Link Quality", 10), ("Lots With an Alert by Warehouse", 10), ("Lot Scorecard", 10),
                 ("Lots With a Confirmed Alert: Trace", 11), ("Data Governance", 5)])

# ================================================================ DE 4  Streaming ingestion monitoring
SM = "staging.stream_batch_metrics"
SHORT = "COALESCE(substring(source_file from 'iot_(.*)\\.csv'), 'raw file 07')"
p10 = [
    text("What This Dashboard Shows",
         "**Streaming ingestion of IoT sensor readings (file 07).** Every file is cut into **micro-batches** of 5,000 readings in event-time order. "
         "Each micro-batch is validated and loaded into Postgres staging; one row per micro-batch is written to `staging.stream_batch_metrics`.  \n"
         "**Throughput** = readings loaded / load seconds. **End-to-end latency** = average source latency (event time to broker time, from the file) + our load seconds. "
         "**Malformed** = rows rejected by the validation rules. Data is read from files, so there is no live broker: the micro-batch is our simulation of a polling cycle.", 0, 0, 14, HDR),
    banner_stat("Latest Micro-Batch",
                f"SELECT 'Micro-batch ' || micro_batch_no || ' of ' || {SHORT} || ': ' || TO_CHAR(rows_loaded, 'FM999,999') || ' readings in ' || ROUND(load_seconds::numeric, 3) || ' s = ' || "
                f"TO_CHAR(events_per_sec, 'FM999,999,999') || ' events/s, avg latency ' || ROUND(e2e_latency_s::numeric, 1) || ' s' AS latest FROM {SM} WHERE status = 'SUCCESS' ORDER BY micro_batch_id DESC LIMIT 1",
                14, 0, 10, HDR, size=14, bg_color="#0F766E"),
    stat("Micro-Batches Loaded (All Time)", f"SELECT COUNT(*) AS n FROM {SM} WHERE status = 'SUCCESS'", 0, 4, 6, desc="One row per micro-batch of 5,000 readings."),
    stat("Throughput, Last 20 Micro-Batches (Events per Second)",
         f"SELECT ROUND(AVG(events_per_sec)) AS v FROM (SELECT events_per_sec FROM {SM} WHERE status = 'SUCCESS' ORDER BY micro_batch_id DESC LIMIT 20) t", 6, 4, 6, base_color="#1E40AF"),
    stat("End-to-End Latency, Last 20 Micro-Batches (Seconds)",
         f"SELECT ROUND(AVG(e2e_latency_s)::numeric, 1) AS v FROM (SELECT e2e_latency_s FROM {SM} WHERE status = 'SUCCESS' ORDER BY micro_batch_id DESC LIMIT 20) t", 12, 4, 6, unit="s", dec=1, base_color="#1E40AF"),
    stat("Malformed Rows Rejected (All Time, Target 0)", f"SELECT COALESCE(SUM(rows_malformed), 0) AS v FROM {SM}", 18, 4, 6, steps=[(None, GREEN), (1, RED)],
         desc="Rows that failed a validation rule (null IDs, impossible values, flags that disagree with the limits of the row). They are kept in staging.stg_rejected_records."),
    ts("Throughput per Micro-Batch (Events per Second)",
       [(f'SELECT run_ts AS time, events_per_sec AS "Events per second" FROM {SM} WHERE status = \'SUCCESS\' AND $__timeFilter(run_ts) ORDER BY run_ts', "time_series")],
       0, 7, 12, 8, "short", "events / second", 0, None, [ov("Events per second", {"color": fixed(BLUE)})], "Each point is one micro-batch of up to 5,000 readings.", points=True),
    ts("Latency per Micro-Batch (Seconds)",
       [(f'SELECT run_ts AS time, avg_source_latency_s AS "Average source latency", p95_source_latency_s AS "95th percentile source latency", e2e_latency_s AS "End-to-end (source + load)" '
         f'FROM {SM} WHERE status = \'SUCCESS\' AND $__timeFilter(run_ts) ORDER BY run_ts', "time_series")],
       12, 7, 12, 8, "s", "seconds", 0, None,
       [ov("Average source latency", {"color": fixed(BLUE)}), ov("95th percentile source latency", {"color": fixed(ORANGE)}), ov("End-to-end (source + load)", {"color": fixed(TEAL)})],
       "Source latency = ingestion time minus event time of each reading (from the file). Readings that arrive more than 300 seconds late are flagged as late arrivals.", points=True),
    table("Last 15 Micro-Batches",
          f'SELECT to_char(run_ts, \'YYYY-MM-DD HH24:MI:SS\') AS "Loaded At", {SHORT} AS "Source File", micro_batch_no AS "Batch No", rows_received AS "Received", rows_loaded AS "Loaded", '
          f'rows_malformed AS "Malformed", load_seconds AS "Load (s)", events_per_sec AS "Events/s", avg_source_latency_s AS "Avg Latency (s)", p95_source_latency_s AS "P95 Latency (s)", '
          f'late_events AS "Late Events", status AS "Status" FROM {SM} ORDER BY micro_batch_id DESC LIMIT 15',
          0, 15, 24, 15, {"Load (s)": ("short", 3), "Events/s": ("short", 0), "Avg Latency (s)": ("short", 1), "P95 Latency (s)": ("short", 1)}, "Status",
          {"SUCCESS": "dark-green", "FAILED": "dark-red"}, {"Loaded At": 170, "Source File": 200}),
    bars("Readings Loaded per Source File (Latest 10 Files)",
         f'SELECT {SHORT} AS "File", SUM(rows_loaded) AS "Readings Loaded" FROM (SELECT * FROM {SM} WHERE status = \'SUCCESS\') s GROUP BY source_file ORDER BY MAX(micro_batch_id) DESC LIMIT 10',
         0, 31, 12, 9, color=BLUE, desc="The first file is the real 2023-2025 data (file 07). Every DAG run adds new batch files."),
    bars("Late Arrivals per Source File (Readings Older Than 300 Seconds, Latest 10 Files)",
         f'SELECT {SHORT} AS "File", SUM(late_events) AS "Late Arrivals" FROM (SELECT * FROM {SM} WHERE status = \'SUCCESS\') s GROUP BY source_file ORDER BY MAX(micro_batch_id) DESC LIMIT 10',
         12, 31, 12, 9, color=ORANGE),
    text("Data Governance", "**Assumptions:** one micro-batch = 5,000 readings of one file in event-time order (simulates a polling cycle; there is no live message broker). "
         "Throughput and load time include validation and the bulk COPY into Postgres on this laptop, so absolute numbers depend on the machine. "
         "Late arrival = data latency above 300 seconds (the rule found in the source file).", 0, 40, 24, 3),
]
if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for fn, d in [
        ("10_bi_coldchain.json", dash("bi-coldchain", "BI 7 - Cold Chain Excursions by Warehouse Zone", "Warehouse quality view: temperature excursions of the sensor zones", p7)),
        ("11_bi_transit.json", dash("bi-transit", "BI 8 - Transit and Carrier Performance", "Logistics view: OTIF, freight cost and cargo safety per carrier", p8, time_to="2027-01-31T00:00:00.000Z")),
        ("12_bi_traceability.json", dash("bi-traceability", "BI 9 - End-to-End Lot Traceability", "Quality view: lots traced from plant and carrier to storage zone and alerts", p9)),
        ("16_de_streaming.json", dash("de-streaming", "DE 4 - Streaming Ingestion Monitoring (IoT Micro-Batches)",
                                      "Data engineering view: throughput, latency and malformed rows of the sensor stream", p10, tags=("pharma", "de", "eet", "streaming"),
                                      time_from="now-7d", time_to="now+1h")),
    ]:
        with open(os.path.join(OUT, fn), "w", encoding="utf-8") as f:
            json.dump(d, f, indent=1, ensure_ascii=False)
        print("written", fn, f"({len(d['panels'])} panels)")
