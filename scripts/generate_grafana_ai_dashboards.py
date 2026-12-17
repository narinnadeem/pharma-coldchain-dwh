"""Writes the Phase 4 (AI) dashboards as Grafana provisioning JSON.

  BI 10  Enterprise Inventory 360: Supply, Demand and Stock   (decision-maker: Inventory Planner)            13_bi_inventory360.json
  BI 11  Risk 360: Stock, Expiry and Cold Chain               (decision-maker: Quality / Operations)         14_bi_risk360.json
  BI 12  Warehouse 360 Scorecard and Hospital Service         (decision-maker: Network / Regional Manager)   15_bi_warehouse360.json
  DE 5   Unified Pipeline Observability                       (data engineering: master DAG, SLA, gates, generator)  17_de_unified.json

Same design rules as Milestones 2 to 4: Question & Action box, SQL-generated Key Takeaway, KPI cards with change vs previous refresh,
zero-baseline vertical bars, semantic colours, metric contracts, governance banner. Run from the project root:
    python scripts\\generate_grafana_ai_dashboards.py
"""
import json
import os

from build_ai_bi_layer import TARGETS, METRICS, LIMITS_NOTE

DS = {"type": "grafana-postgresql-datasource", "uid": "warehouse-pg"}
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "grafana", "dashboards")
_id = [700]
HDR = 4
UP, DOWN = "\u25B2", "\u25BC"

GREEN, RED, AMBER, ORANGE, BLUE, GREY, TEAL = "#15803D", "#B91C1C", "#F59E0B", "#EA580C", "#2563EB", "#64748B", "#0F766E"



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



# ---------------------------------------------------------------- AI specifics
NE, SOM, HRM = TARGETS["near_expiry_max_pct"], TARGETS["stockout_max_pct"], TARGETS["high_risk_max_pct"]
SLM, UNF, SDMIN, SDMAX = TARGETS["service_level_min_pct"], TARGETS["unfulfilled_max_pct"], TARGETS["supply_demand_min_pct"], TARGETS["supply_demand_max_pct"]
METRIC_DESC = {m[0]: f"{m[1]} | Grain: {m[2]} | Target: {m[4]} | Exclusions: {m[5]}" for m in METRICS}
RH = "bi.ai_refresh_history"
LATEST = f"(SELECT * FROM {RH} ORDER BY refresh_no DESC LIMIT 1)"
REFRESH = ("SELECT 'AI refresh #' || refresh_no || ' | ' || to_char(refreshed_at, 'YYYY-MM-DD HH24:MI') || ' UTC | Data to ' || "
           f"to_char(data_to, 'YYYY-MM') AS refreshed FROM {RH} ORDER BY refresh_no DESC LIMIT 1")
AM, RT, SS, RM, RB = "bi.ai_monthly", "bi.ai_risk_trend", "bi.ai_stock_status", "bi.ai_risk_matrix", "bi.ai_risk_band_wh"
WSC, MR, GP, SW, HS = "bi.ai_warehouse_scorecard", "bi.ai_medicine_risk_top", "bi.ai_gap_top", "bi.ai_service_by_wh", "bi.ai_hospital_service"
MON = "to_date(year_month || '-01', 'YYYY-MM-DD')::timestamp"


def header(question, decision, takeaway_sql):
    return [text("Purpose & Decision", f"**Q:** {question}  \n**Action:** {decision}", 0, 0, 9, HDR),
            banner_stat("Key Takeaway (Auto-Updated on Refresh)", takeaway_sql, 9, 0, 9, HDR, size=14, bg_color="#1E3A8A"),
            banner_stat("Pipeline Refresh Status", REFRESH, 18, 0, 6, HDR, size=14, bg_color="#0F766E")]


def footer(metric_names, y):
    contracts = " | ".join(f"**{n}**: {METRIC_DESC[n]}" for n in metric_names if n in METRIC_DESC)
    md = f"**Governance & Data Lineage:** {LIMITS_NOTE}  \n**Metric Contracts (hover `(i)` on panels for details):** {contracts}"
    return text("Data Governance & Metric Contracts", md, 0, y, 24, 3)


LIMIT_OV = lambda name, c=RED: ov(name, {"color": fixed(c), "custom.lineStyle": {"fill": "dash", "dash": [8, 6]}, "custom.fillOpacity": 0})

# ================================================================ BI 10  Enterprise inventory 360
t10 = (
    "SELECT 'Last 12 months (to ' || to_char(k.data_to, 'YYYY-MM') || '): supply is ' || ROUND(k.supply_demand_ratio_pct::numeric, 1) || '% of demand (' || "
    f"CASE WHEN k.supply_demand_ratio_pct > {SDMAX} THEN 'over-supplied' WHEN k.supply_demand_ratio_pct < {SDMIN} THEN 'under-supplied' ELSE 'balanced' END || '). Stock value $' || TO_CHAR(k.stock_value_usd, 'FM999,999,999') || "
    f"', of which ' || ROUND(k.near_expiry_pct::numeric, 2) || '% expires within 90 days. ' || ROUND(k.stockout_pct::numeric, 1) || '% of active warehouse-medicine pairs are in stockout. ' || "
    f"COALESCE('Largest surplus: ' || (SELECT medicine_id || ' (+' || TO_CHAR(gap_12m, 'FM999,999,999') || ' packs)' FROM {GP} WHERE direction = 'Surplus' ORDER BY gap_12m DESC LIMIT 1), 'No medicine has a surplus') || "
    f"COALESCE('; largest shortfall: ' || (SELECT medicine_id || ' (' || TO_CHAR(gap_12m, 'FM999,999,999') || ' packs)' FROM {GP} WHERE direction = 'Shortfall' ORDER BY gap_12m LIMIT 1) || '.', '; no medicine has a shortfall.') AS takeaway FROM {LATEST} k"
)
p10 = header(
    "Do we supply what pharmacies and hospitals use, and is the stock healthy and in the right place?",
    "Rebalance stock between warehouses before ordering more, slow production of the medicines with the biggest surplus, and fix the shortfall medicines first.",
    t10,
) + [
    kpi(f"Supply / Demand, Last 12 Months (Target {SDMIN:g}-{SDMAX:g}%)", "supply_demand_ratio_pct", "percent", 1, 0, steps=[(None, RED), (SDMIN, GREEN), (SDMAX + 0.0001, AMBER)], desc=METRIC_DESC["Supply / demand ratio"]),
    kpi("Stock Value, Latest Month (USD)", "stock_value_usd", "currencyUSD", 0, 6, desc=METRIC_DESC["Stock value"]),
    kpi(f"Near-Expiry Share of Stock Value (Limit <= {NE:g}%)", "near_expiry_pct", "percent", 2, 12, steps=[(None, GREEN), (NE + 0.0001, RED)], desc=METRIC_DESC["Near-expiry share of stock value"]),
    kpi(f"Stockout Share of Active Pairs (Limit <= {SOM:g}%)", "stockout_pct", "percent", 1, 18, steps=[(None, GREEN), (SOM + 0.0001, RED)], desc=METRIC_DESC["Stockout share of active pairs"]),
    ts("Supply vs Demand per Month (Packs)",
       [(f'SELECT {MON} AS time, demand_packs AS "Demand (sales + hospital)" FROM {AM} ORDER BY 1', "time_series"),
        (f'SELECT {MON} AS time, supply_packs AS "Supply (received in warehouses)" FROM {AM} ORDER BY 1', "time_series")],
       0, 7, 12, 9, overrides=[ov("Demand (sales + hospital)", {"color": fixed(BLUE)}), ov("Supply (received in warehouses)", {"color": fixed(ORANGE)})],
       axis_label="packs per month", desc=METRIC_DESC["Supply / demand ratio"]),
    ts(f"Near-Expiry Share of Stock Value per Month (%, Limit {NE:g}%)",
       [(f'SELECT {MON} AS time, near_expiry_pct AS "Near-expiry share (%)" FROM {AM} ORDER BY 1', "time_series"),
        (f'SELECT {MON} AS time, {NE} AS "Limit ({NE:g}%)" FROM {AM} ORDER BY 1', "time_series")],
       12, 7, 12, 9, unit="percent", min_=0, overrides=[ov("Near-expiry share (%)", {"color": fixed(TEAL)}), LIMIT_OV(f"Limit ({NE:g}%)")],
       axis_label="% of stock value", desc=METRIC_DESC["Near-expiry share of stock value"]),
    bars("Stock Status of Warehouse x Medicine Pairs by Warehouse (Latest Month)",
         f"SELECT warehouse_id AS \"Warehouse\", COALESCE(SUM(pairs) FILTER (WHERE stock_status = 'Stockout'), 0) AS \"Stockout\", COALESCE(SUM(pairs) FILTER (WHERE stock_status = 'Critical or Low'), 0) AS \"Critical or Low\", "
         f"COALESCE(SUM(pairs) FILTER (WHERE stock_status = 'Healthy'), 0) AS \"Healthy\", COALESCE(SUM(pairs) FILTER (WHERE stock_status = 'Overstock'), 0) AS \"Overstock\" FROM {SS} GROUP BY 1 ORDER BY 1",
         0, 16, 12, 11, legend=True, stacked=True, overrides=[ov("Stockout", {"color": fixed(RED)}), ov("Critical or Low", {"color": fixed(ORANGE)}), ov("Healthy", {"color": fixed(GREEN)}), ov("Overstock", {"color": fixed(AMBER)})],
         desc=METRIC_DESC["Stockout share of active pairs"]),
    table("Largest Supply Gaps, Last 12 Months (5 Shortfalls, 5 Surpluses)",
          f'SELECT direction AS "Direction", medicine_id AS "Medicine", generic_name AS "Name", demand_12m AS "Demand Packs", supply_12m AS "Supply Packs", gap_12m AS "Gap Packs", gap_pct AS "Gap (%)" '
          f"FROM {GP} ORDER BY CASE direction WHEN 'Shortfall' THEN 0 ELSE 1 END, ABS(gap_12m) DESC",
          12, 16, 12, 11, {"Demand Packs": ("short", 0), "Supply Packs": ("short", 0), "Gap Packs": ("short", 0), "Gap (%)": ("percent", 1)}, "Direction",
          {"Shortfall": "dark-red", "Surplus": "dark-orange"}, {"Direction": 100, "Medicine": 90}, desc=METRIC_DESC["Supply / demand ratio"]),
    table("Last 12 Months: Demand, Supply, Stock and Cover",
          f'SELECT year_month AS "Month", demand_packs AS "Demand Packs", supply_packs AS "Supply Packs", supply_demand_ratio_pct AS "Supply / Demand (%)", closing_stock_packs AS "Closing Stock Packs", '
          f'stock_value_usd AS "Stock Value (USD)", near_expiry_pct AS "Near-Expiry (%)", days_of_cover_end AS "Days of Cover" FROM {AM} ORDER BY month_key DESC LIMIT 12',
          0, 27, 24, 14, {"Demand Packs": ("short", 0), "Supply Packs": ("short", 0), "Supply / Demand (%)": ("percent", 1), "Closing Stock Packs": ("short", 0), "Stock Value (USD)": ("currencyUSD", 0),
                          "Near-Expiry (%)": ("percent", 2), "Days of Cover": ("short", 1)}, desc=METRIC_DESC["Days of cover (end of month)"]),
    footer(["Supply / demand ratio", "Stock value", "Near-expiry share of stock value", "Stockout share of active pairs", "Days of cover (end of month)", "Change vs previous refresh"], 41),
]

# ================================================================ BI 11  Risk 360
t11 = (
    "SELECT 'Latest month: ' || ROUND(k.high_risk_pct::numeric, 1) || '% of ' || k.pairs_active || ' active warehouse-medicine pairs are High risk (' || "
    f"CASE WHEN k.high_risk_pct <= {HRM} THEN 'within' ELSE 'above' END || ' the {HRM:g}% limit); average risk score ' || ROUND(k.avg_risk_score::numeric, 2) || '. ' || "
    f"CASE WHEN COALESCE((SELECT MAX(high_risk_pairs) FROM {WSC}), 0) = 0 THEN 'No warehouse has a High-risk pair (most pairs are Medium)' ELSE 'Highest risk: ' || (SELECT warehouse_id || ' (' || high_risk_pairs || ' high-risk pairs)' FROM {WSC} ORDER BY high_risk_pairs DESC, warehouse_id LIMIT 1) END || '. Cold chain: ' || k.confirmed_lots_12m || "
    "' lots with a confirmed alert in the 12 months to ' || COALESCE(to_char(k.cold_chain_to, 'YYYY-MM'), 'n/a') || ' (' || ROUND(k.confirmed_alert_pct_12m::numeric, 1) || '% of lots started); months after that have no sensor data.' AS takeaway "
    f"FROM {LATEST} k"
)
HEAT11 = [(None, "#14532D"), (1, "#B45309"), (11, "#B91C1C")]
p11 = header(
    "Which warehouse-medicine pairs combine stock, expiry and cold chain risk, and where do we act first?",
    "Move or discount near-expiry stock first, replenish the stockout pairs, quarantine lots with a confirmed alert, and close the sensor gaps in zones without their own logger.",
    t11,
) + [
    kpi(f"High-Risk Share of Active Pairs (Limit <= {HRM:g}%)", "high_risk_pct", "percent", 1, 0, steps=[(None, GREEN), (HRM + 0.0001, RED)], desc=METRIC_DESC["High-risk share of active pairs"]),
    kpi("Average Risk Score (0 to 10)", "avg_risk_score", "short", 2, 6, desc=METRIC_DESC["High-risk share of active pairs"]),
    kpi("Lots With a Confirmed Alert, Sensor Window (% of Lots Started)", "confirmed_alert_pct_12m", "percent", 1, 12, base_color="#B45309", desc=METRIC_DESC["Lots with a confirmed alert"]),
    kpi(f"Near-Expiry Share of Stock Value (Limit <= {NE:g}%)", "near_expiry_pct", "percent", 2, 18, steps=[(None, GREEN), (NE + 0.0001, RED)], desc=METRIC_DESC["Near-expiry share of stock value"]),
    ts(f"High-Risk Share of Active Pairs per Month (%, Limit {HRM:g}%)",
       [(f'SELECT {MON} AS time, high_risk_pct AS "High-risk share (%)" FROM {RT} WHERE pairs_active > 0 ORDER BY 1', "time_series"),
        (f'SELECT {MON} AS time, {HRM} AS "Limit ({HRM:g}%)" FROM {RT} WHERE pairs_active > 0 ORDER BY 1', "time_series")],
       0, 7, 12, 9, unit="percent", min_=0, overrides=[ov("High-risk share (%)", {"color": fixed(RED)}), LIMIT_OV(f"Limit ({HRM:g}%)", GREY)], axis_label="% of active pairs",
       desc=METRIC_DESC["High-risk share of active pairs"]),
    bars("Risk Band of Active Pairs by Warehouse (Latest Month)",
         f"SELECT warehouse_id AS \"Warehouse\", COALESCE(SUM(pairs) FILTER (WHERE risk_band = 'High'), 0) AS \"High\", COALESCE(SUM(pairs) FILTER (WHERE risk_band = 'Medium'), 0) AS \"Medium\", "
         f"COALESCE(SUM(pairs) FILTER (WHERE risk_band = 'Low'), 0) AS \"Low\" FROM {RB} GROUP BY 1 ORDER BY 1",
         12, 7, 12, 9, legend=True, stacked=True, overrides=[ov("High", {"color": fixed(RED)}), ov("Medium", {"color": fixed(AMBER)}), ov("Low", {"color": fixed(GREEN)})], desc=METRIC_DESC["High-risk share of active pairs"]),
    table("Risk Matrix: Stock Status x Cold Chain Risk (Pairs, Latest Month)",
          f"SELECT stock_status AS \"Stock Status\", COALESCE(SUM(pairs) FILTER (WHERE cold_chain_risk = 'Confirmed alert'), 0) AS \"Confirmed alert\", "
          f"COALESCE(SUM(pairs) FILTER (WHERE cold_chain_risk = 'Possible exposure'), 0) AS \"Possible exposure\", COALESCE(SUM(pairs) FILTER (WHERE cold_chain_risk = 'Clean'), 0) AS \"Clean\", "
          f"COALESCE(SUM(pairs) FILTER (WHERE cold_chain_risk = 'No sensor data'), 0) AS \"No sensor data\", SUM(pairs) AS \"All\" FROM {RM} GROUP BY 1 "
          f"ORDER BY CASE stock_status WHEN 'Stockout' THEN 0 WHEN 'Critical or Low' THEN 1 WHEN 'Overstock' THEN 2 ELSE 3 END",
          0, 16, 24, 7, {"Confirmed alert": ("short", 0), "Possible exposure": ("short", 0), "Clean": ("short", 0), "No sensor data": ("short", 0), "All": ("short", 0)},
          cell_colors={"Confirmed alert": HEAT11, "Possible exposure": HEAT11}, desc="Counts of warehouse x medicine pairs in the latest month. 'No sensor data' = the month has no sensor readings yet (not the same as Clean)."),
    table("Top 15 Medicines by Risk Score (Latest Month)",
          f'SELECT medicine_id AS "Medicine", generic_name AS "Name", risk_score AS "Risk Score", risk_band AS "Risk Band", stock_status AS "Stock", supply_balance AS "Supply Balance", cold_chain_risk AS "Cold Chain", '
          f'expiry_risk AS "Expiry", demand_packs AS "Demand Packs", closing_stock_packs AS "Stock Packs", days_of_cover_end AS "Days of Cover" FROM {MR} ORDER BY risk_score DESC, demand_packs DESC',
          0, 23, 24, 17, {"Risk Score": ("short", 0), "Demand Packs": ("short", 0), "Stock Packs": ("short", 0), "Days of Cover": ("short", 1)}, "Risk Band",
          {"High": "dark-red", "Medium": "dark-orange", "Low": "dark-green"}, {"Medicine": 90}, desc=METRIC_DESC["High-risk share of active pairs"]),
    footer(["High-risk share of active pairs", "Lots with a confirmed alert", "Near-expiry share of stock value", "Change vs previous refresh"], 40),
]

# ================================================================ BI 12  Warehouse 360 and hospital service
t12 = (
    "SELECT 'Last 12 months (to ' || to_char(k.data_to, 'YYYY-MM') || '): hospital service level ' || ROUND(k.service_level_pct_12m::numeric, 1) || '% (' || "
    f"CASE WHEN k.service_level_pct_12m >= {SLM} THEN 'on target' ELSE 'below the {SLM:g}% target' END || '), unfulfilled demand ' || ROUND(k.unfulfilled_pct_12m::numeric, 1) || '% (' || "
    f"CASE WHEN k.unfulfilled_pct_12m <= {UNF} THEN 'within' ELSE 'above' END || ' the {UNF:g}% limit). Weakest serving warehouse: ' || "
    f"COALESCE((SELECT warehouse_id || ' (' || ROUND(unfulfilled_pct::numeric, 1) || '% unfulfilled)' FROM {SW} WHERE unfulfilled_pct IS NOT NULL ORDER BY unfulfilled_pct DESC, warehouse_id LIMIT 1), 'n/a') || '; high-risk share: ' || "
    f"CASE WHEN COALESCE((SELECT MAX(high_risk_pct) FROM {WSC}), 0) = 0 THEN 'no warehouse has a High-risk pair' ELSE (SELECT warehouse_id || ' (' || ROUND(high_risk_pct::numeric, 1) || '%)' FROM {WSC} WHERE high_risk_pct IS NOT NULL ORDER BY high_risk_pct DESC, warehouse_id LIMIT 1) END || '.' AS takeaway FROM {LATEST} k"
)
p12 = header(
    "Which warehouse of the network performs worst on stock, flow, expiry, cold chain and hospital service?",
    "Fix the warehouse with the highest high-risk share first, rebalance stock toward warehouses whose hospitals have unfulfilled demand, and review the hospital-to-warehouse assignment where service is weak.",
    t12,
) + [
    kpi(f"Hospital Service Level, 12 Months (Target >= {SLM:g}%)", "service_level_pct_12m", "percent", 1, 0, steps=[(None, RED), (SLM, GREEN)], desc=METRIC_DESC["Hospital service level"]),
    kpi(f"Unfulfilled Hospital Demand (Limit <= {UNF:g}%)", "unfulfilled_pct_12m", "percent", 1, 6, steps=[(None, GREEN), (UNF + 0.0001, RED)], desc=METRIC_DESC["Unfulfilled hospital demand"]),
    kpi(f"High-Risk Share of Active Pairs (Limit <= {HRM:g}%)", "high_risk_pct", "percent", 1, 12, steps=[(None, GREEN), (HRM + 0.0001, RED)], desc=METRIC_DESC["High-risk share of active pairs"]),
    kpi("Lots With a Confirmed Alert, Sensor Window (Count)", "confirmed_lots_12m", "short", 0, 18, base_color="#B45309", desc=METRIC_DESC["Lots with a confirmed alert"]),
    table("Warehouse Scorecard (Stock and Risk: Latest Month; Flow, Service and Lots: Last 12 Months)",
          f'SELECT warehouse_id AS "Warehouse", city AS "City", state AS "State", stock_value_usd AS "Stock Value (USD)", near_expiry_pct AS "Near-Expiry (%)", pairs_active AS "Active Pairs", stockout_pairs AS "Stockout Pairs", '
          f'overstock_pairs AS "Overstock Pairs", flow_ratio_pct AS "Inbound / Outbound (%)", unfulfilled_pct AS "Unfulfilled (%)", lots_confirmed_12m AS "Confirmed Alert Lots", high_risk_pct AS "High Risk (%)", status AS "Status" '
          f"FROM {WSC} ORDER BY warehouse_id",
          0, 7, 24, 9, {"Stock Value (USD)": ("currencyUSD", 0), "Near-Expiry (%)": ("percent", 2), "Inbound / Outbound (%)": ("percent", 1), "Unfulfilled (%)": ("percent", 2), "High Risk (%)": ("percent", 1)},
          "Status", None, {"Warehouse": 90, "City": 110, "State": 60}, desc="Status compares the high-risk share of active pairs with its limit."),
    bars(f"Unfulfilled Hospital Demand by Serving Warehouse (%, Limit {UNF:g}%)",
         f'SELECT warehouse_id AS "Warehouse", unfulfilled_pct AS "Unfulfilled (%)" FROM {SW} ORDER BY warehouse_id', 0, 16, 12, 9, unit="percent", dec=2, steps=[(None, GREEN), (UNF + 0.0001, RED)],
         desc=METRIC_DESC["Unfulfilled hospital demand"]),
    ts(f"Hospital Service Level per Month (%, Target {SLM:g}%)",
       [(f'SELECT {MON} AS time, service_level_pct AS "Service level (%)" FROM {AM} WHERE service_level_pct IS NOT NULL ORDER BY 1', "time_series"),
        (f'SELECT {MON} AS time, {SLM} AS "Target ({SLM:g}%)" FROM {AM} WHERE service_level_pct IS NOT NULL ORDER BY 1', "time_series")],
       12, 16, 12, 9, unit="percent", overrides=[ov("Service level (%)", {"color": fixed(BLUE)}), LIMIT_OV(f"Target ({SLM:g}%)", GREEN)], axis_label="average service level",
       desc=METRIC_DESC["Hospital service level"]),
    table("Hospitals: Demand, Unfulfilled Packs and Serving Warehouse (Last 12 Months)",
          f'SELECT hospital_id AS "Hospital", hospital_name AS "Name", state AS "State", serving_warehouse AS "Serving Warehouse", link_rule AS "Link Rule", consumed_12m AS "Consumed Packs", unfulfilled_12m AS "Unfulfilled Packs", '
          f'unfulfilled_pct AS "Unfulfilled (%)", avg_service_level_pct AS "Service Level (%)" FROM {HS} ORDER BY unfulfilled_pct DESC NULLS LAST, hospital_id',
          0, 25, 24, 14, {"Consumed Packs": ("short", 0), "Unfulfilled Packs": ("short", 0), "Unfulfilled (%)": ("percent", 2), "Service Level (%)": ("percent", 1)},
          col_widths={"Hospital": 90, "State": 60, "Serving Warehouse": 130, "Link Rule": 120}, desc="Hospitals are served by the warehouse of the same state, else of the same census region (assumption: the data has no hospital-to-warehouse link)."),
    footer(["Hospital service level", "Unfulfilled hospital demand", "High-risk share of active pairs", "Lots with a confirmed alert", "Change vs previous refresh"], 39),
]

# ================================================================ DE 5  Unified pipeline observability
SLA_T, GATE_T, GEN_S, GEN_L, STG_M, PMB = "staging.sla_monitoring", "staging.gate_log", "staging.generator_status", "staging.generator_log", "staging.metrics_storage", "staging.pipeline_metrics_batch"
LASTRUN = f"(SELECT run_id FROM {SLA_T} ORDER BY id DESC LIMIT 1)"
DATASET = ("CASE WHEN source_file ~ '(05_|incremental_sales)' THEN 'SDI 05 pharmacy sales' WHEN source_file ~ '(06_|incremental_hosp)' THEN 'SDI 06 hospital demand' WHEN source_file ~ '(02_|incremental_mfg)' THEN 'IER 02 manufacturing' "
           "WHEN source_file ~ '(03_|incremental_ship)' THEN 'IER 03 delivery' WHEN source_file ~ '(04_|incremental_wh)' THEN 'IER 04 warehouse snapshot' WHEN source_file ~ '(07_|incremental_iot)' THEN 'EET 07 IoT readings' ELSE 'SDI 01 master data' END")
p13 = [
    text("What This Dashboard Shows", "**One view of the whole platform.** The master DAG `master_ai_pipeline` runs the generator, the three marts (SDI, IER, EET) and the AI mart. "
         "Every task is timed against an **SLA budget** (MET / BREACHED / FAILED). **Cross-mart gates** wait until a mart has exactly the rows of its staging table. "
         "The **multi-threaded generator** (sales + hospital, Phase 2 files, IoT) reports its threads here. Row counts and ingestion come from the metric tables of Milestones 2 to 4.", 0, 0, 16, 4),
    banner_stat("Last Master Run", f"SELECT 'Run ' || COALESCE((SELECT to_char(MIN(started_at), 'MM-DD HH24:MI') FROM {SLA_T} WHERE run_id = {LASTRUN}), 'none yet') || ' UTC | ' || "
                f"COALESCE((SELECT COUNT(*) FROM {SLA_T} WHERE run_id = {LASTRUN}), 0) || ' tasks | ' || COALESCE((SELECT ROUND(SUM(duration_s)::numeric, 1) FROM {SLA_T} WHERE run_id = {LASTRUN}), 0) || ' s of task time' AS last_run", 16, 0, 8, 4, size=14, bg_color="#0F766E"),
    stat("Master Runs Monitored (All Time)", f"SELECT COUNT(DISTINCT run_id) FROM {SLA_T}", 0, 4, 6),
    stat("SLA Met, Last Run (%)", f"SELECT COALESCE(ROUND(100.0 * COUNT(*) FILTER (WHERE status = 'MET') / NULLIF(COUNT(*), 0), 1), 0) FROM {SLA_T} WHERE run_id = {LASTRUN}", 6, 4, 6, unit="percent", dec=1,
         steps=[(None, RED), (90, AMBER), (100, GREEN)], desc="Tasks of the last master run that finished within their SLA budget / monitored tasks x 100. A breach is a warning, not a failure."),
    stat("Failed Task Attempts (All Time)", f"SELECT COUNT(*) FROM {SLA_T} WHERE status = 'FAILED'", 12, 4, 6, steps=[(None, GREEN), (1, RED)], desc="Attempts that raised an error. The task retry policy decides whether the run recovers."),
    stat("Generator Errors (All Time)", f"SELECT COALESCE(SUM(errors_total), 0) FROM {GEN_S}", 18, 4, 6, steps=[(None, GREEN), (1, RED)]),
    table("SLA Monitoring: Last Master Run",
          f'SELECT task_id AS "Task", mart AS "Mart", try_number AS "Try", to_char(started_at, \'HH24:MI:SS\') AS "Started", duration_s AS "Duration (s)", sla_s AS "SLA Budget (s)", status AS "Status" '
          f"FROM {SLA_T} WHERE run_id = {LASTRUN} ORDER BY id",
          0, 7, 14, 17, {"Duration (s)": ("short", 1), "SLA Budget (s)": ("short", 0)}, "Status", {"MET": "dark-green", "BREACHED": "dark-orange", "FAILED": "dark-red"}, {"Task": 200, "Mart": 80, "Try": 50, "Started": 90},
          desc="Budgets are about twice the usual duration of the phase DAGs on this laptop (assumption). Hard limits are the execution_timeout and retry policy of each task class."),
    bars("Task Time vs SLA Budget by Mart (Last Master Run, Seconds)",
         f'SELECT mart AS "Mart", ROUND(SUM(duration_s)::numeric, 1) AS "Duration", ROUND(SUM(sla_s)::numeric, 0) AS "SLA budget" FROM {SLA_T} WHERE run_id = {LASTRUN} GROUP BY mart ORDER BY MIN(id)',
         14, 7, 10, 9, legend=True, overrides=[ov("Duration", {"color": fixed(BLUE)}), ov("SLA budget", {"color": fixed(GREY)})]),
    ts("Total Task Time per Master Run (Seconds)",
       [(f'SELECT MIN(started_at) AS time, ROUND(SUM(duration_s)::numeric, 1) AS "Task time (s)" FROM {SLA_T} GROUP BY run_id ORDER BY 1', "time_series")], 14, 16, 10, 8, points=True, axis_label="seconds"),
    table("Cross-Mart Gates: Latest 12 Checks",
          f'SELECT to_char(checked_at, \'MM-DD HH24:MI:SS\') AS "Checked", gate AS "Gate", CASE WHEN ready THEN \'READY\' ELSE \'WAITING\' END AS "State", detail AS "Detail" FROM {GATE_T} ORDER BY id DESC LIMIT 12',
          0, 24, 14, 14, status_col="State", status_map={"READY": "dark-green", "WAITING": "dark-orange"}, col_widths={"Checked": 130, "Gate": 60, "State": 90},
          desc="A gate is READY when each fact table of the mart has exactly the rows of its staging table in the latest metrics snapshot (and the snapshot is newer than the run start in a full run)."),
    table("Multi-Threaded Generator: Worker Threads",
          f'SELECT stream AS "Stream", thread_name AS "Thread", state AS "State", last_cycle AS "Last Cycle", files_total AS "Files", rows_total AS "Rows", errors_total AS "Errors", '
          f"COALESCE(EXTRACT(EPOCH FROM ((now() AT TIME ZONE 'UTC') - heartbeat_at))::int, 0) AS \"Heartbeat Age (s)\" FROM {GEN_S} ORDER BY stream",
          14, 24, 10, 6, {"Rows": ("short", 0), "Files": ("short", 0), "Heartbeat Age (s)": ("short", 0)}, desc="sdi = sales + hospital demand, ier = manufacturing + delivery + warehouse snapshots, eet = IoT readings (waits for ier of the same cycle)."),
    bars("Rows Generated per Stream (All Cycles)", f'SELECT stream AS "Stream", COALESCE(SUM(new_rows), 0) AS "Rows" FROM {GEN_L} WHERE status = \'SUCCESS\' GROUP BY stream ORDER BY stream', 14, 30, 10, 8, color=BLUE),
    table("Last Ingestion per Dataset (All Phases)",
          f'SELECT {DATASET} AS "Dataset", COUNT(*) AS "Loads", SUM(rows_processed) AS "Rows", COUNT(*) FILTER (WHERE status <> \'SUCCESS\') AS "Failed", to_char(MAX(created_at), \'YYYY-MM-DD HH24:MI\') AS "Last Load" '
          f"FROM {PMB} GROUP BY 1 ORDER BY 1", 0, 38, 12, 11, {"Rows": ("short", 0)}, desc="Same source as DE 1."),
    table("Mart Row Counts (Latest Metrics Snapshot)",
          f"SELECT table_name AS \"Fact Table\", row_count AS \"Rows\" FROM {STG_M} WHERE snapshot_ts = (SELECT MAX(snapshot_ts) FROM {STG_M}) AND layer = 'mart' AND table_name LIKE 'Fact\\_%' ORDER BY row_count DESC",
          12, 38, 12, 11, {"Rows": ("short", 0)}, desc="Facts of all four phases, written by collect_metrics.py after every DAG run."),
    text("Data Governance", "**Assumptions:** SLA budgets, retry delays and the readiness rule of the gates are our assumptions (see the report). A SLA breach is shown, not raised. The generator simulates 24/7 operations: "
         "one cycle adds one new 30-day business period per stream, so a short real interval stands for a continuous flow. Tables: `staging.sla_monitoring`, `staging.gate_log`, `staging.generator_status`, `staging.generator_log`.", 0, 49, 24, 3),
]

if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for fn, d in [
        ("13_bi_inventory360.json", dash("bi-inventory360", "BI 10 - Enterprise Inventory 360: Supply, Demand and Stock", "Inventory planner view across the SDI, IER and EET marts", p10, tags=("pharma", "bi", "ai"), time_to="2028-12-31T00:00:00.000Z")),
        ("14_bi_risk360.json", dash("bi-risk360", "BI 11 - Risk 360: Stock, Expiry and Cold Chain", "Quality and operations view: where stock, expiry and cold chain risk meet", p11, tags=("pharma", "bi", "ai"), time_to="2028-12-31T00:00:00.000Z")),
        ("15_bi_warehouse360.json", dash("bi-warehouse360", "BI 12 - Warehouse 360 Scorecard and Hospital Service", "Network view: warehouse performance and hospital service", p12, tags=("pharma", "bi", "ai"), time_to="2028-12-31T00:00:00.000Z")),
        ("17_de_unified.json", dash("de-unified", "DE 5 - Unified Pipeline Observability (Master DAG, SLA, Gates, Generator)", "Data engineering view of the whole platform", p13,
                                    tags=("pharma", "de", "ai", "master"), time_from="now-7d", time_to="now+1h")),
    ]:
        with open(os.path.join(OUT, fn), "w", encoding="utf-8") as f:
            json.dump(d, f, indent=1, ensure_ascii=False)
        print("written", fn, f"({len(d['panels'])} panels)")
