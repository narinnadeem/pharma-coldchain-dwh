"""Writes the 3 Phase 2 (IER) BI dashboards as Grafana provisioning JSON.

  BI 4  Stockout vs Overstock monitoring        (decision-maker: Inventory Planner)
  BI 5  Near-Expiry Risk Matrix                 (decision-maker: Warehouse Quality and Waste Manager)
  BI 6  FEFO Compliance Score per Warehouse     (decision-maker: Warehouse Operations Manager)

Same design rules as the Milestone 2 dashboards: a Question & Action box, a live SQL-generated Key Takeaway banner,
four KPI cards with change vs previous refresh, honest zero-baseline bars, semantic colours, metric contracts in
panel tooltips and a governance banner at the bottom.

Self-contained on purpose (the Milestone 2 generator rewrites BI 1-3 when imported).
Run from the project root:  python scripts\\generate_grafana_ier_dashboards.py
"""
import json
import os

from build_ier_bi_layer import TARGETS, METRICS, LIMITS_NOTE

DS = {"type": "grafana-postgresql-datasource", "uid": "warehouse-pg"}
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "grafana", "dashboards")
_id = [200]
HDR = 4          # header row height (rows)
UP, DOWN = "\u25B2", "\u25BC"

SMAX, OMAX = TARGETS["stockout_max_pct"], TARGETS["overstock_max_pct"]
NMAX, FMIN, UMAX = TARGETS["near_expiry_90d_max_pct"], TARGETS["fefo_min_pct"], TARGETS["utilisation_max_pct"]
GREEN, RED, AMBER, ORANGE, BLUE, GREY = "#15803D", "#B91C1C", "#F59E0B", "#EA580C", "#2563EB", "#64748B"
STATUS_COLORS = {"Stockout": RED, "Critical": ORANGE, "Low": AMBER, "Healthy": GREEN, "Overstock": BLUE}
BUCKET_COLORS = {"0-30 days": RED, "31-60 days": ORANGE, "61-90 days": AMBER, "91-180 days": GREY}
NEAR3 = "('0-30 days','31-60 days','61-90 days')"

METRIC_DESC = {m[0]: f"{m[1]} | Grain: {m[2]} | Target: {m[4]} | Exclusions: {m[5]}" for m in METRICS}
RH = "bi.ier_refresh_history"
LATEST = f"(SELECT * FROM {RH} ORDER BY refresh_no DESC LIMIT 1)"
REFRESH = ("SELECT 'Refresh #' || refresh_no || ' | ' || to_char(refreshed_at, 'YYYY-MM-DD HH24:MI') || ' UTC | Data to ' || "
           f"to_char(data_to, 'YYYY-MM-DD') AS refreshed FROM {RH} ORDER BY refresh_no DESC LIMIT 1")


# ---------------------------------------------------------------- building blocks (same look as Milestone 2)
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


def ts(title, targets, x, y, w, h, unit="short", axis_label=None, min_=None, max_=None, overrides=None, desc="", fill=16):
    custom = {"drawStyle": "line", "lineInterpolation": "smooth", "lineWidth": 2.5, "showPoints": "never", "pointSize": 4,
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


def bargauge(title, sql, x, y, w, h, unit="short", dec=0, min_=0, max_=None, color=BLUE, steps=None, desc=""):
    """Horizontal bar gauge with an explicit zero baseline (min=0). With steps: colour by threshold (green ok / red breached)."""
    defaults = {"unit": unit, "decimals": dec, "min": min_, "color": {"mode": "thresholds"} if steps else fixed(color)}
    if steps:
        defaults["thresholds"] = thresh_steps(steps)
    if max_ is not None:
        defaults["max"] = max_
    return _panel("bargauge", title, x, y, w, h, [(sql, "table")], defaults,
                  {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": True}, "orientation": "horizontal",
                   "displayMode": "gradient", "valueMode": "color", "namePlacement": "left", "showUnfilled": True,
                   "minVizWidth": 8, "minVizHeight": 14, "text": {"valueSize": 13, "titleSize": 13}}, desc=desc)


def bars(title, sql, x, y, w, h, horizontal=False, unit="short", dec=None, overrides=None, legend=False, stacked=False, color=BLUE, desc="",
         steps=None, max_=None, hide_axis=False):
    d = {"unit": unit, "min": 0, "color": fixed(color), "custom": {"fillOpacity": 88, "gradientMode": "none"}}
    if hide_axis:                                   # value labels sit on the bars; axis ticks would only crowd the chart
        d["custom"]["axisPlacement"] = "hidden"
    if steps:                                       # colour each bar by threshold (green ok / red breached)
        d["color"] = {"mode": "thresholds"}
        d["thresholds"] = thresh_steps(steps)
    if max_ is not None:
        d["max"] = max_
    if dec is not None:
        d["decimals"] = dec
    return _panel("barchart", title, x, y, w, h, [(sql, "table")], d,
                  {"orientation": "horizontal" if horizontal else "vertical", "showValue": "auto" if stacked else "always",
                   "stacking": "normal" if stacked else "none", "legend": {"showLegend": legend, "displayMode": "list", "placement": "bottom"},
                   "tooltip": {"mode": "single"}, "barWidth": 0.65, "groupWidth": 0.7, "xTickLabelRotation": 0}, overrides, desc)


STATUS_MAP_DEFAULT = {f"{UP} On target": "dark-green", f"{DOWN} Below target": "dark-red",
                      f"{UP} Within limit": "dark-green", f"{DOWN} Above limit": "dark-red"}


def table(title, sql, x, y, w, h, units=None, status_col=None, status_map=None, col_widths=None, cell_colors=None, desc=""):
    ovs = [ov(c, {"unit": u, "decimals": dec}) for c, (u, dec) in (units or {}).items()]
    for c, cw in (col_widths or {}).items():
        ovs.append(ov(c, {"custom.width": cw}))
    for c, steps in (cell_colors or {}).items():            # coloured cells (risk matrix)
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


def dash(uid, title, desc, panels):
    return {"uid": uid, "title": title, "description": desc, "tags": ["pharma", "bi", "ier"], "timezone": "browser", "schemaVersion": 39,
            "version": 1, "refresh": "10s", "time": {"from": "2022-12-01T00:00:00.000Z", "to": "now+1y"}, "editable": True,
            "graphTooltip": 1, "panels": panels, "templating": {"list": []}, "annotations": {"list": []}}


def header(question, decision, takeaway_sql):
    return [text("Purpose & Decision", f"**Q:** {question}  \n**Action:** {decision}", 0, 0, 9, HDR),
            banner_stat("Key Takeaway (Auto-Updated on Refresh)", takeaway_sql, 9, 0, 9, HDR, size=14, bg_color="#1E3A8A"),
            banner_stat("Pipeline Refresh Status", REFRESH, 18, 0, 6, HDR, size=14, bg_color="#0F766E")]


def footer(metric_names, y):
    contracts = " | ".join(f"**{n}**: {METRIC_DESC[n]}" for n in metric_names if n in METRIC_DESC)
    md = f"**Governance & Data Lineage:** {LIMITS_NOTE}  \n**Metric Contracts (hover `(i)` on panels for details):** {contracts}"
    return text("Data Governance & Metric Contracts", md, 0, y, 24, 3)


# ================================================================ BI 4  Stockout vs Overstock
SS, ST, UM = "bi.ier_stock_status", "bi.ier_status_trend", "bi.ier_utilisation_monthly"
UTIL_LATEST = f"SELECT * FROM {UM} WHERE month = (SELECT MAX(month) FROM {UM})"
t4 = (
    f"SELECT k.stockout_pairs || ' of ' || k.active_pairs || ' active medicine-warehouse pairs are in Stockout (' || ROUND(k.stockout_pct,1) || '%, ' || "
    f"CASE WHEN k.stockout_pct <= {SMAX} THEN 'within' ELSE 'above' END || ' the {SMAX:g}% limit) while ' || ROUND(k.overstock_pct,1) || '% are in Overstock (' || "
    f"CASE WHEN k.overstock_pct <= {OMAX} THEN 'within' ELSE 'above' END || ' the {OMAX:g}% limit). ' || "
    f"CASE WHEN k.stockout_pct > {SMAX} AND k.overstock_pct > {OMAX} THEN 'Shortage and surplus exist at the same time: stock is in the wrong place. ' ELSE '' END || 'Most stockouts: ' || "
    f"COALESCE((SELECT warehouse_id || ' (' || COUNT(*) || ')' FROM {SS} WHERE cover_status = 'Stockout' GROUP BY warehouse_id "
    f"ORDER BY COUNT(*) DESC, warehouse_id LIMIT 1), 'none') || '.' AS takeaway FROM {LATEST} k"
)
status_cols = ", ".join(f"COUNT(*) FILTER (WHERE cover_status = '{s}') AS \"{s}\"" for s in STATUS_COLORS)
SC = ("COUNT(*) FILTER (WHERE cover_status <> 'Inactive') AS active, " +
      ", ".join(f"COUNT(*) FILTER (WHERE cover_status = '{s}') AS {s.lower()[:2]}" for s in STATUS_COLORS))
p4 = header(
    "Which warehouses are running out of medicines, and where are we holding too much stock?",
    "Replenish Stockout and Critical medicines first, pause replenishment for Overstock pairs, and move stock between warehouses before ordering more.",
    t4,
) + [
    kpi(f"Stockout Share (Limit <= {SMAX:g}%)", "stockout_pct", "percent", 1, 0, steps=[(None, GREEN), (SMAX + 0.01, RED)], desc=METRIC_DESC["Stockout share"]),
    kpi(f"Overstock Share (Limit <= {OMAX:g}%)", "overstock_pct", "percent", 1, 6, steps=[(None, GREEN), (OMAX + 0.01, RED)], desc=METRIC_DESC["Overstock share"]),
    kpi("Stockout + Critical Pairs (Count)", "at_risk_pairs", "short", 0, 12, base_color="#B45309", desc=METRIC_DESC["Stock status bands"]),
    kpi(f"Peak Warehouse Utilisation (Limit <= {UMAX:g}%)", "max_utilisation_pct", "percent", 1, 18, steps=[(None, GREEN), (UMAX + 0.01, RED)],
        desc=METRIC_DESC["Warehouse utilisation"]),
    bars("Stock Status by Warehouse (Active Medicine-Warehouse Pairs, Latest Day)",
         f'SELECT warehouse_id AS "Warehouse", {status_cols} FROM {SS} WHERE cover_status <> \'Inactive\' GROUP BY 1 ORDER BY 1',
         0, 6, 12, 8, legend=True, stacked=True, overrides=[ov(s, {"color": fixed(c)}) for s, c in STATUS_COLORS.items()],
         desc=METRIC_DESC["Stock status bands"]),
    ts(f"Monthly Stockout and Overstock Share vs Limits ({SMAX:g}% / {OMAX:g}%)",
       [(f'SELECT month::timestamp AS time, ROUND(100.0*SUM(pairs) FILTER (WHERE cover_status = \'Stockout\')/NULLIF(SUM(pairs) FILTER (WHERE cover_status <> \'Inactive\'),0),2) AS "Stockout Share (%)" FROM {ST} GROUP BY 1 HAVING SUM(pairs) FILTER (WHERE cover_status <> \'Inactive\') >= 20 ORDER BY 1', "time_series"),
        (f'SELECT month::timestamp AS time, ROUND(100.0*SUM(pairs) FILTER (WHERE cover_status = \'Overstock\')/NULLIF(SUM(pairs) FILTER (WHERE cover_status <> \'Inactive\'),0),2) AS "Overstock Share (%)" FROM {ST} GROUP BY 1 HAVING SUM(pairs) FILTER (WHERE cover_status <> \'Inactive\') >= 20 ORDER BY 1', "time_series"),
        (f'SELECT month::timestamp AS time, {SMAX} AS "Stockout Limit ({SMAX:g}%)" FROM (SELECT month FROM {ST} GROUP BY month HAVING SUM(pairs) FILTER (WHERE cover_status <> \'Inactive\') >= 20) m ORDER BY 1', "time_series"),
        (f'SELECT month::timestamp AS time, {OMAX} AS "Overstock Limit ({OMAX:g}%)" FROM (SELECT month FROM {ST} GROUP BY month HAVING SUM(pairs) FILTER (WHERE cover_status <> \'Inactive\') >= 20) m ORDER BY 1', "time_series")],
       12, 6, 12, 8, "percent", "% of active pairs (month-end)", 0, None,
       [ov("Stockout Share (%)", {"color": fixed(RED), "custom.fillOpacity": 18}), ov("Overstock Share (%)", {"color": fixed(BLUE), "custom.fillOpacity": 18}),
        ov(f"Stockout Limit ({SMAX:g}%)", {"color": fixed(RED), "custom.lineStyle": {"fill": "dash", "dash": [8, 6]}, "custom.fillOpacity": 0}),
        ov(f"Overstock Limit ({OMAX:g}%)", {"color": fixed(BLUE), "custom.lineStyle": {"fill": "dash", "dash": [8, 6]}, "custom.fillOpacity": 0})],
       "Solid = share of active pairs at month-end; dashed = assumed limits. Months with fewer than 20 active pairs (the ramp-up of the source file) are hidden because their shares are not comparable."),
    bars("Warehouse Utilisation (Stock / Capacity, Latest Month-End, Zero-Baseline)",
         f'SELECT warehouse_id AS "Warehouse", utilisation_pct AS "Utilisation (%)" FROM ({UTIL_LATEST}) x ORDER BY warehouse_id',
         0, 14, 8, 8, horizontal=False, unit="percent", dec=1, steps=[(None, GREEN), (UMAX + 0.01, RED)], max_=100,
         desc=METRIC_DESC["Warehouse utilisation"] + " | Green = within the limit, red = above it. Bars start at zero; the scale ends at 100%."),
    table("Priority Replenishment: Stockout and Critical Pairs (Top 10 by Daily Demand)",
          f'SELECT warehouse_id AS "Warehouse", generic_name AS "Medicine", cold_chain_flag AS "Cold Chain", stock_packs AS "Stock (Packs)", '
          f'avg_daily_shipped_packs AS "Avg Daily Shipped", days_of_cover AS "Days of Cover", safety_stock_days AS "Safety Stock (Days)", '
          f'cover_status AS "Status" FROM {SS} WHERE cover_status IN (\'Stockout\',\'Critical\') '
          f'ORDER BY CASE cover_status WHEN \'Stockout\' THEN 0 ELSE 1 END, avg_daily_shipped_packs DESC LIMIT 10',
          8, 14, 16, 8, {"Days of Cover": ("short", 1), "Avg Daily Shipped": ("short", 1)}, "Status",
          {"Stockout": "dark-red", "Critical": "dark-orange"}, {"Medicine": 190, "Warehouse": 100}, desc=METRIC_DESC["Days of cover"]),
    table("Overstock Hotspots: Top 10 Pairs by Stock Value (USD at Cost)",
          f'SELECT warehouse_id AS "Warehouse", generic_name AS "Medicine", stock_packs AS "Stock (Packs)", avg_daily_shipped_packs AS "Avg Daily Shipped", '
          f'days_of_cover AS "Days of Cover (cap 365)", stock_value_cost_usd AS "Stock Value (USD)", '
          f'CASE WHEN recent_demand_flag = \'N\' THEN \'Dormant: no shipment in 30 days\' ELSE \'Cover above 3x safety stock\' END AS "Why Overstock" '
          f'FROM {SS} WHERE cover_status = \'Overstock\' ORDER BY stock_value_cost_usd DESC LIMIT 10',
          0, 22, 14, 8, {"Stock Value (USD)": ("currencyUSD", 0), "Days of Cover (cap 365)": ("short", 0), "Avg Daily Shipped": ("short", 1)},
          col_widths={"Medicine": 180, "Why Overstock": 230}),
    table("Replenishment Context: Last 10 Months of Production and Delivery",
          'SELECT to_char(month, \'YYYY-MM\') AS "Month", COALESCE(batches, 0) AS "Batches", COALESCE(released_packs, 0) AS "Released Packs", avg_yield_pct AS "Yield (%)", '
          'delivery_lines AS "Delivery Lines", otif_pct AS "OTIF (%)", avg_transit_hours AS "Transit (h)" FROM bi.ier_supply_monthly ORDER BY month DESC LIMIT 10',
          14, 22, 10, 8, {"Yield (%)": ("percent", 1), "OTIF (%)": ("percent", 1), "Transit (h)": ("short", 1)}, desc=METRIC_DESC["OTIF"]),
    table("Warehouse Stock Scorecard (All Warehouses)",
          f'WITH s AS (SELECT warehouse_id, {SC} FROM {SS} GROUP BY 1), u AS ({UTIL_LATEST}) '
          f'SELECT s.warehouse_id AS "Warehouse", s.active AS "Active Pairs", s.st AS "Stockout", s.cr AS "Critical", s.lo AS "Low", s.he AS "Healthy", s.ov AS "Overstock", '
          f'ROUND(100.0*s.st/NULLIF(s.active,0),1) AS "Stockout (%)", ROUND(100.0*s.ov/NULLIF(s.active,0),1) AS "Overstock (%)", u.utilisation_pct AS "Utilisation (%)", '
          f"CASE WHEN 100.0*s.st/NULLIF(s.active,0) > {SMAX} OR 100.0*s.ov/NULLIF(s.active,0) > {OMAX} THEN '{DOWN} Above limit' ELSE '{UP} Within limit' END AS \"Status\" "
          f"FROM s LEFT JOIN u ON u.warehouse_id = s.warehouse_id ORDER BY s.st DESC, s.warehouse_id",
          0, 30, 24, 7, {"Stockout (%)": ("percent", 1), "Overstock (%)": ("percent", 1), "Utilisation (%)": ("percent", 1)}, "Status",
          col_widths={"Warehouse": 120}),
    footer(["Stockout share", "Overstock share", "Days of cover", "Stock status bands", "Warehouse utilisation", "OTIF", "Change vs previous refresh"], 37),
]

# ================================================================ BI 5  Near-Expiry Risk Matrix
NE, ET = "bi.ier_near_expiry", "bi.ier_expiry_trend"
t5 = (
    f"SELECT '$' || TO_CHAR(k.near90_value_usd, 'FM999,999,990') || ' of stock (' || TO_CHAR(k.near90_packs, 'FM999,999,999') || ' packs in ' || k.near90_lots || ' lots) expires within 90 days = ' || "
    f"ROUND(k.near90_pct,2) || '% of stock value (' || CASE WHEN k.near90_pct <= {NMAX} THEN 'within' ELSE 'above' END || ' the {NMAX:g}% limit); $' || "
    f"TO_CHAR(k.near30_value_usd, 'FM999,999,990') || ' expires within 30 days. Biggest exposure: ' || COALESCE((SELECT generic_name || ' in ' || warehouse_id FROM {NE} "
    f"WHERE expiry_bucket IN {NEAR3} GROUP BY generic_name, warehouse_id ORDER BY SUM(value_cost_usd) DESC LIMIT 1), 'none') || '.' AS takeaway FROM {LATEST} k"
)
bucket_cols = ", ".join(f"SUM(value_cost_usd) FILTER (WHERE expiry_bucket = '{b}') AS \"{b}\"" for b in BUCKET_COLORS)
bucket3_cols = ", ".join(f"COALESCE(SUM(value_cost_usd) FILTER (WHERE expiry_bucket = '{b}'), 0) AS \"{b}\"" for b in list(BUCKET_COLORS)[:3])
MATRIX_STEPS = [(None, "#14532D"), (1, "#B45309"), (1000, "#B91C1C")]
WATCH_STEPS = [(None, "#1E293B"), (1, "#475569"), (5000, "#64748B")]
bucket_cols0 = ", ".join(f"COALESCE(SUM(value_cost_usd) FILTER (WHERE expiry_bucket = '{b}'), 0) AS \"{b}\"" for b in BUCKET_COLORS)
p5 = header(
    "Which medicines will expire within 30, 60 or 90 days, and how much money is at risk?",
    "Dispatch 0-30 day lots first (FEFO), move or discount the rest, and do not reorder a medicine while at-risk stock of it is still on the shelf.",
    t5,
) + [
    kpi("Value Expiring Within 30 Days (USD at Cost)", "near30_value_usd", "currencyUSD", 0, 0, base_color="#991B1B", desc=METRIC_DESC["Near-expiry value at risk"]),
    kpi("Value Expiring Within 90 Days (USD at Cost)", "near90_value_usd", "currencyUSD", 0, 6, base_color="#B45309", desc=METRIC_DESC["Near-expiry value at risk"]),
    kpi(f"Near-Expiry Share of Stock Value (Limit <= {NMAX:g}%)", "near90_pct", "percent", 2, 12, steps=[(None, GREEN), (NMAX + 0.01, RED)],
        desc=METRIC_DESC["Near-expiry share of stock value"]),
    kpi("Lots Expiring Within 90 Days", "near90_lots", "short", 0, 18, base_color="#7C2D12", desc=METRIC_DESC["Near-expiry value at risk"]),
    table("Near-Expiry Risk Matrix: Medicine x Days to Expiry (USD at Cost, Top 12; 91-180 days = watch list)",
          f'SELECT generic_name AS "Medicine", therapeutic_class AS "Therapeutic Class", cold_chain_flag AS "Cold Chain", {bucket_cols0}, '
          f'COALESCE(SUM(value_cost_usd) FILTER (WHERE expiry_bucket IN {NEAR3}), 0) AS "Total <= 90 days" FROM {NE} '
          f"WHERE expiry_bucket IN ('0-30 days','31-60 days','61-90 days','91-180 days') GROUP BY 1, 2, 3 ORDER BY 8 DESC, 7 DESC LIMIT 12",
          0, 6, 15, 9, {c: ("currencyUSD", 0) for c in ["0-30 days", "31-60 days", "61-90 days", "91-180 days", "Total <= 90 days"]},
          col_widths={"Medicine": 170, "Therapeutic Class": 190, "Cold Chain": 90},
          cell_colors={"0-30 days": MATRIX_STEPS, "31-60 days": MATRIX_STEPS, "61-90 days": MATRIX_STEPS, "91-180 days": WATCH_STEPS},
          desc="Cell colour: dark green = nothing at risk, amber = some value, red = USD 1,000 or more. Grey cells (91-180 days) are a watch list: not part of the 90-day KPI, but they become at-risk stock within three months."),
    bars("Value at Risk by Days to Expiry (USD at Cost, Zero-Baseline)",
         f"SELECT 'Latest day' AS \"Position\", {bucket_cols} FROM {NE} WHERE expiry_bucket IN ('0-30 days','31-60 days','61-90 days','91-180 days')",
         15, 6, 9, 9, unit="currencyUSD", dec=0, legend=True, overrides=[ov(b, {"color": fixed(c)}) for b, c in BUCKET_COLORS.items()],
         desc=METRIC_DESC["Near-expiry value at risk"]),
    bars("Value Expiring Within 90 Days by Warehouse (USD at Cost)",
         f'SELECT warehouse_id AS "Warehouse", {bucket3_cols} FROM {NE} WHERE expiry_bucket IN {NEAR3} GROUP BY 1 ORDER BY 1',
         0, 15, 12, 8, unit="currencyUSD", dec=0, legend=True, stacked=True,
         overrides=[ov(b, {"color": fixed(BUCKET_COLORS[b])}) for b in list(BUCKET_COLORS)[:3]]),
    ts("Month-End Value Expiring Within 90 Days (USD at Cost)",
       [(f'SELECT month::timestamp AS time, COALESCE(SUM(value_cost_usd) FILTER (WHERE expiry_bucket = \'{b}\'), 0) AS "{b}" FROM {ET} GROUP BY 1 ORDER BY 1', "time_series")
        for b in list(BUCKET_COLORS)[:3]],
       12, 15, 12, 8, "currencyUSD", "USD at cost (month-end)", 0, None,
       [ov(b, {"color": fixed(c)}) for b, c in list(BUCKET_COLORS.items())[:3]],
       "Month-end position. Records from 2026 onward are synthetic refresh batches."),
    table("Warehouse Near-Expiry Scorecard",
          f'WITH s AS (SELECT warehouse_id, SUM(stock_value_cost_usd) AS v FROM {SS} GROUP BY 1), '
          f'n AS (SELECT warehouse_id, SUM(lots) AS lots, SUM(packs) AS packs, SUM(value_cost_usd) FILTER (WHERE expiry_bucket = \'0-30 days\') AS v30, SUM(value_cost_usd) AS v90 '
          f"FROM {NE} WHERE expiry_bucket IN {NEAR3} GROUP BY 1) "
          f'SELECT s.warehouse_id AS "Warehouse", COALESCE(n.lots,0) AS "Lots <= 90 days", COALESCE(n.packs,0) AS "Packs <= 90 days", COALESCE(n.v30,0) AS "Value <= 30 days (USD)", '
          f'COALESCE(n.v90,0) AS "Value <= 90 days (USD)", s.v AS "Warehouse Stock Value (USD)", ROUND(100.0*COALESCE(n.v90,0)/NULLIF(s.v,0),2) AS "Share of Stock Value (%)", '
          f"CASE WHEN 100.0*COALESCE(n.v90,0)/NULLIF(s.v,0) > {NMAX} THEN '{DOWN} Above limit' ELSE '{UP} Within limit' END AS \"Status\" "
          f"FROM s LEFT JOIN n ON n.warehouse_id = s.warehouse_id ORDER BY COALESCE(n.v90,0) DESC",
          0, 23, 24, 7, {"Value <= 30 days (USD)": ("currencyUSD", 0), "Value <= 90 days (USD)": ("currencyUSD", 0),
                         "Warehouse Stock Value (USD)": ("currencyUSD", 0), "Share of Stock Value (%)": ("percent", 2)}, "Status", col_widths={"Warehouse": 120}),
    footer(["Near-expiry value at risk", "Near-expiry share of stock value", "Change vs previous refresh"], 30),
]

# ================================================================ BI 6  FEFO compliance
FW, FM, FMO = "bi.ier_fefo_warehouse", "bi.ier_fefo_medicine", "bi.ier_fefo_monthly"
t6 = (
    f"SELECT 'FEFO compliance over the last 90 days is ' || ROUND(k.fefo_pct_90d,2) || '% (' || CASE WHEN k.fefo_pct_90d >= {FMIN} THEN 'on target' ELSE 'below the {FMIN:g}% target' END || '). ' || "
    f"k.warehouses_below_fefo_target || ' of ' || (SELECT COUNT(*) FROM {FW}) || ' warehouses are below target; best and worst warehouse differ by only ' || "
    f"ROUND((SELECT MAX(fefo_pct) - MIN(fefo_pct) FROM {FW}),2) || ' pts' || CASE WHEN (SELECT MAX(fefo_pct) - MIN(fefo_pct) FROM {FW}) < 1 THEN ' - the gap is systemic, not local. ' ELSE '. ' END || "
    f"TO_CHAR(k.out_of_order_packs_90d, 'FM999,999,999') || ' packs left the warehouse out of FEFO order.' AS takeaway FROM {LATEST} k"
)
p6 = header(
    "Are warehouses dispatching the earliest-expiry stock first, and where does FEFO break down?",
    "Check pick-path rules and picker training in every warehouse below target, then review the medicines with the most out-of-order dispatch.",
    t6,
) + [
    kpi(f"FEFO Compliance, Last 90 Days (Target >= {FMIN:g}%)", "fefo_pct_90d", "percent", 2, 0, steps=[(None, RED), (FMIN, GREEN)], desc=METRIC_DESC["FEFO compliance"]),
    kpi("Warehouses Below FEFO Target", "warehouses_below_fefo_target", "short", 0, 6, steps=[(None, GREEN), (1, RED)], desc=METRIC_DESC["FEFO compliance"]),
    kpi("Packs Dispatched Out of FEFO Order (90 Days)", "out_of_order_packs_90d", "short", 0, 12, base_color="#B45309", desc=METRIC_DESC["Packs dispatched out of FEFO order"]),
    banner_stat("Out-of-Order Dispatch Value (90 Days, USD at Cost)",
                f"SELECT '$' || TO_CHAR(COALESCE(SUM(out_of_order_value_usd),0), 'FM999,999,990') AS v FROM {FW}", 18, 4, 6, h=3, size=24, bg_color="#991B1B"),
    bars(f"FEFO Compliance by Warehouse (%, Zero-Baseline, Target >= {FMIN:g}%)",
         f'SELECT warehouse_id AS "Warehouse", fefo_pct AS "FEFO Compliance (%)" FROM {FW} ORDER BY warehouse_id',
         0, 6, 8, 8, horizontal=False, unit="percent", dec=2, steps=[(None, RED), (FMIN, GREEN)], max_=110,
         desc="Bars start at zero, so small gaps look small: that is the honest picture. The scale runs to 110% only to leave room for the value label. The out-of-order packs chart next to it shows the size of the problem."),
    bars("Packs Dispatched Out of FEFO Order by Warehouse (90 Days)",
         f'SELECT warehouse_id AS "Warehouse", out_of_order_packs AS "Out-of-Order Packs" FROM {FW} ORDER BY warehouse_id',
         8, 6, 8, 8, color=ORANGE, desc=METRIC_DESC["Packs dispatched out of FEFO order"]),
    ts("Monthly FEFO Compliance by Warehouse vs Target (Axis Starts at 90%)",
       [(f'SELECT month::timestamp AS time, warehouse_id AS metric, fefo_pct AS value FROM {FMO} WHERE snapshots >= 150 ORDER BY 1', "time_series"),
        (f'SELECT month::timestamp AS time, {FMIN} AS "Assumed Target ({FMIN:g}%)" FROM (SELECT DISTINCT month FROM {FMO} WHERE snapshots >= 150) m ORDER BY 1', "time_series")],
       16, 6, 8, 8, "percent", "% compliant (axis 90-100%)", 90, 100,
       [ov(f"Assumed Target ({FMIN:g}%)", {"color": fixed(RED), "custom.lineStyle": {"fill": "dash", "dash": [8, 6]}, "custom.fillOpacity": 0})],
       "Axis is narrowed to 90-100% on purpose and labelled; all warehouses move together. Partial months (fewer than 150 snapshots per warehouse) are hidden.", fill=0),
    table("Top 10 Medicines by Packs Dispatched Out of FEFO Order (Last 90 Days)",
          f'SELECT generic_name AS "Medicine", therapeutic_class AS "Therapeutic Class", snapshots AS "Snapshots", breach_snapshots AS "Breaches", fefo_pct AS "FEFO (%)", '
          f'out_of_order_packs AS "Out-of-Order Packs", out_of_order_value_usd AS "Value (USD)" FROM {FM} ORDER BY out_of_order_packs DESC, breach_snapshots DESC LIMIT 10',
          0, 14, 14, 8, {"FEFO (%)": ("percent", 2), "Value (USD)": ("currencyUSD", 0)}, col_widths={"Medicine": 180, "Therapeutic Class": 200}),
    bars("Out-of-Order Dispatch Value by Warehouse (USD at Cost, 90 Days)",
         f'SELECT warehouse_id AS "Warehouse", out_of_order_value_usd AS "Value (USD)" FROM {FW} ORDER BY warehouse_id',
         14, 14, 10, 8, unit="currencyUSD", dec=0, color=RED),
    table("Warehouse FEFO Scorecard (Last 90 Days)",
          f'SELECT warehouse_id AS "Warehouse", warehouse_name AS "Name", snapshots AS "Snapshots", compliant_snapshots AS "Compliant", fefo_pct AS "FEFO (%)", '
          f'out_of_order_packs AS "Out-of-Order Packs", ROUND(100.0*out_of_order_packs/NULLIF(shipped_packs,0),2) AS "Out-of-Order Share of Shipped (%)", '
          f"out_of_order_value_usd AS \"Value (USD)\", CASE WHEN fefo_pct >= {FMIN} THEN '{UP} On target' ELSE '{DOWN} Below target' END AS \"Status\" "
          f"FROM {FW} ORDER BY fefo_pct",
          0, 22, 24, 7, {"FEFO (%)": ("percent", 2), "Out-of-Order Share of Shipped (%)": ("percent", 2), "Value (USD)": ("currencyUSD", 0)}, "Status",
          col_widths={"Warehouse": 120, "Name": 260}),
    footer(["FEFO compliance", "Packs dispatched out of FEFO order", "Change vs previous refresh"], 29),
]

p4 = reflow(p4, [("Stock Status by Warehouse", 9), ("Monthly Stockout", 9), ("Warehouse Utilisation", 11), ("Priority Replenishment", 11),
                 ("Overstock Hotspots", 11), ("Replenishment Context", 11), ("Warehouse Stock Scorecard", 9), ("Data Governance", 5)])
p5 = reflow(p5, [("Near-Expiry Risk Matrix", 11), ("Value at Risk by Days", 11), ("Value Expiring Within 90 Days by Warehouse", 8),
                 ("Month-End", 8), ("Warehouse Near-Expiry Scorecard", 9), ("Data Governance", 5)])
p6 = reflow(p6, [("FEFO Compliance by Warehouse", 8), ("Packs Dispatched", 8), ("Monthly FEFO", 8), ("Top 10 Medicines", 11),
                 ("Out-of-Order Dispatch Value", 11), ("Warehouse FEFO Scorecard", 9), ("Data Governance", 5)])

if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for fn, d in [
        ("07_bi_stock.json", dash("bi-stock", "BI 4 - Warehouse Stockout vs Overstock Monitoring", "Inventory planner view: days of cover, stockout and overstock by warehouse", p4)),
        ("08_bi_expiry.json", dash("bi-expiry", "BI 5 - Near-Expiry Risk Matrix", "Warehouse quality view: stock expiring within 30/60/90 days and money at risk", p5)),
        ("09_bi_fefo.json", dash("bi-fefo", "BI 6 - FEFO Compliance Score per Warehouse", "Warehouse operations view: first-expiry-first-out compliance", p6)),
    ]:
        with open(os.path.join(OUT, fn), "w", encoding="utf-8") as f:
            json.dump(d, f, indent=1, ensure_ascii=False)
        print("written", fn, f"({len(d['panels'])} panels)")
