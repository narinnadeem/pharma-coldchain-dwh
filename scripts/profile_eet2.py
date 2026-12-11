"""
Second profile for Phase 3 (EET): checks what the first profile could not show.
  A. zones: which 04 warehouse zones have a sensor in 07
  B. breach flags: do the flags follow the temperature / humidity limits in the same row, what is the shock rule, what is AlertSeverity
  C. shipments: one device per shipment? do readings fall between dispatch and delivery? do the limits match the medicine limits (file 01)
  D. quality: Suspect readings, duplicates, latency arithmetic, SSCC18 match
  E. trace chain: 05 -> 04 lot -> 03 shipment -> 02 batch, and which lots have IoT cover
  F. what Phase 2 already generated in data\\landing (new shipments and warehouse days that file 07 does not cover)
Run from the project root:  python -W ignore scripts\\profile_eet2.py
Prints to the screen AND saves to data\\profile_eet2.txt. It only reads files.
"""
import os
import re
import glob
import traceback

import pandas as pd

BASE = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RAW = os.path.join(BASE, "data", "raw")
LAND = os.path.join(BASE, "data", "landing")
OUT = os.path.join(BASE, "data", "profile_eet2.txt")
_lines = []


def say(t=""):
    print(t)
    _lines.append(str(t))


def head(t):
    say("\n" + "=" * 70)
    say(t)
    say("=" * 70)


def path_of(prefix):
    hits = sorted(glob.glob(os.path.join(RAW, prefix + "*.csv")))
    return hits[0] if hits else None


def read(prefix, cols=None):
    p = path_of(prefix)
    if p is None:
        say(f"[missing] {prefix}")
        return None
    header = list(pd.read_csv(p, nrows=0).columns)
    if cols is not None:
        miss = [c for c in cols if c not in header]
        if miss:
            say(f"[note] {os.path.basename(p)} has no column(s): {', '.join(miss)}")
        cols = [c for c in cols if c in header]
    return pd.read_csv(p, dtype=str, usecols=cols, low_memory=False)


def pct(a, b):
    return f"{100.0 * a / b:.1f}%" if b else "n/a"


def num(df, cols):
    for c in cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def A_zones(iot, wh):
    head("A. ZONES: 04 warehouse zones versus the 24 sensor zones of file 07")
    z7 = set(iot.loc[iot.AssetType == "WarehouseZone", "StorageZoneID"].dropna().unique())
    say(f"07 zones: {len(z7)}  e.g. {sorted(z7)[:6]}")
    g = wh.groupby(["WarehouseID", "StorageZoneID"]).agg(
        rows=("InventorySnapshotID", "count"), lots=("WarehouseLotID", "nunique"),
        condition=("StorageCondition", lambda s: s.value_counts().index[0])).reset_index()
    g["in_07"] = g.StorageZoneID.isin(z7)
    say(f"04 zones: {len(g)} (rows in 04: {g.rows.sum():,})")
    say(f"04 rows whose zone has a sensor in 07: {g.loc[g.in_07, 'rows'].sum():,} = {pct(g.loc[g.in_07, 'rows'].sum(), g.rows.sum())}")
    say("Zones of the first warehouse (WH001):")
    say("   " + g[g.WarehouseID == "WH001"].to_string(index=False).replace("\n", "\n   "))
    say("Zone type from the name (AMB / COLD / other) versus StorageCondition in 04:")
    g["type"] = g.StorageZoneID.str.extract(r"-([A-Z]+)-")[0]
    say("   " + pd.crosstab(g["type"], g["condition"]).to_string().replace("\n", "\n   "))
    say("Zones in 07 that do NOT exist in 04: " + str(sorted(z7 - set(g.StorageZoneID))))


def B_flags(d):
    head("B. BREACH FLAGS: recomputed from the limits in the same row")
    d = num(d.copy(), ["TemperatureC", "StorageMinTempC", "StorageMaxTempC", "RelativeHumidityPct", "MaxHumidityPct", "ShockG"])
    d["t_out"] = (d.TemperatureC < d.StorageMinTempC) | (d.TemperatureC > d.StorageMaxTempC)
    d["h_out"] = d.RelativeHumidityPct > d.MaxHumidityPct
    d["dist"] = (d.StorageMinTempC - d.TemperatureC).clip(lower=0) + (d.TemperatureC - d.StorageMaxTempC).clip(lower=0)
    for asset, g in d.groupby("AssetType"):
        say(f"\n--- {asset} ({len(g):,} rows) ---")
        say("temperature outside the row limits (rows) versus TemperatureBreachFlag:")
        say("   " + pd.crosstab(g.t_out, g.TemperatureBreachFlag).to_string().replace("\n", "\n   "))
        say("humidity above the row limit versus HumidityBreachFlag:")
        say("   " + pd.crosstab(g.h_out, g.HumidityBreachFlag).to_string().replace("\n", "\n   "))
        say("ShockG by ThresholdBreachFlag (count, min, 50%, 99%, max):")
        say("   " + g.groupby("ThresholdBreachFlag").ShockG.describe(percentiles=[.5, .99]).round(3).to_string().replace("\n", "\n   "))
        only_shock = g[(g.TemperatureBreachFlag == "N") & (g.HumidityBreachFlag == "N") & (g.ThresholdBreachFlag == "Y")]
        say(f"rows with ThresholdBreachFlag=Y but no temperature and no humidity breach: {len(only_shock):,}; "
            f"their ShockG min={only_shock.ShockG.min()} max={only_shock.ShockG.max()}")
        say("door open vs ThresholdBreachFlag: " + str(pd.crosstab(g.DoorOpenFlag, g.ThresholdBreachFlag).to_dict()))
        say("AlertSeverity versus the three flags (rows):")
        say("   " + pd.crosstab(g.AlertSeverity, [g.TemperatureBreachFlag, g.HumidityBreachFlag, g.ThresholdBreachFlag]).to_string().replace("\n", "\n   "))
        say("degrees outside the limit, by AlertSeverity (only rows with temperature out):")
        x = g[g.t_out]
        if len(x):
            say("   " + x.groupby("AlertSeverity").dist.describe().round(2).to_string().replace("\n", "\n   "))
    say("\nLimit combinations in file 07 (min, max, humidity) by asset type and zone type:")
    d["ztype"] = d.StorageZoneID.str.extract(r"-([A-Z]+)-")[0]
    say("   " + d.groupby(["AssetType", "ztype", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"], dropna=False).size().to_string().replace("\n", "\n   "))


def C_shipments(d, ship03, med):
    head("C. SHIPMENTS: devices, time window, medicine limits")
    s = d[d.AssetType == "Shipment"].copy()
    s["ts"] = pd.to_datetime(s.EventTimestampUTC, utc=True).dt.tz_localize(None)
    say("Shipment device id examples: " + " | ".join(s.DeviceID.drop_duplicates().head(4)))
    say(f"shipments with readings: {s.ShipmentID.nunique():,}; devices on shipment rows: {s.DeviceID.nunique():,}")
    per = s.groupby("ShipmentID").agg(n=("SensorReadingID", "count"), dev=("DeviceID", "nunique"),
                                      first=("ts", "min"), last=("ts", "max"))
    say(f"devices per shipment: max={per.dev.max()}; readings per shipment: min={per.n.min()} median={int(per.n.median())} max={per.n.max()}")
    ship03 = ship03.copy()
    ship03["disp"] = pd.to_datetime(ship03.DispatchDate)
    ship03["deliv"] = pd.to_datetime(ship03.ActualDeliveryDate)
    sh = ship03.groupby("ShipmentID").agg(lines=("ShipmentLineNumber", "count"), meds=("MedicineID", "nunique"),
                                           carriers=("CarrierID", "nunique"), disp=("disp", "min"), deliv=("deliv", "max"),
                                           monitor=("TemperatureMonitoringRequiredFlag", "first"),
                                           cold=("ColdChainRequiredFlag", "first"))
    say(f"03: shipments={len(sh):,}; lines per shipment max={sh.lines.max()}; shipments with 2+ medicines={int((sh.meds > 1).sum())}; with 2+ carriers={int((sh.carriers > 1).sum())}")
    j = sh.join(per, how="left")
    j["has_iot"] = j.n.notna()
    say("shipments WITH readings in 07 by TemperatureMonitoringRequiredFlag / ColdChainRequiredFlag:")
    say("   " + pd.crosstab(j.has_iot, [j.monitor, j.cold]).to_string().replace("\n", "\n   "))
    k = j[j.has_iot].copy()
    k["start_h"] = (k["first"] - k.disp).dt.total_seconds() / 3600
    k["end_h"] = (k["last"] - k.deliv).dt.total_seconds() / 3600
    say("first reading minus dispatch date 00:00 (hours): " + k.start_h.describe().round(1).to_dict().__str__())
    say("last reading minus delivery date 00:00 (hours): " + k.end_h.describe().round(1).to_dict().__str__())
    inside = ((k["first"] >= k.disp) & (k["last"] < k.deliv + pd.Timedelta(days=1))).sum()
    say(f"shipments whose readings all lie inside [dispatch, delivery day]: {inside:,} of {len(k):,} = {pct(inside, len(k))}")
    lim = s.groupby("ShipmentID").agg(mn=("StorageMinTempC", "first"), mx=("StorageMaxTempC", "first"), hm=("MaxHumidityPct", "first"))
    lim = num(lim, ["mn", "mx", "hm"])
    one = sh[sh.meds == 1].index
    mm = ship03[ship03.ShipmentID.isin(one)].drop_duplicates("ShipmentID")[["ShipmentID", "MedicineID"]].merge(med, on="MedicineID", how="left").set_index("ShipmentID")
    mm = num(mm, ["StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"]).join(lim, how="inner")
    ok = ((mm.mn == mm.StorageMinTempC) & (mm.mx == mm.StorageMaxTempC) & (mm.hm == mm.MaxHumidityPct)).sum()
    say(f"single-medicine shipments: 07 limits equal the medicine limits of file 01 in {ok:,} of {len(mm):,} = {pct(ok, len(mm))}")
    say("shipment readings: temperature breach flags: " + str(s.TemperatureBreachFlag.value_counts().to_dict()) +
        " | ThresholdBreachFlag: " + str(s.ThresholdBreachFlag.value_counts().to_dict()))
    say("03 TemperatureExcursionFlag values: " + str(ship03.TemperatureExcursionFlag.value_counts().to_dict()) if "TemperatureExcursionFlag" in ship03 else "")
    say("03 carriers: " + str(ship03.CarrierID.value_counts().to_dict()))
    if "FreightCostUSD" in ship03:
        say("03 OTIFFlag: " + str(ship03.OTIFFlag.value_counts().to_dict()) + " | ShipmentStatus: " + str(ship03.ShipmentStatus.value_counts().to_dict()))


def D_quality(d, ship03):
    head("D. QUALITY OF FILE 07")
    d = num(d.copy(), ["DataLatencySeconds", "TemperatureC", "BatteryLevelPct", "SignalStrengthDbm", "ShockG"])
    e = pd.to_datetime(d.EventTimestampUTC, utc=True)
    i = pd.to_datetime(d.IngestionTimestampUTC, utc=True)
    lag = (i - e).dt.total_seconds()
    say(f"Ingestion - Event equals DataLatencySeconds in {pct((lag == d.DataLatencySeconds).sum(), len(d))} of rows; ingestion before event: {(lag < 0).sum():,}")
    say("LateArrivalFlag vs latency > 300 s:")
    say("   " + pd.crosstab(d.LateArrivalFlag, d.DataLatencySeconds > 300).to_string().replace("\n", "\n   "))
    say("event minute values: " + str(e.dt.minute.value_counts().to_dict()))
    dup = d.duplicated(["DeviceID", "EventTimestampUTC"]).sum()
    say(f"duplicate (DeviceID, EventTimestampUTC): {dup:,}; duplicate SensorReadingID: {d.SensorReadingID.duplicated().sum():,}")
    say("ReadingQuality by AssetType: " + str(pd.crosstab(d.AssetType, d.ReadingQuality).to_dict()))
    say("ReadingQuality vs ThresholdBreachFlag: " + str(pd.crosstab(d.ReadingQuality, d.ThresholdBreachFlag).to_dict()))
    say("Suspect rows - numeric summary (mean by quality):")
    say("   " + d.groupby("ReadingQuality")[["TemperatureC", "BatteryLevelPct", "SignalStrengthDbm", "ShockG", "DataLatencySeconds"]].mean().round(2).to_string().replace("\n", "\n   "))
    say("nulls: ShipmentID null only on WarehouseZone rows? " + str(pd.crosstab(d.AssetType, d.ShipmentID.isna()).to_dict()))
    m = d[d.AssetType == "Shipment"][["ShipmentID", "SSCC18"]].drop_duplicates().merge(
        ship03[["ShipmentID", "SSCC18"]].drop_duplicates(), on="ShipmentID", how="left", suffixes=("", "_03"))
    say(f"SSCC18 in 07 equals SSCC18 in 03 for the same shipment: {pct((m.SSCC18 == m.SSCC18_03).sum(), len(m))}")
    say("sorted by EventTimestampUTC within each device? " + str(d.assign(t=e).groupby("DeviceID").t.apply(lambda s: s.is_monotonic_increasing).mean().round(3)))


def E_chain(wh, ship03, mfg, iot):
    head("E. TRACE CHAIN: 05 sales -> 04 lot -> 03 shipment -> 02 batch, and IoT cover")
    lots = wh[["WarehouseLotID", "InboundShipmentID", "ProductionBatchID", "WarehouseID", "MedicineID"]].drop_duplicates()
    say(f"04: distinct lots={wh.WarehouseLotID.nunique():,}; lot rows after de-duplication={len(lots):,} (equal means one shipment and batch per lot)")
    s03 = set(ship03.ShipmentID)
    b02 = set(mfg.ProductionBatchID)
    say(f"lots whose InboundShipmentID exists in 03: {pct(lots.InboundShipmentID.isin(s03).sum(), len(lots))}")
    say(f"lots whose ProductionBatchID exists in 02: {pct(lots.ProductionBatchID.isin(b02).sum(), len(lots))}")
    say(f"03 lines whose ProductionBatchID exists in 02: {pct(ship03.ProductionBatchID.isin(b02).sum(), len(ship03))}")
    mm = lots.merge(ship03[["ShipmentID", "ProductionBatchID", "DestinationWarehouseID"]].drop_duplicates(), left_on="InboundShipmentID",
                    right_on="ShipmentID", how="left", suffixes=("", "_03"))
    say(f"lot batch equals the batch of its shipment line (03): {pct((mm.ProductionBatchID == mm.ProductionBatchID_03).sum(), len(mm))}")
    say(f"lot warehouse equals shipment destination warehouse: {pct((mm.WarehouseID == mm.DestinationWarehouseID).sum(), len(mm))}")
    s07 = set(iot.loc[iot.AssetType == "Shipment", "ShipmentID"].dropna())
    say(f"lots whose inbound shipment has IoT readings: {pct(lots.InboundShipmentID.isin(s07).sum(), len(lots))}")
    say(f"03 shipments with a lot in 04: {pct(len(s03 & set(wh.InboundShipmentID)), len(s03))}")
    p = path_of("05_")
    header = list(pd.read_csv(p, nrows=0).columns)
    keys = [c for c in header if re.search(r"lot|batch|warehouse|delivery|shipment|expiry", c, re.I)]
    say("05 columns about lots, batches, warehouses, shipments: " + ", ".join(keys))
    s5 = pd.read_csv(p, dtype=str, usecols=keys, low_memory=False)
    for c, ref, name in [("WarehouseLotID", set(wh.WarehouseLotID), "04 lots"), ("ProductionBatchID", b02, "02 batches"),
                          ("SourceWarehouseID", set(wh.WarehouseID), "04 warehouses"), ("InboundShipmentID", s03, "03 shipments"),
                          ("ShipmentID", s03, "03 shipments")]:
        if c in s5.columns:
            say(f"05.{c}: nulls={s5[c].isna().sum():,}; found in {name}: {pct(s5[c].isin(ref).sum(), s5[c].notna().sum())}")
    for c in keys:
        say(f"   05.{c}: distinct={s5[c].nunique():,} sample={' | '.join(map(str, s5[c].dropna().unique()[:2]))}")


def F_landing(iot):
    head("F. WHAT PHASE 2 ALREADY GENERATED (data\\landing) versus file 07")
    e = pd.to_datetime(iot.EventTimestampUTC, utc=True)
    say(f"07 last event: {e.max()}; 07 shipments: {iot.ShipmentID.nunique():,}")
    for kind, col, label in [("ship", "DispatchDate", "03 delivery"), ("wh", "SnapshotDate", "04 warehouse"), ("mfg", "OrderDate", "02 manufacturing")]:
        fs = sorted(glob.glob(os.path.join(LAND, f"incremental_{kind}_*.csv")))
        say(f"\n{label}: {len(fs)} landing files")
        if not fs:
            continue
        cols = ["ShipmentID", "ShipmentLineNumber", "DispatchDate", "ActualDeliveryDate"] if kind == "ship" else (
            ["InventorySnapshotID", "SnapshotDate", "StorageZoneID", "WarehouseID"] if kind == "wh" else ["ManufacturingOrderID", "OrderDate"])
        df = pd.concat([pd.read_csv(f, dtype=str, usecols=lambda c: c in cols) for f in fs])
        say(f"   rows={len(df):,}; {col}: {df[col].min()} .. {df[col].max()}")
        if kind == "ship":
            say(f"   new shipments={df.ShipmentID.nunique():,}; ShipmentID {df.ShipmentID.min()} .. {df.ShipmentID.max()}; ActualDeliveryDate max {df.ActualDeliveryDate.max()}")
        if kind == "wh":
            say(f"   distinct zones in landing={df.StorageZoneID.nunique()}; days={df.SnapshotDate.nunique()}; rows per day median={int(df.groupby('SnapshotDate').size().median())}")
    say("\nLanding file names (newest 6):")
    for f in sorted(os.listdir(LAND))[-6:]:
        say("   " + f)


def run(name, fn, *a):
    try:
        fn(*a)
    except Exception:
        say(f"[ERROR in {name}]")
        say(traceback.format_exc())


def main():
    iot = read("07_")
    wh = read("04_", ["InventorySnapshotID", "WarehouseLotID", "InboundShipmentID", "ProductionBatchID", "MedicineID", "WarehouseID",
                      "StorageZoneID", "StorageCondition"])
    ship03 = read("03_", ["ShipmentID", "ShipmentLineNumber", "SSCC18", "ProductionBatchID", "MedicineID", "CarrierID", "DispatchDate",
                          "ActualDeliveryDate", "DestinationWarehouseID", "TemperatureMonitoringRequiredFlag", "ColdChainRequiredFlag",
                          "TemperatureExcursionFlag", "OTIFFlag", "ShipmentStatus", "FreightCostUSD"])
    med = read("01_", ["MedicineID", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"])
    mfg = read("02_", ["ProductionBatchID"])
    for name, fn, args in [("A", A_zones, (iot, wh)), ("B", B_flags, (iot,)), ("C", C_shipments, (iot, ship03, med)),
                           ("D", D_quality, (iot, ship03)), ("E", E_chain, (wh, ship03, mfg, iot)), ("F", F_landing, (iot,))]:
        run(name, fn, *args)
    with open(OUT, "w", encoding="utf-8") as fh:
        fh.write("\n".join(_lines))
    print(f"\nSaved to {OUT}")


if __name__ == "__main__":
    main()
