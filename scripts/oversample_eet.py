"""
Oversampling layer for Phase 3 (EET): synthesises new IoT sensor readings (file 07) for ONE new 30-day period per batch.
CSV files are dropped in data/landing as incremental_iot_<timestamp>_bN.csv (same header as 07_iot_streaming_data.csv).

What is generated (rules learned from the real file, see profile_eet.txt / profile_eet2.txt):
  * Warehouse zone loggers (24 devices, 1 reading every 3 hours): the timeline of every device continues after its last reading.
  * Shipment GPS loggers (1 new device per shipment, 1 reading every 30 minutes from dispatch to delivery):
    a logger is created for every shipment of file 03 (raw + landing) that was dispatched in the new period
    and has no readings yet. So the chain 03 delivery -> 07 sensor readings stays complete.
  * Measures (temperature, humidity, shock, door, battery, signal, latency, flags, severity, quality) are copied from real
    readings of the same kind (zone: ambient or cold band, shipment: ambient or cold band). Every flag therefore keeps its
    real meaning, because the limits of the band are the same:
        TemperatureBreachFlag = temperature outside [min, max]     HumidityBreachFlag = humidity above the limit
        shipments: ThresholdBreachFlag = shock above 2.5 g         LateArrivalFlag = DataLatencySeconds > 300
        IngestionTimestampUTC = EventTimestampUTC + DataLatencySeconds
  * IDs continue from the highest ID in data/raw AND data/landing (IOTR-0000000001 style, device IOT-TRN-0000001 style).

Run by hand:   python scripts\\oversample_eet.py --dry-run     (shows numbers, writes nothing)
               python scripts\\oversample_eet.py               (writes one batch into data/landing)
"""
import os
import sys
import glob
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
LANDING_DIR = os.path.join(BASE_DIR, "data", "landing")
LOG_PATH = os.path.join(BASE_DIR, "data", "oversampling_log.csv")
IOT_RAW = "07_iot_streaming_data.csv"
SHIP_RAW = "03_manufacturer_delivery_data.csv"

PERIOD_DAYS = 30                 # one batch = one new 30-day period (same as Phase 2)
ZONE_STEP = timedelta(hours=3)   # zone loggers: 8 readings per day (real file)
SHIP_STEP = timedelta(minutes=30)  # shipment loggers: 1 reading every 30 minutes (real file)
MEASURES = ["TemperatureC", "RelativeHumidityPct", "DoorOpenFlag", "ShockG", "BatteryLevelPct", "SignalStrengthDbm",
            "TemperatureBreachFlag", "HumidityBreachFlag", "ThresholdBreachFlag", "AlertSeverity", "ReadingQuality",
            "DataLatencySeconds", "LateArrivalFlag"]
GPS = ["Latitude", "Longitude"]
TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


# ----------------------------------------------------------------------------- reading sources
def _landing(kind):
    return sorted(glob.glob(os.path.join(LANDING_DIR, f"incremental_{kind}_*.csv")))


def _read_iot():
    paths = [os.path.join(RAW_DIR, IOT_RAW)] + _landing("iot")
    raw = pd.read_csv(paths[0], dtype={"SSCC18": str})
    frames = [raw] + [pd.read_csv(p, dtype={"SSCC18": str}) for p in paths[1:]]
    return raw, pd.concat(frames, ignore_index=True)


def _read_shipments():
    """One row per shipment: SSCC18, first dispatch, last delivery, cold chain flag (any line Y). Raw + landing."""
    cols = ["ShipmentID", "SSCC18", "DispatchDate", "ActualDeliveryDate", "ColdChainRequiredFlag"]
    paths = [os.path.join(RAW_DIR, SHIP_RAW)] + _landing("ship")
    df = pd.concat([pd.read_csv(p, dtype={"SSCC18": str}, usecols=cols) for p in paths], ignore_index=True)
    df["disp"] = pd.to_datetime(df["DispatchDate"])
    df["deliv"] = pd.to_datetime(df["ActualDeliveryDate"])
    df["cold"] = df["ColdChainRequiredFlag"].eq("Y")
    return df.groupby("ShipmentID", sort=False).agg(SSCC18=("SSCC18", "first"), disp=("disp", "min"),
                                                    deliv=("deliv", "max"), cold=("cold", "max")).reset_index()


def _max_number(series, pattern):
    nums = series.astype(str).str.extract(pattern)[0].dropna().astype(int)
    return int(nums.max()) if not nums.empty else 0


def _append_log(rows):
    pd.DataFrame(rows).to_csv(LOG_PATH, mode="a", header=not os.path.exists(LOG_PATH), index=False)


# ----------------------------------------------------------------------------- learn from the real file
def learn(raw, ships):
    """Templates from the REAL file only: zone measures per band, shipment series per band, and readings-per-day rule."""
    band = list(zip(raw["StorageMinTempC"], raw["StorageMaxTempC"]))
    raw = raw.assign(_band=band)
    zone = raw[raw["AssetType"] == "WarehouseZone"]
    zone_tpl = {b: g[MEASURES].reset_index(drop=True) for b, g in zone.groupby("_band")}
    ship = raw[raw["AssetType"] == "Shipment"].copy()
    ship["_ts"] = pd.to_datetime(ship["EventTimestampUTC"], utc=True)
    ship = ship.sort_values(["ShipmentID", "_ts"])
    ship_tpl = {}
    for sid, g in ship.groupby("ShipmentID", sort=False):
        ship_tpl.setdefault(g["_band"].iloc[0], []).append(g[MEASURES + GPS].reset_index(drop=True))
    # readings per shipment as a function of transit days (learned, falls back to 48 per day + 1)
    n_per = ship.groupby("ShipmentID").size().rename("n")
    j = ships.set_index("ShipmentID").join(n_per, how="inner")
    j["days"] = (j["deliv"] - j["disp"]).dt.days
    rule = {int(d): g["n"].tolist() for d, g in j.groupby("days")}
    seq_ok = bool((ship.groupby("ShipmentID")["EventSequenceNumber"].apply(lambda s: (s.sort_values().values == np.arange(1, len(s) + 1)).all())).all())
    consts = {
        "zone": zone.iloc[0][["DeviceType", "AssetType", "SourceStream"]].to_dict(),
        "ship": ship.iloc[0][["DeviceType", "AssetType", "SourceStream"]].to_dict(),
    }
    return zone_tpl, ship_tpl, rule, seq_ok, consts


# ----------------------------------------------------------------------------- generators
def make_zone_readings(rng, zdev, zone_tpl, consts):
    frames = []
    n = PERIOD_DAYS * 8
    for _, d in zdev.iterrows():
        tpl = zone_tpl[(d["StorageMinTempC"], d["StorageMaxTempC"])]
        pick = tpl.iloc[rng.integers(0, len(tpl), size=n)].reset_index(drop=True)
        ts = [d["last_ts"] + ZONE_STEP * (k + 1) for k in range(n)]
        f = pick.copy()
        f["DeviceID"], f["WarehouseID"], f["StorageZoneID"] = d["DeviceID"], d["WarehouseID"], d["StorageZoneID"]
        f["ShipmentID"], f["SSCC18"] = np.nan, np.nan
        f["_ts"] = ts
        f["EventSequenceNumber"] = np.arange(int(d["seq"]) + 1, int(d["seq"]) + 1 + n)
        f["Latitude"], f["Longitude"] = d["Latitude"], d["Longitude"]
        for c in ("StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"):
            f[c] = d[c]
        for c, v in consts["zone"].items():
            f[c] = v
        frames.append(f)
    return pd.concat(frames, ignore_index=True)


def make_shipment_readings(rng, todo, ship_tpl, rule, consts, dev_no, lim):
    frames = []
    for _, s in todo.iterrows():
        dev_no += 1
        days = int((s["deliv"] - s["disp"]).days)
        n = int(rng.choice(rule[days])) if days in rule else 48 * max(days, 1) + 1
        b = (2, 8) if s["cold"] else (15, 25)
        pool = ship_tpl.get(b) or [t for v in ship_tpl.values() for t in v]
        fits = [t for t in pool if len(t) >= n]
        t = fits[int(rng.integers(0, len(fits)))] if fits else pool[int(rng.integers(0, len(pool)))]
        t = t.iloc[np.arange(n) % len(t)].reset_index(drop=True)
        f = t.copy()
        f["DeviceID"] = f"IOT-TRN-{dev_no:07d}"
        f["WarehouseID"], f["StorageZoneID"] = np.nan, np.nan
        f["ShipmentID"], f["SSCC18"] = s["ShipmentID"], s["SSCC18"]
        f["_ts"] = [s["disp"].tz_localize("UTC") + SHIP_STEP * k for k in range(n)]
        f["EventSequenceNumber"] = np.arange(1, n + 1)
        f["StorageMinTempC"], f["StorageMaxTempC"], f["MaxHumidityPct"] = lim[b]
        for c, v in consts["ship"].items():
            f[c] = v
        frames.append(f)
    return (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()), dev_no


def finish(df, columns, next_id):
    """Sort like a stream (by event time), assign IDs, build the timestamps and return the file layout of 07."""
    df = df.sort_values(["_ts", "DeviceID"]).reset_index(drop=True)
    df["SensorReadingID"] = [f"IOTR-{next_id + i + 1:010d}" for i in range(len(df))]
    df["EventTimestampUTC"] = df["_ts"].dt.strftime(TS_FMT)
    df["IngestionTimestampUTC"] = (df["_ts"] + pd.to_timedelta(df["DataLatencySeconds"].astype(int), unit="s")).dt.strftime(TS_FMT)
    return df[columns]


def check(df):
    """Business rules of the real file. Must be 0 for every line."""
    t_out = (df["TemperatureC"] < df["StorageMinTempC"]) | (df["TemperatureC"] > df["StorageMaxTempC"])
    h_out = df["RelativeHumidityPct"] > df["MaxHumidityPct"]
    bad = {
        "temperature flag differs from the limits": int((t_out != (df["TemperatureBreachFlag"] == "Y")).sum()),
        "humidity flag differs from the limit": int((h_out != (df["HumidityBreachFlag"] == "Y")).sum()),
        "late flag differs from latency > 300 s": int(((df["DataLatencySeconds"] > 300) != (df["LateArrivalFlag"] == "Y")).sum()),
        "duplicate SensorReadingID": int(df["SensorReadingID"].duplicated().sum()),
        "duplicate device + event time": int(df.duplicated(["DeviceID", "EventTimestampUTC"]).sum()),
    }
    return bad


# ----------------------------------------------------------------------------- driver
def generate_eet_batches(num_batches=1, dry_run=False, seed=None):
    """num_batches=1 -> one new 30-day period of sensor readings. One DAG run calls this with num_batches=2."""
    os.makedirs(LANDING_DIR, exist_ok=True)
    print("=" * 65)
    print("GENERATING EET INCREMENTAL BATCH(ES): IoT sensor readings (file 07)")
    print("=" * 65)
    raw, iot = _read_iot()
    ships = _read_shipments()
    columns = list(raw.columns)
    zone_tpl, ship_tpl, rule, seq_ok, consts = learn(raw, ships)
    print(f"Learned from the real file: {sum(len(v) for v in zone_tpl.values()):,} zone readings in {len(zone_tpl)} bands, "
          f"{sum(len(v) for v in ship_tpl.values())} shipment series in {len(ship_tpl)} bands, "
          f"readings-per-day rule for {len(rule)} transit lengths; shipment sequence 1..n in every raw series: {seq_ok}")
    lim = {}
    for b in zone_tpl:
        r = raw[(raw["StorageMinTempC"] == b[0]) & (raw["StorageMaxTempC"] == b[1])].iloc[0]
        lim[b] = (r["StorageMinTempC"], r["StorageMaxTempC"], r["MaxHumidityPct"])

    iot["_ts"] = pd.to_datetime(iot["EventTimestampUTC"], utc=True)
    zones = iot[iot["AssetType"] == "WarehouseZone"]
    idx = zones.groupby("DeviceID")["_ts"].idxmax()
    zdev = zones.loc[idx, ["DeviceID", "WarehouseID", "StorageZoneID", "Latitude", "Longitude", "StorageMinTempC",
                           "StorageMaxTempC", "MaxHumidityPct", "EventSequenceNumber", "_ts"]].rename(
        columns={"EventSequenceNumber": "seq", "_ts": "last_ts"}).reset_index(drop=True)
    next_id = _max_number(iot["SensorReadingID"], r"IOTR-(\d+)")
    dev_no = _max_number(iot["DeviceID"], r"IOT-TRN-(\d+)")
    covered = set(iot["ShipmentID"].dropna())
    print(f"Existing: {len(iot):,} readings, {zdev.shape[0]} zone devices (last reading {zdev['last_ts'].max()}), "
          f"{len(covered):,} shipments with a logger, highest ID IOTR-{next_id:010d}")
    if zdev["last_ts"].nunique() > 1:
        print(f"  [note] zone devices end at {zdev['last_ts'].nunique()} different times; each continues from its own last reading")

    rng = np.random.default_rng(seed if seed is not None else next_id)
    now = datetime.now()
    log_rows = []
    for b in range(1, num_batches + 1):
        ts = now.strftime("%Y%m%d_%H%M%S") + f"_b{b}"
        win0 = (zdev["last_ts"].max() + ZONE_STEP).tz_localize(None).normalize()
        win1 = win0 + timedelta(days=PERIOD_DAYS)
        z = make_zone_readings(rng, zdev, zone_tpl, consts)
        todo = ships[(~ships["ShipmentID"].isin(covered)) & (ships["disp"] >= win0) & (ships["disp"] < win1)].sort_values(["disp", "ShipmentID"])
        s, dev_no = make_shipment_readings(rng, todo, ship_tpl, rule, consts, dev_no, lim)
        new = pd.concat([z, s], ignore_index=True)
        out = finish(new, columns, next_id)
        bad = check(out)
        covered |= set(todo["ShipmentID"])
        zdev["last_ts"] = zdev["last_ts"] + ZONE_STEP * (PERIOD_DAYS * 8)
        zdev["seq"] = zdev["seq"] + PERIOD_DAYS * 8
        n_ship_rows = int((out["AssetType"] == "Shipment").sum())
        print(f"Batch {b} Sensor readings: {len(out):,} rows | zones {len(z):,} + shipments {n_ship_rows:,} ({len(todo)} new shipment loggers) "
              f"| events {out['EventTimestampUTC'].min()} -> {out['EventTimestampUTC'].max()} | {out['SensorReadingID'].iloc[0]} .. {out['SensorReadingID'].iloc[-1]}")
        print(f"Batch {b} Alerts: temperature breaches {int((out['TemperatureBreachFlag'] == 'Y').sum())}, humidity {int((out['HumidityBreachFlag'] == 'Y').sum())}, "
              f"threshold {int((out['ThresholdBreachFlag'] == 'Y').sum())}, late arrivals {int((out['LateArrivalFlag'] == 'Y').sum())}, suspect {int((out['ReadingQuality'] == 'Suspect').sum())}")
        print(f"Batch {b} Rule check (all must be 0): " + ", ".join(f"{k}={v}" for k, v in bad.items()))
        if any(bad.values()):
            raise RuntimeError(f"Generated data breaks a business rule: {bad}")
        if dry_run:
            next_id += len(out)
            continue
        fname = f"incremental_iot_{ts}.csv"
        out.to_csv(os.path.join(LANDING_DIR, fname), index=False)
        log_rows.append(dict(generated_at=now.isoformat(timespec="seconds"), source="iot_streaming", file=fname, rows=len(out),
                             period_start=win0.date(), period_end=(win1 - timedelta(days=1)).date(),
                             total_value=int((out["ThresholdBreachFlag"] == "Y").sum())))
        next_id += len(out)
    if dry_run:
        print("Dry run: nothing written.")
    elif log_rows:
        _append_log(log_rows)


if __name__ == "__main__":
    generate_eet_batches(num_batches=1, dry_run="--dry-run" in sys.argv)
