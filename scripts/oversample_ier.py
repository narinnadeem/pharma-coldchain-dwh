"""
Oversampling layer for Phase 2 (IER): synthesises ONE new 30-day period per batch for
  02_manufacturing_data  (new production batches),
  03_manufacturer_delivery_data  (new shipment lines for those batches),
  04_warehouse_data  (daily lot snapshots: new lots + live lots continue day by day).
CSV files are dropped in data/landing (incremental_mfg_*, incremental_ship_*, incremental_wh_*).

Guarantees across repeated runs (same ideas as oversample.py of Phase 1):
  * IDs continue from the highest ID found in data/raw AND data/landing (no collisions).
  * Dates continue from the latest date found in raw + landing (no overlapping periods).
  * Chain is kept: batch (02) -> shipment line (03) -> lot (04) -> daily snapshots (04).
  * Warehouse stock rules from the real file are kept:
        closing = opening + received - damaged - shipped - transfer out - expired
        available + reserved = closing, first 2 days of a lot = Quarantined, then Available / Near expiry,
        lot ends when it is Depleted (closing 0) or Expired (days to expiry 0).

Run by hand:   python scripts\\oversample_ier.py --dry-run     (shows numbers, writes nothing)
               python scripts\\oversample_ier.py               (writes one batch into data/landing)
"""
import os
import sys
import glob
import math
import random
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

BASE_DIR = os.getenv("AIRFLOW_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
LANDING_DIR = os.path.join(BASE_DIR, "data", "landing")
LOG_PATH = os.path.join(BASE_DIR, "data", "oversampling_log.csv")

MFG_RAW = "02_manufacturing_data.csv"
SHIP_RAW = "03_manufacturer_delivery_data.csv"
WH_RAW = "04_warehouse_data.csv"

PERIOD_DAYS = 30            # one batch = one new 30-day period
BATCHES_PER_PERIOD = 16     # new production batches per period (raw file: 561 batches in 3 years = ~15 per month)
LINES_PER_BATCH = ([1, 2, 3], [0.36, 0.48, 0.16])   # share of batches with 1, 2, 3 delivery lines (from the raw file)
QUARANTINE_DAYS = 2
NEAR_EXPIRY_DAYS = 180
FEFO_BREACH_RATE = 0.035    # raw file: 3.5% of snapshots are not FEFO compliant
STR_COLS = {"GTIN14": str, "SSCC18": str, "OriginPlantGLN": str, "DestinationWarehouseGLN": str, "WarehouseGLN": str}


# ----------------------------------------------------------------------------- reading sources
def _files(kind):
    return sorted(glob.glob(os.path.join(LANDING_DIR, f"incremental_{kind}_*.csv")))


def _read_all(raw_name, kind):
    """Raw file + every landing file of this kind as one DataFrame (strings kept for codes)."""
    paths = [os.path.join(RAW_DIR, raw_name)] + _files(kind)
    frames = [pd.read_csv(p, dtype=STR_COLS) for p in paths if os.path.exists(p)]
    return pd.concat(frames, ignore_index=True)


def _max_number(series, pattern):
    nums = series.astype(str).str.extract(pattern)[0].dropna().astype(int)
    return int(nums.max()) if not nums.empty else 0


def _append_log(rows):
    df = pd.DataFrame(rows)
    df.to_csv(LOG_PATH, mode="a", header=not os.path.exists(LOG_PATH), index=False)


# ----------------------------------------------------------------------------- 02 manufacturing
def make_manufacturing(mfg):
    """16 new Released batches. Every date column of a random Released template row is shifted by the same
    number of days, so lead time, release date and shelf life keep the real proportions."""
    start = pd.to_datetime(mfg["OrderDate"]).max() + timedelta(days=1)
    seq = _max_number(mfg["ManufacturingOrderID"], r"MO-\d{4}-(\d+)")
    tpl_pool = mfg[mfg["BatchStatus"] == "Released"]
    date_cols = ["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate",
                 "ActualCompletionDate", "QualitySampleDate", "BatchReleaseDate", "ExpiryDate"]
    rows = []
    for _ in range(BATCHES_PER_PERIOD):
        seq += 1
        t = tpl_pool.sample(1).iloc[0].copy()
        new_order = start + timedelta(days=random.randint(0, PERIOD_DAYS - 1))
        shift = new_order - pd.to_datetime(t["OrderDate"])
        for c in date_cols:
            t[c] = (pd.to_datetime(t[c]) + shift).strftime("%Y-%m-%d")
        actual = int(round(t["PlannedQuantityPacks"] * random.uniform(0.98, 1.04)))
        rejected = int(round(actual * random.uniform(0.001, 0.03)))
        released = actual - rejected
        scale = actual / max(float(t["ActualQuantityPacks"]), 1.0)
        labor, material, overhead = (round(float(t[c]) * scale, 2) for c in ("LaborCostUSD", "MaterialCostUSD", "OverheadCostUSD"))
        total = round(labor + material + overhead, 2)
        t["ManufacturingOrderID"] = f"MO-{new_order.year}-{seq:05d}"
        t["ProductionBatchID"] = f"B{str(new_order.year)[2:]}-{t['PlantID']}-{seq:06d}"
        t["ActualQuantityPacks"], t["RejectedQuantityPacks"], t["ReleasedQuantityPacks"] = actual, rejected, released
        t["YieldPct"] = round(released * 100.0 / actual, 2)
        t["LaborCostUSD"], t["MaterialCostUSD"], t["OverheadCostUSD"] = labor, material, overhead
        t["TotalManufacturingCostUSD"] = total
        t["CostPerReleasedPackUSD"] = round(total / released, 4)
        t["RecordCreatedTimestampUTC"] = (pd.to_datetime(t["BatchReleaseDate"]) + timedelta(days=1)).strftime("%Y-%m-%dT06:00:00Z")
        rows.append(t)
    out = pd.DataFrame(rows).reset_index(drop=True)[list(mfg.columns)]
    return out, start, pd.to_datetime(out["OrderDate"]).max()


# ----------------------------------------------------------------------------- 03 delivery lines
def make_deliveries(ship, new_mfg):
    """1 to 3 lines per new batch, each line to a different warehouse. Logistics columns come from a real
    line of the same medicine; dates are shifted from the batch release date."""
    shp_seq = _max_number(ship["ShipmentID"], r"MFG-SHP-(\d+)")
    sscc = int(ship["SSCC18"].astype("int64").max())
    seal = _max_number(ship["SealNumber"], r"SEAL-(\d+)")
    wh_info = (ship.drop_duplicates("DestinationWarehouseID")
               .set_index("DestinationWarehouseID")[["DestinationWarehouseGLN", "DestinationWarehouseName", "DestinationCity", "DestinationState"]]
               .to_dict("index"))
    wh_ids = sorted(wh_info)
    rows = []
    for _, b in new_mfg.iterrows():
        pool = ship[ship["MedicineID"] == b["MedicineID"]]
        if pool.empty:
            pool = ship
        n_lines = int(np.random.choice(LINES_PER_BATCH[0], p=LINES_PER_BATCH[1]))
        warehouses = random.sample(wh_ids, n_lines)
        w = np.random.dirichlet(np.ones(n_lines) * 4)
        released = int(b["ReleasedQuantityPacks"])
        shipped_list = [int(released * x) for x in w]
        shipped_list[-1] += released - sum(shipped_list)
        for wh, shipped in zip(warehouses, shipped_list):
            shp_seq += 1
            sscc += 7
            seal += 1
            t = pool.sample(1).iloc[0].copy()
            disp = pd.to_datetime(b["BatchReleaseDate"]) + timedelta(days=random.randint(1, 3))
            tpl_disp = pd.to_datetime(t["DispatchDate"])
            promised = disp + (pd.to_datetime(t["PromisedDeliveryDate"]) - tpl_disp)
            actual = disp + (pd.to_datetime(t["ActualDeliveryDate"]) - tpl_disp)
            damaged = int(round(shipped * random.uniform(0, 0.01))) if random.random() < 0.10 else 0
            short = int(round(shipped * random.uniform(0, 0.01))) if random.random() < 0.10 else 0
            on_time = actual <= promised
            in_full = (damaged == 0 and short == 0)
            reason = "None" if (on_time and in_full) else (t["DeliveryExceptionReason"] if t["DeliveryExceptionReason"] != "None" else "Handling exception")
            t["ShipmentID"] = f"MFG-SHP-{shp_seq:07d}"
            t["ShipmentLineNumber"] = 1
            t["SSCC18"] = f"{sscc:018d}"
            t["ManufacturingOrderID"], t["ProductionBatchID"] = b["ManufacturingOrderID"], b["ProductionBatchID"]
            t["MedicineID"], t["GTIN14"] = b["MedicineID"], b["GTIN14"]
            t["OriginPlantID"] = b["PlantID"]
            t["DestinationWarehouseID"] = wh
            for c, v in wh_info[wh].items():
                t[c] = v
            t["DispatchDate"], t["PromisedDeliveryDate"], t["ActualDeliveryDate"] = (d.strftime("%Y-%m-%d") for d in (disp, promised, actual))
            t["ShippedQuantityPacks"], t["DamagedQuantityPacks"], t["ShortQuantityPacks"] = shipped, damaged, short
            t["ReceivedQuantityPacks"] = shipped - damaged - short
            t["OnTimeDeliveryFlag"] = "Y" if on_time else "N"
            t["InFullDeliveryFlag"] = "Y" if in_full else "N"
            t["OTIFFlag"] = "Y" if (on_time and in_full) else "N"
            t["FreightCostUSD"] = round(float(t["FreightCostPerPackUSD"]) * shipped, 2)
            t["SealNumber"] = f"SEAL-{seal:08d}"
            t["DeliveryExceptionReason"] = reason
            rows.append(t)
    out = pd.DataFrame(rows).reset_index(drop=True)[list(ship.columns)]
    return out


# ----------------------------------------------------------------------------- 04 warehouse snapshots
def _live_lots(wh):
    """Last snapshot of every lot that is still alive (stock left, not expired)."""
    last = wh.sort_values(["WarehouseLotID", "SnapshotDate"]).drop_duplicates("WarehouseLotID", keep="last")
    alive = last[(last["ClosingQuantityPacks"] > 0) & (~last["InventoryStatus"].isin(["Depleted", "Expired"]))]
    return alive


def make_snapshots(wh, ship, mfg):
    """Daily rows for the next PERIOD_DAYS days: live lots continue, newly delivered lines become new lots."""
    cols = list(wh.columns)
    last_date = pd.to_datetime(wh["SnapshotDate"]).max()
    d0, d1 = last_date + timedelta(days=1), last_date + timedelta(days=PERIOD_DAYS)
    inv_n = _max_number(wh["InventorySnapshotID"], r"INV-(\d+)")
    lot_n = _max_number(wh["WarehouseLotID"], r"WHLOT-(\d+)")
    capacity = wh.groupby("WarehouseID")["WarehouseTotalCapacityPacks"].max().to_dict()
    zones = wh.groupby(["WarehouseID", "StorageCondition"])["StorageZoneID"].agg(lambda s: list(s.unique())).to_dict()
    expiry_of = mfg.set_index("ProductionBatchID")["ExpiryDate"].to_dict()

    # lots that exist -> state; new lots from delivery lines that arrive in the period and have no lot yet
    state = {}
    for _, r in _live_lots(wh).iterrows():
        base = float(r["ShippedQuantityPacks"]) if r["ShippedQuantityPacks"] > 0 else r["ClosingQuantityPacks"] * 0.02
        state[r["WarehouseLotID"]] = dict(row=r.to_dict(), close=int(r["ClosingQuantityPacks"]), base=max(base, 1.0),
                                          age=QUARANTINE_DAYS + 1, start=d0, new=False)
    have = set(zip(wh["InboundShipmentID"], wh["InboundShipmentLineNumber"].astype(int)))
    arriving = ship[(pd.to_datetime(ship["ActualDeliveryDate"]) >= d0) & (pd.to_datetime(ship["ActualDeliveryDate"]) <= d1)]
    n_new = 0
    for _, s in arriving.iterrows():
        if (s["ShipmentID"], int(s["ShipmentLineNumber"])) in have:
            continue
        lot_n += 1
        n_new += 1
        cold = str(s["ColdChainRequiredFlag"]) == "Y"
        cond = "2-8 C" if cold else "15-25 C"
        wid = s["DestinationWarehouseID"]
        zone_list = zones.get((wid, cond)) or [f"{wid}-{'COLD' if cold else 'AMB'}-01"]
        received = int(s["ReceivedQuantityPacks"])
        expiry = expiry_of.get(s["ProductionBatchID"])
        if expiry is None:
            expiry = (pd.to_datetime(s["ActualDeliveryDate"]) + timedelta(days=720)).strftime("%Y-%m-%d")
        lot_id = f"WHLOT-{lot_n:07d}"
        static = {c: "" for c in cols}
        static.update(WarehouseLotID=lot_id, InboundShipmentID=s["ShipmentID"], InboundShipmentLineNumber=int(s["ShipmentLineNumber"]),
                      ProductionBatchID=s["ProductionBatchID"], MedicineID=s["MedicineID"], GTIN14=s["GTIN14"],
                      WarehouseID=wid, WarehouseGLN=s["DestinationWarehouseGLN"], WarehouseName=s["DestinationWarehouseName"],
                      StorageZoneID=random.choice(zone_list), StorageCondition=cond, BatchExpiryDate=expiry,
                      AllocatedBinCapacityPacks=int(round(received * random.uniform(1.10, 1.25) / 100.0) * 100),
                      WarehouseTotalCapacityPacks=int(capacity.get(wid, 800000)), SourceSystem="WMS_DAILY_SNAPSHOT")
        start = max(pd.to_datetime(s["ActualDeliveryDate"]), d0)
        state[lot_id] = dict(row=static, close=0, base=max(received * random.uniform(0.008, 0.03), 1.0), age=0,
                             start=start, received=received, new=True)

    out = []
    day = d0
    while day <= d1:
        for lot_id, st in list(state.items()):
            if st.get("done") or day < st["start"]:
                continue
            r = dict(st["row"])
            expiry = pd.to_datetime(r["BatchExpiryDate"])
            dte = int((expiry - day).days)
            opening = st["close"]
            rec = put = dmg = shipped = picked = tout = expd = 0
            quarantine = 0
            status, activity = "Available", "Pick and dispatch"
            dock, acc, cc_var, cc_flag = np.nan, np.nan, 0, "N"
            if st["new"] and st["age"] == 0:                       # receipt day
                rec = st["received"]
                dmg = int(round(rec * random.uniform(0, 0.003)))
                put = rec - dmg
                close = put
                quarantine = close
                status, activity = "Quarantined", "Receive and putaway"
                dock = round(random.uniform(4, 12), 1)
            elif st["age"] < QUARANTINE_DAYS:                      # still in quarantine
                close = opening
                quarantine = close
                status, activity = "Quarantined", "Storage monitoring"
            elif dte <= 0:                                         # expired with stock left
                expd = opening
                close = 0
                status, activity = "Expired", "Expiry disposal pending"
            else:
                shipped = int(round(st["base"] * random.uniform(0.6, 1.4)))
                shipped = min(max(shipped, 1), opening)
                picked = min(shipped, int(round(shipped * random.uniform(0.94, 1.0))))
                if random.random() < 0.03:
                    dmg = min(opening - shipped, random.randint(1, 5))
                left = opening - shipped - dmg
                if left > 0 and random.random() < 0.03:
                    tout = min(left, int(round(opening * random.uniform(0.005, 0.02))))
                close = opening - shipped - dmg - tout
                acc = round(random.uniform(97.5, 100.0), 2)
                if random.random() < 0.05:
                    cc_flag, cc_var = "Y", random.randint(-5, 3)
                if close == 0:
                    status = "Depleted"
                elif dte <= NEAR_EXPIRY_DAYS:
                    status = "Near expiry"
            reserved = int(round(close * random.uniform(0.04, 0.16))) if status in ("Available", "Near expiry") else 0
            available = close - reserved if status in ("Available", "Near expiry") else 0
            inv_n += 1
            r.update(InventorySnapshotID=f"INV-{inv_n:09d}", SnapshotDate=day.strftime("%Y-%m-%d"), DaysToExpiry=dte,
                     InventoryStatus=status, OpeningQuantityPacks=opening, ReceivedQuantityPacks=rec, PutawayQuantityPacks=put,
                     QuarantineQuantityPacks=quarantine, AvailableQuantityPacks=available, ReservedQuantityPacks=reserved,
                     PickedQuantityPacks=picked, ShippedQuantityPacks=shipped, TransferInQuantityPacks=0,
                     TransferOutQuantityPacks=tout, DamagedQuantityPacks=dmg, ExpiredQuantityPacks=expd,
                     AdjustmentQuantityPacks=0, ClosingQuantityPacks=close,
                     StockoutFlag="Y" if status in ("Depleted", "Expired") else "N",
                     NearExpiryFlag="Y" if status == "Near expiry" else "N",
                     FEFOComplianceFlag="N" if random.random() < FEFO_BREACH_RATE else "Y",
                     CycleCountPerformedFlag=cc_flag, CycleCountVariancePacks=cc_var, DockToStockHours=dock,
                     OrderPickingAccuracyPct=acc, WarehouseActivityStatus=activity)
            out.append(r)
            st["close"] = close
            st["age"] += 1
            if status in ("Depleted", "Expired"):
                st["done"] = True
        day += timedelta(days=1)
    df = pd.DataFrame(out)[cols]
    return df, d0, d1, n_new


# ----------------------------------------------------------------------------- driver
def generate_ier_batches(num_batches=1, dry_run=False, seed=None):
    """num_batches=1 -> one new 30-day period. One DAG run calls this with num_batches=2."""
    if seed is not None:
        random.seed(seed)
        np.random.seed(seed)
    os.makedirs(LANDING_DIR, exist_ok=True)
    print("=" * 65)
    print("GENERATING IER INCREMENTAL BATCH(ES): manufacturing, delivery, warehouse")
    print("=" * 65)
    now = datetime.now()
    for b in range(1, num_batches + 1):
        ts = now.strftime("%Y%m%d_%H%M%S") + f"_b{b}"
        mfg, ship, wh = _read_all(MFG_RAW, "mfg"), _read_all(SHIP_RAW, "ship"), _read_all(WH_RAW, "wh")

        new_mfg, m0, m1 = make_manufacturing(mfg)
        new_ship = make_deliveries(ship, new_mfg)
        # the warehouse generator sees old + new lines/batches so lots can be created for lines due in the period
        ship_all = pd.concat([ship, new_ship], ignore_index=True)
        mfg_all = pd.concat([mfg, new_mfg], ignore_index=True)
        new_wh, w0, w1, n_new = make_snapshots(wh, ship_all, mfg_all)

        print(f"Batch {b} Manufacturing: {len(new_mfg):,} batches | orders {m0.date()} -> {m1.date()} | "
              f"{new_mfg['ManufacturingOrderID'].iloc[0]} .. {new_mfg['ManufacturingOrderID'].iloc[-1]}")
        print(f"Batch {b} Delivery     : {len(new_ship):,} lines | {new_ship['ShipmentID'].iloc[0]} .. {new_ship['ShipmentID'].iloc[-1]} "
              f"| delivered {new_ship['ActualDeliveryDate'].min()} -> {new_ship['ActualDeliveryDate'].max()}")
        print(f"Batch {b} Warehouse    : {len(new_wh):,} snapshots | {w0.date()} -> {w1.date()} | "
              f"{new_wh['WarehouseLotID'].nunique()} lots ({n_new} new) | {new_wh['InventorySnapshotID'].iloc[0]} .. {new_wh['InventorySnapshotID'].iloc[-1]}")
        late = ship_all[(pd.to_datetime(ship_all['ActualDeliveryDate']) < w0)]
        have = set(zip(wh["InboundShipmentID"], wh["InboundShipmentLineNumber"].astype(int)))
        orphan = sum((a, int(c)) not in have for a, c in zip(late["ShipmentID"], late["ShipmentLineNumber"]))
        if orphan:
            print(f"  [note] {orphan} delivery lines arrived before {w0.date()} and still have no lot (ignored)")
        if dry_run:
            print("Dry run: nothing written.")
            return
        paths = {"mfg": new_mfg, "ship": new_ship, "wh": new_wh}
        for kind, df in paths.items():
            df.to_csv(os.path.join(LANDING_DIR, f"incremental_{kind}_{ts}.csv"), index=False)
        _append_log([
            dict(generated_at=now.isoformat(timespec="seconds"), source="manufacturing", file=f"incremental_mfg_{ts}.csv",
                 rows=len(new_mfg), period_start=m0.date(), period_end=m1.date(),
                 total_value=int(new_mfg["ReleasedQuantityPacks"].sum())),
            dict(generated_at=now.isoformat(timespec="seconds"), source="delivery", file=f"incremental_ship_{ts}.csv",
                 rows=len(new_ship), period_start=new_ship["DispatchDate"].min(), period_end=new_ship["ActualDeliveryDate"].max(),
                 total_value=int(new_ship["ShippedQuantityPacks"].sum())),
            dict(generated_at=now.isoformat(timespec="seconds"), source="warehouse_snapshot", file=f"incremental_wh_{ts}.csv",
                 rows=len(new_wh), period_start=w0.date(), period_end=w1.date(),
                 total_value=int(new_wh.loc[new_wh["SnapshotDate"] == new_wh["SnapshotDate"].max(), "ClosingQuantityPacks"].sum())),
        ])


if __name__ == "__main__":
    generate_ier_batches(num_batches=1, dry_run="--dry-run" in sys.argv)
