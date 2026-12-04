import pandas as pd
R = "data/raw/"
w = pd.read_csv(R+"04_warehouse_data.csv", parse_dates=["SnapshotDate"])
k = pd.read_csv(R+"01_master_data.csv")
ps = w.pivot_table(index="SnapshotDate", columns=["WarehouseID","MedicineID"], values="ClosingQuantityPacks", aggfunc="sum", fill_value=0)
po = w.pivot_table(index="SnapshotDate", columns=["WarehouseID","MedicineID"], values="ShippedQuantityPacks", aggfunc="sum", fill_value=0)
avg30 = po.rolling(30, min_periods=1).mean()
valid = avg30 > 0
cover = ps.div(avg30.where(valid))
cover.index.name = "SnapshotDate"
cv = cover.stack(["WarehouseID","MedicineID"]).rename("cover").reset_index().dropna()
cv = cv.merge(k[["MedicineID","SafetyStockDays"]], on="MedicineID")
print("pair-days with demand:", len(cv))
print("cover percentiles (days):"); print(cv.cover.describe(percentiles=[.05,.25,.5,.75,.9,.95]).round(1).to_string())
print("zero stock %:", round((cv.cover == 0).mean()*100, 1))
print("cover < safety stock days %:", round((cv.cover < cv.SafetyStockDays).mean()*100, 1))
print("cover < 0.5 x safety %:", round((cv.cover < 0.5*cv.SafetyStockDays).mean()*100, 1))
print("cover > 2 x safety %:", round((cv.cover > 2*cv.SafetyStockDays).mean()*100, 1))
print("cover > 3 x safety %:", round((cv.cover > 3*cv.SafetyStockDays).mean()*100, 1))
print("cover > 120 days %:", round((cv.cover > 120).mean()*100, 1))
print("zero stock % by warehouse:")
print(cv.assign(z=cv.cover == 0).groupby("WarehouseID").z.mean().mul(100).round(1).to_string())
print("last date, share zero stock:", round((cv[cv.SnapshotDate == cv.SnapshotDate.max()].cover == 0).mean()*100, 1))
