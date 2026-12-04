import pandas as pd
d = pd.read_csv("data/raw/04_warehouse_data.csv")
print("rows:", len(d), "| lots:", d.WarehouseLotID.nunique(), "| medicines:", d.MedicineID.nunique())
print("dates:", d.SnapshotDate.min(), "to", d.SnapshotDate.max())
print("last ID:", d.InventorySnapshotID.max())
print(d.WarehouseID.value_counts().to_string())
for c in ["InventoryStatus","StockoutFlag","NearExpiryFlag","FEFOComplianceFlag","StorageCondition","WarehouseActivityStatus"]:
    print("\n" + c); print(d[c].value_counts(dropna=False).to_string())
print("\nDaysToExpiry min/max:", d.DaysToExpiry.min(), d.DaysToExpiry.max())
print("ClosingQuantityPacks min/max:", d.ClosingQuantityPacks.min(), d.ClosingQuantityPacks.max())
print("capacity per warehouse:"); print(d.groupby("WarehouseID").WarehouseTotalCapacityPacks.agg(["min","max"]).to_string())
print("nulls:"); print(d.isna().sum()[d.isna().sum() > 0].to_string())
