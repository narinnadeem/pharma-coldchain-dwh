"""Sets the auto-refresh of every provisioned Grafana dashboard to 30 s (less CPU and heat on the laptop).
Run from the project root:  python scripts\\set_grafana_refresh.py
Then:  docker restart grafana
"""
import glob
import json
import os

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "grafana", "dashboards")
for f in sorted(glob.glob(os.path.join(ROOT, "*.json"))):
    with open(f, encoding="utf-8") as fh:
        d = json.load(fh)
    old = d.get("refresh")
    d["refresh"] = "30s"
    with open(f, "w", encoding="utf-8") as fh:
        json.dump(d, fh, indent=1, ensure_ascii=False)
    print(f"{os.path.basename(f):<34} refresh {old} -> 30s")
