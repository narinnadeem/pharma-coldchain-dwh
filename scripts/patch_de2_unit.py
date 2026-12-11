"""Fixes the unit of the DE 2 card "IoT readings in staging (latest snapshot)": it showed 329.0 GB, it must be a plain count (329 K).
Run from the project root:  python scripts\\patch_de2_unit.py     then:  docker restart grafana
"""
import glob
import json
import os

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "grafana", "dashboards")
fixed = 0
for f in sorted(glob.glob(os.path.join(ROOT, "*.json"))):
    with open(f, encoding="utf-8") as fh:
        d = json.load(fh)
    hit = False
    for p in d.get("panels", []):
        if p.get("title", "").startswith("IoT readings in staging"):
            fc = p.setdefault("fieldConfig", {})
            old = fc.setdefault("defaults", {}).get("unit")
            fc["defaults"]["unit"] = "short"
            for o in fc.get("overrides", []):
                for pr in o.get("properties", []):
                    if pr.get("id") == "unit":
                        pr["value"] = "short"
            print(f"{os.path.basename(f)}: '{p['title']}' unit {old} -> short")
            hit = True
            fixed += 1
    if hit:
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(d, fh, indent=1, ensure_ascii=False)
print("panels fixed:", fixed)
