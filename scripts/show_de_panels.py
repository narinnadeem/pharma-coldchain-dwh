import json, glob
for f in sorted(glob.glob("grafana/dashboards/0[123]_*.json")):
    d = json.load(open(f, encoding="utf-8-sig"))
    print("\n##", f, "|", d.get("title"), "| uid", d.get("uid"))
    for p in d["panels"]:
        print("-", p["type"], "|", p.get("title"), "|", p["gridPos"])
        for x in p.get("targets", []):
            print("    SQL:", " ".join(x.get("rawSql", "").split()))
