"""
Profiles the raw files for Phase 3 (EET): 07 IoT streaming data and its links to files 01, 03, 04.
Run from the project root:  python -W ignore scripts\\profile_eet.py
It prints to the screen AND saves everything to data\\profile_eet.txt (attach that file to the chat).
It only READS files. It changes nothing.
"""
import os
import re
import glob

import pandas as pd

BASE = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RAW = os.path.join(BASE, "data", "raw")
OUT = os.path.join(BASE, "data", "profile_eet.txt")
_lines = []


def say(text=""):
    print(text)
    _lines.append(str(text))


def shape_of(value):
    """ID pattern: digits -> 9, letters -> A. 'SR000123' becomes 'AA999999'."""
    return re.sub(r"[A-Za-z]", "A", re.sub(r"\d", "9", str(value)))


def find_file(prefix):
    hits = sorted(glob.glob(os.path.join(RAW, prefix + "*.csv")))
    return hits[0] if hits else None


def load(prefix):
    p = find_file(prefix)
    if not p:
        say(f"[missing] no file starting with {prefix} in {RAW}")
        return None
    return pd.read_csv(p, dtype=str, keep_default_na=True, low_memory=False)


def main():
    say("=" * 70)
    say("EET PROFILE (read only)")
    say("=" * 70)
    files = {}
    for pre in ["01_", "02_", "03_", "04_", "05_", "06_", "07_"]:
        df = load(pre)
        files[pre] = df
        if df is not None:
            say(f"{os.path.basename(find_file(pre)):<40} rows={len(df):>9,}  columns={df.shape[1]}")
    iot = files["07_"]
    if iot is None:
        say("File 07 not found. Stop.")
        return

    say("\n" + "=" * 70)
    say("1. FILE 07: COLUMN BY COLUMN")
    say("=" * 70)
    for c in iot.columns:
        s = iot[c]
        nn = s.dropna()
        num = pd.to_numeric(nn, errors="coerce")
        is_num = len(nn) > 0 and num.notna().mean() > 0.98
        info = f"{c:<34} nulls={s.isna().sum():>7,} distinct={nn.nunique():>8,}"
        if is_num:
            info += f"  numeric min={num.min():g} median={num.median():g} max={num.max():g}"
        else:
            dt = pd.to_datetime(nn.head(2000), errors="coerce")
            if len(nn) and dt.notna().mean() > 0.98 and re.search(r"date|time|ts", c, re.I):
                full = pd.to_datetime(nn, errors="coerce")
                info += f"  datetime min={full.min()} max={full.max()}"
            elif nn.nunique() <= 25:
                info += "  values=" + ", ".join(f"{k}:{v}" for k, v in nn.value_counts().items())
            else:
                pats = nn.head(5000).map(shape_of).value_counts().head(3)
                info += "  sample=" + " | ".join(map(str, nn.head(3))) + "  pattern=" + ", ".join(f"{k}({v})" for k, v in pats.items())
        say(info)

    say("\nFirst 5 rows of file 07:")
    say(iot.head(5).T.to_string())

    say("\n" + "=" * 70)
    say("2. LINKS: which 07 columns find their values in files 01, 02, 03, 04, 05")
    say("=" * 70)
    say("(share of distinct non-null 07 values that also exist in the other column; >= 50% only)")
    obj_cols = [c for c in iot.columns if 1 < iot[c].nunique() <= 400000 and not re.search(r"timestamp|latitude|longitude|reading|value|temp|humid|shock|battery", c, re.I)]
    found = False
    for c in obj_cols:
        mine = set(iot[c].dropna().unique())
        if not mine:
            continue
        for pre in ["01_", "02_", "03_", "04_", "05_"]:
            other = files[pre]
            if other is None:
                continue
            for oc in other.columns:
                theirs = set(other[oc].dropna().unique())
                if not theirs or len(theirs) < 2:
                    continue
                share = len(mine & theirs) / len(mine)
                if share >= 0.5:
                    found = True
                    say(f"  07.{c} ({len(mine):,} distinct) -> {pre}{oc} ({len(theirs):,} distinct): {100*share:.1f}% found")
    if not found:
        say("  no link found with 50% or more")

    say("\n" + "=" * 70)
    say("3. TIME: dates, rows per day, reading rhythm")
    say("=" * 70)
    ts_cols = [c for c in iot.columns if re.search(r"timestamp|datetime|readingtime|eventtime", c, re.I)]
    id_cols = [c for c in iot.columns if re.search(r"device|sensor|vehicle|truck|asset", c, re.I) and iot[c].nunique() < 5000]
    for tc in ts_cols[:2]:
        t = pd.to_datetime(iot[tc], errors="coerce")
        say(f"{tc}: min={t.min()} max={t.max()} unparsable={t.isna().sum():,}")
        per_day = t.dt.date.value_counts().sort_index()
        say(f"  days with data={len(per_day):,}  rows/day min={per_day.min()} median={int(per_day.median())} max={per_day.max()}")
        say("  rows per year-month (first 40):")
        say("    " + t.dt.to_period("M").value_counts().sort_index().head(40).to_string().replace("\n", "\n    "))
        say(f"  sorted by {tc}? {t.dropna().is_monotonic_increasing}")
        for ic in id_cols[:3]:
            tmp = pd.DataFrame({"i": iot[ic], "t": t}).dropna().sort_values(["i", "t"])
            gap = tmp.groupby("i")["t"].diff().dropna().dt.total_seconds() / 60
            if len(gap):
                say(f"  gap between readings per {ic} (minutes): median={gap.median():.1f} p10={gap.quantile(.1):.1f} p90={gap.quantile(.9):.1f} max={gap.max():.1f}")
    for ic in id_cols:
        say(f"\nRows per {ic}: distinct={iot[ic].nunique():,}  min={iot[ic].value_counts().min()}  max={iot[ic].value_counts().max()}")
        say("  top 8: " + ", ".join(f"{k}:{v}" for k, v in iot[ic].value_counts().head(8).items()))

    say("\n" + "=" * 70)
    say("4. FLAGS: what do the breach / excursion flags really mean?")
    say("=" * 70)
    flag_cols = [c for c in iot.columns if re.search(r"flag|breach|excursion|alert|alarm", c, re.I)]
    num_cols = [c for c in iot.columns if c not in flag_cols and pd.to_numeric(iot[c].dropna().head(5000), errors="coerce").notna().mean() > 0.98 and iot[c].nunique() > 10]
    for fc in flag_cols:
        say(f"\n{fc}: " + ", ".join(f"{k}:{v}" for k, v in iot[fc].value_counts(dropna=False).head(8).items()))
        if iot[fc].nunique() <= 5:
            rows = []
            for nc in num_cols[:12]:
                v = pd.to_numeric(iot[nc], errors="coerce")
                g = v.groupby(iot[fc]).agg(["mean", "min", "max"]).round(2)
                rows.append(f"    {nc:<30} " + " | ".join(f"{k}: mean {r['mean']} [{r['min']}..{r['max']}]" for k, r in g.iterrows()))
            say("  numeric columns by flag value:")
            for r in rows:
                say(r)
    cat_cols = [c for c in iot.columns if iot[c].nunique() <= 12 and c not in flag_cols]
    if len(flag_cols) and cat_cols:
        say("\nFlag share per category column (first flag column):")
        f0 = flag_cols[0]
        for cc in cat_cols[:6]:
            say(f"  {cc}:")
            tab = pd.crosstab(iot[cc], iot[f0])
            say("    " + tab.to_string().replace("\n", "\n    "))

    say("\n" + "=" * 70)
    say("5. FILE 01: which columns hold temperature / humidity limits per medicine?")
    say("=" * 70)
    m = files["01_"]
    if m is not None:
        cols = [c for c in m.columns if re.search(r"temp|humid|storage|cold|transport|min|max|excursion|stability", c, re.I)]
        say("columns: " + ", ".join(cols))
        if cols:
            say(m[cols].drop_duplicates().head(12).to_string())

    say("\n" + "=" * 70)
    say("6. FILE 03 and 04: columns that can link to devices, vehicles, zones")
    say("=" * 70)
    for pre in ["03_", "04_"]:
        d = files[pre]
        if d is not None:
            hit = [c for c in d.columns if re.search(r"vehicle|truck|device|sensor|seal|zone|carrier|temperature|monitor|reefer|container", c, re.I)]
            say(f"{pre}: " + ", ".join(hit))
            for c in hit[:8]:
                say(f"   {c}: distinct={d[c].nunique()}  sample=" + " | ".join(map(str, d[c].dropna().unique()[:4])))

    say("\n" + "=" * 70)
    say("7. DATA FOLDERS (how much synthetic data exists already)")
    say("=" * 70)
    for sub in ["raw", "landing"]:
        p = os.path.join(BASE, "data", sub)
        fs = sorted(os.listdir(p)) if os.path.isdir(p) else []
        say(f"data\\{sub}: {len(fs)} files")
        for f in fs[:15]:
            say(f"   {f}  ({os.path.getsize(os.path.join(p, f)) / 1048576:.2f} MB)")
    with open(OUT, "w", encoding="utf-8") as fh:
        fh.write("\n".join(_lines))
    print(f"\nSaved to {OUT}")


if __name__ == "__main__":
    main()
