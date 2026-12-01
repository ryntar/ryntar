#!/usr/bin/env python3
"""Summary of criterion results: scripts/bench_summary.py [prefix] → markdown table (mean time)."""
import json, pathlib, sys
root = pathlib.Path("target/criterion")
pref = sys.argv[1] if len(sys.argv) > 1 else ""
rows = []
for est in sorted(root.glob("**/new/estimates.json")):
    name = str(est.parent.parent.relative_to(root))
    if not name.startswith(pref):
        continue
    ns = json.load(open(est))["mean"]["point_estimate"]
    thr = ""
    bm = est.parent / "benchmark.json"
    if bm.exists():
        t = json.load(open(bm)).get("throughput")
        if t and "Elements" in t:
            thr = f"{ns / t['Elements']:.2f} ns/element"
        elif t and "Bytes" in t:
            thr = f"{t['Bytes'] / ns * 1e9 / 1e6:.0f} MB/s"
    unit = [(1e9, "s"), (1e6, "ms"), (1e3, "us"), (1, "ns")]
    u = next(x for x in unit if ns >= x[0] or x[0] == 1)
    rows.append((name, f"{ns / u[0]:.2f} {u[1]}", thr))
print("| benchmark | time | per element |\n|---|---|---|")
for r in rows:
    print(f"| `{r[0]}` | {r[1]} | {r[2]} |")
