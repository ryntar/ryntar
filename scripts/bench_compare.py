#!/usr/bin/env python3
"""Compare a `ryntar bench --json` result against a baseline.
scripts/bench_compare.py base.json[,base2.json…] new.json[,new2.json…] [--max-ratio 1.5] [--metrics warm_p50,warm_p99,qps_n]
Of several runs the best number counts: what else ran on the machine makes a run slower, never faster.
Exit code 1 if any scenario got worse than the threshold (latencies grew or QPS dropped by more than max-ratio times)."""
import json, sys

def best(files):
    all = {}
    for run in (json.load(open(f)) for f in files.split(",")):
        for name, r in run.items():
            b = all.setdefault(name, {})
            for m, v in r.items():
                if v is not None and v > 0:
                    b[m] = (max if m.startswith("qps") else min)(b.get(m, v), v)
                else:
                    b.setdefault(m, v)
    return all

base, new = best(sys.argv[1]), best(sys.argv[2])
arg = lambda n, d: sys.argv[sys.argv.index(n) + 1] if n in sys.argv else d
ratio = float(arg("--max-ratio", "1.5"))
metrics = arg("--metrics", "warm_p50,warm_p99,qps_n").split(",")
bad = sum(not any(b.get(m, 0) > 0 for b in base.values()) for m in metrics)  # a metric the baseline does not have at all
print(f"| scenario | metric | baseline | now | ratio |\n|---|---|---|---|---|")
for name, b in base.items():
    n = new.get(name)
    if n is None:
        print(f"| {name} | — | — | missing from the new run | — |"); bad += 1; continue
    for m in metrics:
        if m not in b or b[m] <= 0:
            print(f"| {name} | {m} | missing or zero | — | — |")
            continue
        if not n.get(m) or n[m] < 0:  # nothing measured: the scenario did not run as it should
            print(f"| {name} | {m} | {b[m]:.3f} | missing or zero | ❌ |"); bad += 1; continue
        r = (b[m] / n[m]) if m.startswith("qps") else (n[m] / b[m])  # > 1 means worse
        flag = " ❌" if r > ratio else ""
        bad += r > ratio
        print(f"| {name} | {m} | {b[m]:.3f} | {n[m]:.3f} | {r:.2f}{flag} |")
sys.exit(1 if bad else 0)
