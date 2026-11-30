#!/usr/bin/env python3
"""Сравнение результата `coredb bench --json` с базовой точкой.
scripts/bench_compare.py base.json new.json [--max-ratio 1.5] [--metrics warm_p50,warm_p99,qps_n]
Код возврата 1, если какой-либо сценарий стал хуже порога (задержки выросли или QPS упал более чем в max-ratio раз)."""
import json, sys
base, new = json.load(open(sys.argv[1])), json.load(open(sys.argv[2]))
arg = lambda n, d: sys.argv[sys.argv.index(n) + 1] if n in sys.argv else d
ratio = float(arg("--max-ratio", "1.5"))
metrics = arg("--metrics", "warm_p50,warm_p99,qps_n").split(",")
bad = 0
print(f"| сценарий | метрика | база | сейчас | отношение |\n|---|---|---|---|---|")
for name, b in base.items():
    n = new.get(name)
    if n is None:
        print(f"| {name} | — | — | нет в новом прогоне | — |"); bad += 1; continue
    for m in metrics:
        if m not in b or b[m] <= 0:
            continue
        r = (b[m] / n[m]) if m.startswith("qps") else (n[m] / b[m])  # > 1 — стало хуже
        flag = " ❌" if r > ratio else ""
        bad += r > ratio
        print(f"| {name} | {m} | {b[m]:.3f} | {n[m]:.3f} | {r:.2f}{flag} |")
sys.exit(1 if bad else 0)
