#!/bin/zsh
# Load comparison in the same kind cluster: the stand's query mix against the cluster at $URL,
# 8 / 16 / 64 client threads, 60 s each (after a 10 s warm-up), request cache off and on.
#   scripts/prodtest/loadcmp.sh <label>          URL=http://localhost:30920
# Results: docs/prodtest-results/loadcmp-<label>-<ts>/{t<threads>-<cache>.json,summary.md}
set -u
R=${0:A:h:h:h}
STAND=${STAND_DIR:-$R/..}
URL=${URL:-http://localhost:30920}
LABEL=${1:-cluster}
OUT=$R/docs/prodtest-results/loadcmp-$LABEL-$(date +%Y%m%d-%H%M%S)
mkdir -p $OUT
for cache in false true; do
  for t in 8 16 64; do
    (cd $STAND && ES_URL=$URL ./bin/loadtest -threads $t -duration 60s -warmup 10s -request-cache=$cache -out $OUT/t$t-$cache.json > $OUT/t$t-$cache.txt 2>&1)
    head -1 $OUT/t$t-$cache.txt
  done
done
python3 - $OUT $LABEL <<'EOF'
import json, sys, glob, os
out, label = sys.argv[1:]
rows = ["| threads | cache | qps | p50 ms | p95 ms | p99 ms | errors |", "|---|---|---|---|---|---|---|"]
for cache in ["false", "true"]:
    for t in [8, 16, 64]:
        try:
            a = json.load(open(f"{out}/t{t}-{cache}.json"))["all"]
            rows.append(f"| {t} | {cache} | {a['qps']:.0f} | {a['p50']:.2f} | {a.get('p95', float('nan')):.2f} | {a['p99']:.2f} | {a['errors']} |")
        except Exception as e:
            rows.append(f"| {t} | {cache} | — | — | — | — | {e} |")
open(f"{out}/summary.md", "w").write(f"# load: {label}\n\n" + "\n".join(rows) + "\n")
print("\n".join(rows))
EOF
