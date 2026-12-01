#!/bin/zsh
# Soak test on the local kind cluster: continuous query load + bounded write churn for SOAK_HOURS;
# samples per-pod memory, fds, segments and disk every minute; checks that they plateau.
#   scripts/prodtest/soak.sh            SOAK_HOURS=3
set -u
R=${0:A:h:h:h}
STAND=${STAND_DIR:-$R/..}
NS=coredb
URL=${URL:-http://localhost:30920}
H=${SOAK_HOURS:-3}
SECS=$(( H * 3600 ))
OUT=$R/docs/prodtest-results/soak-$(date +%Y%m%d-%H%M%S)
mkdir -p $OUT
python3 $R/scripts/prodtest/writer.py churn $URL $SECS 200000 > $OUT/writer.txt 2>&1 &
WP=$!
( cd $STAND && ES_URL=$URL ./bin/loadtest -threads 8 -duration ${SECS}s -warmup 0s -retries 3 -out $OUT/load.json > $OUT/load.txt 2>&1 ) &
LP=$!
echo "ts,pod,rss,fds,segments,disk,docs" > $OUT/samples.csv
end=$(( $(date +%s) + SECS ))
while (( $(date +%s) < end )); do
  for p in $(kubectl -n $NS get pods -l role=data -o name | cut -d/ -f2); do
    kubectl -n $NS port-forward pod/$p 19400:9200 >/dev/null 2>&1 &
    local_pf=$!
    sleep 1
    curl -s -m 5 localhost:19400/_prometheus/metrics > $OUT/.m 2>/dev/null
    kill $local_pf 2>/dev/null; wait $local_pf 2>/dev/null
    python3 - "$p" "$OUT/.m" >> $OUT/samples.csv <<'PY'
import sys, time
pod, path = sys.argv[1], sys.argv[2]; v = {"rss": 0, "fds": 0, "seg": 0, "disk": 0, "docs": 0}
for l in open(path):
    if l.startswith("#"): continue
    k, _, x = l.rpartition(" ")
    try: x = float(x)
    except ValueError: continue
    if k == "coredb_process_resident_bytes": v["rss"] = x
    elif k == "coredb_process_open_fds": v["fds"] = x
    elif k.startswith("coredb_index_segments"): v["seg"] += x
    elif k == "coredb_disk_used_bytes": v["disk"] = x
    elif k.startswith("coredb_index_docs"): v["docs"] += x
if v["rss"]:
    print(f'{int(time.time())},{pod},{int(v["rss"])},{int(v["fds"])},{int(v["seg"])},{int(v["disk"])},{int(v["docs"])}')
PY
  done
  sleep 60
done
wait $WP $LP
python3 - $OUT <<'PY'
import csv, sys, json, statistics as st
out = sys.argv[1]; rows = list(csv.DictReader(open(f"{out}/samples.csv")))
pods = sorted({r["pod"] for r in rows}); lines = ["| pod | metric | first 30 min (avg) | last 30 min (avg) | max | change |", "|---|---|---|---|---|---|"]
for p in pods:
    rs = [r for r in rows if r["pod"] == p]
    t0, t1 = int(rs[0]["ts"]), int(rs[-1]["ts"])
    for m in ["rss", "fds", "segments", "disk"]:
        a = [int(r[m]) for r in rs if int(r["ts"]) < t0 + 1800] or [0]
        b = [int(r[m]) for r in rs if int(r["ts"]) > t1 - 1800] or [0]
        fa, fb = st.mean(a), st.mean(b)
        ch = (fb - fa) / fa * 100 if fa else 0
        lines.append(f"| {p} | {m} | {fa:,.0f} | {fb:,.0f} | {max(int(r[m]) for r in rs):,} | {ch:+.1f}% |")
try:
    l = json.load(open(f"{out}/load.json"))["all"]; lines.append(f"\nload: qps {l['qps']:.0f}, p50 {l['p50']:.2f} ms, p99 {l['p99']:.2f} ms, errors {l['errors']}")
except Exception as e:
    lines.append(f"\nload summary unavailable: {e}")
lines.append("writer: " + open(f"{out}/writer.txt").read().strip())
open(f"{out}/summary.md", "w").write("\n".join(lines) + "\n"); print("\n".join(lines))
PY
