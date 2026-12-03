#!/bin/zsh
# make prod-test: failure and upgrade scenarios on a local Kubernetes (kind) under load.
#   scripts/prodtest/run.sh [scenario ...]   (no arguments: all)
# For each scenario: load (a mix of test-bench queries, a client with retries like the go/php clients) +
# concurrent writes with a log of acknowledged _ids → failure → wait for green → verify written data → compare.
set -u
R=${0:A:h:h:h}            # ryntar
STAND=${STAND_DIR:-$R/..}
NS=ryntar
URL=${URL:-http://localhost:30920}
OUT=$R/docs/prodtest-results/$(date +%Y%m%d-%H%M%S)
mkdir -p $OUT
SUM=$OUT/summary.md
BASE=${COMPARE_BASELINE:-462}
LOAD_SECS=${LOAD_SECS:-90}
FAULT_AT=${FAULT_AT:-20}

k() { kubectl -n $NS "$@"; }
health() { curl -s -m 3 "$URL/_cluster/health" | python3 -c "import json,sys;print(json.load(sys.stdin)['status'])" 2>/dev/null || echo down; }
wait_green() {
  local t0=$(date +%s)
  for i in $(seq 600); do [[ $(health) == green ]] && { echo $(( $(date +%s) - t0 )); return; }; sleep 1; done
  echo timeout
}
# rollout finished: every StatefulSet/Deployment of the release at its update revision and all pods Ready
wait_stable() {
  for i in $(seq 300); do
    local ok=1
    for sts in ryntar-data ryntar-master; do
      local st=$(kubectl -n $NS get sts $sts -o jsonpath='{.status.currentRevision} {.status.updateRevision} {.status.readyReplicas} {.spec.replicas}' 2>/dev/null)
      local a=(${=st}); [[ ${#a} -eq 4 && ${a[1]} == ${a[2]} && ${a[3]} == ${a[4]} ]] || ok=0
    done
    [[ $(kubectl -n $NS get pods -l app=ryntar --no-headers 2>/dev/null | grep -cv " 1/1 *Running") -eq 0 ]] || ok=0
    (( ok )) && return 0
    sleep 2
  done
  return 1
}
leader() { curl -s "$URL/_cat/nodes" | awk '$3=="*"{print $4}'; }
compare() {
  local c=$(cd $STAND && ES_URL=$URL ./bin/difftest compare 2>&1 | grep -o "matched [0-9]* of [0-9]*" | awk '{print $2}')
  [[ $c != $BASE ]] && cp $STAND/reports/report.md $OUT/compare-$(date +%H%M%S).md 2>/dev/null
  echo $c
}

echo "# prod-test $(date '+%Y-%m-%d %H:%M')" > $SUM
echo "" >> $SUM
echo "Load: test-bench mix with 8 threads, client with 3 retries (like the go/php clients); _bulk writes of 200 into prodtest_writes." >> $SUM
echo "" >> $SUM
echo "| scenario | QPS | errors after retries | retries | error types | to green, s | written / lost | compare | result |" >> $SUM
echo "|---|---|---|---|---|---|---|---|---|" >> $SUM

# logs of all ryntar pods (including those created during the scenario) go to $OUT/<scenario>-logs/
logs_start() {
  local dir=$OUT/$1-logs; mkdir -p $dir
  ( typeset -A seen
    while true; do
      for p in $(kubectl -n $NS get pods -l app=ryntar -o jsonpath='{range .items[*]}{.metadata.name}/{.metadata.uid}{"\n"}{end}' 2>/dev/null); do
        [[ -n ${seen[$p]:-} ]] && continue
        seen[$p]=1
        # a pod in ContainerCreating has no log stream yet: retry until it starts
        ( for t in $(seq 90); do kubectl -n $NS logs -f ${p%%/*} --timestamps >> $dir/${p%%/*}-${p##*/}.log 2>/dev/null && break; sleep 2; done ) &
      done
      sleep 2
    done ) &
  LOGS_PID=$!
}
logs_stop() { kill $LOGS_PID 2>/dev/null; pkill -f "kubectl -n $NS logs -f" 2>/dev/null; true; }

scenario() {
  local name=$1; shift
  local fault="$1"; shift
  local recover="${1:-}"
  echo "== $name"
  wait_stable
  [[ $(wait_green) == timeout ]] && { echo "| $name | — | — | — | cluster not green before start | — | — | — | FAIL |" >> $SUM; return; }
  curl -s -XDELETE "$URL/prodtest_writes" >/dev/null
  logs_start $name
  (cd $STAND && ES_URL=$URL ./bin/loadtest -threads 8 -duration ${LOAD_SECS}s -warmup 0s -retries 3 -out $OUT/$name-load.json > $OUT/$name-load.txt 2>&1) &
  local lp=$!
  python3 $R/scripts/prodtest/writer.py run $URL $(( LOAD_SECS - 10 )) $OUT/$name-acked.txt > $OUT/$name-writer.txt 2>&1 &
  local wp=$!
  sleep $FAULT_AT
  echo "   fault: $fault"
  eval "$fault" >> $OUT/$name-fault.txt 2>&1
  if [[ -n $recover ]]; then sleep ${RECOVER_AFTER:-30}; echo "   recover: $recover"; eval "$recover" >> $OUT/$name-fault.txt 2>&1; fi
  wait $wp; wait $lp
  local tg=$(wait_green)
  local ver=$(python3 $R/scripts/prodtest/writer.py verify $URL $OUT/$name-acked.txt 2>&1 | tail -1)
  logs_stop
  # the write index is deleted before compare: test-bench queries over _all must not see it
  curl -s -XDELETE "$URL/prodtest_writes" >/dev/null
  local cmp=$(compare)
  # acceptable client errors (a correct error, as Elasticsearch returns it): connection reset / 503 retried by the
  # client, partial results, and a lost scroll/PIT context on a killed node (search_context_missing_exception, 404)
  python3 - "$name" "$OUT/$name-load.json" "$ver" "$tg" "$cmp" "$BASE" >> $SUM <<'EOF'
import json, sys
name, lf, ver, tg, cmp, base = sys.argv[1:]
try:
    l = json.load(open(lf)); a = l["all"]
    qps, errs, kinds, retried = round(a["qps"]), a["errors"], l.get("error_kinds", {}), l.get("retried", 0)
except Exception:
    qps, errs, kinds, retried = "—", "—", {}, "—"
try:
    v = json.loads(ver); data = f'{v["acked"]} / {v["missing_acked"]}'; dok = v["ok"]
except Exception:
    data, dok = ver[:60], False
ok = dok and cmp == base and tg != "timeout" and (errs == 0 or all(k in ("conn",) or k.startswith("503") or k == "partial" or k == "404:search_context_missing_exception" for k in kinds))
kinds_s = ", ".join(f"{k}: {n}" for k, n in sorted(kinds.items())) or "—"
print(f"| {name} | {qps} | {errs} | {retried} | {kinds_s} | {tg} | {data} | {cmp}/{base} | {'OK' if ok else 'FAIL'} |")
EOF
  tail -1 $SUM
}

# full cluster deletion (pods, PVCs, data in cluster storage) → new cluster → restore from snapshot
full_restore() {
  echo "== full_restore"
  local repo='{"type":"gcs","settings":{"bucket":"ryntar-snapshots","base_path":"prodtest","endpoint":"http://ryntar-gcs:4443"}}'
  [[ $(wait_green) == timeout ]] && { echo "| full_restore | — | — | — | cluster not green before start | — | — | — | FAIL |" >> $SUM; return; }
  curl -s -XDELETE "$URL/prodtest_writes" >/dev/null
  curl -s -XPUT "$URL/_snapshot/prod" -H 'content-type: application/json' -d "$repo" > $OUT/full_restore-fault.txt
  local before=$(curl -s "$URL/_cat/indices?h=index,docs.count" | grep -v '^\.' | sort)
  local t0=$(date +%s)
  curl -s -XPUT "$URL/_snapshot/prod/full?wait_for_completion=true" -H 'content-type: application/json' -d '{"indices":"*","include_global_state":true}' >> $OUT/full_restore-fault.txt
  local tsnap=$(( $(date +%s) - t0 ))
  helm -n $NS get values ryntar -o yaml > $OUT/values.yaml
  local oldprefix=$(helm -n $NS get values ryntar -o json | python3 -c 'import json,sys;print(json.load(sys.stdin).get("storage",{}).get("url","gcs://ryntar/cluster").split("/",3)[3])')
  helm -n $NS uninstall ryntar --wait >> $OUT/full_restore-fault.txt 2>&1
  k delete pvc -l app.kubernetes.io/instance=ryntar --ignore-not-found >> $OUT/full_restore-fault.txt 2>&1
  for p in $(k get pvc -o name | grep -E 'ryntar-(data|master)-'); do k delete $p >> $OUT/full_restore-fault.txt 2>&1; done
  # new cluster with a new data prefix in storage (the old cluster's data is not visible to it)
  helm -n $NS install ryntar $R/deploy/helm/ryntar -f $OUT/values.yaml --set storage.url=gcs://ryntar/cluster-$(date +%s) >> $OUT/full_restore-fault.txt 2>&1
  k rollout status statefulset/ryntar-data --timeout=900s >> $OUT/full_restore-fault.txt 2>&1
  until curl -fs -m 3 "$URL/_cluster/health" >/dev/null; do sleep 2; done
  local n0=$(curl -s "$URL/_cat/indices" | grep -vc '^$')
  t0=$(date +%s)
  curl -s -XPUT "$URL/_snapshot/prod" -H 'content-type: application/json' -d "$repo" >> $OUT/full_restore-fault.txt
  curl -s -XPOST "$URL/_snapshot/prod/full/_restore?wait_for_completion=true" -H 'content-type: application/json' -d '{"indices":"*","include_aliases":true}' >> $OUT/full_restore-fault.txt
  local tg=$(wait_green)
  local trest=$(( $(date +%s) - t0 ))
  local after=$(curl -s "$URL/_cat/indices?h=index,docs.count" | grep -v '^\.' | sort)
  echo "$before" > $OUT/full_restore-before.txt; echo "$after" > $OUT/full_restore-after.txt
  local same=no; [[ "$before" == "$after" && -n "$before" ]] && same=yes
  local cmp=$(compare)
  local res=FAIL; [[ $same == yes && $cmp == $BASE && $n0 -eq 0 && $tg != timeout ]] && res=OK
  # the deleted cluster's objects and the test snapshot are removed from the emulator (disk of the local machine)
  k exec ryntar-gcs-0 -- sh -c "rm -rf /storage/ryntar/$oldprefix /storage/ryntar-snapshots/prodtest" >> $OUT/full_restore-fault.txt 2>&1
  echo "| full_restore | — | — | — | snapshot ${tsnap} s, indices in the new cluster before restore: $n0, restore to green ${trest} s | $tg | indices and docs.count match: $same | $cmp/$BASE | $res |" >> $SUM
  tail -1 $SUM
}

ALL=(kill_data drain_data kill_master_leader kill_coordinator kill_two_nodes partition_node slow_network storage_down rolling_upgrade add_remove_node replicas_change full_restore)
SEL=(${@:-$ALL})

for s in $SEL; do
  case $s in
    kill_data) scenario kill_data "k delete pod ryntar-data-1 --grace-period=0 --force" ;;
    drain_data) scenario drain_data "k delete pod ryntar-data-2 --wait=false" ;;
    kill_master_leader) scenario kill_master_leader 'k delete pod $(leader) --grace-period=0 --force' ;;
    kill_coordinator) scenario kill_coordinator 'k delete pod $(k get pods -l role=coordinator -o name | head -1 | cut -d/ -f2) --grace-period=0 --force' ;;
    kill_two_nodes) scenario kill_two_nodes "k delete pod ryntar-data-0 ryntar-data-1 --grace-period=0 --force" ;;
    # network partition: a kind node (all its pods) is cut off from the others for 30 s
    partition_node) scenario partition_node "docker network disconnect kind ryntar-worker2" "docker network connect kind ryntar-worker2" ;;
    # slow node network: +100 ms delay for 30 s (tc netem in the kind node container)
    slow_network) scenario slow_network "docker exec ryntar-worker3 tc qdisc add dev eth0 root netem delay 100ms" "docker exec ryntar-worker3 tc qdisc del dev eth0 root" ;;
    storage_down) scenario storage_down "k scale statefulset ryntar-gcs --replicas=0" "k scale statefulset ryntar-gcs --replicas=1" ;;
    rolling_upgrade) scenario rolling_upgrade "helm upgrade ryntar $R/deploy/helm/ryntar -n $NS --reuse-values --set-string podAnnotations.rollout=$(date +%s) --set image.tag=${UPGRADE_TAG:-dev} && k rollout status statefulset/ryntar-data --timeout=600s" ;;
    add_remove_node) scenario add_remove_node "k scale statefulset ryntar-data --replicas=4" "k scale statefulset ryntar-data --replicas=3" ;;
    replicas_change) scenario replicas_change "curl -s -XPUT $URL/_all/_settings -H 'content-type: application/json' -d '{\"index\":{\"number_of_replicas\":2}}'" "curl -s -XPUT $URL/_all/_settings -H 'content-type: application/json' -d '{\"index\":{\"number_of_replicas\":1}}'" ;;
    full_restore) full_restore ;;
    *) echo "unknown scenario $s" ;;
  esac
done
echo ""; echo "Result: $SUM"; cat $SUM
grep -q "| FAIL |" $SUM && exit 1 || exit 0
