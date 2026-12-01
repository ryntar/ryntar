#!/bin/zsh
# make prod-test: сценарии отказов и обновлений на локальном Kubernetes (kind) под нагрузкой.
#   scripts/prodtest/run.sh [сценарий ...]   (без аргументов — все)
# Для каждого сценария: нагрузка (смесь запросов стенда, клиент с повторами как go/php-клиенты) +
# параллельная запись с журналом подтверждённых _id → сбой → ожидание green → проверка записанного → compare.
set -u
R=${0:A:h:h:h}            # coredb
STAND=${STAND_DIR:-$R/..}
NS=coredb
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
leader() { curl -s "$URL/_cat/nodes" | awk '$3=="*"{print $4}'; }
compare() {
  local c=$(cd $STAND && ES_URL=$URL ./bin/difftest compare 2>&1 | grep -o "совпало [0-9]* из [0-9]*" | awk '{print $2}')
  [[ $c != $BASE ]] && cp $STAND/reports/report.md $OUT/compare-$(date +%H%M%S).md 2>/dev/null
  echo $c
}

echo "# prod-test $(date '+%Y-%m-%d %H:%M')" > $SUM
echo "" >> $SUM
echo "Нагрузка: смесь стенда 8 потоков, клиент с 3 повторами (как go/php-клиенты); запись _bulk по 200 в prodtest_writes." >> $SUM
echo "" >> $SUM
echo "| сценарий | QPS | ошибки после повторов | повторов | виды ошибок | до green, с | записано / потеряно | compare | итог |" >> $SUM
echo "|---|---|---|---|---|---|---|---|---|" >> $SUM

scenario() {
  local name=$1; shift
  local fault="$1"; shift
  local recover="${1:-}"
  echo "== $name"
  [[ $(wait_green) == timeout ]] && { echo "| $name | — | — | — | кластер не green до начала | — | — | — | FAIL |" >> $SUM; return; }
  curl -s -XDELETE "$URL/prodtest_writes" >/dev/null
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
  # индекс записи удаляется до compare: запросы стенда по _all не должны его видеть
  curl -s -XDELETE "$URL/prodtest_writes" >/dev/null
  local cmp=$(compare)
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
ok = dok and cmp == base and tg != "timeout" and (errs == 0 or all(k in ("conn",) or k.startswith("503") or k == "partial" for k in kinds))
kinds_s = ", ".join(f"{k}: {n}" for k, n in sorted(kinds.items())) or "—"
print(f"| {name} | {qps} | {errs} | {retried} | {kinds_s} | {tg} | {data} | {cmp}/{base} | {'OK' if ok else 'FAIL'} |")
EOF
  tail -1 $SUM
}

# полное удаление кластера (поды, PVC, данные в хранилище кластера) → новый кластер → восстановление из снапшота
full_restore() {
  echo "== full_restore"
  local repo='{"type":"gcs","settings":{"bucket":"coredb-snapshots","base_path":"prodtest","endpoint":"http://coredb-gcs:4443"}}'
  [[ $(wait_green) == timeout ]] && { echo "| full_restore | — | — | — | кластер не green до начала | — | — | — | FAIL |" >> $SUM; return; }
  curl -s -XDELETE "$URL/prodtest_writes" >/dev/null
  curl -s -XPUT "$URL/_snapshot/prod" -H 'content-type: application/json' -d "$repo" > $OUT/full_restore-fault.txt
  local before=$(curl -s "$URL/_cat/indices?h=index,docs.count" | grep -v '^\.' | sort)
  local t0=$(date +%s)
  curl -s -XPUT "$URL/_snapshot/prod/full?wait_for_completion=true" -H 'content-type: application/json' -d '{"indices":"*","include_global_state":true}' >> $OUT/full_restore-fault.txt
  local tsnap=$(( $(date +%s) - t0 ))
  helm -n $NS get values coredb -o yaml > $OUT/values.yaml
  helm -n $NS uninstall coredb --wait >> $OUT/full_restore-fault.txt 2>&1
  k delete pvc -l app.kubernetes.io/instance=coredb --ignore-not-found >> $OUT/full_restore-fault.txt 2>&1
  for p in $(k get pvc -o name | grep -E 'coredb-(data|master)-'); do k delete $p >> $OUT/full_restore-fault.txt 2>&1; done
  # новый кластер с новым префиксом данных в хранилище (старые данные кластера ему не видны)
  helm -n $NS install coredb $R/deploy/helm/coredb -f $OUT/values.yaml --set storage.url=gcs://coredb/cluster-$(date +%s) >> $OUT/full_restore-fault.txt 2>&1
  k rollout status statefulset/coredb-data --timeout=900s >> $OUT/full_restore-fault.txt 2>&1
  until curl -fs -m 3 "$URL/_cluster/health" >/dev/null; do sleep 2; done
  local n0=$(curl -s "$URL/_cat/indices" | grep -vc '^$')
  t0=$(date +%s)
  curl -s -XPUT "$URL/_snapshot/prod" -H 'content-type: application/json' -d "$repo" >> $OUT/full_restore-fault.txt
  curl -s -XPOST "$URL/_snapshot/prod/full/_restore?wait_for_completion=true" -H 'content-type: application/json' -d '{"indices":"*","include_aliases":true}' >> $OUT/full_restore-fault.txt
  local tg=$(wait_green)
  local trest=$(( $(date +%s) - t0 ))
  local after=$(curl -s "$URL/_cat/indices?h=index,docs.count" | grep -v '^\.' | sort)
  local same=no; [[ "$before" == "$after" && -n "$before" ]] && same=yes
  local cmp=$(compare)
  local res=FAIL; [[ $same == yes && $cmp == $BASE && $n0 -eq 0 && $tg != timeout ]] && res=OK
  echo "| full_restore | — | — | — | снапшот ${tsnap} с, индексов в новом кластере до restore: $n0, restore до green ${trest} с | $tg | индексы и docs.count совпали: $same | $cmp/$BASE | $res |" >> $SUM
  tail -1 $SUM
}

ALL=(kill_data drain_data kill_master_leader kill_coordinator kill_two_nodes partition_node slow_network storage_down rolling_upgrade add_remove_node replicas_change full_restore)
SEL=(${@:-$ALL})

for s in $SEL; do
  case $s in
    kill_data) scenario kill_data "k delete pod coredb-data-1 --grace-period=0 --force" ;;
    drain_data) scenario drain_data "k delete pod coredb-data-2 --wait=false" ;;
    kill_master_leader) scenario kill_master_leader 'k delete pod $(leader) --grace-period=0 --force' ;;
    kill_coordinator) scenario kill_coordinator 'k delete pod $(k get pods -l role=coordinator -o name | head -1 | cut -d/ -f2) --grace-period=0 --force' ;;
    kill_two_nodes) scenario kill_two_nodes "k delete pod coredb-data-0 coredb-data-1 --grace-period=0 --force" ;;
    # раздел сети: узел kind (все его поды) отрезан от остальных на 30 с
    partition_node) scenario partition_node "docker network disconnect kind coredb-worker2" "docker network connect kind coredb-worker2" ;;
    # медленная сеть узла: +100 мс задержки на 30 с (tc netem в контейнере узла kind)
    slow_network) scenario slow_network "docker exec coredb-worker3 tc qdisc add dev eth0 root netem delay 100ms" "docker exec coredb-worker3 tc qdisc del dev eth0 root" ;;
    storage_down) scenario storage_down "k scale statefulset coredb-gcs --replicas=0" "k scale statefulset coredb-gcs --replicas=1" ;;
    rolling_upgrade) scenario rolling_upgrade "helm upgrade coredb $R/deploy/helm/coredb -n $NS --reuse-values --set-string podAnnotations.rollout=$(date +%s) --set image.tag=${UPGRADE_TAG:-dev} && k rollout status statefulset/coredb-data --timeout=600s" ;;
    add_remove_node) scenario add_remove_node "k scale statefulset coredb-data --replicas=4" "k scale statefulset coredb-data --replicas=3" ;;
    replicas_change) scenario replicas_change "curl -s -XPUT $URL/_all/_settings -H 'content-type: application/json' -d '{\"index\":{\"number_of_replicas\":2}}'" "curl -s -XPUT $URL/_all/_settings -H 'content-type: application/json' -d '{\"index\":{\"number_of_replicas\":1}}'" ;;
    full_restore) full_restore ;;
    *) echo "unknown scenario $s" ;;
  esac
done
echo ""; echo "Итог: $SUM"; cat $SUM
grep -q "| FAIL |" $SUM && exit 1 || exit 0
