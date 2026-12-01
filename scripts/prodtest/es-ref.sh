#!/bin/zsh
# Reference measurement: Elasticsearch 9.5.7 (3 nodes, same per-node resources as coredb data pods) in the same kind
# cluster, same data, same query mix. coredb is uninstalled first (the machine cannot hold both) and reinstalled after.
#   scripts/prodtest/es-ref.sh
set -eu
R=${0:A:h:h:h}
STAND=${STAND_DIR:-$R/..}
URL=http://localhost:30920
helm -n coredb get values coredb -o yaml > /tmp/coredb-values-$$.yaml
helm -n coredb uninstall coredb --wait || true
for p in $(kubectl -n coredb get pvc -o name); do kubectl -n coredb delete $p; done
kind load docker-image esbench-es:9.5.7 --name coredb
kubectl apply -f $R/deploy/bench/es-cluster.yaml
kubectl -n esref rollout status statefulset/es --timeout=900s
until curl -fs "$URL/_cluster/health?wait_for_status=green&timeout=5s" >/dev/null; do sleep 3; done
curl -s "$URL" | grep '"number"'
(cd $STAND && ES_URL=$URL ./bin/seed -size small)
curl -s -XPUT "$URL/_all/_settings" -H 'content-type: application/json' -d '{"index":{"number_of_replicas":1}}' >/dev/null
until curl -fs "$URL/_cluster/health?wait_for_status=green&timeout=5s" >/dev/null; do sleep 3; done
(cd $STAND && ES_URL=$URL ./bin/difftest compare 2>&1 | tail -1)
$R/scripts/prodtest/loadcmp.sh elasticsearch
kubectl get pods -n esref -o wide
# back to coredb
kubectl delete -f $R/deploy/bench/es-cluster.yaml --wait
helm -n coredb install coredb $R/deploy/helm/coredb -f /tmp/coredb-values-$$.yaml --set storage.url=gcs://coredb/cluster-$(date +%s)
kubectl -n coredb rollout status statefulset/coredb-data --timeout=1200s
until curl -fs "$URL/_cluster/health" >/dev/null; do sleep 3; done
(cd $STAND && ES_URL=$URL ./bin/seed -size small)
curl -s -XPUT "$URL/_all/_settings" -H 'content-type: application/json' -d '{"index":{"number_of_replicas":1}}' >/dev/null
until [[ $(curl -s "$URL/_cluster/health" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])') == green ]]; do sleep 3; done
(cd $STAND && ES_URL=$URL ./bin/difftest compare 2>&1 | tail -1)
rm -f /tmp/coredb-values-$$.yaml
