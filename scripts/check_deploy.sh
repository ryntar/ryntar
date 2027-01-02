#!/bin/bash
# The Helm chart, the alert rules and the dashboard of deploy/: does the chart give what its values say, are the rules
# and their tests good. Usage: scripts/check_deploy.sh
# It needs helm, python3 and promtool, or docker to run promtool from the image of Prometheus.
# (that the options and variables the chart sets are ones the server knows is a test of rdb-server)
set -euo pipefail
cd "$(dirname "$0")/.."
CHART=deploy/helm/ryntar
PROMETHEUS=prom/prometheus:v3.5.0@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996
OUT=$(mktemp -d)
trap 'rm -rf "$OUT"' EXIT
fail() { echo "FAILED: $*" >&2; exit 1; }
# the chart with the values given
render() { helm template r "$CHART" -n ns --set clusterSecret.existingSecret=cs "$@"; }
# has FILE COUNT TEXT: TEXT is COUNT times in FILE
has() {
  local n
  n=$(grep -cF -- "$3" "$1" || true)
  [ "$n" -eq "$2" ] || fail "$3: $n times in the chart, not $2"
}
refused() { # WHAT, values...
  local what=$1; shift
  if render "$@" > /dev/null 2> "$OUT/err"; then fail "$what is not refused"; fi
}

OPEN=(--set auth.disabled=true --set storage.url=gcs://b/p)
helm lint "$CHART" "${OPEN[@]}" --set clusterSecret.existingSecret=cs
render "${OPEN[@]}" > "$OUT/plain"
has "$OUT/plain" 2 "automountServiceAccountToken: false"
has "$OUT/plain" 2 "failureThreshold: 180"
has "$OUT/plain" 0 "storageClassName"
has "$OUT/plain" 0 "partition"
has "$OUT/plain" 2 'value: $(NODE_NAME)'

render --set auth.disabled=true --set gcsEmulator.enabled=true --set coordinator.replicas=2 --set kv.enabled=true \
  --set kv.shards=2 --set kv.maxmemory=1GB --set data.updatePartition=3 --set data.persistence.storageClassName=fast \
  --set master.persistence.storageClassName=fast --set gcsEmulator.persistence.storageClassName=slow \
  --set 'imagePullSecrets[0].name=reg' --set data.nodeSelector.disk=nvme --set 'data.tolerations[0].key=db' \
  --set coordinator.priorityClassName=high --set otel.endpoint=http://jaeger:4318 \
  --set 'extraEnv[0].name=RYNTAR_PATH_REPO' --set 'extraEnv[0].value=/backup' \
  --set 'extraEnv[1].name=RYNTAR_ZONE' --set 'extraEnv[1].value=a' \
  --set 'extraVolumes[0].name=backup' --set 'extraVolumeMounts[0].name=backup' \
  --set 'extraVolumeMounts[0].mountPath=/backup' > "$OUT/full"
has "$OUT/full" 4 "automountServiceAccountToken: false"
has "$OUT/full" 1 "partition: 3"
has "$OUT/full" 2 'storageClassName: "fast"'
has "$OUT/full" 1 'storageClassName: "slow"'
has "$OUT/full" 4 "- name: reg"
has "$OUT/full" 1 "disk: nvme"
has "$OUT/full" 1 "key: db"
has "$OUT/full" 1 "priorityClassName: high"
has "$OUT/full" 3 "name: RYNTAR_PATH_REPO"
has "$OUT/full" 3 "name: RYNTAR_ZONE"
has "$OUT/full" 0 'value: $(NODE_NAME)'
has "$OUT/full" 3 "mountPath: /backup"

render --set auth.existingSecret=users --set storage.url=gcs://b/p --set storage.tokenSecret=token \
  --set tls.existingSecret=cert --set metrics.serviceMonitor=true --set metrics.existingSecret=monitor \
  --set serviceAccount.create=true > "$OUT/tls"
has "$OUT/tls" 0 "insecureSkipVerify"
has "$OUT/tls" 1 "serverName: r.ns.svc"
has "$OUT/tls" 1 "interval: 30s"
has "$OUT/tls" 6 "scheme: HTTPS"

refused "a database open by mistake" --set storage.url=gcs://b/p
refused "a cluster without a store" --set auth.disabled=true
refused "TLS with coordinators" "${OPEN[@]}" --set tls.existingSecret=cert --set coordinator.replicas=1

python3 - <<'PY'
import json
panels = json.load(open("deploy/grafana/ryntar-cluster.json"))["panels"]
ids = [p["id"] for p in panels]
assert len(ids) == len(set(ids)), "two panels of the dashboard have one id"
PY

if command -v promtool > /dev/null; then
  prom() { (cd deploy/alerts && promtool "$@"); }
else
  prom() { docker run --rm --entrypoint promtool -v "$PWD/deploy/alerts:/rules:ro" -w /rules "$PROMETHEUS" "$@"; }
fi
prom check rules ryntar-rules.yaml
prom test rules ryntar-rules-test.yaml
echo "deploy/: good"
