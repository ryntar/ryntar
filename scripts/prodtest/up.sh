#!/bin/zsh
# Local prod-like test bench in one command: kind (1 control-plane + 3 workers, zones a/b/c) → image → Helm → test-bench data.
#   scripts/prodtest/up.sh            TAG=dev SIZE=small
set -eu
R=${0:A:h:h:h}
STAND=${STAND_DIR:-$R/..}
TAG=${TAG:-dev}
SIZE=${SIZE:-small}
URL=http://localhost:30920

kind get clusters 2>/dev/null | grep -qx ryntar || kind create cluster --name ryntar --config $R/deploy/kind/cluster.yaml
docker buildx build --platform linux/$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/') -f $R/deploy/docker/Dockerfile -t ryntar-server:$TAG --load $R
kind load docker-image ryntar-server:$TAG --name ryntar
helm upgrade --install ryntar $R/deploy/helm/ryntar -n ryntar --create-namespace \
  --set image.tag=$TAG --set coordinator.replicas=1 \
  --set service.type=NodePort --set networkPolicy.enabled=false --set destructiveRequiresName=false \
  --set data.resources.limits.memory=2Gi --set master.resources.limits.memory=512Mi --set master.resources.requests.memory=256Mi
kubectl -n ryntar rollout status statefulset/ryntar-master --timeout=600s
kubectl -n ryntar rollout status statefulset/ryntar-data --timeout=900s
until curl -fs "$URL/_cluster/health" >/dev/null; do sleep 2; done
if [[ $(curl -s "$URL/_cat/indices" | wc -l) -lt 5 ]]; then
  (cd $STAND && make build && ES_URL=$URL ./bin/seed -size $SIZE)
  curl -s -XPUT "$URL/_all/_settings" -H 'content-type: application/json' -d '{"index":{"number_of_replicas":1}}' >/dev/null
fi
until [[ $(curl -s "$URL/_cluster/health" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])') == green ]]; do sleep 2; done
echo "ryntar: $URL (green)"
