#!/bin/zsh
# Monitoring for the local test bench: Prometheus (alerts from deploy/alerts), Grafana (dashboards from deploy/grafana), Jaeger.
set -eu
D=${0:A:h}; R=${D:h:h}
# (no passwords between these services, anonymous viewing: not for a cluster others use)
C=$(kubectl config current-context)
case $C in
  kind-*) ;;
  *) [ "${MONITORING_CONTEXT:-}" = "$C" ] || { echo "the current context is $C, not a kind cluster; to install there all the same: MONITORING_CONTEXT=$C $0" >&2; exit 1; } ;;
esac
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null 2>&1 || true
helm repo update prometheus-community grafana >/dev/null
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
kubectl -n monitoring create configmap ryntar-dashboards --from-file=$R/deploy/grafana/ --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f $D/jaeger.yaml
# the chart expects the rule file as a YAML object: wrap deploy/alerts/ryntar-rules.yaml into a values file
RULES=$(mktemp "${TMPDIR:-/tmp}/ryntar-rules.XXXXXX"); trap 'rm -f $RULES' EXIT
{ echo "serverFiles:"; echo "  alerting_rules.yml:"; sed 's/^/    /' $R/deploy/alerts/ryntar-rules.yaml; } > $RULES
helm upgrade --install prometheus prometheus-community/prometheus --version 31.3.1 -n monitoring -f $D/prometheus-values.yaml -f $RULES \
  --wait --timeout 10m
helm upgrade --install grafana grafana/grafana --version 10.5.15 -n monitoring -f $D/grafana-values.yaml --wait --timeout 10m
cat <<END
Open a service with a port-forward:
  kubectl -n monitoring port-forward svc/prometheus-server 9090:80    # http://localhost:9090
  kubectl -n monitoring port-forward svc/grafana 3000:80              # http://localhost:3000 (ryntar dashboard)
  kubectl -n monitoring port-forward svc/jaeger 16686:16686           # http://localhost:16686
The password of the Grafana user admin:
  kubectl -n monitoring get secret grafana -o jsonpath='{.data.admin-password}' | base64 -d
END
