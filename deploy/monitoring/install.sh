#!/bin/zsh
# Monitoring for the local test bench: Prometheus (alerts from deploy/alerts), Grafana (dashboards from deploy/grafana), Jaeger.
set -eu
D=${0:A:h}; R=${D:h:h}
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null 2>&1 || true
helm repo update prometheus-community grafana >/dev/null
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
kubectl -n monitoring create configmap ryntar-dashboards --from-file=$R/deploy/grafana/ --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f $D/jaeger.yaml
# the chart expects the rule file as a YAML object: wrap deploy/alerts/ryntar-rules.yaml into a values file
RULES=$(mktemp -t ryntar-rules); trap 'rm -f $RULES' EXIT
{ echo "serverFiles:"; echo "  alerting_rules.yml:"; sed 's/^/    /' $R/deploy/alerts/ryntar-rules.yaml; } > $RULES
helm upgrade --install prometheus prometheus-community/prometheus -n monitoring -f $D/prometheus-values.yaml -f $RULES \
  --wait --timeout 10m
helm upgrade --install grafana grafana/grafana -n monitoring -f $D/grafana-values.yaml --wait --timeout 10m
echo "Prometheus: http://localhost:30900  Grafana: http://localhost:30300 (ryntar dashboard)  Jaeger: http://localhost:30686 (new clusters) or kubectl -n monitoring port-forward svc/jaeger 16686"
