# Инструменты локального стенда

Проверено командами на этой машине (Apple M4, 16 ГБ, macOS) 2026-12-01. Ничего не ставилось через sudo.

| инструмент | версия | откуда | зачем |
|---|---|---|---|
| OrbStack (Docker-движок) | см. `docker version` | уже был | контейнеры, сборка образов, узлы kind |
| docker buildx | в составе | уже был | многоархитектурный образ (amd64 + arm64, кросс-компиляция) |
| kind | v0.33.0 | Homebrew | локальный Kubernetes из 4 узлов |
| kubectl | v1.33.9 | уже был (/usr/local/bin) | управление кластером |
| helm | v4.3.2 | Homebrew | чарт coredb, Prometheus, Grafana |
| Go | 1.27.4 | уже был | стенд: seed, difftest, loadtest |
| Python | 3.15.2 | уже был | writer.py (журнал подтверждённых записей), сводки |
| Rust / cargo | 1.100.0 | уже был | сервер |
| fake-gcs-server | 1.52 (образ) | Docker Hub | эмулятор GCS в кластере |
| Prometheus | чарт prometheus-community/prometheus | helm repo | метрики и алерты |
| Grafana | чарт grafana/grafana | helm repo | дашборды |
| Jaeger all-in-one | 1.62.0 (образ) | Docker Hub | приём трасс OTLP/HTTP |
| Elasticsearch | 9.5.7 (образ) | Docker Hub | эталон стенда |

Chaos Mesh не ставился: те же сбои (убийство пода, раздел сети, задержки) делаются средствами kind/Docker
(`kubectl delete --force`, `docker network disconnect`, `tc netem`) без дополнительного оператора в памяти кластера.
