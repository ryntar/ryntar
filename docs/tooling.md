# Local bench tooling

Verified with commands on this machine (Apple M4, 16 GB, macOS) on 2026-12-01. Nothing was installed via sudo.

| tool | version | source | purpose |
|---|---|---|---|
| OrbStack (Docker engine) | see `docker version` | already present | containers, image builds, kind nodes |
| docker buildx | bundled | already present | multi-arch image (amd64 + arm64, cross-compilation) |
| kind | v0.33.0 | Homebrew | local 4-node Kubernetes |
| kubectl | v1.33.9 | already present (/usr/local/bin) | cluster management |
| helm | v4.3.2 | Homebrew | coredb chart, Prometheus, Grafana |
| Go | 1.27.4 | already present | bench: seed, difftest, loadtest |
| Python | 3.15.2 | already present | writer.py (log of acknowledged writes), summaries |
| Rust / cargo | 1.100.0 | already present | server |
| fake-gcs-server | 1.52 (image) | Docker Hub | GCS emulator in the cluster |
| Prometheus | chart prometheus-community/prometheus | helm repo | metrics and alerts |
| Grafana | chart grafana/grafana | helm repo | dashboards |
| Jaeger all-in-one | 1.62.0 (image) | Docker Hub | OTLP/HTTP trace ingestion |
| Elasticsearch | 9.5.7 (image) | Docker Hub | bench reference |

Chaos Mesh was not installed: the same failures (pod kill, network partition, delays) are produced with kind/Docker tools
(`kubectl delete --force`, `docker network disconnect`, `tc netem`) without an extra operator holding cluster memory.
