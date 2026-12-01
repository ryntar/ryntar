# coredb — analytical DB core and ES-compatible server

A library (internal Rust API), the `coredb` binary for running and benchmarking, and **`coredb-server`**, an HTTP server
compatible with the Elasticsearch 9.5.7 REST API (a subset): a Go application using `go-elasticsearch` switches to it
by changing only the address.

## coredb-server

```bash
cargo build --release -p cdb-server
target/release/coredb-server --http-addr 0.0.0.0:9200 --data-dir ./data --memory-limit 4GB
curl -s localhost:9200/            # {"version":{"number":"9.5.7",...},"tagline":"You Know, for Search"}
```

Switching a Go application only requires changing the address:

```go
es, _ := elasticsearch.NewClient(elasticsearch.Config{Addresses: []string{"http://coredb-host:9200"}})
```

Example: [examples/go-client](examples/go-client/main.go) (`ES_URL=http://localhost:9200 go run ./examples/go-client`).
Check on the test bench: `ES_URL=http://localhost:9201 make seed compare` → 462/498 (92.8%), the rest are dictionary-based
CJK/Thai analyzers. What is supported and how it differs: [docs/compatibility.md](docs/compatibility.md);
report and speed comparison with ES: [docs/server-report.md](docs/server-report.md).

## Security

The server binds to `127.0.0.1` by default. Cluster nodes authenticate each other with a shared secret
(`COREDB_CLUSTER_SECRET_FILE`, mandatory in cluster mode); client authentication with roles is optional
(`COREDB_AUTH_FILE`, `COREDB_PASSWORD`). Details and limits: [docs/security.md](docs/security.md).

## Local production-like stand (Kubernetes)

Everything runs locally: kind (1 control-plane + 3 workers), fake-gcs-server instead of GCS, no cloud access.

```bash
make -C .. prod-up          # kind cluster + image + Helm chart + stand data, waits for green (http://localhost:30920)
make -C .. prod-test        # 12 failure / upgrade / restore scenarios under load, summary in docs/prodtest-results/
deploy/monitoring/install.sh   # Prometheus :30900, Grafana :30300 (dashboard "coredb — cluster"), Jaeger
scripts/prodtest/soak.sh       # SOAK_HOURS=3: memory / files / segments / disk must plateau
scripts/prodtest/loadcmp.sh coredb   # p50/p95/p99 and QPS at 8/16/64 threads
make -C .. prod-down
```

Chart: [deploy/helm/coredb](deploy/helm/coredb), image: [deploy/docker](deploy/docker), dashboards:
[deploy/grafana](deploy/grafana), alerts: [deploy/alerts](deploy/alerts). Results, what could not be verified
locally, risks and the staging checklist: [docs/prod-readiness.md](docs/prod-readiness.md).

## Core

* [docs/hardening-report.md](docs/hardening-report.md) — report of the "hardening" stage: before → after, limits, comparison with ClickHouse / DuckDB / Elasticsearch, errors, risks;
* [docs/report.md](docs/report.md) — report of the first stage;
* [docs/bench.md](docs/bench.md) — all benchmarks; [docs/adr/](docs/adr/) — decisions; [docs/assumptions.md](docs/assumptions.md) — assumptions;
* [docs/plan.md](docs/plan.md), [docs/progress.md](docs/progress.md) — plan and progress.

```bash
cargo test --workspace
cargo build --release -p cdb-cli && target/release/coredb help
```

| crate | purpose |
|---|---|
| `cdb-common` | errors, configuration, logger, metrics, memory budget |
| `cdb-codec` | column codecs, bitmaps, blocks with skipping, SIMD kernels |
| `cdb-format` | storage, segments, block cache, manifests |
| `cdb-engine` | expressions, scanning, top-N, aggregations, tables, sharding, replication |
| `cdb-cli` | the `coredb` binary: `config`, `serve`, `gen`, `compact`, `bench` |
| `cdb-server` | the `coredb-server` binary: Elasticsearch REST API on top of the core |
