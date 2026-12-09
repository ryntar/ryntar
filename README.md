# ryntar — analytical DB core and ES-compatible server

A library (internal Rust API), the `ryntar` binary for running and benchmarking, and **`ryntar-server`**, an HTTP server
compatible with the Elasticsearch 9.5.7 REST API (a subset): a Go application using `go-elasticsearch` switches to it
by changing only the address.

## Quick start

```bash
docker run -p 9200:9200 -v ryntar-data:/data ryntar/ryntar:1.0.0
curl -s localhost:9200/
```

Images for linux/amd64 and linux/arm64, about 31 MB to download.

## Speed against Elasticsearch

Rally, seven tracks (geonames, pmc, http_logs, nested, geopoint, dense_vector, nyc_taxis), both engines on the same
machine on the same day with a 4 GB memory limit, Elasticsearch 9.5.7: of 157 operations 143 have p50, p90 and
throughput not worse than Elasticsearch, 3 are worse; median search p50 1.67 ms against 5.81 ms. Details and the
operations that do not pass: [release notes for 1.0.0](https://github.com/ryntar/ryntar/releases/tag/v1.0.0).

## ryntar-server from source

```bash
cargo build --release -p cdb-server
target/release/ryntar-server --http-addr 0.0.0.0:9200 --data-dir ./data --memory-limit 4GB
curl -s localhost:9200/            # {"version":{"number":"9.5.7",...},"tagline":"You Know, for Search"}
```

Switching a Go application only requires changing the address:

```go
es, _ := elasticsearch.NewClient(elasticsearch.Config{Addresses: []string{"http://ryntar-host:9200"}})
```

Example: [examples/go-client](https://github.com/ryntar/main/blob/main/examples/go-client/main.go) in the parent repository [ryntar/main](https://github.com/ryntar/main) (`ES_URL=http://localhost:9200 go run ./examples/go-client` from there).
Check on the test bench: `ES_URL=http://localhost:9201 make seed compare` → 462/498 (92.8%), the rest are dictionary-based
CJK/Thai analyzers. What is supported and how it differs: [docs/compatibility.md](docs/compatibility.md);
report and speed comparison with ES: [docs/server-report.md](https://github.com/ryntar/main/blob/main/docs/server-report.md).

## Security

The server binds to `127.0.0.1` by default. Cluster nodes authenticate each other with a shared secret
(`RYNTAR_CLUSTER_SECRET_FILE`, mandatory in cluster mode); client authentication with roles is optional
(`RYNTAR_AUTH_FILE`, `RYNTAR_PASSWORD`). Details and limits: [docs/security.md](docs/security.md).

## Local production-like stand (Kubernetes)

Everything runs locally: kind (1 control-plane + 3 workers), fake-gcs-server instead of GCS, no cloud access.

```bash
make -C ../es-compat-stand prod-up          # kind cluster + image + Helm chart + stand data, waits for green (http://localhost:30920)
make -C ../es-compat-stand prod-test        # 12 failure / upgrade / restore scenarios under load, summary in bench/prodtest-results/
deploy/monitoring/install.sh   # Prometheus :30900, Grafana :30300 (dashboard "ryntar — cluster"), Jaeger
../scripts/prodtest/soak.sh     # SOAK_HOURS=3: memory / files / segments / disk must plateau
../scripts/prodtest/loadcmp.sh ryntar  # p50/p95/p99 and QPS at 8/16/64 threads
make -C ../es-compat-stand prod-down
```

Chart: [deploy/helm/ryntar](deploy/helm/ryntar), image: [deploy/docker](deploy/docker), dashboards:
[deploy/grafana](deploy/grafana), alerts: [deploy/alerts](deploy/alerts). Results, what could not be verified
locally, risks and the staging checklist: [docs/prod-readiness.md](https://github.com/ryntar/main/blob/main/docs/prod-readiness.md).

## Core

* [docs/hardening-report.md](https://github.com/ryntar/main/blob/main/docs/hardening-report.md) — report of the "hardening" stage: before → after, limits, comparison with ClickHouse / DuckDB / Elasticsearch, errors, risks;
* [docs/report.md](https://github.com/ryntar/main/blob/main/docs/report.md) — report of the first stage;
* [docs/bench.md](https://github.com/ryntar/main/blob/main/docs/bench.md) — all benchmarks; [docs/adr/](docs/adr/) — decisions; [docs/assumptions.md](https://github.com/ryntar/main/blob/main/docs/assumptions.md) — assumptions;
* [docs/plan.md](https://github.com/ryntar/main/blob/main/docs/plan.md), [docs/progress.md](https://github.com/ryntar/main/blob/main/docs/progress.md) — plan and progress.

```bash
cargo test --workspace
cargo build --release -p cdb-cli && target/release/ryntar help
```

| crate | purpose |
|---|---|
| `cdb-common` | errors, configuration, logger, metrics, memory budget |
| `cdb-codec` | column codecs, bitmaps, blocks with skipping, SIMD kernels |
| `cdb-format` | storage, segments, block cache, manifests |
| `cdb-engine` | expressions, scanning, top-N, aggregations, tables, sharding, replication |
| `cdb-cli` | the `ryntar` binary: `config`, `serve`, `gen`, `compact`, `bench` |
| `cdb-server` | the `ryntar-server` binary: Elasticsearch REST API on top of the core |

## License

ryntar is licensed under the [GNU Affero General Public License v3.0](LICENSE) (`AGPL-3.0-only`). You may use,
modify and redistribute it; if you distribute a modified version or run it as a network service, you must make
your changes available under the same license. Commercial licenses under other terms are available from the
author.

Third-party material and its terms: [NOTICE](NOTICE), [THIRD-PARTY.md](THIRD-PARTY.md).

**Name.** "ryntar" is the name of this project. Forks and modified versions must use a different name and must
not suggest that they are the original project or endorsed by it.

Elasticsearch is a trademark of Elasticsearch B.V.; ryntar is not affiliated with or endorsed by Elastic.
