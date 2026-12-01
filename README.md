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
