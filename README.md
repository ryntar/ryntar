# ryntar — analytical DB core and ES-compatible server

A library (internal Rust API), the `ryntar` binary for running and benchmarking, and **`ryntar-server`**, an HTTP server
compatible with the Elasticsearch 9.5.7 REST API (a subset): a Go application using `go-elasticsearch` switches to it
by changing only the address.

## Quick start

```bash
docker run -p 127.0.0.1:9200:9200 -v ryntar-data:/data ryntar/ryntar:1.3.0
curl -s localhost:9200/
```

Images for linux/amd64 and linux/arm64, about 31 MB to download.

## Speed against Elasticsearch

![Elasticsearch vs Ryntar: median search p50 by query group, ms](docs/img/ryntar-vs-es.png)

Rally, seven tracks (geonames, pmc, http_logs, nested, geopoint, dense_vector, nyc_taxis), 2026-12-21: both engines
on the same machine, one after the other, with a 4 GB memory limit, Elasticsearch 9.5.7. Of 157 operations 141 have
p50, p90 and throughput not worse than Elasticsearch, 5 are worse, 11 cannot be compared (Elasticsearch returned errors
or Rally recorded no latency). Median search p50: 1.68 ms against 5.47 ms, without the 15 operations where ryntar is
more than 20 times faster. Slower than Elasticsearch: nested queries, p50 20.5 against 18.7 ms, and with `inner_hits`
21.5 against 19.4 ms. All five: [release notes for 1.3.0](https://github.com/ryntar/ryntar/releases/tag/v1.3.0).

## ryntar-server from source

```bash
cargo build --release -p cdb-server
target/release/ryntar-server --http-addr 127.0.0.1:9200 --data-dir ./data --memory-limit 4GB
curl -s localhost:9200/            # {"version":{"number":"9.5.7",...},"tagline":"You Know, for Search"}
```

Without credentials the API is open to everyone who reaches the port: set some before the server listens on another
address than this one ([docs/security.md](docs/security.md)).

Switching a Go application only requires changing the address:

```go
es, _ := elasticsearch.NewClient(elasticsearch.Config{Addresses: []string{"http://ryntar-host:9200"}})
```

Any Elasticsearch client works the same way (Python, Java, JavaScript, curl).

Memory: the server stays within its container's memory from 256 MB on; below that it starts with a warning.
Measured minimum per workload and how to check it: [docs/memory.md](docs/memory.md).
What is supported and how it differs from Elasticsearch: [docs/compatibility.md](docs/compatibility.md).

## Inside another program

The crate `cdb-server` is also a library: a Rust program can start the server in its own process, add HTTP routes of
its own next to the Elasticsearch API, and query the database from them without a network round trip. One server runs
in a process at a time. The program then contains ryntar, so its licence (AGPL-3.0) applies to the whole.

```rust
let server = Server::builder(Config { data_dir: "./data".into(), ..Config::default() })
    .route("GET", "/shop/products/{id}", |req| {
        let id = encode_segment(req.path_param("id").unwrap_or_default());
        req.database().request("GET", &format!("/products/_doc/{id}"), "")
    })
    .start()?;
```

A complete program: [crates/cdb-server/examples/own_route.rs](crates/cdb-server/examples/own_route.rs); the rules for
paths, authentication and shutdown are in the documentation of the crate (`cargo doc -p cdb-server --lib --open`).
For development, `cargo build --profile fast -p cdb-server` builds without link-time optimization.

## Redis protocol

`--kv-addr 127.0.0.1:6379` serves keys, hashes, lists, sets, sorted sets, streams, pub/sub, Lua scripts, JSON and search
commands over the Redis protocol, from the same process and the same memory limit; off by default. What is
supported and the measurements against Redis: [docs/kv.md](docs/kv.md).

## MCP

`--mcp` serves the Model Context Protocol at `/_mcp`: a tool that runs a short JavaScript program inside the
database (QuickJS sandbox, the caller's permissions, limits of time, memory and operations), so that an agent
can combine searches, Redis commands and writes in one call. See [docs/mcp.md](docs/mcp.md).

## Security

The server binds to `127.0.0.1` by default. Cluster nodes authenticate each other with a shared secret
(`RYNTAR_CLUSTER_SECRET_FILE`, mandatory in cluster mode); client authentication with roles is optional
(`RYNTAR_AUTH_FILE`, `RYNTAR_PASSWORD`), and so is TLS (`RYNTAR_TLS_CERT`, `RYNTAR_TLS_KEY`). Details and limits: [docs/security.md](docs/security.md).

## Deployment

* Docker image: [deploy/docker](deploy/docker) (`ryntar/ryntar` on Docker Hub);
* Kubernetes: Helm chart [deploy/helm/ryntar](deploy/helm/ryntar), local kind setup [deploy/kind](deploy/kind);
* monitoring: Prometheus/Grafana/Jaeger install [deploy/monitoring](deploy/monitoring), dashboards
  [deploy/grafana](deploy/grafana), alerts [deploy/alerts](deploy/alerts).

## Core

Design decisions are recorded in [docs/adr/](docs/adr/): segment format, codecs, caches, the query executor, text,
spatial and vector indexes, sharding and replication. Benchmark scripts and raw Rally results:
[ryntar/bench](https://github.com/ryntar/bench).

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
| `cdb-server` | the `ryntar-server` binary and its library: Elasticsearch REST API on top of the core |

## License

ryntar is licensed under the [GNU Affero General Public License v3.0](LICENSE) (`AGPL-3.0-only`). You may use,
modify and redistribute it; if you distribute a modified version or run it as a network service, you must make
your changes available under the same license. Commercial licenses under other terms are available from the
author.

Third-party material and its terms: [NOTICE](NOTICE), [THIRD-PARTY.md](THIRD-PARTY.md).

**Name.** "ryntar" is the name of this project. Forks and modified versions must use a different name and must
not suggest that they are the original project or endorsed by it.

Elasticsearch is a trademark of Elasticsearch B.V., registered in the U.S. and in other countries. ryntar is not affiliated with or endorsed by Elastic.
