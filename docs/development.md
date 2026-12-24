# Development

## Build

```bash
cargo build --release -p cdb-server
target/release/ryntar-server --http-addr 127.0.0.1:9200 --data-dir ./data --memory-limit 4GB
```

## Inside another program

The crate `cdb-server` is also a library: a Rust program can start the server in its own process, add HTTP routes of
its own next to the Elasticsearch API, and query the database from them without a network round trip. One server runs
in a process at a time. The program then contains ryntar: ship its LICENSE and NOTICE with it (Apache-2.0).

```rust
let server = Server::builder(Config { data_dir: "./data".into(), ..Config::default() })
    .route("GET", "/shop/products/{id}", |req| {
        let id = encode_segment(req.path_param("id").unwrap_or_default());
        req.database().request("GET", &format!("/products/_doc/{id}"), "")
    })
    .start()?;
```

A complete program: [crates/cdb-server/examples/own_route.rs](../crates/cdb-server/examples/own_route.rs); the rules for
paths, authentication and shutdown are in the documentation of the crate (`cargo doc -p cdb-server --lib --open`).
For development, `cargo build --profile fast -p cdb-server` builds without link-time optimization.

## Core

Design decisions are recorded in [adr/](adr/): segment format, codecs, caches, the query executor, text,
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
