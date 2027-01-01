# Development

## Build

It needs Rust 1.100 or later and a C compiler (zstd, mimalloc, Lua and QuickJS are built from source).

```bash
cargo build --release -p rdb-server
target/release/ryntar-server --http-addr 127.0.0.1:9200 --data-dir ./data --memory-limit 4GB
```

## Inside another program

The crate `rdb-server` is also a library: a Rust program can start the server in its own process, add HTTP routes of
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

A complete program: [crates/rdb-server/examples/own_route.rs](../crates/rdb-server/examples/own_route.rs); the rules for
paths, authentication and shutdown are in the documentation of the crate (`cargo doc -p rdb-server --lib --open`).
For development, `cargo build --profile fast -p rdb-server` builds without link-time optimization.

## Core

Design decisions are recorded in [adr/](adr/): segment format, codecs, caches, the query executor, text,
spatial and vector indexes, sharding and replication. Benchmark scripts and raw Rally results:
[ryntar/bench](https://github.com/ryntar/bench).

```bash
cargo test --workspace
cargo build --release -p rdb-cli && target/release/ryntar help
```

| crate | purpose |
|---|---|
| `rdb-common` | errors, configuration, logger, metrics, memory budget |
| `rdb-codec` | column codecs, bitmaps, blocks with skipping, SIMD kernels |
| `rdb-format` | storage, segments, block cache, manifests |
| `rdb-engine` | expressions, scanning, top-N, aggregations, tables, sharding, replication |
| `rdb-kv` | the key-value store, pub/sub and queues over the Redis protocol |
| `rdb-client`, `rdb-alloc` | a small typed client for searches; what happens when an allocation fails |
| `rdb-cli` | the `ryntar` binary: `config`, `serve`, `gen`, `compact`, `bench`, `export`, `e2e`, `hwprobe` |
| `rdb-server` | the `ryntar-server` binary and its library: Elasticsearch REST API on top of the core |
