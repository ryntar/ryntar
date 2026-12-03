# Plan

Analytical DB core: a library plus the `ryntar` binary. Stages follow the assignment (1–7); after each one: tests,
benchmarks → `docs/bench.md`, `docs/progress.md`, git commit.

## Crates

| crate | contents |
|---|---|
| `cdb-common` | errors, configuration (CLI → env → TOML → default), logger, metrics (Prometheus), memory budget, hashes, sysinfo/cgroup |
| `cdb-codec`  | bit-packing, integer codecs (const/FOR/delta/RLE), double (ALP-lite/BSS/XOR/RLE/raw), bitmaps, SIMD kernels selected at startup |
| `cdb-format` | `Storage` trait (local disk, mmap, memory, failures), segment format (writer/reader), dictionaries, inverted index (Roaring), bloom, block cache, manifests |
| `cdb-engine` | batches (Arrow layout), expressions (CSE, registers), scan/filter/top-N/aggregations/HLL/merge, naive reference, table, loading, merges, sharding, replication/cluster, data generator, text (UTF-8/NFC/collation) |
| `cdb-cli`    | `ryntar` binary: `config`, `serve`, `gen`, `bench`, `query` |

## ADR

1. Own segment format instead of Parquet
2. Double codecs: ALP-lite vs BSS and XOR
3. Integer and keyword codecs
4. Nulls: dense+bitmap / sparse / missing column
5. General-purpose compression: lz4 by default, zstd optional
6. Block cache (encoded blocks) vs mmap
7. Allocator
8. Threading and I/O model (rayon + pread; io_uring deferred)
9. Own vector engine instead of Arrow/DataFusion; Arrow layout
10. Whole-row reads: point access to encoded blocks
11. Manifest and atomic publication
12. Top-N: block pruning and stable order by document key
13. Sharding and result merging
14. File-based replication; metadata consensus (Raft) — design
15. Writes: idempotency, deletes, merges, recovery
16. unsafe and SIMD
