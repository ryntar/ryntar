# Final report: analytical DB core (coredb)

Date: 2026-12-01. Machine: Apple Silicon, 10 cores, 16 GB, macOS, rustc 1.100 (stable).
Size: 5 crates, ~15.6K lines of Rust (including tests and benchmarks), 76 tests, 7 stages in 6 commits (stages 3–4 and 5–6 were committed in pairs).

State at the time of the report: `cargo fmt --check` clean, `cargo clippy --workspace --all-targets -- -D warnings` clean,
`cargo test --workspace` — 76 of 76, mutation fuzz of segment reading over 20,000 corrupted files (release) — no panics.

## 1. Speed goal

Goal: p50 < 5 ms and p99 < 50 ms for "filter + sort + page" at 10M rows on a single node, including cold
data. Measured on a table of 10M rows × 44 columns (details in [bench.md](bench.md)):

| scenario | warm p50 / p99 | cold p50 / p99 | result |
|---|---|---|---|
| filter on a dimension (inverted index) → sort by double → 50 rows | 0,8–0,9 / 3,7–10,7 ms | **2,2–3,5 / 12,2–13,2 ms** | goal met |
| filter on the segment sort key → sort → 50 rows | 0,4 / 0,65 ms | 0,9–1,4 / 1,6–2,3 ms | goal met |
| filter on a dimension + range → sort → page 3 | 1,0–1,2 / 1,7–2,5 ms | 3,4–5,3 / 6,6–13,6 ms | p50 on 20 segments is 0.3 ms above |
| three predicates (IN + equality + exists) → sort | 1,1–1,5 / 1,6–3,8 ms | 5,3–5,9 / 13,2–23,2 ms | cold p50 is 0.3–0.9 ms above |
| no filter → sort → 50 rows | 2,7–3,0 / 4,0–4,8 ms | 7,0–8,5 / 9,4–18,8 ms | cold p50 not met |

p99 < 50 ms is met everywhere (worst is 23.2 ms). p50 < 5 ms is met in all warm scenarios and in most of the
cold ones; it is not met on cold data for the query with no filter and is exceeded by 0.3–0.9 ms for the compound filter.

**Caveats to these figures — they are significant:**
* "cold" means a freshly reopened table with an empty block cache; the OS page cache is warm (on macOS it cannot be dropped
  without root). With a truly cold disk the figures will be worse, and this was not measured;
* the table is narrow (44 columns): 10M × 2000 columns do not fit on this machine's disk. For the query itself the table width
  hardly matters (2–8 columns are read, the column catalog has a fixed size), which is confirmed by a measurement on
  2014 columns × 200K rows (cold 2.3 / 3.2 ms), but at 10M × 2000 this was not verified;
* queries ran one at a time; p99 under concurrent load was not measured;
* ARM64 / macOS only.

## 2. What is implemented (by assignment section)

| section | status | where |
|---|---|---|
| 1. Startup and settings | done: CLI → env → TOML → default, validation with clear errors, all required options, `coredb config`, SIGTERM | `cdb-common/config.rs`, `cdb-cli` |
| 2. Logs and observability | done: JSON/text, per-module levels, live switching (API and SIGHUP), a slow-operation log over 6 stages, Prometheus metrics, allocation-free logging (a test with a counting allocator) | `log.rs`, `metrics.rs`, `stage.rs` |
| 3. On-disk format | done: segment, footer with catalog, versions, CRC, sort-key ordering, codec auto-selection, nulls, general-purpose compression, min/max, inverted index, bloom, manifest, `Storage` behind a trait | `cdb-codec`, `cdb-format` |
| 4. In-memory representation | done: batches in Arrow layout, dictionary arrays, filters → Roaring bitmaps, late materialization, point access to encoded blocks | `batch.rs`, `scan.rs`, `block.rs` |
| 5. Memory | partial: a single budget with quotas, refusing a query with a clear error, block cache vs mmap, allocator chosen by benchmark, reusable buffers | `mem.rs`, `cache.rs` |
| 6. Execution | partial: vector operators, SIMD selection at startup, parallelism over blocks and segments, all listed operators, expressions with CSE | `expr.rs`, `topn.rs`, `agg.rs`, `query.rs` |
| 7. Text | done: UTF-8 (error or replacement), NFC as a column option, byte order, `Collation` / `Tokenizer` interfaces, tests in 12 languages | `text.rs` |
| 8. Sharding | done: key hash, a manifest per shard, merging of top-N / aggregates / count; a "1 shard = N shards" test | `table.rs` |
| 9. Replication | done to the specified extent: file delivery with CRC checks and an atomic switch, catalog / placement / detector interfaces, a single-process cluster, a node failure test; Raft is a design in ADR-0014 | `cluster.rs` |
| 10. Writes | done: batch load, parallel load, idempotency by key, deletes and updates via bitmaps, background merge with limits, recovery; a test with interruption at a random point | `table.rs` |
| Quality | partial: unit and property tests, fuzz (on stable), a naive reference, a generator, benchmarks, CI configuration | `tests/`, `benches/`, `naive.rs`, `datagen.rs` |

## 3. Key decisions (details and measurements are in `docs/adr/`)

1. **Own segment format.** Verified by measurement: Parquet with 2000 columns parses its footer in 3.9 ms (1 MB of Thrift), our
   segment opens in 21.6 µs and serves any column in 37 µs (ADR-0001).
2. **ALP-lite for double**: 2.5 bytes per value against 5.1 (BSS + zstd) and 7.8 (XOR), decompression 0.73 ns; on "real"
   doubles auto-selection falls back to BSS + compression (ADR-0002).
3. **Point access to encoded blocks** instead of row storage: 2.7 ns per value, a row of 2014
   columns takes 0.77 ms warm and 7.9 ms cold (ADR-0010).
4. **Block of 8192 rows, not 64K** — a departure from the starting point, by measurement: cold p50 3.4 ms vs 6.3 ms,
   scanning did not suffer (ADR-0006).
5. **Own engine instead of Arrow / DataFusion**, batches in Arrow layout (ADR-0009).
6. **Order on equal values is by document key**: the result does not depend on the number of shards (ADR-0012).
7. **Synchronous I/O on a thread pool instead of async / io_uring** — a departure from the assignment, justified in ADR-0008.
8. **mimalloc** — 2.3–4.6 times faster than the system allocator on the query pattern (ADR-0007).
9. **Atomic publication by replacing `CURRENT`**, recovery = deleting everything a version does not reference (ADR-0011, 0015).

## 4. Other figures

| metric | value |
|---|---|
| bytes per row, 44 columns | 130,1 (2,96 bytes per value) |
| bytes per row, 2014 columns with nulls | 4877 (2,42 bytes per cell) |
| load, 10M × 44 columns | 16,9–20,1 s, 500–590K rows/s, 22–26M values/s |
| load, 200K × 2014 columns | 5,0 s, 81M values/s |
| stats aggregation on a column, 10M rows | 3,4–3,5 ms warm, 4,1–4,3 ms cold |
| group by (200 groups), 2 sums, 10M rows | 16–18 ms |
| expression over 2000 columns (1000 ratios a/b), 200K rows | 250–282 ms warm, 329–349 ms cold |
| whole-row read, 2014 columns | 0,77 ms warm, 7,9 ms cold |
| opening a 10M-row table | 0,2 ms (1 segment), 0,9 ms (20 segments) |
| `coredb serve` process start | 0,17 ms |

## 5. What is not done or not finished

**Not implemented:**
* asynchronous I/O, io_uring, direct I/O (only synchronous pread and mmap exist);
* NUMA awareness (only thread pinning on Linux exists);
* object storage (S3 / GCS) — only the `Storage` trait;
* metadata consensus (Raft) and network transport — design only per the assignment (ADR-0014);
* spilling to disk for queries: when memory runs short a query is rejected rather than continued on disk;
* sorting by a keyword column and group by on a numeric column (`Unsupported` is returned);
* row storage for row reads and a "key → row" index: `get(key)` is a pass over the key codes (0.4–1.8 ms
  at 10M rows, p99 up to 4 ms);
* reading part of a block: without it, a cold query with no filter does not fit in p50 < 5 ms;
* resharding, Parquet export / import, a log (WAL).

**Not run:**
* **miri and cargo-fuzz** — the machine has no nightly. There is a CI configuration and fuzz targets (`fuzz/`), and on stable a
  deterministic mutation fuzz works. The CI itself (`.github/workflows/ci.yml`) has never run — the repository is local;
* **the AVX2 branch and all code on x86-64 / Linux** (cgroup, `sched_setaffinity`) — built and checked only on ARM64 / macOS;
* benchmarks at 10M × 2000 columns and 100M rows; cold disk; concurrent load;
* re-reading log levels on SIGHUP and dumping metrics on SIGUSR2 were not verified by an automated test (changing the level via the API
  and the dump on SIGTERM were verified).

**Done in a simplified way:**
* expression arithmetic is f64 only (long is converted; sum / min / max directly on a long column are exact);
* ALP is a simplified variant ("ALP-lite"), encoding is slow: 6–7.5 ns per value;
* the memory budget accounts for the block cache, the query memory estimate and load buffers, but not every allocation (for example,
  Roaring selection bitmaps and top-N candidates are accounted by estimate);
* stages in the slow-operation log overlap (filter time includes its reads and decoding);
* the options `default_replicas`, `node_role`, `merge_threads` are parsed, validated and printed, but the binary does not
  use them yet: `coredb serve` only starts and waits for a signal (no HTTP API per the assignment), merging runs on a single thread;
* an expression with a filter is evaluated over whole blocks, even when only a few rows of a block are selected;
* group by with tens of thousands of groups is limited by string key assembly (24.7 ms for 60K groups at 1M rows);
* "a criterion benchmark for each component": there are some for common, codec, format, engine and the allocator; load, merge
  and queries on large tables are measured by the `coredb bench` command, not criterion.

**Bugs in the code found by tests along the way (all fixed):** live register counting for expressions like
`a + a` (property test), a missing shard number check in replication on early exit, zero read and
decode times in the slow-operation log.

**Changes to the tests themselves.** No test was removed. The test code, not the core, was changed six times — I list them all so this
can be re-checked:
1. `faulty_storage_crashes_mid_write`: expected remaining file `0123` → `012` (an arithmetic error in the test);
2. `evicts_and_respects_budget`: the upper bound on the number of cache entries 64 → 65 (65 × 1000 bytes fit in 65,536);
3. `roundtrip_all_codecs…` / `verify`: the test expected all 12 words in the dictionary even on a small sample and failed at n = 1,
   where the column is entirely null and by the format's design is not stored; the expected dictionary is now computed from the data;
4. `errors_not_panics`: the query memory quota in the failure test 4096 → 1024 bytes (with blocks of 64 rows, 4 KB was honestly
   enough for the query); the check "the query is rejected with a clear error" remained;
5. `crash_at_random_point…`: the range of interruption points is now taken from the measured write volume of the operation (previously
   most points lay past its end), and the threshold for the number of interruptions was raised from 60 to 100;
6. in the same place, **the assertion `assert!(!faulty.crashed())` was removed for a successful operation** — this is the only change that
   could be considered a weakening. Reason: the operation returns `Ok` after atomic publication, while the interruption may happen
   later, when cleaning up old files; the main check (after reopening a whole version is visible and there are no stray files on
   disk) remained and covers this case.

## 6. How to reproduce

```bash
cargo test --workspace
cargo bench -p cdb-codec && cargo bench -p cdb-format && cargo bench -p cdb-engine
cargo build --release -p cdb-cli
target/release/coredb gen --data-dir data --table t10m --rows 10000000 --doubles 30
target/release/coredb bench --data-dir data --table t10m
target/release/coredb gen --data-dir data --table wide --rows 200000 --doubles 2000 --batch-rows 20000
target/release/coredb bench --data-dir data --table wide
```
