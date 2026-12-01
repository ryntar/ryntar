# Critical review of the core (stage 1, before code changes)

The review is based on the code of commit `cb3a965` and on the measurements in [baseline.md](baseline.md). Ratings: impact (H/M/L — high,
medium, low), cost of the fix (H/M/L), priority (1 — do first).

## A. Does not match what was claimed, or is a stub

| # | what | evidence | impact | cost | prio. |
|---|---|---|---|---|---|
| A1 | **The memory budget is an estimate, not a limit.** It accounts for the block cache, a rough query estimate and 2x the batch size. It does not account for: segment metadata and catalogs, Roaring selections, expression registers in top-N, the decompressed "spare" vector inside `EncodedBlock` (appears after insertion into the cache), merge memory (24 bytes per row reserved when materializing a whole string column), allocator memory | tracker 1263 MB, RSS 3049 MB | H | M | 1 |
| A2 | **Concurrent load.** Every query, even a 0.3 ms one, is split into rayon tasks and occupies the whole pool; there is no adaptive degree of parallelism | 10 clients: QPS 1.0–1.5x, p99 up to 2.2 s; one thread per query gives 1.55 ms vs 0.68 ms on 10 cores — a 2.3x speedup at the price of 10 cores | H | M | 1 |
| A3 | Cold p50 < 5 ms on 20 segments: 6.5 ms in a clean process; "cold" does not include process startup or a cold disk | baseline | H | M | 1 |
| A4 | The options `default_replicas`, `node_role`, `merge_threads` affect nothing; `coredb serve` does not open tables | `cdb-cli` code | L | L | 4 |
| A5 | "No panics on the data path": slice indexing without checks in many places; `dict_count` from metadata is not checked against the row count and goes into `with_capacity` (up to 16 GB → abort); lz4 decompression trusts the declared size up to 1 GiB per block; a panic in a rayon task will take down the query thread — there is no `catch_unwind` boundary | reading the code of `segment.rs`, `compress.rs`, `query.rs` | H | L | 1 |
| A6 | Slow-operation log: stages overlap (the filter includes its own reads) | `stage.rs` code | L | L | 4 |
| A7 | Fault injection exists only for writes. Read errors, "disk full" as a separate error, a slow disk, a corrupted block under a live table are not tested | `FaultyStorage` | M | L | 2 |
| A8 | `Table::get(key)` is a linear pass over key codes | 0.16 ms warm on 10M only thanks to 8 KB blocks and 10 cores | M | M | 3 |
| A9 | No separate fuzz targets for expressions and codecs (there are property tests); miri / ASan / TSan were not run | — | M | M | 2 |

## B. Architecture: copies, allocations, locks, module boundaries

| # | what | impact | cost | prio. |
|---|---|---|---|---|
| B1 | **Column metadata lives in the evictable cache under a mutex.** Each cell (`SegmentView::cell`) costs 2 cache-shard mutex acquisitions, 2 hashes, 2 `Arc::clone`s and a `downcast`. A row of 2014 columns is 4028 acquisitions. Metadata should live in `SegmentReader` without locks | H | M | 1 |
| B2 | **Hot-path metric counters share a cache line.** `cache_hits_total`, `blocks_read_total`, `bytes_read_total` are adjacent atomics that all threads write on every cache access: false sharing of cache lines | H (under load) | L | 1 |
| B3 | **Three passes when decompressing doubles.** bit-unpack in chunks of 256 into `u64` → copy into `i64` → a second pass `i64 → f64 / 10^e` through a thread-local buffer. Width unpacking runs in a generic loop with a bounds check per value, with no per-width specialization | H | M | 1 |
| B4 | **Two copies and zeroing when reading a block.** `vec![0; len]` → `pread` → CRC → `compress::unwrap(..).into_owned()` (a copy of the uncompressed block just to strip one tag byte) | M | L | 2 |
| B5 | Grouping: dictionary codes are unpacked into `i64`, the group key is `u64`, the index is `u32`, the aggregate state is a ~90-byte structure (count, sum, isum:i128, min, max, imin, imax, hll) per aggregate; all fields are updated even if only the sum is needed | H (11 ns/row per core) | M | 1 |
| B6 | Expressions: `If` / `Coalesce` select values bit by bit (`pick.get(i)` per element); `and_valid` clones bitmaps on every operation; division is not separated from the zero check | H | M | 2 |
| B7 | `scan.rs`: a predicate over a sparse selection does `range_cardinality` + a cache access per block (1220 blocks per column at 10M rows) | M | M | 2 |
| B8 | Cache: `Arc<dyn Any>` + `downcast` on every read; CLOCK eviction is a linear walk under a mutex; entries of deleted segments live until evicted | M | M | 3 |
| B9 | `LocalFs`: the open-file map under an `RwLock` on every read (hash of the path string + `Arc::clone`); descriptors are not bounded in number (the macOS default limit is 256) | M | M | 2 |
| B10 | Results: `Value::Str(Vec<u8>)` per cell, `dict_get` copies the string — an allocation per page cell | L | L | 4 |
| B11 | Point access: on every call `get_f64` goes through `value_index` → `match presence` → `match fast` → binary search of exceptions → `bitpack::get` with checks; there is no batch `gather(rows[])` | M | L | 2 |
| B12 | `Instant::now()` twice on every block read and every decompression (stage accounting) | L | L | 4 |

## C. On-disk format and in-memory representation

| # | what | impact | cost | prio. |
|---|---|---|---|---|
| C1 | Block metadata has no sum or value count: an aggregate over all rows reads and decompresses the whole column, although for immutable data the answer can be composed from metadata | H | L | 1 (stage 4) |
| C2 | Bit-packing as a "continuous ribbon" with widths 0–64 and 8-byte reads: does not map onto SIMD lanes (as in FastLanes), vectorizes poorly | H | M | 1 |
| C3 | Reading a whole row of 2000 columns = 2000 metadata entries + 2000 blocks; columns of one "family" (metric × bucket × CL) lie in different places of the file | M | H | 3 (stage 4) |
| C4 | Keyword codes are stored as a generic integer vector and unpacked into `i64` (8 bytes per code) | M | L | 2 |
| C5 | An uncompressed block stores the compression tag as a separate byte before the data → in-place parsing without a copy is impossible (see B4) | M | L | 2 |
| C6 | Document key: a dictionary of 10M unique strings + a permutation of codes (24 bits per row). Takes ~35% of a 44-column table | M | H | 3 |
| C7 | No "key → row" index (see A8) | M | M | 3 |

## D. Stability risks

| # | what | impact | cost | prio. |
|---|---|---|---|---|
| D1 | No table directory lock: a second process that opens the same table will delete the first one's prepared files during "recovery" | H | L | 1 |
| D2 | A panic in a worker task is not turned into a query error (see A5) | H | L | 1 |
| D3 | A merge materializes a whole column (for keyword — with strings); on a shard of 100M rows that is gigabytes outside the budget | H | M | 2 |
| D4 | A transaction commit holds `commit_lock` for the entire search for updated keys (O(keys × segments)) | M | M | 3 |
| D5 | The number of open descriptors grows with segments × shards with no limit (B9) | M | M | 2 |
| D6 | mmap mode: truncating the file externally → SIGBUS; not the default mode | L | — | 4 |
| D7 | After merges, cache memory is held by blocks of dead segments until eviction (B8) | M | L | 2 |
| D8 | No long-running test: it is unknown whether memory and file count reach a plateau | H | M | 1 |
| D9 | `usize` arithmetic in estimates (`total * 24`, `rows * 8`) without `checked_*` | L | L | 3 |
| D10 | unsafe: 3 mmap blocks, sysctl, affinity, target_feature — SAFETY comments are present; neither miri nor sanitizers were run | M | M | 2 |

## E. Plan in descending order of payoff

1. A2 + B1 + B2 — concurrent load and locks (adaptive degree of parallelism, metadata outside the cache, counters off a shared cache line).
2. B3 + C2 — fast decompression (per-width specialization, a single FOR → f64 pass).
3. B5, B6 — grouping and expressions.
4. A1, A5, D1, D2, D8, A7 — memory, panics, directory lock, long-running test, read faults.
5. B4, B7, B9, B11, C4, C5 — copies and small locks.
6. C1, C3 — stage 4 ideas (precomputed block aggregates, layout for row reads).
7. Comparison with ClickHouse, DuckDB, Elasticsearch on the same data.

## What happened to the review items (added at the end of the stage)

| items | status |
|---|---|
| A2, B1, B2, B3, B5, B6, B7 (partially), B11, C1, C2 (per-width specialization, without the FastLanes layout), C4, D1, D2, D7, D8, A5, A7 | fixed, figures are in `bench.md` and `hardening-report.md` |
| A1 | partial: cache accounting is exact, allocator memory in threads (35–60 MB per thread) is not accounted |
| A3 | cold p50 3.0 ms in the main scenario; 8.1 ms for the query with no filter |
| A9, D10 | miri, ASan, TSan, libFuzzer were run and are clean; LSan is unavailable on macOS |
| B9, D5 | the segment reader has its own descriptor: the number of open files = the number of live segments; there is no limit on the count |
| A4, A6, A8, B4, B8, B10, B12, C3, C5, C6, C7, D3, D4, D6, D9 | not done |
