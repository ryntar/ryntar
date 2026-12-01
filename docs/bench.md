# Benchmarks

Machine: Apple Silicon (10 cores, 16 GB RAM), macOS, rustc 1.100, `bench` profile (release, thin LTO).
All figures were obtained by running `cargo bench` / `coredb bench` in this working copy; date — 2026-12-01.

## Stage 1 — foundation (`cargo bench -p cdb-common`)

| benchmark | time |
|---|---|
| `log!` with the level disabled | 0,23 ns |
| `log!` JSON, 3 fields, write to sink | 178 ns, 0 allocations (test `log_noalloc`) |
| `Histogram::observe` | 2,2 ns |
| `MemoryBudget::reserve` + release | 6,8 ns |
| `hash_bytes` (17 bytes) | 7,0 ns |
| `coredb serve` start until ready | 0,17 ms (the `startup_ms` field in the log) |

## Stage 2 — codecs and segment format

### Size: bytes per double value (block of 65,536 values), `cargo bench -p cdb-codec`

| dataset | auto | ALP-lite | BSS+lz4 | BSS+zstd | XOR | XOR+lz4 | raw+zstd | raw |
|---|---|---|---|---|---|---|---|---|
| decimal2 (prices, 2 decimals) | **2,50** | 2,50 | 7,04 | 5,11 | 7,80 | 6,15 | 4,09 | 8,00 |
| rate4 (rates, 4 decimals) | **1,75** | 1,75 | 7,03 | 6,75 | 7,97 | 7,97 | 2,69 | 8,00 |
| int_as_f64 (integers in double) | **1,63** | 1,63 | 2,04 | 1,66 | 2,97 | 2,97 | 2,21 | 8,00 |
| ratio_noise (a/b, "real" doubles) | 7,48 | 11,92 | 7,48 | 7,07 | 8,36 | 8,36 | **6,02** | 8,00 |
| runs (runs of repeats) | **0,00** | 0,01 | 0,04 | 0,01 | 1,01 | 0,01 | 0,01 | 8,00 |

Conclusion (ADR-0002): ALP-lite is 2–4 times more compact than BSS and XOR on decimal data and is also the fastest at
reading; on "real" doubles auto-selection falls back to BSS + general-purpose compression. XOR did not win on any dataset.

### Codec speed (ns per value, one core)

| operation | decimal2 | ratio_noise |
|---|---|---|
| ALP-lite decode | 0,73 | 3,57 (36% exceptions; auto-selection does not pick it here) |
| BSS+lz4 decode | 1,97 | 2,05 |
| BSS+zstd decode | 4,36 | 2,98 |
| XOR decode | 5,26 | 5,88 |
| raw decode | 0,13 | 0,13 |
| ALP-lite encode | 6,09 | 4,03 |
| BSS+lz4 encode | 0,91 | 1,88 |

| operation (65,536 values) | time | per value |
|---|---|---|
| block: auto-selection + encoding (decimal2) | 490 µs | 7,5 ns |
| block: header parse | 2,4 µs | — |
| block: full decompression | 48 µs | 0,73 ns |
| block: point access without decompression | — | 2,7 ns |
| integers FOR decode (range 1000) | 35,6 µs | 0,54 ns |
| integers delta decode (sorted timestamps, 0,375 bytes/value) | 54,3 µs | 0,83 ns |
| integers RLE decode (0,005 bytes/value) | 8,3 µs | 0,13 ns |
| bit-unpack, width 13 (safe code) | 25,6 µs | 0,39 ns |
| f64 sum, kernel with 8 accumulators (NEON) | 5,8 µs | 0,09 ns |
| f64 sum, naive loop | 32,0 µs | 0,49 ns |
| min+max f64 | 17,7 µs | 0,27 ns |
| f64 range filter → bitmap | 16,8 µs | 0,26 ns |

### Segment (`cargo bench -p cdb-format`), file of 65,536 rows × 2000 columns = 327,9 MB (2,50 bytes/value)

| operation | pread | mmap |
|---|---|---|
| open a segment with 2000 columns (footer + catalog) | 21,6 µs | 20,9 µs |
| open + metadata of one column + its block, empty cache | 37,1 µs | 29,6 µs |
| block read bypassing the cache (read + CRC + parse) | 12,3 µs | 10,7 µs |
| block from cache | 20,8 ns | 20,9 ns |
| block from cache + decompression of 64K values | 47,1 µs | 47,3 µs |

Test `one_column_of_2000_costs_three_reads`: open = 1 read, a column = 2 more reads, in total < 120 KB out of 100 MB.

Segment write (8 doubles + 1 keyword, 262,144 rows, one core): 42,5 ms = 18 ns per value (~55M values/s);
it hardly depends on the none/lz4/zstd choice (ALP blocks are not compressed by general-purpose compression, which is discarded).

## Stages 3–4 — scanning, expressions, top-N, aggregations (`cargo bench -p cdb-engine`)

One in-memory segment: 1,000,000 rows × (key + 11 keyword + 2 long + 24 double), 109,3 bytes/row, blocks of 65,536,
block cache warm, 10 threads (unless stated otherwise). The segment is built in 2,2 s on one core.

| operation | time |
|---|---|
| filter `owner = X` (inverted index) | 0,92 µs |
| filter `group = X` (sort key → row range) | 0,45 µs |
| filter `owner IN (3 values)` | 36 µs |
| double range filter, 10% pass | 0,72 ms |
| filter `owner = X AND m >= 0.5 AND exists(m2)` (point-checking candidates) | 0,22 ms (4,16 ms before optimization) |
| expression filter `a / b > 10` over all rows | 2,44 ms |
| **filter `owner = X` + sort by double + page of 50 rows × 6 columns** | **0,16 ms** (1 thread: 0,14 ms) |
| filter `group = X` + sort + page | 0,14 ms |
| no filter, sort by double + page | 0,61 ms |
| no filter, sort by a column with a mass of equal values | 0,63 ms |
| no filter, sort by a half-empty column | 0,62 ms |
| no filter, sort by expression `a / b` | 1,30 ms |
| 10% range filter + sort by another column | 1,27 ms (1 thread: 2,72 ms) |
| sum over double, all rows | 0,45 ms (1 thread: 1,77 ms) |
| min + max + count over all rows (block metadata only) | 54 µs |
| stats × 4 columns with an owner filter | 0,81 ms |
| group by owner (200 groups), 2 sums | 2,39 ms (1 thread: 10,3 ms; before optimization 7,0 / 35,4 ms) |
| group by (group, owner) → ~60K groups, count | 24,7 ms (mostly assembling group string keys) |
| count_distinct (HLL) over pcp with a filter | 0,45 ms |
| sum of expression `a / b`, all rows | 0,82 ms |
| expression of 12 ratios over 24 columns, one block of 65,536 rows, 1 thread | 1,34 ms (~56 µs per column) |

## Stages 5–7 and summary — end-to-end measurements (`coredb gen` + `coredb bench`)

Full tables: [bench-10m-1seg.md](bench-10m-1seg.md), [bench-10m-20seg.md](bench-10m-20seg.md),
[bench-wide-10seg.md](bench-wide-10seg.md). Local disk (APFS, fsync on), 10 threads, block of 8192 rows, lz4, mimalloc.

"Cold" = each query runs on a **freshly reopened table with an empty block cache** (new descriptors,
metadata not loaded); the OS page cache is warm — it cannot be dropped on macOS without root (assumption 3).
"Warm" = one process, 300 queries with different parameters (the filter value and sort column vary).

### Main goal: filter → sort by a numeric column → page of 50 rows, 10M rows, single node

Goal: p50 < 5 ms, p99 < 50 ms, including cold data. Table: 10M rows × 44 columns (30 double, 2 long,
12 keyword), 1,3 GB.

| scenario | segments | warm p50 / p99, ms | cold p50 / p99, ms (open + query) | goal |
|---|---|---|---|---|
| `owner = X` → sort by double → 50 rows × 6 columns | 1 | 0,89 / 3,73 | **2,21 / 12,17** | met |
| same | 20 | 0,82 / 10,73 | **3,47 / 13,20** | met |
| `group = X` (segment sort key) → sort → 50 rows | 1 | 0,37 / 0,63 | 0,91 / 1,56 | met |
| same | 20 | 0,40 / 0,65 | 1,41 / 2,28 | met |
| `owner = X AND double range` → sort asc → page 3 | 1 | 0,97 / 2,53 | 3,42 / 6,56 | met |
| same | 20 | 1,16 / 1,70 | 5,28 / 13,57 | cold p50 is 0.3 ms above the goal |
| `owner IN (3) AND lob = Y AND exists(m)` → sort → 50 rows | 1 | 1,47 / 3,76 | 5,88 / 23,18 | cold p50 is 0.9 ms above the goal |
| same | 20 | 1,05 / 1,59 | 5,32 / 13,18 | cold p50 is 0.3 ms above the goal |
| `owner = X` → sort by expression `a / b` → 50 rows | 1 | 1,45 / 5,68 | 3,05 / 4,69 | met |
| same | 20 | 4,13 / 6,61 | 7,16 / 14,04 | cold p50 above the goal |
| **no filter** → sort by double → 50 rows | 1 | 3,01 / 4,75 | 6,96 / 9,44 | cold p50 above the goal |
| same | 20 | 2,68 / 4,01 | 8,53 / 18,83 | cold p50 above the goal |

Summary: p99 < 50 ms is met in all scenarios and modes (the worst value is 23.2 ms). p50 < 5 ms is met in all
warm scenarios and in the main cold scenario (filter on a dimension + sort + page: 0.9–3.5 ms);
it is not met on cold data for the query with no filter (7.0–8.5 ms: the whole sort column, 25 MB, must be read),
for the compound filter with three predicates (5.3–5.9 ms) and for sorting by expression on 20 segments (7.2 ms).

How we reached the goal (same main scenario, 20 segments, cold p50): 16,3 ms → 6,3 ms (parallel page fetch)
→ 3,4 ms (block of 8192 instead of 65,536 rows; with 16,384 — 4,0 ms).

### Other measurements at 10M rows

| operation | 1 segment | 20 segments |
|---|---|---|
| table open (manifests, segment footers, recovery) | 0,20 ms | 0,90 ms |
| stats over double, all rows (warm p50 / first cold) | 3,50 / 4,33 ms | 3,35 / 4,05 ms |
| stats × 4 columns, filter `owner = X` | 0,43 / 2,88 ms | 1,06 / 14,61 ms |
| group by owner (200 groups), 2 sums | 16,4 / 20,8 ms | 17,7 / 22,8 ms |
| count_distinct(pcp_id) HLL, filter `group = X` | 5,16 / 7,52 ms | 5,33 / 6,45 ms |
| sum of an expression of 15 ratios over 30 columns, all rows | 134 / 300 ms | 129 / 506 ms |
| same with filter `owner = X` | 28,7 / 42,5 ms | 115 / 225 ms |
| whole row (44 columns) from a page, warm | 0,02 ms | 0,02 ms |
| whole row, cold | 0,88 ms | 0,35 ms |
| `get(key)` + whole row, warm | 1,80 ms | 0,44 ms |

Loading 10M rows: 16,9–20,1 s (500–590K rows/s = 22–26M values/s; 2 load threads, data generation
and fsync included). On disk: 130,1 bytes/row (2,96 bytes per value); after merging into one segment — 128,4.
Merging 20 segments into one: 19,9–20,1 s.

### Wide table: 200,000 rows × 2014 columns (2000 double), 10 segments

| metric | value |
|---|---|
| on disk | 975,5 MB = **4877 bytes/row = 2,42 bytes per cell** (8 bytes raw) |
| load | 5,0 s = 40K rows/s = 81M values/s |
| table open | 8,2 ms first in the process; 1,6 ms as part of a cold query (manifest of 2014 columns + 10 footers) |
| `owner = X` → sort → 50 rows × 6 columns | warm 0,31 / 0,54 ms; cold 2,27 / 3,17 ms (p50 / p99) |
| **sum of an expression over all 2000 columns (1000 ratios a/b), all rows** | warm 250–282 ms; first cold 329–349 ms |
| same with filter `owner = X` | warm 250–257 ms; first cold 558–580 ms |
| **whole row, 2014 columns**, from a top-N page, warm | 0,77 ms per row |
| whole row, cold cache | 7,9 ms (p99 10,0) |
| `get(key)` + whole row, warm | 1,39 ms |

The expression with a filter is not faster than the expression without one: it is evaluated over whole blocks, even if only a
few rows of a block are selected (point evaluation of expressions over a sparse selection is not implemented).

### Allocator and Parquet

See [ADR-0007](adr/0007-allocator.md) (mimalloc is 2.3–4.6 times faster than the system one on the query pattern) and
[ADR-0001](adr/0001-segment-format.md) (Parquet metadata for 2000 columns: 3,9 ms vs 0,04 ms for our segment).

### What the measurements do not include

* 10M rows × 2000 columns and 100M rows — they do not fit on the development machine's disk (assumption 2).
* Cold disk (a dropped OS page cache), network and object storage.
* x86-64 and Linux: all figures were obtained on Apple Silicon / macOS.
* Concurrent load (many queries at once) and its effect on p99.

---

# "Hardening" stage: hardware limits, gaps and comparison with other engines

Date: 2026-12-01. Machine: Apple M4 (4 performance + 6 efficiency cores), 16 GB, macOS.
The starting point is [baseline.md](baseline.md). Full "after" tables: [bench-10m-20seg.md](bench-10m-20seg.md),
[bench-wide-10seg.md](bench-wide-10seg.md), [bench-2m.md](bench-2m.md); "before → after" microbenchmarks —
[criterion-before-after.md](criterion-before-after.md) (33 faster by 10%+, 3 slower by 10%+ — see below).

## What the hardware can do (`coredb hwprobe`)

| probe | 1 thread | 10 threads |
|---|---|---|
| f64 sum from memory (read) | 65,6 GB/s = 8,8 B values/s | 101,7 GB/s = 13,7 B values/s |
| memcpy | 39,4 GB/s | 43,3 GB/s |
| CRC32 | 65,1 GB/s | — |
| ALP decompression (2,5 bytes/value) | was 1,42 → **now 3,07 B values/s** | — |
| file read from the page cache | 15,4 GB/s; random 16 KB read — 1,5 µs | — |
| write + fsync | 1,38 GB/s | — |

The total compute power of 10 cores ≈ 6.4 performance cores (an efficiency core ≈ 0.4 of a performance one):
a single query on 10 threads speeds up by no more than ~6x.

## Theoretical limit and gap by scenario (10M rows × 44 columns, 20 segments; warm p50)

| scenario | what physically must be done | limit | was | now | gap | where the remainder goes |
|---|---|---|---|---|---|---|
| filter `owner = X` + top-N + page | ~50K values at random places of a 25 MB column: 50K cache misses ≈ 90 ns each, up to ~40 concurrent on 4 cores | ≈ 0,1 ms | 0,68 ms | **0,55 ms** | 5x | batch reads — ~55% (bound by memory latency); a walk over 1220 blocks with block-cache accesses; rayon task fan-out and collection ≈ 0,1 ms; page of 50 × 6 cells. On a single thread — 0,83 ms |
| top-N by segment sort key | ~33K consecutive values in 4–5 blocks | ≈ 0,02 ms | 0,36 ms | **0,30 ms** | 15x | fixed query overhead across 20 segments: per segment — a dictionary lookup, a bitmap read, a pool task; the data itself is almost free |
| top-N with no filter | decompress a column: 10M values / (3,07 B × 6,4) | ≈ 0,5 ms | 2,79 ms | **1,73 ms** | 3.5x | on uniform data block min/max prune nothing; comparison with the threshold and heap work on the first block of each segment |
| stats on a column, all rows | read 1220 metadata records (65 KB) | ≈ 5 µs | 3,36 ms | **0,30 ms** | 60x from the new limit (11x better than before) | walking blocks with a Roaring selection check and launching tasks across 20 segments; the data is not read at all |
| group by owner, 2 sums | decompress 3 columns (30M values) + addition | ≈ 1,6 ms | 18,2 ms | **9,3 ms** | 6x | ≈ 6 ns per row per core: decompressing three columns, distributing by runs, masking 2% nulls; parallelizes over blocks imperfectly |
| count_distinct with a sort-key filter | ~33K codes + hashes of ≤ 5000 dictionary values | ≈ 0,02 ms | 4,88 ms | **0,13 ms** | 6x | query overhead across 20 segments |
| sum of 15 ratios over 30 columns | decompress 300M values + 150M divisions | ≈ 17 ms | 115,7 ms | **54,7 ms** | 3.2x | double division (does not vectorize better than 2 values at a time), null maps for each operation, parsing the block header on each decompression |
| same with filter `owner = X` | 50K rows × 30 columns by point reads | ≈ 1,5 ms | 113,3 ms | **7,2 ms** | 5x | point reads of 1.5M values from 30 columns |
| `get(key)` + whole row (44 columns) | key lookup + 44 values | ≈ 5 µs | 0,162 ms | **0,104 ms** | 20x | no "key → row" index: a pass over the segment's key codes (see risks) |
| cold query (main scenario) | 25 MB from the page cache: 1,7 ms on one thread, ~0,3 ms in parallel + opening 20 segments | ≈ 0,5 ms | 3,6–6,5 ms (depends on the OS page cache state) | **3,0 ms** | 6x | reading whole blocks for ~40 values out of 8192, CRC, allocating memory for 25 MB, 20 file opens |
| load | encoding is CPU-bound; disk — 1,38 GB/s, so 1,3 GB ≈ 1 s | ≈ 1–2 s | 17,2 s | **13,3 s** | 7–13x | data generation (~4,7 s of it), choosing the ALP exponent and trial-encoding a block several ways (~6 ns per value), dictionary hash tables, sorting, fsync. Load was deliberately not sped up in this pass |

Wide table (200K × 2014 columns):

| scenario | limit | was | now | gap | remainder |
|---|---|---|---|---|---|
| sum of 1000 ratios over 2000 columns | 400M values / 19,6 B/s + arithmetic ≈ 30 ms | 228 ms | **70,8 ms** | 2.4x | distributing compact blocks via the null map (30% of columns are half empty), division, parsing 50K block headers |
| same with a filter | — | 229 ms | **13,2 ms** | — | point reads across 2000 columns |
| whole row, 2014 columns | 2014 cache misses ≈ 20–50 µs | 0,71 ms | **0,30 ms** | 6–15x | per cell: a block-cache access under a mutex (~60 ns), value creation, for keyword — a string copy |
| whole row, cold | 2014 reads of 1,5 µs / 10 threads ≈ 0,5 ms | 7,8 ms | **5,3 ms** | 10x | 2014 metadata reads + 2014 block reads, each with its own memory allocation and CRC |
| bytes per cell | — | 2,42 | **2,32** | — | — |
| load | — | 5,0 s | **4,0 s** (100M values/s) | — | — |

## Comparison on the same data (10M rows; warm p50, ms / QPS at 10 clients)

ClickHouse 26.11 (MergeTree, the same sort key, LowCardinality, a bloom index on the key) and DuckDB 2.0.1 (the table
sorted by the same key, an ART index on the key) — native builds, default settings, 10 threads.
Their tools measure with 1 ms resolution. Details — [cmp-clickhouse-10m.md](cmp-clickhouse-10m.md),
[cmp-duckdb-10m.md](cmp-duckdb-10m.md).

| scenario | coredb | ClickHouse | DuckDB | how many times faster than the nearest |
|---|---|---|---|---|
| top-N, `owner = X` | **0,55** / 4361 | 15 / 144 | 7 / 138 | 13x |
| top-N, `group = X` (sort key) | **0,30** / 10 398 | 3 / 1180 | 2 / 2035 | 6.6x |
| top-N with no filter | **1,73** / 364 | 17 / 72 | 21 / 45 | 10x |
| stats on a column | **0,30** / 25 032 | 16 / 70 | 7 / 162 | 23x |
| stats × 4, `owner = X` | **0,89** / 1350 | 26 / 44 | 4 / 255 | 4.5x |
| group by owner, 2 sums | **9,3** / 114 | 33 / 32 | 11 / 91 | 1.2x |
| count_distinct, `group = X` | **0,13** / 24 399 | 1 / 2738 | < 1 / 6552 | ≥ 4x by QPS |
| sum of 15 ratios | **54,7** / 21 | 481 / 2 | 200 / 5 | 3.7x |
| `get(key)`, whole row | **0,10** / 16 148 | 8 / 456 | 1 / 3356 | 10x |
| cold top-N, `owner = X` (p50 / p99) | **3,0 / 12,9** | 23 / 40 | 24 / 121 | 8x |
| on disk, bytes/row | **130,2** | 132,2 | ~155 (with a key index) | — |

Caveats. (1) The thinnest win is group by: 1.2x against DuckDB; at the baseline we lost (18.2 vs 11 ms).
(2) Queries to ClickHouse and DuckDB do not return an exact total match count — they have less work.
(3) Load is not directly comparable: they were fed a CSV stream (23.8 s of ClickHouse's 26.9 s is CSV printing by our own
tool), we were fed in-memory batches. (4) DuckDB's parallel clients are 10 processes with an 800 MB memory limit each.

### Elasticsearch 9.5.7 (starting point), 2M rows

10M documents did not fit on disk (6.9 GB already at 6.7M), so the comparison is at 2M rows against our table
of the same size ([cmp-elasticsearch-2m.md](cmp-elasticsearch-2m.md), [bench-2m.md](bench-2m.md)). Elasticsearch runs
in Docker (a Linux virtual machine, heap 2 GB) and answers over HTTP — that is its standard way of working.

| scenario (warm p50, ms) | coredb | Elasticsearch |
|---|---|---|
| top-N, `owner = X` | **0,23** | 4,04 |
| top-N, `group = X` | **0,18** | 3,45 |
| top-N with no filter | **0,53** | 3,94 |
| stats on a column | **0,11** | 16,3 (computation) / 0,34 (answer from the result cache) |
| stats × 4, `owner = X` | **0,21** | 1,12 / 0,21 |
| group by owner, 2 sums | 2,03 (with result cache: **0,004**) | 56,9 / 0,51 |
| count_distinct, `group = X` | **0,075** | 0,56 / 0,35 |
| sum of 15 ratios (for ES — a script) | 10,8 (with result cache: **0,003**) | ~2859 (cold) / 0,47 from cache |
| `get(key)` | **0,084** | 0,20 |
| on disk | **130 bytes/row** | 845 bytes/document |
| load of 2M rows | **2,4 s** | 82,6 s |

Without a result cache, Elasticsearch returned repeated aggregates faster than we computed them (0.5 ms vs 2.0 ms on
group by). This is the only thing it did better, and it has been applied: an optional result cache keyed by table version.

## Concurrent load and tails (10M rows)

| scenario | QPS at 10 clients: before → after | p99 at 10 clients: before → after | p99.9 (one client): before → after |
|---|---|---|---|
| top-N, `owner = X` | 1750 → 4361 | 73,6 → 3,5 ms | 2,06 → 0,77 ms |
| top-N, `group = X` | 4047 → 10 398 | 15,1 → 2,0 ms | 0,54 → 0,47 ms |
| stats on a column | 299 → 25 032 | 388 → 0,8 ms | 6,0 → 0,45 ms |
| group by | 56 → 114 | 2013 → 116 ms | 26,4 → 13,3 ms |
| count_distinct | 210 → 24 399 | 351 → 0,9 ms | 10,5 → 0,27 ms |
| expression sum | 10 → 21 | 2231 → 654 ms | 153 → 59 ms |
| `get(key)` | 9600 → 16 148 | 6,7 → 4,9 ms | 0,26 → 0,19 ms |
| top-N with no filter | 418 → 364 | 328 → 44,5 ms | 5,3 → 3,8 ms |

The last row is a deliberate loss of 13% throughput in exchange for p99 (328 → 44.5 ms): under load a query is no longer
split into pool tasks (ADR-0017).

## Memory

Block-cache accounting now estimates a block from above. With a cache that holds all the data: tracker 1277 MB, RSS 1369 MB on one
thread (+7%) and 1577 MB on 10 threads (+23%). Under eviction (cache smaller than the data) each worker thread holds another
35–60 MB in the allocator: a 256 MB cache → RSS 307 / 501 / 609 MB on 1 / 4 / 10 threads. The tracker does not account for this
(see the risks in [hardening-report.md](hardening-report.md)).

## Deliberate regressions

| what | before → after | why accepted |
|---|---|---|
| segment open (2000 columns), pread | 22,0 → 33,1 µs | the reader now has its own file descriptor (+1 `open` per segment): reads no longer go through a shared map under a lock, the number of open files equals the number of live segments |
| min/max/count from metadata (1M rows) | 53,7 → 62,2 µs | active-query accounting and two-phase execution added ~8 µs per query |
| top-N with no filter, QPS at 10 clients | 418 → 364 | see above: p99 328 → 44.5 ms |
