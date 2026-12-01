# Baseline (before the "hardening" stage)

Date: 2026-12-01. Commit `cb3a965`. Machine: Apple M4 (4 performance + 6 efficiency cores), 16 GB, macOS,
rustc 1.100 stable. Clean rebuild (`cargo clean`, then `cargo build --release --workspace`: 11.7 s).

Everything below was obtained by re-running on this commit, not taken from earlier reports.

## Tests

`cargo test --workspace`: **76 of 76**. `cargo fmt --check` and `cargo clippy -- -D warnings` are clean.

## What the hardware can do (`coredb hwprobe`)

| probe | 1 thread | 10 threads |
|---|---|---|
| memcpy (read + write) | 39,4 GB/s | 43,3 GB/s |
| f64 sum from memory (read only) | 65.6 GB/s = 8.81 B values/s | 101.7 GB/s = 13.65 B values/s |
| CRC32 | 65,1 GB/s | — |
| ALP decompression, block 8192 (2.50 bytes/value) | 1.42 B values/s | — |
| file write 1 GiB + fsync | 1.38 GB/s | — |
| file read from the OS page cache | 15.4 GB/s | — |
| file read with F_NOCACHE | 15.6 GB/s (the OS cache is still used — a "cold disk" cannot be obtained this way) | — |
| random 16 KB read from the page cache | 1.50 µs | — |

First conclusion: decompression (1.42 B values/s per core) is 6x slower than plain memory reads (8.8 B) — the main
candidate for speeding up all scan scenarios.

## End-to-end measurements, new benchmark (`coredb bench`)

The old benchmark measured a "warm" mode on queries some of which touched a column for the first time, and measured neither p99.9 nor
concurrent load. The new one: cold = freshly reopened table with an empty cache (including open); warm = 2000
queries round-robin over 200 parameter sets after warm-up; concurrent = 10 clients for 2 s.

### 10M rows × 44 columns, 20 segments, 1300.5 MB (130.1 bytes/row)

Load: 17.2 s = 583K rows/s = 25.6M values/s.

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| topn: owner = X → sort double → 50 | 6.48 | 43.14 | 0.684 | 0.974 | 2.062 | 1459 | 1750 | 73.63 |
| topn: group = X (sort key) → sort → 50 | 1.69 | 3.92 | 0.363 | 0.487 | 0.538 | 2755 | 4047 | 15.09 |
| topn: owner IN (3) AND lob = Y AND exists(m) → sort → 50 | 5.56 | 19.33 | 1.038 | 1.597 | 1.835 | 928 | 1048 | 118.53 |
| topn: owner = X AND range(double) → sort asc → offset 100 | 5.31 | 14.60 | 1.160 | 1.688 | 1.859 | 861 | 1046 | 158.82 |
| topn: no filter → sort double → 50 | 8.50 | 17.04 | 2.793 | 4.230 | 5.264 | 363 | 418 | 327.96 |
| topn: owner = X → sort by expression a / b → 50 | 7.13 | 16.65 | 4.087 | 7.151 | 28.844 | 230 | 238 | 786.77 |
| agg: stats(double), all rows | 4.60 | 18.62 | 3.357 | 5.062 | 6.032 | 289 | 299 | 388.43 |
| agg: stats × 4, owner = X | 6.32 | 41.33 | 1.028 | 1.327 | 1.841 | 973 | 958 | 114.56 |
| agg: group by owner (200), sum × 2 | 20.53 | 26.71 | 18.191 | 22.696 | 26.363 | 54 | 56 | 2012.95 |
| agg: count_distinct(pcp_id), group = X | 5.35 | 9.32 | 4.883 | 9.322 | 10.470 | 215 | 210 | 351.18 |
| expr: sum over 15 ratios a/b (30 columns), all rows | 164.86 | 310.51 | 115.686 | 149.743 | 153.216 | 8 | 10 | 2230.63 |
| expr: sum over 15 ratios a/b, owner = X | 162.76 | 256.39 | 113.275 | 138.909 | 145.474 | 9 | 10 | 2117.51 |
| row: whole row (44 columns) first in top-N by owner | 3.19 | 17.96 | 0.347 | 0.480 | 0.617 | 2858 | 3411 | 32.71 |
| row: get(key), whole row (44 columns) | 2.08 | 10.57 | 0.162 | 0.229 | 0.258 | 6130 | 9600 | 6.67 |


### 200K rows × 2014 columns, 10 segments, 975.5 MB (4877 bytes/row, 2.42 bytes per cell)

Load: 5.0 s = 40K rows/s = 81M values/s. Table open time: 1.58 ms.

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| topn: owner = X → sort double → 50 | 1.88 | 2.87 | 0.238 | 0.301 | 0.309 | 4210 | 5884 | 9.99 |
| topn: group = X (sort key) → sort → 50 | 1.76 | 2.54 | 0.228 | 0.293 | 0.313 | 4419 | 6202 | 8.67 |
| topn: owner IN (3) AND lob = Y AND exists(m) → sort → 50 | 1.98 | 2.43 | 0.264 | 0.345 | 0.359 | 3761 | 5153 | 10.33 |
| topn: owner = X AND range(double) → sort asc → offset 100 | 1.91 | 2.42 | 0.253 | 0.331 | 0.358 | 4125 | 5916 | 9.02 |
| topn: no filter → sort double → 50 | 2.09 | 2.86 | 0.339 | 0.473 | 1.068 | 2907 | 4467 | 13.06 |
| topn: owner = X → sort by expression a / b → 50 | 2.01 | 2.48 | 0.335 | 0.435 | 0.495 | 2968 | 4058 | 18.81 |
| agg: stats(double), all rows | 1.45 | 1.60 | 0.124 | 0.194 | 0.210 | 7842 | 11400 | 8.92 |
| agg: stats × 4, owner = X | 1.56 | 1.95 | 0.074 | 0.122 | 0.142 | 13058 | 20226 | 4.51 |
| agg: group by owner (200), sum × 2 | 2.13 | 2.43 | 0.763 | 0.893 | 1.044 | 1301 | 1692 | 57.86 |
| agg: count_distinct(pcp_id), group = X | 1.58 | 1.83 | 0.170 | 0.297 | 0.314 | 5985 | 6632 | 7.45 |
| expr: sum over 1000 ratios a/b (2000 columns), all rows | 324.21 | 336.11 | 228.177 | 242.998 | 242.998 | 4 | 5 | 2234.86 |
| expr: sum over 1000 ratios a/b, owner = X | 329.05 | 659.07 | 229.243 | 264.884 | 264.884 | 4 | 5 | 2198.42 |
| row: whole row (2014 columns) first in top-N by owner | 7.80 | 8.70 | 0.712 | 0.860 | 1.291 | 1401 | 1541 | 32.70 |
| row: get(key), whole row (2014 columns) | 8.00 | 16.95 | 0.678 | 0.780 | 0.785 | 1484 | 1598 | 50.27 |


### End-to-end scenario in a single process (`coredb e2e`)

| end-to-end scenario: 2000000 rows × 44 columns | value |
|---|---|
| data generation (not part of the load) | 0.94 s |
| load: encoding + segment writes | 3.48 s = 574K rows/s = 25.3M values/s |
| publication (manifests + fsync + CURRENT), 4 versions | 0.18 s |
| total from table creation to published data | 4.62 s |
| on disk | 260.1 MB = 130.1 bytes/row |
| first query after publication (open + cold top-N) | 1.53 ms |
| first 10 queries (different parameters), p50 | 0.99 ms |
| warm top-N: p50 / p99 / p99.9 | 0.263 / 0.342 / 0.657 ms |
| peak process RSS | 426 MB |

## Discrepancies with earlier reports

| claimed in `docs/report.md` / `docs/bench.md` | re-check | conclusion |
|---|---|---|
| main scenario, 20 segments: cold p50 3.47 ms, p99 13.2 ms | old benchmark now: 3.59 / 38.6 ms; new (cold queries run first, before the process warms up): **6.48 / 43.1 ms** | cold p50 < 5 ms on 20 segments is **not confirmed**: the earlier figure was obtained after the same process had already warmed up the allocator and pages; the tail is unstable from run to run |
| "warm p50 0.82 ms, p99 10.7 ms" | steady warm mode: 0.68 / 0.97 ms (p99.9 2.1 ms) | the earlier "warm" p99 was inflated by cache misses; the real warm mode is better than claimed |
| "p99 < 50 ms holds everywhere" | under 10 concurrent clients p99 = 74 ms … 2.2 s | **does not hold under concurrent load** (the report states honestly that it was not measured) |
| "the process does not exceed the memory budget" (with a caveat about estimates) | tracker: 1263 MB; peak RSS: **3049 MB** | memory accounting covers less than half of actual consumption |
| concurrent load — not measured | 10 clients give QPS 1.0–1.5x of one client | throughput **does not scale** |
| criterion figures for codecs, segment, engine | match within ±10% (table below) | confirmed |
| 76 tests, fmt, clippy | confirmed | — |
| load 500–590K rows/s, 130.1 bytes/row, 2.42 bytes per cell | 583K rows/s, 130.1, 2.42 | confirmed |

## Criterion (mean time)

| benchmark | time | per element |
|---|---|---|
| `agg_1M/count_distinct_pcp_hll` | 450.72 µs |  |
| `agg_1M/group_by_group_owner_count` | 25.07 ms |  |
| `agg_1M/group_by_owner_sum_x2` | 2.37 ms |  |
| `agg_1M/group_by_owner_sum_x2_1_thread` | 10.25 ms |  |
| `agg_1M/min_max_count_from_block_stats` | 53.69 µs |  |
| `agg_1M/stats_x4_filtered_owner` | 90.12 µs |  |
| `agg_1M/sum_double_all_rows` | 448.34 µs |  |
| `agg_1M/sum_double_all_rows_1_thread` | 1.76 ms |  |
| `agg_1M/sum_expr_a_div_b` | 843.60 µs |  |
| `alloc_mimalloc_4x512KiB+1000x64B_1_thread` | 6.13 µs |  |
| `alloc_mimalloc_4x64KiB+1000x64B_1_thread` | 4.94 µs |  |
| `alloc_mimalloc_4x64KiB+1000x64B_8_threads` | 253.60 µs |  |
| `alloc_system_4x512KiB+1000x64B_1_thread` | 14.22 µs |  |
| `alloc_system_4x64KiB+1000x64B_1_thread` | 13.99 µs |  |
| `alloc_system_4x64KiB+1000x64B_8_threads` | 1.15 ms |  |
| `block/decode_decimal2` | 47.54 µs | 0.73 ns/element |
| `block/encode_auto_decimal2` | 495.35 µs | 7.56 ns/element |
| `block/parse_decimal2` | 2.39 µs | 0.04 ns/element |
| `block/point_get_x1024_decimal2` | 2.81 µs | 2.75 ns/element |
| `expr_12_ratios_one_block_64k` | 1.30 ms |  |
| `f64/decode_decimal2_alp` | 47.76 µs | 0.73 ns/element |
| `f64/decode_decimal2_bss_lz4` | 130.83 µs | 2.00 ns/element |
| `f64/decode_decimal2_bss_zstd` | 287.27 µs | 4.38 ns/element |
| `f64/decode_decimal2_raw` | 10.00 µs | 0.15 ns/element |
| `f64/decode_decimal2_xor` | 350.87 µs | 5.35 ns/element |
| `f64/decode_ratio_noise_alp` | 279.19 µs | 4.26 ns/element |
| `f64/decode_ratio_noise_bss_lz4` | 134.30 µs | 2.05 ns/element |
| `f64/decode_ratio_noise_bss_zstd` | 192.56 µs | 2.94 ns/element |
| `f64/decode_ratio_noise_raw` | 10.70 µs | 0.16 ns/element |
| `f64/decode_ratio_noise_xor` | 396.31 µs | 6.05 ns/element |
| `f64/encode_decimal2_alp` | 403.65 µs | 6.16 ns/element |
| `f64/encode_decimal2_bss_lz4` | 64.63 µs | 0.99 ns/element |
| `f64/encode_decimal2_bss_zstd` | 318.89 µs | 4.87 ns/element |
| `f64/encode_decimal2_raw` | 50.60 µs | 0.77 ns/element |
| `f64/encode_decimal2_xor` | 242.43 µs | 3.70 ns/element |
| `f64/encode_ratio_noise_alp` | 265.96 µs | 4.06 ns/element |
| `f64/encode_ratio_noise_bss_lz4` | 124.29 µs | 1.90 ns/element |
| `f64/encode_ratio_noise_bss_zstd` | 395.06 µs | 6.03 ns/element |
| `f64/encode_ratio_noise_raw` | 49.57 µs | 0.76 ns/element |
| `f64/encode_ratio_noise_xor` | 313.18 µs | 4.78 ns/element |
| `filter_1M/and_eq_range_exists` | 221.28 µs |  |
| `filter_1M/eq_inverted_owner` | 963.97 ns |  |
| `filter_1M/eq_sortkey_group` | 441.64 ns |  |
| `filter_1M/expr_a_div_b_gt` | 2.45 ms |  |
| `filter_1M/in_3_owners` | 36.32 µs |  |
| `filter_1M/range_double_10pct` | 737.26 µs |  |
| `hash_bytes_16` | 7.66 ns |  |
| `int/bitunpack_w13` | 25.61 µs | 0.39 ns/element |
| `int/decode_runs` | 8.07 µs | 0.12 ns/element |
| `int/decode_small_range` | 35.70 µs | 0.54 ns/element |
| `int/decode_small_range_forced_delta` | 54.11 µs | 0.83 ns/element |
| `int/decode_sorted_ts` | 54.05 µs | 0.82 ns/element |
| `int/encode_runs` | 85.53 µs | 1.31 ns/element |
| `int/encode_small_range` | 310.95 µs | 4.74 ns/element |
| `int/encode_sorted_ts` | 310.75 µs | 4.74 ns/element |
| `kernel/min_max_f64` | 18.44 µs | 0.28 ns/element |
| `kernel/range_f64` | 16.89 µs | 0.26 ns/element |
| `kernel/sum_f64` | 5.87 µs | 0.09 ns/element |
| `kernel/sum_f64_naive` | 34.35 µs | 0.52 ns/element |
| `log_disabled` | 0.25 ns |  |
| `log_enabled_json_3_fields` | 196.75 ns |  |
| `mem_reserve_release` | 7.02 ns |  |
| `metrics_histogram_observe` | 2.25 ns |  |
| `segment_read_mmap/block_cache_hit` | 21.44 ns |  |
| `segment_read_mmap/block_cache_hit+decode_64k` | 5.98 µs |  |
| `segment_read_mmap/block_read_no_cache` | 1.08 µs |  |
| `segment_read_mmap/open+one_column_block_cold_cache` | 24.50 µs |  |
| `segment_read_mmap/open_2000_cols` | 21.41 µs |  |
| `segment_read_pread/block_cache_hit` | 21.49 ns |  |
| `segment_read_pread/block_cache_hit+decode_64k` | 6.16 µs |  |
| `segment_read_pread/block_read_no_cache` | 1.47 µs |  |
| `segment_read_pread/open+one_column_block_cold_cache` | 25.96 µs |  |
| `segment_read_pread/open_2000_cols` | 22.00 µs |  |
| `segment_write/8f64+1kw_262k_rows_lz4` | 45.55 ms | 19.31 ns/element |
| `segment_write/8f64+1kw_262k_rows_none` | 45.09 ms | 19.11 ns/element |
| `segment_write/8f64+1kw_262k_rows_zstd` | 45.77 ms | 19.40 ns/element |
| `topn_1M/eq_group_sort_double` | 287.46 µs |  |
| `topn_1M/eq_owner_sort_double` | 256.00 µs |  |
| `topn_1M/eq_owner_sort_double_1_thread` | 146.54 µs |  |
| `topn_1M/no_filter_sort_double_pruned` | 759.84 µs |  |
| `topn_1M/no_filter_sort_expr_a_div_b` | 1.74 ms |  |
| `topn_1M/no_filter_sort_half_null` | 754.69 µs |  |
| `topn_1M/no_filter_sort_ties_counts` | 753.74 µs |  |
| `topn_1M/range_10pct_sort_other` | 1.39 ms |  |
| `topn_1M/range_10pct_sort_other_1_thread` | 2.73 ms |  |
