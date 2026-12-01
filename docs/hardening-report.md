# Report of the coredb core "hardening" stage

Date: 2026-12-01. Machine: Apple M4 (4 performance + 6 efficiency cores), 16 GB, macOS, rustc 1.100 stable
(+ nightly for miri, sanitizers and libFuzzer). 14 commits on top of `cb3a965`.

State: `cargo fmt --check` and `cargo clippy --workspace --all-targets -- -D warnings` are clean; **86 tests** pass
(was 76); miri — 27 tests with no undefined behavior; AddressSanitizer — 75 tests clean; ThreadSanitizer — 63
tests, 0 race reports; libFuzzer — 7.2M runs over 4 targets with no failures.

Stage documents: [baseline.md](baseline.md) (starting point and discrepancies with the previous report), [review.md](review.md)
(critical review), [bench.md](bench.md) (limits, gaps, comparisons), ADR-0017…0019.

## 1. Key points

* The minimum level (p50 < 5 ms, p99 < 50 ms on 10M rows) is met in warm mode in all top-N and point-read scenarios
  with a wide margin: p50 0.10–1.73 ms, p99 0.16–3.7 ms, p99.9 ≤ 3.8 ms.
* On all nine scenarios that could be run equivalently, the core is faster than ClickHouse and DuckDB on the same
  machine and data: from 1.2x (group by vs DuckDB) to 23x (stats on a column). Elasticsearch is 7–19 times
  slower on top-N and takes 6.5 times more disk.
* Throughput under 10 concurrent clients grew 2–100x, and p99 under load fell from 74 ms – 2.2 s
  to 0.8–116 ms (except scanning expressions — 654 ms).
* 5 bugs were found and fixed that the previous test suite did not catch; two of them produced a wrong query
  result (both related to NaN).

**Where the minimum level is not met:**
* cold p50 of top-N with no filter is 8.1 ms (above 5 ms); compound filters and stats × 4 with a filter are 4.8–5.0 ms,
  i.e. right at the edge; scanning aggregates on cold data are 11.8 ms (group by) and 92.8 ms (expression);
* p99 under 10 clients for group by (116 ms) and the scanning expression (654 ms) is above 50 ms: these are queries with 9–55 ms
  of CPU time each, and 10 clients form a queue;
* "cold" still means an empty block cache with a warm OS page cache; a cold disk could not be measured.

## 2. Before → after (10M rows × 44 columns, 20 segments)

| scenario | warm p50, ms | p99, ms | p99.9, ms | cold p50, ms | QPS, 10 clients |
|---|---|---|---|---|---|
| top-N, `owner = X` | 0,68 → **0,55** | 0,97 → 0,72 | 2,06 → 0,77 | 3,6–6,5 → 3,0 | 1750 → **4361** |
| top-N, `group = X` | 0,36 → **0,30** | 0,49 → 0,42 | 0,54 → 0,47 | 1,7 → 1,3 | 4047 → **10 398** |
| top-N, IN + equality + exists | 1,04 → **0,94** | 1,60 → 1,37 | 1,84 → 1,57 | 5,6 → 4,8 | 1048 → 1896 |
| top-N, equality + range | 1,16 → **1,05** | 1,69 → 1,48 | 1,86 → 1,63 | 5,3 → 4,9 | 1046 → 2040 |
| top-N with no filter | 2,79 → **1,73** | 4,23 → 3,66 | 5,26 → 3,84 | 8,5 → 8,1 | 418 → 364 |
| top-N by expression `a / b` | 4,09 → **0,78** | 7,15 → 1,80 | 28,8 → 2,33 | 7,1 → 3,6 | 238 → 2077 |
| stats on a column, all rows | 3,36 → **0,30** | 5,06 → 0,37 | 6,03 → 0,45 | 4,6 → 0,65 | 299 → **25 032** |
| stats × 4, `owner = X` | 1,03 → **0,89** | 1,33 → 1,12 | 1,84 → 1,19 | 6,3 → 5,0 | 958 → 1350 |
| group by owner, 2 sums | 18,2 → **9,3** | 22,7 → 12,7 | 26,4 → 13,3 | 20,5 → 11,8 | 56 → 114 |
| count_distinct, `group = X` | 4,88 → **0,13** | 9,32 → 0,20 | 10,5 → 0,27 | 5,4 → 0,9 | 210 → **24 399** |
| sum of 15 ratios, all rows | 115,7 → **54,7** | 149,7 → 57,2 | 153,2 → 58,9 | 164,9 → 92,8 | 10 → 21 |
| same, `owner = X` | 113,3 → **7,2** | 138,9 → 8,3 | 145,5 → 8,5 | 162,8 → 55,2 | 10 → 173 |
| whole row from top-N | 0,35 → **0,30** | 0,48 → 0,41 | 0,62 → 0,51 | 3,2 → 2,1 | 3411 → 6082 |
| `get(key)` + whole row | 0,16 → **0,10** | 0,23 → 0,16 | 0,26 → 0,19 | 2,1 → 1,4 | 9600 → **16 148** |

Wide table (200K × 2014 columns): sum of 1000 ratios 228 → **70.8 ms**, with a filter 229 → **13.2 ms**;
whole row 0.71 → **0.30 ms** (cold 7.8 → 5.3 ms); disk 2.42 → **2.32 bytes per cell**; load 5.0 → 4.0 s.
Load of 10M rows: 17.2 → 13.3 s. ALP decompression: 1.42 → 3.07 billion values/s per core.
Microbenchmarks: [criterion-before-after.md](criterion-before-after.md).

## 3. Limit, our result and other engines

The full table of limits with an explanation of the remainder is in [bench.md](bench.md). In short (10M rows, warm p50, ms):

| scenario | hardware limit | coredb | ClickHouse | DuckDB | Elasticsearch (2M rows; our result at 2M) | why a gap to the limit remains |
|---|---|---|---|---|---|---|
| filter + top-N | ≈ 0,1 | **0,55** | 15 | 7 | 4,04 (0,23) | memory latency on 50K random reads, a walk over 1220 blocks, pool overhead |
| top-N by sort key | ≈ 0,02 | **0,30** | 3 | 2 | 3,45 (0,18) | fixed overhead across 20 segments |
| top-N with no filter | ≈ 0,5 | **1,73** | 17 | 21 | 3,94 (0,53) | min/max pruning does not work on uniform data |
| stats on a column | ≈ 0,005 | **0,30** | 16 | 7 | 16,3 / 0,34 from cache (0,11) | walking the metadata of 1220 blocks across 20 segments |
| group by, 2 sums | ≈ 1,6 | **9,3** | 33 | 11 | 56,9 / 0,51 from cache (2,03; with cache 0,004) | ≈ 6 ns per row: decompressing three columns and distributing into groups |
| sum of 15 ratios | ≈ 17 | **54,7** | 481 | 200 | ~2859 / 0,47 from cache (10,8; with cache 0,003) | division, null maps, parsing block headers |
| expression over 2000 columns (200K rows) | ≈ 30 | **70,8** | not measured | not measured | not measured | layout of half-empty columns, division |
| whole row, 2014 columns | ≈ 0,02–0,05 | **0,30** | not measured | not measured | not measured | cache mutex and value creation per cell |
| `get(key)` | ≈ 0,005 | **0,10** | 8 | 1 | 0,20 (0,084) | no "key → row" index |
| cold filter + top-N | ≈ 0,5 | **3,0** | 23 | 24 | 8,7 (1,4) | blocks are read whole for ~40 values, CRC, 20 file opens |
| load of 10M rows | ≈ 1–2 s | **13,3 s** | not comparable (CSV) | not comparable (CSV) | 82,6 s for 2M (2,4 s) | encoding ~6 ns per value; not sped up |
| disk, bytes/row | — | **130,2** | 132,2 | ~155 | 845 | — |

A comparison on the wide table (2000 columns) with other engines was not done: not enough disk and time.

## 4. Bugs found and fixed

| # | bug | how found | consequence | fix |
|---|---|---|---|---|
| 1 | block min/max ignore NaN, while in sorting NaN is the largest value | NaN and infinities were added to the verification data | descending top-N **skipped rows with NaN**; the range filter **accepted rows with NaN** | a `has_nan` flag in block metadata |
| 2 | the sign and payload of NaN leaked into the sort key | new expression fuzz on special values | a "negative" NaN (a normal arithmetic result) sorted below −inf, a "positive" one above +inf | canonical NaN in sort keys and hashes |
| 3 | `LocalFs` cached descriptors by path | directory lock test | a reading process **did not see new versions** after an atomic replacement of `CURRENT` | mutable files are read via a fresh open |
| 4 | recursive compilation and freeing of an expression | AddressSanitizer | stack overflow on deep expressions (a sum of thousands of terms) | explicit stack; a test with 300K terms at a 256 KiB stack |
| 5 | no table directory lock | code review | a second writing process would, during "recovery", delete the first one's prepared files | `LOCK` lock file (flock), `Table::open_read_only` |

Risks with no observed failure were also closed: a panic in a worker task is now turned into `Error::Internal`;
the decompressed block size is bounded by the row count; the dictionary size is checked against the row count; the cache is freed immediately
after a segment is deleted.

**No leaks or races were found.** The long-running test (300 cycles by default; load, queries, deletes, merges,
holding old snapshots): the number of files, open descriptors and accounted memory reach a plateau; after closing,
the memory tracker is zero and descriptors are closed. ThreadSanitizer on the stress test of concurrent load, queries,
deletes and merges reported nothing.

**Test fixes (the test was wrong, not the core):** the segment property test did `unwrap` on a column that is legitimately absent
with a single row; the `NaN == NaN` comparison in results; the "at least 8 points" condition in the long-running test
with few cycles; a balanced expression tree in the 5000-column test (the recursive reference overflowed the stack
under ASan); wrong expectations in my new deep-expression test. No test was removed or weakened.

## 5. Changed architectural decisions

| decision | was | now | why |
|---|---|---|---|
| query parallelism (ADR-0017) | always split into pool tasks | by the number of concurrent queries: the pool or the client thread | QPS 1.0–1.5x with 10 clients and p99 up to 2.2 s |
| column metadata (ADR-0017) | in the evictable cache under a mutex | in `SegmentReader` (`OnceLock`), own file descriptor | 2 mutex acquisitions per cell |
| segment format v2 (ADR-0018) | min/max/null count per block | + sum and NaN flag | aggregates without reading data; bug #1 |
| nulls (ADR-0019) | dense vector with fillers | compact + a rank index at ≥ 1/8 nulls | −4% disk, expression 123 → 71 ms |
| decompression | generic loop, three passes | per-width specialization, one pass | 2.2x |
| grouping | a generic state structure per group | flat arrays by code, accumulation by runs | 18.2 → 9.3 ms |
| metric counters | adjacent atomics | 16 lanes by cache line | false sharing under load |
| block memory accounting | actual size at insertion | an upper-bound estimate | the tracker understated cache memory |

## 6. Ideas: accepted and rejected

| idea | result | decision |
|---|---|---|
| block sums in metadata | stats 2.66 → 0.30 ms; 60x by QPS | accepted |
| compact null storage | disk −4.2%, expression −42%, load −15% | accepted |
| dictionary hashes cached per segment | count_distinct 1.81 → 0.12 ms | accepted |
| evaluating the expression only over selected rows | 52 → 5.3 ms; 229 → 13 ms on 2000 columns | accepted |
| batch point reads (gather) | single-thread top-N 1.11 → 0.83 ms | accepted |
| group by accumulation by code runs | 12.4 → 9.5 ms | accepted |
| result cache by table version | repeated query 2–55 ms → 3–5 µs | accepted, off by default |
| split heavy queries even under load | top-N QPS with no filter 318 → 638, but p99 54 → 166 ms; group by p99 → 2.1 s | rejected |
| forbid short RLE runs while keeping dense nulls | expression 123 → 91 ms, but disk +8.7% | rejected (replaced by compact storage) |
| `F_NOCACHE` to measure a cold disk | 15.6 GB/s — the OS cache is still used | rejected as a measurement method |
| speeding up group by accumulation with masks without runs | 12.4 → 12.4 ms | rejected, within noise |
| not tried (no prototype) | grouping columns of one "family" for row reads; delta encoding between similar columns (metric × bucket × CL) — cannot be checked on synthetic independent data; reading part of a block; FastLanes SIMD layout; a bounded degree of parallelism | — |

## 7. What could not be verified

* **LeakSanitizer** — not supported on macOS arm64. Leaks were checked indirectly: the long-running test and the tracker returning
  to zero. On Linux: `scripts/sanitizers.sh asan` (LSan is included in ASan).
* **loom** for synchronization primitives — not done: there are no custom primitives (atomics, `Mutex`, `OnceLock`),
  verification is TSan and the stress test.
* **Cold disk** (without the OS page cache) — needs root (`purge`) or Linux (`echo 3 > /proc/sys/vm/drop_caches`).
* **Killing the process with a signal** at a random point — checked only by simulation (aborting a storage write, 120 points).
* **x86-64 and Linux** — all the code has still run only on ARM64 / macOS; the AVX2 branch was not run.
* **CI** — jobs are written (`.github/workflows/ci.yml`: sanitizers, miri, fuzz, long-running test, benchmark comparison
  against the base branch), but have never run: the repository is local.
* **Long soak** (thousands of cycles): run at 300 cycles (and 60 under sanitizers); `CDB_SOAK_CYCLES=5000` was not run.
* **100M rows, 10M × 2000 columns, Elasticsearch at 10M, comparison on the wide table** — not enough disk.
* A heap profiler (dhat/heaptrack) was not used; the tracker-vs-RSS discrepancy was analyzed with RSS measurements.

## 8. Remaining risks and what prevents calling the core ready for the next step

1. **Memory beyond the budget.** Accounted memory is the cache and query reservations. Beyond it, worker threads hold
   35–60 MB each in the allocator on cache eviction (256 MB cache → 609 MB RSS on 10 threads), and after large
   caches are dropped the allocator does not return memory to the OS immediately. There is no hard "RSS ≤ limit" guarantee; the limit must be set with a margin
   of ~60 MB per thread. A merge still materializes a whole column.
2. **Incident on this machine.** During the work the machine rebooted from a watchdog panic caused by lack of memory.
   The cause was my comparison run (10 DuckDB processes with no memory limit + ClickHouse + Docker), not the core;
   the comparison scripts now set limits. The incident itself shows that 16 GB leaves little memory headroom.
3. **No "key → row" index.** `get(key)` and the search for updated keys during load are a pass over the segment's key codes.
   At 10M rows that is 0.1 ms; at 100M and with frequent updates it will become a bottleneck.
4. **Load** is 7–13 times slower than the limit and was not sped up in this pass.
5. **Under load, heavy queries run on one thread** (including on efficiency cores): group by p99 is 116 ms,
   the scanning expression 654 ms at 10 clients. A bounded degree of parallelism and a priority queue are needed.
6. **The comparison with other engines** was done on one synthetic table with uniform independent values.
   On real data (correlations, skew) the ratios may differ — especially block pruning in top-N
   with no filter, and compression.
7. **The result cache** is not counted in the memory budget (it is bounded only by entry count) and is off by default.
8. Items from the previous report that remain open: async / io_uring, object storage, Raft, spilling
   queries to disk, sorting by keyword, group by on numbers.

My conclusion: the core is noticeably faster and more stable than at the start of the stage, and on this machine it is faster than the three compared engines
on the measured scenarios. Before the next step (API and queries on top of the core) I would close items 1 and 3 and run
the sanitizers, the long-running test and the benchmarks on Linux / x86-64 — at the moment everything has been verified on a single Mac only.
