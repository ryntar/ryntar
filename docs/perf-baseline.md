# Baseline measurement (reproduction of docs/server-report.md), 2026-12-01

Conditions as in the report: Apple M4 (10 cores), data from `make seed SIZE=small` (988,600 docs), ES 9.5.7 in Docker
(OrbStack, heap 2 GB, **no CPU limits**), ryntar-server natively on macOS, `scripts/server/bench_vs_es.py`
(473 bench queries, 5 repetitions; a mix of the same queries in N threads for 15 s each). Commit: 1d0… (single-node persistence).

**Single queries, ms** (ES without cache: `request_cache=false`):

| | ES p50 | ES p95 | ES p99 | ours p50 | ours p95 | ours p99 |
|---|---|---|---|---|---|---|
| ES cache off | 2,11 | 7,13 | 9,35 | 2,01 | 9,62 | 14,24 |
| ES cache on (default) | 1,72 | 5,27 | 8,57 | 2,13 | 10,01 | 14,34 |

**Throughput (bench query mix), QPS / p99 ms:**

| threads | ES with cache | ES without cache | ours |
|---|---|---|---|
| 1 | 926 / 5,6 | 736 / 8,3 | 328 / 13,2 |
| 4 | 2 904 / 6,1 | — | 967 / 18,1 |
| 16 | 4 428 / 11,6 | 3 006 / 19,9 | 1 256 / 57,3 |
| 32 | 4 870 / 20,4 | — | 1 249 / 137,4 |

Memory after the run: ES 2.69 GB, ours 1.9 GB. Disk: ES 1.88 GB, ours 1.10 GB.

Conclusion: the lag reported earlier is confirmed (3.5x lower QPS at 16 threads vs ES with cache, 2.4x vs ES without
cache; p99 is 5x worse). Our QPS growth stalls already at 4–16 threads.
This measurement is not resource-fair (ES in a Docker VM, ours native); further measurements are in the bench's `bench/`:
both servers in Docker with identical limits.
