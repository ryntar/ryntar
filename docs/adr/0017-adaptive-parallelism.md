# ADR-0017. Adaptive query parallelism

**Problem (measured at the baseline).** Every query was split into rayon pool tasks. 10 concurrent clients
gave QPS of 1.0–1.5× that of a single client, and p99 grew to 74 ms (top-N with a filter) and 2.2 s (expression): small queries
paid for wake-ups and task stealing, and the cores were busy with each other.

**Decision.** `ExecCtx::enter()` counts the queries running right now. If there are no more than a quarter of the pool's threads,
a query is parallelized as before (minimum latency for a single query). Otherwise it runs entirely on the
client's thread: `par::map_range` / `map_chunks` — one code path for both modes. Fairness under load is provided by the OS
scheduler.

**Measurements (10M rows, 10 clients, before → after all changes of the stage):** top-N with a filter: 1750 → 4314 QPS,
p99 74 → 3.4 ms; top-N by sort key: 4047 → ~10,000 QPS, p99 15 → 1.9 ms; `get(key)`: 9600 → 14,760 QPS.

**Rejected variant.** "Split a heavy query (≥ 400K selected rows) into tasks even under load":
top-N without a filter 318 → 638 QPS, but p99 54 → 166 ms; group by: 72 → 64 QPS, p99 172 ms → 2.1 s (rayon hands out tasks
unfairly). The tail matters more.

**Accompanying changes.** Column metadata and the dictionary index were moved from the cache under a mutex into `SegmentReader`
(`OnceLock`, accounted in the budget as pinned memory); metric counters are spread over 16 cache lines; the segment
reader holds its own file handle; the cache key hash is without SipHash.

**Remainder.** The degree of parallelism is binary (everything or one thread). Heavy queries with 10 clients each run on a single thread
and take 2–3 times longer on the M4's efficiency cores; a bounded degree of parallelism (2–4 threads
per query) is not implemented.
