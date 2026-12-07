# ADR-0030. Segment structure cache under a memory quota

**Status (2026-12-07): superseded in part.** Still valid: the structure cache with 45% of the memory limit, LRU
eviction and one build per key, and the 15% block cache; decoded columns are still cached there (a separate 10%
quota was tried and reverted, ADR-0037). Superseded: text indexes are no longer built structures in this cache but
mapped files (ADR-0036; only the index handle and postings lists decoded for whole-list callers are counted);
value indexes, id tables and `_source` are mapped as well (ADR-0034, ADR-0039). The cache now also holds vectors
and their graphs (ADR-0038). The "Remaining" item is done (ADR-0031, ADR-0036). Request memory is accounted
separately (ADR-0042).

**Before.** Decoded columns (doc values) and text indexes were cached inside each segment with no memory
accounting and no eviction. A merge decoded all columns of the source segments and left them in the cache. On the large
profile (≈3M docs) with a 3 GB limit the process took 6.1 GB during loading and 6.8 GB under load; in a container
with a 4 GB limit it was killed by the kernel. The first attempt — moving the structures into the core's shared block cache — caused a collapse
(51 QPS, p99 10 s): raw blocks evicted ready structures when decoded, and a shared per-segment build lock
made all queries wait for a text index build (up to 5 s).

**Now.** A separate structure cache: quota of 45% of the memory limit, LRU eviction, one build per key
(segment, kind, column) — other threads wait for the finished result. The raw block cache is at most 15% of the limit.
A merge reads columns without putting them into the cache.

**Measurement (native, 3 GB limit, large):** loading — peak 2.7 GB (was 6.1); load of 16 threads without cache —
2,178 QPS, p99 49 ms, peak 2.1 GB (was 51 QPS, p99 10 s, 6.8 GB). small: 5,305 QPS (was 5,634, −6% from
cache locking — the next step). compare 462/498.

**Remaining.** The text index is built from `_source` on the first query (seconds on a million documents); it
should be built when the segment is created and stored on disk.
