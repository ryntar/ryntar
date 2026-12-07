# ADR-0042. Request memory accounting: reservations in the query pool, 429 circuit_breaking_exception

**Context.** The memory limit of the server was enforced on caches (ADR-0030) and indexing buffers, not on what a
search materializes. The node has a `query_memory` quota (default 40% of the memory limit) in its `MemoryBudget`,
but the search path did not reserve against it: enough concurrent requests with large match bitmaps or dense
score arrays could take the process over its limit, and on the 16 GB test machine that ends in a kernel kill
rather than an error. Elasticsearch answers such a request with its request circuit breaker.

**Decision** (`qmem.rs`).
* Every shard's part of a request owns a `QueryMem` (in `ShardCtx`). `reserve(bytes, label)` takes memory from
  the `Query` pool of the node budget and holds it until the `QueryMem` is dropped, when the shard's part of the
  request ends; nothing is released earlier. Amounts under 64 KiB are added up locally and taken from the shared
  counters in steps, so small requests do not touch them.
* Reserved today: the match bitmap of each segment (clause path, legacy path, and the filter-first branch of the
  sorted top-k), with the dense score array where there is one (4 bytes per row of the segment); the result of
  every `LegacyClause`; filter bitmaps of `post_filter`, `filter`/`filters` aggregations and kNN filters; the
  top-k candidates of the shard, counted before they are collected (`min(k, shard rows)` candidates with their
  sort keys). A bitmap is counted at its serialized size.
* A reservation that does not fit fails with HTTP 429 `circuit_breaking_exception` in the shape of ES's request
  breaker: reason `[request] Data too large, data for [<label>] would be [..], which is larger than the limit of
  [..]`, with `bytes_wanted`, `bytes_limit` and `durability: TRANSIENT`. The limit reported is the pool quota, or
  the whole memory limit when that is lower. In a search the error is reported as a failed shard, as ES does.

**Consequences and limits.**
* The accounting is partial. Not reserved: aggregation state (buckets, hash maps, `top_hits`), the scorers and
  heaps of scored text top-k, kNN candidates and the vector structures, ES|QL (both sources), fetch and response
  building, by-query scans beyond their search. A request dominated by one of those is still unbounded.
* Reservations are estimates taken at fixed points, not allocator measurements: a serialized bitmap size is below
  the in-memory size of some containers, and a bitmap is reserved after it has been built, so the check bounds the
  sum over concurrent requests, not the single allocation that crosses the limit.
* Memory is held to the end of the shard's part even when the structure was freed earlier; under high concurrency
  this refuses requests somewhat before the real peak.
* One request above the quota now fails where before it ran (or took the process down). Clients must treat 429 as
  retryable, as with ES.
* The plan's item for 13.2 that went with it — the structure cache reduced to 10% with a filter-bitmap cache — was
  not carried out: the 10% quota for decoded columns was tried and reverted (ADR-0037), and the structure cache
  keeps the 45% of ADR-0030.

No speed measurement belongs to this ADR; the behaviour is covered by the unit tests of `qmem.rs` and by the API
test `requests_over_the_query_memory_get_429`.
