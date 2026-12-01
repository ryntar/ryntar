# ADR-0028. Shard result cache (analogous to the shard request cache)

Key: index uuid, shard number, **shard snapshot version**, the shard's position in the request, k, request body and parameters.
Any publication (refresh, merge, deletion, recovery) changes the snapshot version — old entries
become unreachable and are evicted by LRU; hence a stale response is impossible by construction (test
`request_cache_never_serves_stale_results`: query → publish new/deleted data → query).

What is stored is the shard's query-phase result (candidates + aggregation states) in bincode — the same one that goes to
the coordinator, so a response from the cache is bit-for-bit equal to a computed one. Enabling is as in ES: by default only
`size: 0`; `request_cache=true|false` in the request; `index.requests.cache.enable` in settings. Size — 2% of the memory
limit (at least 16 MB). Scroll and PIT are not cached.

Measurement (small, 16 threads, native): the test bench mix with the cache — 11,655 QPS (ES with cache 8,471).
