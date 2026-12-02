# Request latency by stage: coredb, Elasticsearch, ClickHouse (2026-12-02)

One node each in Docker, `--cpus 8 --memory 4g`, one server running at a time. Data: `hedis_scorecard_2025`
from the stand's small seed (400,000 documents, 3 shards, one segment per shard). Median, milliseconds, measured
by a client on the host over a kept-alive connection. Scripts: `scripts/latency/`; raw results:
`docs/perf-results/latency-2026-12-02/`.

* coredb: the published image `ryntar/ryntar:0.1.0-alpine3.24` (older than `main`), `--memory-limit 75%`,
  `--slowlog-ms 0` and `COREDB_TRACE_SAMPLE=1` to get the stage spans of every request.
* Elasticsearch 9.5.7: heap 2 GB, `bootstrap.memory_lock=true`, `memlock` unlimited, `nofile` 65535.
* ClickHouse 26.11, defaults, `MergeTree ORDER BY doc_id`, a `text` index on `desc_en`, one part.

Modes: **restart** = server restart + OS page cache dropped (5 runs); **cold disk** = page cache dropped only
(5 runs); **warm** = 100 repeats, request cache off; **cached** = 100 repeats, request cache on
(`use_query_cache=1` for ClickHouse).

## Total at the client

| Query | Mode | coredb | Elasticsearch | ClickHouse |
|---|---|---|---|---|
| match on `desc_en`, 10 hits | restart | 9.1 | 109 | 35.7 |
| | cold disk | 4.7 | 9.1 | 27.9 |
| | warm | 0.56 | 1.61 | 9.0 |
| | cached | 0.18 | 1.11 | 1.75 |
| term + range filter, sort, 10 hits | restart | 2.2 | 52 | 39.6 |
| | cold disk | 0.86 | 4.4 | 25.8 |
| | warm | 0.42 | 1.68 | 15.6 |
| | cached | 0.44 | 1.37 | 1.85 |
| terms + avg aggregation, `size=0` | restart | 2.0 | 73 | 11.1 |
| | cold disk | 1.95 | 7.0 | 8.6 |
| | warm | 0.78 | 4.2 | 4.65 |
| | cached | 0.19 | 0.97 | 0.64 |

## coredb stages (warm)

| Stage | match, 10 hits | filter + sort | aggregation |
|---|---|---|---|
| query phase on shards (slowest shard) | 0.148 | 0.066 | 0.436 |
| fetch of `_source` | 0.007 | 0.006 | 0.0005 |
| coordinator (`took` minus the two above) | 0.18 | 0.07 | 0.09 |
| HTTP, JSON, Docker network (client minus `took`) | 0.22 | 0.28 | 0.25 |
| **total** | **0.56** | **0.42** | **0.78** |

With the request cache on, `took` is 0.003-0.018 ms; the remaining ~0.2-0.4 ms is HTTP and the host-to-container
network. So on this data size 40-60% of a warm request is outside the engine.

## What the numbers do not show

* Elasticsearch's `took` is truncated to whole milliseconds, and its per-shard stages come from the Profile API,
  which slows the request (the aggregation profiles at 18 ms against 3-4 ms unprofiled). Only its totals are exact.
* After a restart Elasticsearch spends 43-90 ms inside the server; with only the disk cold it spends 2-5 ms, so
  the difference is JVM warm-up.
* The ClickHouse full-text query is not equivalent: `hasAnyTokens` returns any 10 matching rows, with no
  relevance ranking and no English stemming. ClickHouse was not tuned for these queries (`SELECT *` of 56
  columns, sort key `doc_id`).
* A reference Elasticsearch container (`esref`) was idle in the background during the coredb and ClickHouse runs.
* 400,000 documents fit in memory and CPU caches: one node, three queries, five cold runs. This is not a general
  speed claim; Rally on a large track is.
* Inside "query phase on shards" disk reads, postings traversal and scoring are not separated: the server has no
  spans for them.

## Headroom found by reading the engine (not measured)

| # | Where | Now | Change |
|---|---|---|---|
| 1 | multi-term full-text top-N (`search.rs`, `query.rs`) | block pruning by the score upper bound exists only for a single-term query; two or more terms score every matching document | block-max WAND / MaxScore |
| 2 | postings (`text.rs`, `Postings`) | uncompressed `Vec<u32>` (docs, freqs, positions), a term's whole list is read and materialized on first access | compressed 128-document blocks, SIMD decode, skipping, partial reads (`cdb-codec` already has bit-packing) |
| 3 | term dictionary (`text.rs`, `TextField`) | all terms of a segment in memory: `Vec<String>` + `HashMap` | FST or prefix-compressed blocks read from disk |
| 4 | HTTP layer (`http.rs`) | thread per connection, blocking I/O, `serde_json` with `preserve_order` | measure parse / build / write separately; write responses without an intermediate tree |
| 5 | disk reads | `pread` by default, `mmap` optional | `io_uring` / direct I/O — cold requests only |

On 400,000 documents items 1-3 can remove at most the shard stage (about a quarter of a warm full-text request);
item 4 is about 40% regardless of data size. On tens of millions of documents the shard stage dominates and items
1 and 2 decide. Constraints: top-N and scores must stay identical to Lucene's BM25 arithmetic; skipping is
incompatible with an exact `track_total_hits`; a postings change is a segment-format change (segments also live in
the object store and are read by replicas). Restricting text to ASCII would not help queries (an estimated 1-3%):
analysis cost is paid at indexing, a query analyses only its own string.
