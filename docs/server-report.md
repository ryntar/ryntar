# Report: ryntar-server — an Elasticsearch-compatible server

Date: 2026-12-01. Machine: Apple M4 (4P + 6E), 16 GB, macOS. Reference: the bench's Elasticsearch 9.5.7 (Docker, heap from
`docker-compose.yml`), data from `make seed SIZE=small` (10 indexes, 988,600 documents, seed 20251201).

## Summary

| what | result |
|---|---|
| `make compare` (`ES_URL=http://localhost:9201`), raw HTTP and the official Go client | **462 / 498 (92.8%)** |
| queries without CJK/Thai dictionary segmentation (462 of 462) | **100%**, including the last bits of sums |
| API outside the bench queries (`scripts/server/api_conformance.py`) | 37 / 37 |
| `examples/go-client` against ES and against ryntar-server | output is identical |
| core tests (`cargo test --workspace`) | pass |

The remaining 36 queries (`ml_*`) are fields with Chinese, Japanese, Korean, Thai text, and mixed fields:
ICU and the dictionary-based analyzers (smartcn, kuromoji, nori, thai) split such text using dictionaries, while we split it by character
or by Unicode rules. Details and plan are below and in [compatibility.md](compatibility.md).

## How to run

```bash
cargo build --release -p cdb-server
target/release/ryntar-server --http-addr 0.0.0.0:9200 --data-dir ./data --memory-limit 4GB
```

A `go-elasticsearch` application switches over by changing only the address (`Addresses: []string{"http://host:9200"}`).
Example — [examples/go-client](../examples/go-client/main.go): an index with a mapping, `BulkIndexer`, refresh, an alias,
search with aggregations, PIT + `search_after`, scroll, msearch, a 404 error.

Server parameters (flag / environment variable): `--http-addr` (`RYNTAR_HTTP_ADDR`, default `0.0.0.0:9200`),
`--http-max-body` (100MB), `--http-max-inflight` (64), `--http-queue` (1000), `--http-queue-timeout-ms` (30000),
`--http-idle-timeout-s` (300), `--http-max-connections` (4096), `--cluster-name`, `--node-name`; plus all core parameters
(`--memory-limit`, `--threads`, `--block-cache-size`, `--log-level`, `--log-format`, `--config file.toml`, …).
Prometheus metrics — `GET /_prometheus/metrics`. Stops on SIGTERM/SIGINT.

## How it is built

* `http.rs` — HTTP/1.1 on threads: keep-alive, chunked, gzip in both directions, limits on body, connections, concurrent
  requests with a queue and a timeout (429 in ES format), panic interception → 500.
* `api.rs` — REST routing, the catalog of indexes and aliases, bulk, PIT/scroll with expiry, `_cat`, `filter_path`.
* `index.rs` — index → shards → segments (ADR-0020): write buffer, unpublished segments, atomic snapshot
  publication on refresh, `_source` in its own file via the block cache, lazy doc values and text indexes, force merge
  with `index.sort` ordering.
* `query.rs`, `text.rs`, `analysis.rs`, `stem.rs` — DSL, Lucene BM25, analyzers and stemmers.
* `search.rs`, `aggs.rs`, `hll.rs`, `script.rs` — per-shard search (rayon), sorting, highlighting, aggregations with
  ES-style reduction, HyperLogLog++, a painless subset.

The core is used as is: segment format, block cache, storage, filters, memory budget, configuration,
logger, metrics. This stage made no changes to the core crates.

## How we got to 92.8%

| step | matched | what was found |
|---|---|---|
| first run | 256 (51.4%) | |
| BM25 | 328 (65.9%) | in ES 9.5.7 the BM25 weight contains (k1+1) = 2.2 (visible in `explain`); `max_score = null` with `size: 0`; `terms` on `_index` |
| routing | 364 (73.1%) | `number_of_routing_shards` defaults to the shard count (not 768 for 3 shards): found from the actual document placement (`preference=_shards:N`) |
| cardinality | 388 (77.9%) | ES computes HyperLogLog++ (p = 14 at threshold 3000): hashes, linear counting of 25-bit codes and the zero-register estimate were reproduced — all 19 queries exactly |
| analysis | 415 (83.3%) | `icu_folding` (ı→i, ة→ه, kana voicing, virama, thanthakhat…), `token_chars` as `Character.isLetter`, `sumTotalTermFreq` became equal to ES |
| search_as_you_type | 433 (86.9%) | the prefix in `bool_prefix` is `ConstantScore(_index_prefix)` = 1.0; the prefix is not highlighted |
| highlighting | 441 (88.6%) | a port of UnifiedHighlighter passage selection: sentence window trimmed at word boundaries, PassageScorer (pivot 87) — explains "strange" fragments such as a lone `<em>emergency</em>` |
| fuzzy + synonyms | 446 (89.6%) | with `fuzziness`, multi-word synonyms remain phrases |
| sloppy phrases | 449 (90.2%) | a port of `SloppyPhraseMatcher.nextMatch` (frequency 1.5 instead of 1.0) |
| reduction | 462 (92.8%) | the last bits of sums in terms buckets: ES merges shard buckets through a Lucene heap, the extraction order of equal keys sets the compensated-summation order; the shard's compensation is not transmitted |

Each rule was verified against live ES (see ADR-0021) and pinned by a test or a script.

## Performance: ES vs ryntar-server

The script `scripts/server/bench_vs_es.py`: 473 bench queries (search and count), warm-up + 5 measurements, servers alternate;
concurrent load is a mix of the same queries, keep-alive, 15 s per point. The Python client is the same for both.
Results: `docs/server-bench.json` (ES request cache on, as by default), `docs/server-bench-nocache.json`
(`request_cache=false` for ES; our result cache is always off).

**Single-query latency, ms (ES without request cache):**

| | ES p50 | ES p95 | ES p99 | ryntar p50 | ryntar p95 | ryntar p99 |
|---|---|---|---|---|---|---|
| all 473 | 2,75 | 7,28 | 9,60 | **2,39** | 10,11 | 14,11 |
| filters and sorts | 3,62 | 6,96 | 8,12 | 4,84 | 9,89 | 10,33 |
| aggregations | 4,74 | 9,27 | 14,28 | **4,32** | 14,19 | 15,27 |
| full-text | 1,20 | 4,10 | 6,66 | **0,41** | 5,69 | 6,89 |

With the ES request cache on (repeated `size: 0` served from cache): ES p50 2.28 / p99 8.19, ours 2.22 / 13.08.

**Concurrent load (query mix):**

| threads | ES QPS | ES p99, ms | ryntar QPS | ryntar p99, ms |
|---|---|---|---|---|
| 1 | 1 042 | 4,9 | 298 | 13,3 |
| 4 | 3 006 | 6,0 | 866 | 19,4 |
| 16 | 4 456 | 11,5 | 1 131 | 60,2 |
| 32 | 4 899 | 19,9 | 1 129 | 124,8 |

**Resources:**

| | ES | ryntar-server |
|---|---|---|
| bench load (`make seed`, 988,600 docs, bulk + refresh + forcemerge) | **50 s** | 93 s |
| disk (primary shards) | 1.88 GB | **1.06 GB** |
| memory under load | 3.0 GB (container, fixed heap) | **2.1–2.5 GB** (physical footprint) |
| peak memory during load | — | 3.2 GB |

Conclusions. Our median single-query latency is lower, and full-text queries are 3x faster (small indexes,
postings in memory). Tails and throughput are 2.5–4x worse: the bench's heavy queries are filters and `terms`
over 400–800K documents, where ES uses global ordinals, a filter cache and early termination; we do a full
row-by-row pass over doc values on one thread per shard. Loading is 1.9x slower (JSON parsing
and segment building, applying under the shard lock). Disk is 43% smaller (the core's columnar compression).

What was done from profiling at this stage: Fx hashing and a dictionary key cache in `terms`/`cardinality` (2–2.5x on
keyword aggregations), linear top-k bucket selection instead of a full sort, early candidate pruning and early exit by
`index.sort` for sorted output (`edge_long_string_match` 20 → 3 ms), O(log n) subfield lookup when parsing a
document (load 3 min 40 s → 1 min 34 s), a bounded indexing buffer (peak memory 8.0 → 3.0 GB).

## Checks and limitations

* The core was not changed; `cargo test --workspace` passes. Core benchmarks were not re-run: the core code was not
  touched at this stage (the shared `Cargo.lock` received only the server's new dependencies).
* Enabling `serde_json/preserve_order` in the server, under Cargo's rules, propagates to the core when building the whole
  workspace: core tests pass with it; the core binary (`cargo build -p cdb-cli`) builds without this feature.
* Data is not preserved across restarts (assumption 20).
* No replication between nodes: the server is a single node; the core's replication mechanism is not wired into the server.

## Risks and next steps

1. **ICU segmentation of CJK and Thai** (8 queries directly, another 4 `ml_all` partially): the dictionaries `cjdict.dict` and
   `thaidict.dict` are in `icu4j-77.1.jar` from the ES image. Needed: UCharsTrie/BytesTrie readers, a port of `CjkBreakEngine`
   (dynamic programming over word costs) and `ThaiBreakEngine`. About 1000 lines; the data is better
   loaded as a file from ICU4J (Unicode license) than embedded.
2. **smartcn, kuromoji, nori, thai** (24 queries): own dictionaries and models; it is more sensible to leave them approximate.
3. **Aggregation throughput**: ordinal counter arrays instead of hash tables for top-level keyword `terms`,
   parallel collection over row ranges for aggregations without sums, a filter cache.
4. **Load speed**: apply bulk without a global shard lock during parsing, build segments in the background.
5. **Storage**: move the index catalog and shard metadata to disk (the segment format is already persistent).
