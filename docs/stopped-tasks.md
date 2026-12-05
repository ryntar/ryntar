# Stopped tasks (2026-12-02)

Work was paused to save the usage allowance before the large-scale tests. This file lists what was in progress
and what is left. Everything verified is on `main`; the bench suite matches Elasticsearch 9.5.7 on 498 of 498
requests.

## 1. Rally against ryntar — done in test mode (2026-12-03)

`esrally race --pipeline=benchmark-only` completes against a server built from `main` on `geonames`, `http_logs`,
`pmc`, `nested`, `dense_vector`, `nyc_taxis` without errors (in test mode, 2026-12-05, also `metricbeat`,
`geopointshape`, `geoshape`, `eql`, `noaa`, `percolator`, `so` and all of `geopoint`) and on `geopoint` with 35 of 62 operations failing
(`compatibility.md`, section "Rally"): only ES|QL and the H3 grid (`geohex`), which are not planned.

* Added for it: the `expression` script language and `.lat` / `.lon`, `[0]`, `decayGeoGauss` in scripts,
  `_stats?level=shards`, the tasks API with `_forcemerge?wait_for_completion=false`, `dfs.knn` in `profile`,
  `on_disk_rescore`, an empty string as a null in numeric fields.
* Full run of `geonames` against ryntar (2026-12-03, `docs/rally/geonames-ryntar.md`, 4,982 s, no errors,
  `--memory-limit 2GB`, commit `6946742`): faster than Elasticsearch (`docs/rally/geonames-es.md`, 90th
  percentile service time) on 25 of 30 operations. Earlier runs the same day: 5 of 30 (first run, 5,157 s),
  then 13 of 30 after the first round of fixes below. Now: the sorts 1.9-7x faster (2-12 ms vs 7-29 ms) apart
  from the two below, `default` 1.8 vs 4.2 ms, `term` 1.5 vs 3.4 ms, `scroll` 102 vs 187 ms, the script
  queries 1.2-2.7x, `country_agg_*` 2.4x. Still slower then (fixed in the third round below): `large_terms` and its variants (107-112 ms vs
  92-100 ms), `sort_country_code_no_can_match_shortcut` (10.4 vs 10.1 ms), bulk indexing (107k vs 129k
  docs/s; `index-append` p90 636 vs 583 ms).
* Search fixes found with that run (2026-12-03), each checked old binary against new on the full geonames
  index (1,700+ requests with identical responses), stand 498/498: match_all and `constant_score` take the
  first rows in shard order without scoring (34 → 3 ms); `_doc` sorts and scrolls start at the cursor's row
  (scroll page 56 → 6 ms); single-key sorts and `search_after` select over packed `u64` ranks with a threshold
  instead of comparing sort keys (~30 → 9-12 ms, `search_after` 34 → 11 ms); the text-field cache no longer
  thrashes — postings are loaded per term and their size is added to the cache entry as they load, the
  per-field term map was replaced by a binary search (`phrase` 98 → 3 ms); numeric scripts (Painless and
  `expression`) over doc values compile to a closed arithmetic tree evaluated without the interpreter, which
  falls back to the interpreter for anything else (260 → 94 ms).
* Second round on the operations that run's report still had slower (2026-12-03, not yet re-run in Rally;
  latencies with a request every 0.5 s on one keep-alive connection, as Rally sends them, old → new):
  - Rally's pace was the cause behind the sorts: with requests half a second apart the CPU is cold and a
    full pass over 11.4M rows costs twice as much (9 → 17 ms). Sorts on one column now read 1,024-row blocks
    best first by their min/max and skip the blocks that cannot hold a top hit (the role of BKD in
    Elasticsearch): `asc_sort_population` 17 → 4 ms, `desc_sort_geonameid` 15 → 4 ms. `search_after` over
    an unclustered column (`*_with_after_geonameid`, ~22 ms against Elasticsearch's 25-29 ms) still reads
    every block.
  - The HTTP accept loop slept 2 ms between polls: every new connection waited up to 3 ms. It now waits in
    `poll()` (`GET /` 3 ms → 0.2 ms).
  - `term` over a keyword: the document frequency was counted over the whole column on every request (now a
    cached per-code count), and the column of scores was built though every hit scores the same (now known
    from the query, as for `match_all`): 10.5 → 1.2 ms. `default` (match_all) 4.5 → 1.3 ms.
  - Numeric scripts evaluate node by node over 512-row batches instead of walking the tree per row:
    `expression` 120 → 72 ms, `painless_*` 120 → 72 ms.
  - `large_terms`: the block filter of a code set compared each block with every wanted code (45,000) instead
    of a binary search, and a dictionary lookup searched twice: 92 → 79 ms.
  - mimalloc returned freed memory after 10 ms, so a request every half second faulted its score columns in
    again; the delay is now 1 s (`MIMALLOC_PURGE_DELAY` overrides): `phrase` p90 7 → 3.5 ms.
  Responses identical between the old and new binary on 2,400 requests; stand 498/498.
* Bulk indexing (Rally `index-append` alone on an empty server, 89k → 106.5k docs/s; Elasticsearch 129k):
  a shard wrote its buffer out into a segment under its write lock, and every bulk touches every shard, so
  all writers stopped meanwhile — the segment is now built without the lock (the batch stays readable by
  `_id`; a document of it overwritten or deleted before the install is deleted from the new segment;
  refresh and recovery wait for the install). Each field of each document cloned its definition and those of
  its multi-fields — now read in place under one mapping read lock (90k → 97.6k). A bulk of only
  index/create operations takes each shard's lock once for its documents (→ 106.5k). Bulk responses
  identical to the old binary on duplicate ids, `create` conflicts, CAS and parse errors. Left: JSON parsing
  into `serde_json::Value` and the per-key mapping lookups in `parse_into`.
* Third round (2026-12-03, binary against binary on the same data; not yet a full Rally run). All five
  operations that were still slower now beat Elasticsearch:
  - Bulk indexing 107k → 364k docs/s (Rally `index-append` alone on an empty server, 11.4M documents in 34 s
    instead of 106 s; p90 service time 621 → 328 ms; Elasticsearch 129k / 583 ms). The track's 70 s warm-up
    is now longer than the whole task, so the figures come from a copy of the track with a 10 s warm-up. The
    cause was not JSON parsing: every key of every document read the mapping lock three to five times, and
    with all cores parsing they contended on the lock's counter (60% of the parse in the profile). A document
    whose keys are all mapped fields or objects — no `copy_to`, alias, range, vector, nested or flattened —
    is now parsed under one read of the mapping (`Index::parse_known`); anything else falls back to the old
    path, which may extend the mapping.
  - `large_terms` 116 → 45 ms p90, `large_filtered_terms` 116 → 50 ms, `large_prohibited_terms` 118 → 51 ms
    (Elasticsearch 92-100 ms). The 45,000 terms were looked up in the dictionary one by one from the start
    (Bloom filter, then about 23 scattered comparisons each, on every shard); with more than 64 terms they
    are sorted and found in one walk that gallops from the previous term's place
    (`SegmentReader::dict_lookup_sorted`). The block scan tested each row by a binary search over the codes;
    a large set over a moderate span of codes is now a bitset (`scan_codes`).
  - `sort_country_code_no_can_match_shortcut` 10.5 → 5.9 ms p90 (Elasticsearch 10.1 ms): the postings of a
    common term (`america`) were inserted into a roaring bitmap row by row; a dense list is now laid out as
    bits and converted container by container (`postings_bitmap` in `query.rs`), deletes subtracted at once.
  Latencies with a request every 0.5 s on one keep-alive connection, after force-merge. Responses identical
  between the old and new binary on the full geonames index with and without 5.2M deleted documents, and on
  bulk edge cases (duplicate ids, `create` conflicts, CAS, parse and type errors, dynamic mapping, `copy_to`,
  `null_value`, nested, flattened, disabled objects); stand 498/498.
* Not done: full runs of the other tracks. `docs/rally/geonames-es.md` is the Elasticsearch
  side (5,731 s). Fix the merge policy (3a) first, or the numbers will be distorted.
* How to run: start the server on an empty data directory, then
  `esrally race --track=geonames --pipeline=benchmark-only --target-hosts=localhost:PORT
  --kill-running-processes --on-error=continue --report-format=markdown --report-file=docs/rally/<name>.md`.
  With `--on-error=continue` Rally does not log why an operation failed; rerun with `--on-error=abort` to see
  the first error. Delete all indices between races of different tracks. If the download of a track's corpus
  hangs, fetch the file with `curl` into `~/.rally/benchmarks/data/<track>/`.
* The server does not count indexing / merge / refresh time, so those lines of Rally's summary are zero.

## 2. Missing aggregations — partly done (2026-12-03)

Done and compared with the reference: `rare_terms`, `top_metrics`, `sampler` / `diversified_sampler`,
`significant_terms`, `auto_date_histogram` (the former `wip/missing-aggregations` branch, merged), `geo_distance`,
`geohash_grid`, `geotile_grid`; with them the `geo_grid` query and the `circle` shape of `geo_shape` on points.
The code is in `crates/cdb-server/src/aggs/` (`ext.rs`, `autodate.rs`, `sig.rs`, `geoagg.rs`).

`t_test` (2026-12-04, `scripts/compat/t-test.txt`): paired, homoscedastic, heteroscedastic, `tails`, `filter` on
unpaired sides; p-values agree with Elasticsearch to 1-2 ulp (commons-math `logBeta` is not copied). Done since: `geo_bounds` /
`geo_centroid` on the reference's doc values, arrays of `geo_point` values, `string_stats`, `matrix_stats`, `rate`
(`aggs/xstats.rs`), numeric `format` (`decfmt.rs`).

## 3. Not started

* ILM (2026-12-03 policies, `ilm.rs`, `scripts/compat/ilm.txt`; 2026-12-04 execution, `ilmrun.rs`,
  `scripts/compat/ilm-run.txt`): policies run on a single node (see compatibility.md). Not done: `shrink`,
  `downsample`, `searchable_snapshot`, `wait_for_snapshot` (ERROR step), `index.lifecycle.parse_origination_date`,
  automatic retries of failed steps, ILM in cluster mode (refused).
* APIs: suggesters — `completion` and `term` are done (2026-12-03, `suggest.rs`,
  `scripts/compat/completion.txt`, `term-suggest.txt`; refused: completion `fuzzy`, `regex`, `contexts`,
  analyzers other than `simple`; `term` on keyword fields); `phrase` is done (2026-12-04, `phrase.rs`,
  `scripts/compat/phrase-suggest.txt`: direct generators, stupid backoff and laplace smoothing, `gram_size` up
  to 3, `max_errors`, `confidence`, `highlight`; refused: `collate`, `linear_interpolation`, generator
  `pre_filter`/`post_filter`). The `shingle` filter is done with it (`scripts/compat/shingle.txt`).
  `_eql` in part (2026-12-03, `eql.rs`, `scripts/compat/eql.txt`): event queries (`<category> where`, `any
  where`) with `==`, `!=`, `<`..`>=`, `:`, `in`, `not in`, `and`, `or`, `not`, `null`; `| head`, `| tail`;
  `size`, `filter`, `timestamp_field`, `event_category_field`. Sequences (2026-12-04,
  `scripts/compat/eql-sequence.txt`): `by` (common and per stage), `with maxspan`, `until`, `| head`, `| tail`,
  `size` keeps the last ones as in ES; up to 10000 events a stage. Refused: samples, functions, other
  pipes, `~` operators, `like`, `regex`, async options.
  `_sql` in part (2026-12-03, `sql.rs`, `scripts/compat/sql.txt`): `SELECT` of columns, `*` and `COUNT`/`SUM`/
  `AVG`/`MIN`/`MAX` (`COUNT(DISTINCT)`), `WHERE` (comparisons, `AND`/`OR`/`NOT`, `IS NULL`, `LIKE`, `IN`,
  `BETWEEN`, `MATCH`, `QUERY`), `GROUP BY` columns, `HAVING`, `ORDER BY`, `LIMIT`; formats json, txt, csv.
  Scalar expressions in `SELECT` (2026-12-04, `scripts/compat/sql-scalar.txt`): `+ - * / %` with Java
  typing, unary minus, math/string/null/date functions, `CAST`/`CONVERT`/`::`, `CASE`, `IIF`, and in grouped
  queries over group keys and aggregates. Refused: cursors (results over `fetch_size`), scalar expressions
  in `WHERE`/`ORDER BY`/`GROUP BY`, joins, subqueries,
  `SHOW`/`DESCRIBE`, `params`, `filter`, `columnar`, `_sql/translate`, time zones other than UTC. Known
  differences: Elasticsearch adds a `cursor` to some grouped results; `NOT <boolean column>` works here where
  Elasticsearch fails with 500.
  Data streams in part (2026-12-03, `datastream.rs`, `scripts/compat/data-streams.txt`): auto-creation from a
  template with `data_stream`, `PUT/GET/DELETE _data_stream`, create-only writes with `@timestamp`, reads over
  all backing indices, `_rollover` with or without conditions (2026-12-04, `max_*` / `min_*` docs, age, size
  and primary shard docs / size, `scripts/compat/rollover-conditions.txt`; sizes are this server's own).
  Alias rollover (2026-12-04, `scripts/compat/alias-rollover.txt`): the write index or the only index of
  the alias, the next `-000NNN` name or a given one, settings / mappings / aliases of the new index.
  Refused: data stream options (`hidden`, `allow_custom_routing`), failure store, lifecycle.
  `runtime_mappings` in part (2026-12-03, `runtime.rs`, `scripts/compat/runtime-fields.txt`): types
  `keyword`, `long`, `double`, `boolean`, painless scripts with `emit`, `doc[...]` and `params`, or no
  script (read from `_source`); `term`, `terms`, `range`, `exists`, `prefix`, `wildcard`, `match` queries
  and `fields`; aggregations and sorting on `keyword` / `long` / `double` runtime fields (2026-12-04: a
  column computed from `_source` per segment). Refused: other queries, aggregations and sorting on
  `boolean` runtime fields, `date` / `ip` /
  `geo_point` / `composite` types, `runtime` in index mappings. Filtered aliases are done (2026-12-03): the filter applies to search, `_count` and the
  by-query APIs (an index reached directly or through an unfiltered alias is not filtered), queries on
  `_index` (`term`, `terms`, `prefix`, `wildcard`) work, `scripts/compat/filtered-aliases.txt`; errors of
  `bool` clauses are wrapped in `[bool] failed to parse field [...]` (2026-12-04, `scripts/compat/bool-errors.txt`,
  and `_count` wraps them once more in `Failed to parse`); alias `routing` / `index_routing` / `search_routing` are done (2026-12-04,
  `scripts/compat/alias-routing.txt`): writes through the alias take its routing (a different one is refused),
  `_alias` and `_cat/aliases` show them; a search routing (alias or parameter) is refused on indices of
  several shards, since documents are not placed by routing here.
* Field types: `percolator` in part (2026-12-03, `percolate.rs`, `scripts/compat/percolator.txt`): stored
  queries are checked at indexing; `percolate` with `document`, `documents` or `index`/`id` runs every stored
  query (at most 10,000) against a temporary hidden index of the given documents and reports
  `_percolator_document_slot`. Full-text stored queries score as Lucene's memory index does (BM25 without the
  `k1 + 1` multiplier, 2026-12-04); indexing errors report their place in the document.
  `join` in part (2026-12-03, `join.rs`, `scripts/compat/join.txt`): relations,
  checks at indexing (routing required for children), `has_child` (all score modes, `min_children` /
  `max_children`), `has_parent` (`score`), `parent_id`, rewritten on the coordinator over at most 10,000 inner
  matches (more is refused). `inner_hits` of `has_child` / `has_parent` are done (2026-12-04,
  `scripts/compat/join-inner-hits.txt`: `name`, `from`, `size`, `sort`, `_source`; one search per hit; refused
  on `parent_id`). The `children` / `parent` aggregations (2026-12-04, `joinagg.rs`,
  `scripts/compat/join-aggs.txt`) run on the coordinator: one search per bucket, up to 65536 joined documents a bucket. Differences: the
  hidden `<field>#<parent>` field holds only children's parent ids (Elasticsearch adds each parent's own id,
  so `parent_id` scores can differ). `_routing` is stored per document since 2026-12-04 (a last section of the
  segment meta file; hits and GET show it; in a cluster the routing goes to the primary with the write and to replicas in a
  `ReplicaOp::IndexRouted` journal entry since 2026-12-04 — before, cluster writes dropped it). `rank_features` is done
  (2026-12-03, `scripts/compat/rank-features-histogram.txt`: each feature is a hidden `rank_feature` field).
  `histogram` in part: validated and kept in `_source`, `exists` works, other queries refused as in ES;
  aggregations (2026-12-04, `scripts/compat/histogram-aggs.txt`): `sum`, `avg`, `min`, `max`, `value_count`,
  `histogram`, `range`, `percentiles`, `boxplot` over the (value, count) pairs, kept in a hidden keyword field
  `<field>#hist`; other aggregations refused as in ES, sub-aggregations under them refused; sorting refused. Indexing errors of both report position `[1:1]` (the common field
  errors give the place, the id and the preview since 2026-12-04: `docpos.rs`, `scripts/compat/doc-errors.txt`;
  integer types check their range and float types finite values; an object in a scalar field is refused). `rank_feature` is done (2026-12-03,
  `scripts/compat/rank-feature.txt`): the `rank_feature` query with `saturation` (default pivot from the
  shard), `log`, `sigmoid`, `linear`, `positive_score_impact: false`, the value checks at indexing, sorting
  and aggregations refused as in Elasticsearch. `version` is done (2026-12-03, `version.rs`,
  `scripts/compat/version-field.txt`): order, `term` / `terms` / `range` / `prefix` / `wildcard` / `match`,
  sorting and `search_after`, `terms` / `rare_terms` / `significant_terms` / `cardinality` /
  `value_count` / `top_metrics`, `fields`, `composite` sources (2026-12-04); refused: `multi_terms` sources, `top_hits` sorted
  on it, a custom sort `missing`, scripts.
* Ingest processors (`reroute` done on 2026-12-04): `geoip` and `user_agent` (they need the MaxMind and uap-core databases) and the
  others listed in `compatibility.md`. `fingerprint`, `community_id`, `registered_domain`, `terminate`, `network_direction` and `date_index_name` are done
  (2026-12-04, `scripts/compat/ingest-fingerprint.txt`, `ingest-community-id.txt`,
  `ingest-registered-domain.txt`, `ingest-network-direction.txt`, `ingest-date-index-name.txt`; date math index names (`<logs-{now/d}>`) resolve in paths, bulk actions and ingest `_index`, without the nested Java parser cause in their parse errors; the public suffix list is the one ES bundles, from httpclient,
  `data/psl/`, MPL-2.0), and errors for a missing path name its first missing part, as ES does
  (`ingest-missing-paths.txt`). `grok` is done (2026-12-03,
  `grok.rs`, `scripts/compat/ingest-grok.txt`: the legacy pattern library without the composite log patterns
  such as `COMBINEDAPACHELOG`, which are refused as unknown; look-arounds and atomic groups are dropped, since
  the `regex` crate has none), and so is `uri_parts`.
* Text analysis: danish, dutch, finnish, french, hungarian, italian, norwegian, portuguese, romanian, swedish
  and an exact cjk analyzer were added (with the `cjk_bigram` and `elision` filters; they match ES token for
  token), and bulgarian, czech, latvian, indonesian, galician, persian, sorani, bengali (with Lucene's Indic normalizer, which hindi now uses too). greek, brazilian, catalan, basque, armenian, irish, estonian, lithuanian and serbian were added on 2026-12-04 (`scripts/compat/analyze-languages.txt`). Still missing: file user dictionaries (`user_dictionary_rules` of `kuromoji` and `nori` were added on 2026-12-04), the ICU
  tokenizer on rare characters (about 8,700 code points differ).
* Cluster mode: the top-level `knn` section works (the coordinator finds each clause's nearest documents
  first and matches them by id with their scores); a `query` beside it and `search_type=dfs_query_then_fetch`
  run a DFS phase between nodes (2026-12-04, `scripts/compat/dfs.txt`); `profile` of a `knn` search is
  refused. Refused in cluster mode (2026-12-04; before, they acted on one node or
  were dropped): data streams, `_rollover`, the `_block` API (the `index.blocks.*` settings work and are
  enforced), join `inner_hits`, ILM. On a local three-node cluster (2026-12-04) the stand
  matched 498/498, and `nested` queries, sorts and aggregations, vectors and ingest matched the single
  node; ingest pipelines (named or the index's default / final) now run on the coordinator — before, a
  cluster wrote documents without them.
* Small response differences — mostly done (2026-12-03), checked against Elasticsearch with
  `scripts/compat/cmp.py` on the request files beside it: `GET _mapping/field`; `_field_caps` with
  `inference`, the full list of metadata fields, `filters`, `indices` of unmapped entries, parents of matched
  fields, strict body keys; `_count` errors wrapped as in `_search`; a number a field cannot hold is a failed
  shard; `line` / `col` and "did you mean" in query parsing errors; unknown `match` options; `query_string`
  lenient on `ignore_malformed` fields; `term` / `terms` / `match` / `exists` / `prefix` on `_ignored`;
  `ignored_field_values`; `query_string` syntax errors in Lucene's JavaCC wording, nested as a failed shard
  (`qsyntax.rs`, 62 of 63 samples of `query-string-syntax.txt`), whitespace before `^`, pure negatives
  scored 0. Left: `a~0.5~` (Elasticsearch rejects the fuzziness before it reaches the syntax error),
  that is all. Done on 2026-12-04: `terms` / `cardinality` / `value_count` on `_ignored`; `query_string`
  errors on an index without documents; `lenient` defaults to true when the default field is `*`.
* 103 low-severity findings of the original audit.

## 2a. ES|QL and the `geopoint` track — done in test mode (2026-12-04)

All 62 operations succeed; the 3 `geohex` ones (refused by the basic-licence reference) are served since
2026-12-05. Left: pushing `STATS` (count,
centroid, grid) into the index so that the full 60M-document corpus can run; other ES|QL commands and functions.

## 3a. Findings of the production-readiness session (2026-12-02)

* **Segments and file descriptors under overwrite — fixed on 2026-12-03.** The server had no automatic merging;
  a background merger with a tiered policy now bounds the segment count (`merge_policy.rs`, `Index::merge_once`;
  numbers in `docs/prod-readiness.md`, "Soak": 876 segments after 5 minutes before, 16–26 over 20 minutes after).
  Shown on one node only. Left: the same soak on a cluster with replicas (primaries merge, replicas get the
  merged segments by publication — not exercised by a run), and `_forcemerge?wait_for_completion=false` in
  cluster mode (the cluster route does not take the parameter).
* **Latency by stage against Elasticsearch and ClickHouse**, and the list of where the full-text engine has
  headroom (multi-term WAND, compressed postings, term dictionary, HTTP layer, disk I/O):
  `docs/latency-breakdown.md`. Scripts in `scripts/latency/`.
* **Kibana does not start against ryntar** (probed on the 0.1.0 image, Kibana itself was not run): `GET /_license`
  and `/_xpack` return 404; `_cluster/settings?include_defaults`, `_cluster/stats`, `_field_caps`,
  `_resolve/index`, `_reindex`, `_security/_authenticate`, `_ilm/policy`, `_ingest/pipeline` return 400;
  `_index_template`, `_component_template`, `_tasks`, `_data_stream` 404; `_update_by_query` 405. `_nodes`
  (version, publish address; no `ip`), dot-prefixed indices, `_pit`, `_aliases`, `_nodes/usage` work. Re-check on
  `main`. Kibana is not a goal; `_field_caps`, `_reindex`, `_update_by_query`, index templates,
  `_cluster/settings` and `_cluster/stats` are worth having for ordinary clients.
* **Not run:** the Elasticsearch-in-kind load comparison (the local kind cluster was deleted to save the machine;
  `scripts/prodtest/es-ref.sh` is ready), PHP client compatibility (postponed by the owner).
* **Ideas the owner asked about, not decided:** an audit log and an IP filter; search over data kept only in the
  object store; replication to a second cluster through the object store. A record on a public full-text
  benchmark needs a named benchmark and a large data set first.
* **Machine state:** the Docker build cache was pruned; images `clickhouse/clickhouse-server` and
  `ryntar-server:v14` were removed. `ryntar/target/debug` is 17 GB — the first candidate when the disk fills.

## 4. GitHub Actions

Both workflows (`ci.yml`, `docker.yml`) start only by hand (`workflow_dispatch`): automatic runs on every push
used up the monthly allowance. Run `gh workflow run ci` before a release, and restore the triggers when the
allowance allows.
