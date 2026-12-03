# Stopped tasks (2026-12-02)

Work was paused to save the usage allowance before the large-scale tests. This file lists what was in progress
and what is left. Everything verified is on `main`; the bench suite matches Elasticsearch 9.5.7 on 498 of 498
requests.

## 1. Rally against coredb — done in test mode (2026-12-03)

`esrally race --pipeline=benchmark-only` completes against a server built from `main` on `geonames`, `http_logs`,
`pmc`, `nested`, `dense_vector`, `nyc_taxis` without errors and on `geopoint` with 35 of 62 operations failing
(`compatibility.md`, section "Rally"): only ES|QL and the H3 grid (`geohex`), which are not planned.

* Added for it: the `expression` script language and `.lat` / `.lon`, `[0]`, `decayGeoGauss` in scripts,
  `_stats?level=shards`, the tasks API with `_forcemerge?wait_for_completion=false`, `dfs.knn` in `profile`,
  `on_disk_rescore`, an empty string as a null in numeric fields.
* Full run of `geonames` against coredb (2026-12-03, `docs/rally/geonames-coredb.md`, 5,002 s, no errors,
  `--memory-limit 2GB`, commit `c1cd92a`). The first run (5,157 s) was faster than Elasticsearch on 5 of 30
  operations; the search fixes of the same day (below) made it 13 of 30. Against `docs/rally/geonames-es.md` (90th percentile
  service time), faster: `scroll` 1.8x (103 ms vs 187 ms), `phrase`, `country_agg_*` 2.3-2.6x, `painless_*`, the `decay_geo_gauss_*` and
  `field_value_function_score` queries, `desc_sort_population`, the stats APIs. Still slower: the sorts other
  than those (14-19 ms vs 7-13 ms; Elasticsearch skips segments with BKD bounds / `can_match`), `large_terms`
  and its variants 1.2-1.3x (term dictionary lookups), `term` 4.1 vs 3.4 ms, `expression` 1.3x, bulk
  indexing 92k vs 129k docs/s.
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

Left: making `geo_bounds` / `geo_centroid` print the reference's numbers (it aggregates quantised doc values;
`geo::quantize` is there for it), then the cheap ones (`matrix_stats`, `t_test`, `string_stats`, `rate`, numeric
`format`); arrays of `geo_point` values in one document are still refused at indexing.

## 3. Not started

* APIs: suggesters (`term`, `phrase`, `completion`), data streams, ILM, rollover, `_sql`, `_eql`,
  `runtime_mappings`, filtered aliases.
* Field types: `completion`, `join` (with `has_child` / `has_parent`), `version`, `rank_feature(s)`,
  `percolator`, `histogram`.
* Ingest processors: `grok`, `geoip`, `user_agent`, `fingerprint`, `uri_parts`, `community_id` and the others
  listed in `compatibility.md`.
* Text analysis: the remaining language analyzers (seven exist), user dictionaries for `kuromoji` / `nori`, the ICU
  tokenizer on rare characters (about 8,700 code points differ).
* Cluster mode: the top-level `knn` section is refused; `nested`, vectors and ingest were not run on several
  nodes.
* Small response differences collected during the `ip` work: `ignored_field_values`, `GET _mapping/field`,
  `_field_caps` keys, error wrappers of `_count` and query-string parse errors.
* 103 low-severity findings of the original audit.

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
* **Kibana does not start against coredb** (probed on the 0.1.0 image, Kibana itself was not run): `GET /_license`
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
  `coredb-server:v14` were removed. `coredb/target/debug` is 17 GB — the first candidate when the disk fills.

## 4. GitHub Actions

Both workflows (`ci.yml`, `docker.yml`) start only by hand (`workflow_dispatch`): automatic runs on every push
used up the monthly allowance. Run `gh workflow run ci` before a release, and restore the triggers when the
allowance allows.
