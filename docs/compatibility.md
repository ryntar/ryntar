# coredb-server compatibility with Elasticsearch 9.5.7

The reference is Elasticsearch 9.5.7 from the bench (`docker-compose.yml` in the root of the bench repository). Goal: a Go application using the
official `go-elasticsearch/v9` client works with `coredb-server` by changing only the address.

## Check results (2026-12-01)

| check | result |
|---|---|
| bench `make compare`, `CLIENT=raw` | **462 / 498 (92.8%)** |
| bench `make compare`, `CLIENT=official` (go-elasticsearch v9.5.3) | **462 / 498 (92.8%)**, same queries |
| ES against its own references (bench determinism control) | 498 / 498 |
| `scripts/server/api_conformance.py` — 37 calls outside the bench queries (indexes, errors, bulk, aliases, `_cat`, gzip) | **37 / 37** |
| `examples/go-client` — the same binary against ES and coredb-server | output is byte-for-byte identical |
| `_count` of all 10 bench indexes after `make seed` | 10 / 10 |

All 36 mismatches are `ml_*` queries on fields with dictionary-based analyzers (section "Known differences").
All queries without full-text search over CJK/Thai match completely, including the last bits of sums,
`doc_count_error_upper_bound`, cardinality, highlighting, PIT, scroll, `search_after`.

## HTTP

| feature | status |
|---|---|
| HTTP/1.1, keep-alive, chunked and Content-Length | yes |
| gzip of request body (`Content-Encoding: gzip`) and response (`Accept-Encoding: gzip`) | yes |
| headers `X-elastic-product: Elasticsearch`, `content-type: application/json` | yes |
| `Accept: application/vnd.elasticsearch+json;compatible-with=N` → same content-type in the response | yes |
| `GET /` and `HEAD /` with version 9.5.7, `lucene_version`, `minimum_*_compatibility_version` | yes |
| body limit (`--http-max-body`, default 100 MB) → 413 | yes |
| concurrent-request limit and queue (`--http-max-inflight`, `--http-queue`, `--http-queue-timeout-ms`) → 429 `es_rejected_execution_exception` | yes |
| connection limit, idle timeout | yes |
| `filter_path` (includes, `-excludes`, `*`, `**`) | yes |
| `error_trace`, `pretty`, `human` | ignored (same response, no formatting) |
| JSON key order | as in ES (inserted in ES order), except `_source` — it is returned byte-for-byte as loaded |
| `/_prometheus/metrics` (not in ES) | process metrics |

## Errors

ES format: `{"error":{"root_cause":[...],"type","reason",...},"status"}`.

| situation | status / type |
|---|---|
| no index | 404 `index_not_found_exception` (with `resource.type`, `resource.id`, `index`) |
| no document / alias / PIT or scroll context | 404 (`found:false`), `aliases_not_found_exception`, `search_context_missing_exception` |
| index already exists, invalid name | 400 `resource_already_exists_exception`, `invalid_index_name_exception` |
| version conflict (`_create`, `op_type=create`) | 409 `version_conflict_engine_exception` |
| invalid JSON, unknown query | 400 `x_content_parse_exception`, `parsing_exception` |
| `from+size` window > `max_result_window` | 400 `search_phase_execution_exception` |
| aggregation on a text field, script errors | 400 `search_phase_execution_exception` with the cause in `root_cause` |
| query memory budget exceeded | 429 `circuit_breaking_exception` |
| queue overflow | 429 `es_rejected_execution_exception` |
| unsupported (see below) | 400 `illegal_argument_exception`, `reason` starts with `not supported by this server` |

## API

| API | support |
|---|---|
| `PUT /{index}` (settings, mappings, aliases), `DELETE`, `HEAD`, `GET /{index}` | yes; index auto-creation on write |
| `GET/PUT /{index}/_mapping`, `GET/PUT /{index}/_settings` | yes (`refresh_interval`, `max_result_window`, `number_of_replicas`, etc.) |
| `_bulk` (index / create / update / delete, per-item errors, `refresh`), `/{index}/_bulk` | yes |
| `_doc` (PUT/POST/GET/HEAD/DELETE), `_create`, `_update` (`doc`, `doc_as_upsert`, `upsert`, `detect_noop`), `_source` | yes; `script` in update — no |
| `_refresh`, `_forcemerge?max_num_segments` | yes |
| `_aliases` (add / remove / remove_index, atomic), `/{index}/_alias/{name}`, `GET _alias` | yes; filtered aliases and routing — no |
| `_cat/indices`, `_cat/aliases`, `_cat/health`, `_cat/count` (`format=json`, `h=`, `v`) | yes |
| `_cluster/health` (`wait_for_status`, per index) | yes (single node) |
| `_search` GET/POST, `_count`, `_msearch` | yes |
| PIT: `POST /{index}/_pit?keep_alive`, search with `pit`, `DELETE /_pit` | yes |
| scroll: `?scroll=`, `POST /_search/scroll`, `DELETE /_search/scroll` (including `_all`) | yes |
| `_analyze` (analyzer, field, tokenizer + filter) | yes |
| `preference=_shards:N` | yes |
| `?q=` (query string), `_reindex`, `_update_by_query`, `_delete_by_query`, index templates, ILM, snapshots, `_sql`, `_eql` | no |

## Indexes and mappings

* types: `keyword` (`ignore_above` → `_ignored`), `text` (analyzer / search_analyzer, multi-fields), `search_as_you_type`
  (`_2gram`, `_3gram`, `_index_prefix`), `long`, `integer`, `short`, `byte`, `double`, `float`, `half_float`,
  `date` (ES default formats and `epoch_millis`), `boolean`, `geo_point`, `geo_shape`; dotted fields and objects;
* dynamic mapping as in ES (string → text + keyword(256), integer → long, fractional → float), `dynamic: false/strict`,
  `dynamic_templates` (`match`, `path_match`, `match_mapping_type`);
* settings: `number_of_shards`, `number_of_replicas`, `refresh_interval` (including `-1` and `null`), `max_result_window`,
  `mapping.total_fields.limit`, `index.sort.*`, `analysis` (custom analyzers, tokenizers, filters);
* sharding: `_id` → shard via murmur3 as in ES 9.5.7; results do not depend on the number of shards where they do not
  in ES either (exact aggregations); where ES does depend (terms estimates with `shard_size`, BM25 from shard statistics) —
  the same dependence is reproduced.

## Visibility and refresh

A write goes to the shard buffer; `refresh` (explicit, `?refresh=true|wait_for`, background per `refresh_interval`, default
1 s) atomically publishes a new snapshot. GET by `_id` is realtime (sees the buffer); search sees only what is published.
A buffer larger than 48 MB is flushed into an unpublished segment (visibility does not change).

## Queries

`match_all`, `match_none`, `bool` (must / filter / should / must_not / `minimum_should_match`), `term`, `terms`,
`range` (numbers, dates, `gt/gte/lt/lte`), `exists`, `ids`, `prefix`, `constant_score`, `dis_max`, `match`
(operator, `minimum_should_match`, `fuzziness` AUTO/N, `prefix_length`, `max_expansions`, analyzer, synonyms),
`match_phrase` (slop), `match_bool_prefix`, `multi_match` (`best_fields`, `most_fields`, `phrase`, `bool_prefix`,
`tie_breaker`, `^boost`, field wildcards), `geo_bounding_box`, `geo_shape` (`intersects`, envelope/polygon).

Search: `from`, `size`, `sort` (field asc/desc, `missing`, `_doc`, `_shard_doc`, `_score`, multiple keys),
`_source` (true/false/includes/excludes), `track_total_hits` (bool/number), `track_scores`, `search_after`,
`post_filter`, `highlight` (unified: `fields`, `pre_tags`/`post_tags`, `fragment_size`, `number_of_fragments`),
`timeout` (accepted), `terminate_after` — no.

Not supported: `wildcard`, `regexp`, `fuzzy` (as a standalone query), `query_string`, `simple_query_string`, `nested`,
`function_score`, `script_score`, `knn`, `match_phrase_prefix`, span queries — a "not supported" error.

## Aggregations

`terms` (`size`, `shard_size`, `order` by `_count`/`_key`/sub-metric, `min_doc_count`, `missing`, by `_index`),
`sum`, `min`, `max`, `avg`, `value_count`, `stats`, `cardinality` (`precision_threshold`, HLL++ as in ES),
`missing`, `histogram`, `date_histogram` (`fixed_interval`, `calendar_interval` minute…year, UTC), `range` (`keyed`),
`filter`, `filters`, `top_hits` (`size`, `from`, `sort`, `_source`), nested aggregations, `bucket_script`,
`bucket_sort` (`sort`, `from`, `size`, `gap_policy`).

Not supported: `percentiles`, `extended_stats`, `composite`, `significant_terms`, `nested`, `geo_*`, `date_range`, `scripted_metric`,
`time_zone` other than UTC.

## Painless (subset)

A single expression: numbers, strings, `true/false/null`, arithmetic `+ - * / %`, comparisons, `&& || !`, ternary operator,
`params.x` / `params['x']`, `doc['f'].value` (in aggregations), `bucket_script` path variables, `Math.abs/min/max/round/
floor/ceil/sqrt/pow/log`. Anything else is a "not supported" error.

## Text analysis

`standard`, `simple`, `whitespace`, `keyword`, `english`, `russian`, `german`, `spanish`, `turkish`, `arabic`, `hindi`,
`icu_analyzer`; tokenizers `standard`, `icu_tokenizer` (Unicode rules), `keyword`, `whitespace`, `edge_ngram`
(`token_chars` by Unicode general category, like `Character.isLetter`); filters `lowercase`, `icu_normalizer`,
`icu_folding` (checked against ES on 13 scripts), `asciifolding`, `stop`, `porter_stem`, snowball stemmers,
`synonym_graph` (comma-separated groups; multi-word ones as phrases, as in ES), `edge_ngram`, `shingle`.
BM25 with Lucene arithmetic (float, SmallFloat norms, k1 + 1 in the weight) — `_score` matches ES to 1e-5.

## Known differences

1. **Dictionary-based segmentation** (36 `ml_*` queries, 7.2%). ICU splits Chinese/Japanese and Thai text using
   dictionaries (`cjdict`, `thaidict`) and dynamic programming; `smartcn`, `kuromoji`, `nori`, `thai` have their own
   dictionaries and models. For these scripts we use token = character (ideographs, kana) or word by Unicode rules
   (Thai), and the analyzers are marked as approximate. Consequences: different `n`/`avgdl` in BM25 and a different set of matches —
   on fields with such texts and on mixed fields (`desc_mixed`: 352 of 543 documents are split differently).
   Queries on these fields work, but order and `_score` differ. How to close the ICU part is described in the report.
2. **No storage across restarts**: the server data directory is wiped at startup, the bench reloads the data.
3. **Arrays with several values** in doc-valued fields (keyword, numbers, dates) and arrays of objects produce a
   `document_parsing_exception` / "not supported" error (the bench data has none).
4. **`reason` texts** in errors match in meaning and type, but not always verbatim (for example, the position `[1:17]`
   in a field parse error).
5. **Single node**: replicas are not placed (`number_of_replicas` > 0 gives `yellow`, as in single-node ES).
6. **Results with several segments in a shard**: the metric summation order is the same as ES's for one segment;
   after `_forcemerge?max_num_segments=1` (as in the bench) the match is exact.
