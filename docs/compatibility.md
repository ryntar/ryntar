# ryntar-server compatibility with Elasticsearch 9.5.7

Paths `scripts/...` (except `scripts/sanitizers.sh` and `scripts/bench_compare.py`), `examples/...` and `docs/stopped-tasks.md` refer to the parent repository [ryntar/main](https://github.com/ryntar/main), which holds the comparison scripts, benchmarks and reports.

The reference is Elasticsearch 9.5.7 from the bench (`docker-compose.yml` in the root of the bench repository). Goal: a Go application using the
official `go-elasticsearch/v9` client works with `ryntar-server` by changing only the address.

## Check results (2026-12-02, after the dictionary analyzers)

| check | result |
|---|---|
| bench `make compare`, `CLIENT=raw` | **498 / 498 (100%)** |
| ES against its own references (bench determinism control) | 498 / 498 |
| `_analyze` of `icu_analyzer`, `smartcn`, `kuromoji`, `nori`, `thai` against ES: terms, positions, offsets | no difference on the sets listed in "Text analysis" |
| `scripts/server/api_conformance.py` — 37 calls outside the bench queries (indexes, errors, bulk, aliases, `_cat`, gzip) | **37 / 37** (measured before a6c6ef5; not re-run since) |
| `examples/go-client` — the same binary against ES and ryntar-server | output is byte-for-byte identical (not re-run since a6c6ef5) |
| `_count` of all 10 bench indexes after `make seed` | 10 / 10 |

Before the dictionary analyzers the result was 462 / 498: all 36 mismatches were `ml_*` queries on fields analyzed
with `icu_analyzer`, `smartcn`, `kuromoji`, `nori` and `thai`.

## HTTP

| feature | status |
|---|---|
| HTTP/1.1 and HTTP/1.0, keep-alive, chunked and Content-Length | yes; framing is strict (see [security.md](security.md)): `Transfer-Encoding` together with `Content-Length`, conflicting lengths, folded or malformed headers → 400, encodings other than `chunked` → 501 |
| request body with `Content-Encoding: gzip`, `x-gzip` or `deflate`, response with `Accept-Encoding: gzip` | yes, also a gzip body of several parts; any other coding → 415 |
| headers `X-elastic-product: Elasticsearch`, `content-type: application/json` | yes |
| `Accept: application/vnd.elasticsearch+json;compatible-with=N` → same content-type in the response | yes |
| content-type of a JSON answer from `format=json` or the JSON type of `Accept` with its parameters (`charset`, `pretty`, `compatible-with`); `_cat` tables as JSON when `Accept` asks for JSON | yes; YAML, CBOR and Smile answers are JSON |
| `Accept` / `Content-Type` checked as Elasticsearch checks them: 400 `media_type_header_exception` for an empty or unparsable value and for compatible versions other than 8 and 9 or that do not agree; 406 for a body without a type Elasticsearch reads | yes, for the API (not for the routes of an embedding program); `compatible-with=x` is a 400 here, Elasticsearch closes the connection |
| `typed_keys` of `_search`, `_msearch`, `GET _async_search/<id>` (whatever the search was sent with), the template searches and `_security/_query/api_key` (names such as `sterms#colors`, which the Java client asks for) | yes; compared with Elasticsearch for every kind of aggregation and suggester here |
| `GET /` and `HEAD /` with version 9.5.7, `lucene_version`, `minimum_*_compatibility_version` | yes |
| body limit (`--http-max-body`, default 100 MB) → 413; request line 16 KiB → 414; headers 64 KiB → 431 | yes |
| slow clients: headers within 30 s, body at ≥ 16 KiB/s → 408 | yes (Elasticsearch has no such limit) |
| concurrent-request limit and queue (`--http-max-inflight`, `--http-queue`, `--http-queue-timeout-ms`) → 429 `es_rejected_execution_exception` | yes |
| connection limit, idle timeout | yes; idle connections are closed after 5 s where three quarters of the limit are taken, and above it only `/_health/live`, `/_health/ready` and the messages of other nodes are answered |
| `Expect: 100-continue` → `100 Continue`, 413 for a body over the limit, 417 for another expectation | yes |
| HTTPS (TLS 1.2, 1.3), client certificates, reload of renewed files | optional ([security.md](security.md#tls)); `xpack.security.http.ssl.*` settings do not exist, see the flags there |
| authentication: `Authorization: Basic` / `ApiKey`, roles none / monitor / read / write / admin, everywhere or on index patterns → 401 / 403 `security_exception` | optional, off by default ([security.md](security.md)) |
| `GET /_health/live`, `GET /_health/ready` (not in ES) | probes, always open |
| requests to a node of a cluster that has just started | wait until the node has the state the cluster agreed on, 30 s at most, then 503 `cluster_block_exception`; `GET /`, `/_health/*`, `/_prometheus/metrics` and the page `/_dashboard`, which then says so, are answered at once. (ES opens its port only then) |
| `filter_path` (includes, `-excludes`, `*`, `**`) | yes |
| `pretty` | yes: JSON answers are laid out as Elasticsearch does |
| `error_trace`, `human` | ignored (same response) |
| a path asked with a method it does not have | 405 with `Allow`, as Elasticsearch; `HEAD` is answered without a body, errors too |
| parameters with a wrong value: `refresh`, `timeout`, `master_timeout`, `wait_for_completion`, `wait_for_active_shards`, `preference`, and those that are `true` or `false` | 400 before anything is done |
| JSON key order | as in ES (inserted in ES order), except `_source` — it is returned byte-for-byte as loaded |
| `/_prometheus/metrics` (not in ES) | process metrics |
| `/_dashboard` (not in ES) | a page for the browser: how the server or the cluster is doing, its nodes, indices and the load of the shards ([ADR-0047](adr/0047-dashboard.md)) |

## Errors

ES format: `{"error":{"root_cause":[...],"type","reason",...},"status"}`.

| situation | status / type |
|---|---|
| no index | 404 `index_not_found_exception` (with `resource.type`, `resource.id`, `index`) |
| no document / alias / PIT or scroll context | 404 (`found:false`), `aliases_not_found_exception`, `search_context_missing_exception` |
| index already exists, invalid name | 400 `resource_already_exists_exception`, `invalid_index_name_exception` |
| version conflict (`_create`, `op_type=create`) | 409 `version_conflict_engine_exception` |
| invalid JSON, unknown query | 400 `x_content_parse_exception`, `parsing_exception` |
| `from+size` window or scroll batch > `index.max_result_window` | 400 `search_phase_execution_exception` caused by `illegal_argument_exception` |
| `from` in a scroll request | 400 `action_request_validation_exception` |
| more than 65536 aggregation buckets | 400 `too_many_buckets_exception` |
| too many clauses / terms, query nested too deep, `fuzziness` outside 0..2 | 400 `illegal_argument_exception` / `parsing_exception` with the ES texts |
| concurrent change during `_update` (no `retry_on_conflict` left) | 409 `version_conflict_engine_exception` |
| too many open scrolls / points in time (500 each on a single node; in a cluster each node keeps as many as its general limit of contexts allows), `keep_alive` over 24 h or unparsable | 429 `too_many_scroll_contexts_exception`, 400 `illegal_argument_exception` |
| `DELETE` by wildcard or `_all` | 400 `illegal_argument_exception` (`action.destructive_requires_name`, default true) |
| index creation over the shard limit (1000 per data node) | 400 `validation_exception` |
| aggregation on a text field, script errors | 400 `search_phase_execution_exception` with the cause in `root_cause` |
| query memory budget exceeded | 429 `circuit_breaking_exception` |
| queue overflow | 429 `es_rejected_execution_exception` |
| writes while a full buffer cannot be written to disk | 429 `es_rejected_execution_exception` |
| a shard query between data nodes of different versions | 503 `node_version_exception`: update the data nodes together |
| a negative `boost`; numbers outside their type in settings, `retry_on_conflict`, `fetch_size`, date math | 400, as in ES |
| unsupported (see below) | 400 `illegal_argument_exception`, `reason` has `not supported by this server` in it; a path no API has below an index: `no handler found for uri` |

## API

| API | support |
|---|---|
| `PUT /{index}` (settings, mappings, aliases), `DELETE`, `HEAD`, `GET /{index}` | yes; index auto-creation on write; `DELETE` needs explicit names unless `RYNTAR_DESTRUCTIVE_REQUIRES_NAME=false` |
| `GET/PUT /{index}/_mapping`, `GET/PUT /{index}/_settings` | yes; `flat_settings` here, for `GET /{index}`, the templates, `_cluster/state` and `_nodes`; `preserve_existing` of `PUT` (settings: `refresh_interval`, `max_result_window`, `number_of_replicas`, etc.) |
| `_bulk` (index / create / update / delete, per-item errors, `refresh`), `/{index}/_bulk` | yes |
| `_doc` (PUT/POST/GET/HEAD/DELETE), `_create`, `_update` (`doc`, `doc_as_upsert`, `upsert`, `detect_noop`, `_source`, `if_seq_no`, `if_primary_term`, `retry_on_conflict`), `_source` | yes, including `script` in update (see "Painless"); a wrong body of an update refuses the whole `_bulk`, as in ES, and so does a parameter of an action line that is not known. `wait_for_active_shards` is waited for. `upsert` and `doc_as_upsert` go through the pipelines of the index |
| `_refresh`, `_forcemerge` with `max_num_segments`, `only_expunge_deletes` or neither, which leaves as many segments as the merge policy wants (`wait_for_completion=false` returns a task) | yes |
| `_aliases` (add / remove / remove_index, atomic), `/{index}/_alias/{name}`, `GET _alias` | yes, with `must_exist` and a result for each action where one of them found no alias, filters and `routing` / `index_routing` / `search_routing` |
| custom `routing` | a document with a routing lives on the shard of its routing (Elasticsearch's murmur3 placement); `GET` / `_update` / `DELETE` take `routing`; a search `routing` (or an alias's `search_routing`) searches only the shards it leads to (`scripts/compat/dfs.txt`). Indices made by versions before 2026-12-04 place every document by `_id` and refuse search routing over several shards |
| `search_type` | `query_then_fetch`, `dfs_query_then_fetch` (term statistics of all shards; in cluster mode a DFS phase between nodes, also for a search with a `knn` section and a query) |
| `_cat/indices`, `_cat/aliases`, `_cat/health`, `_cat/count`, `_cat/shards`, `_cat/segments`, `_cat/nodes`, `_cat/master`, `_cat/allocation`, `_cat/templates`, `_cat/component_templates`, `_cat/recovery`, `_cat/thread_pool`, `_cat/repositories`, `_cat/snapshots[/{repo}]` and the empty tables (`plugins`, `tasks`, `pending_tasks`, `nodeattrs`, `fielddata`); `format=json`, `h=` (names, short names, patterns), `v`, `s=`, `bytes=`, `help` | yes; every column of ES that this server does not know is left out of the answer, and refused in `s=` |
| `_mget` (`docs` / `ids`, per-document `_source`, `routing`, `stored_fields`, `version`), `/{index}/_explain/{id}`, `_validate/query` (`explain`, `?q=`), `_field_caps` (`fields`, `types`, `filters`, `index_filter`, `include_unmapped`, `include_empty_fields`; `runtime_mappings` are refused), `/{index}/_terms_enum`, `/{index}/_termvectors[/{id}]` and `_mtermvectors` (stored or artificial document, `positions`, `offsets`, `term_statistics`, `field_statistics`) | yes |
| `_stats` and `/{index}/_stats[/{metric}]` (`level=cluster\|indices\|shards`; a shard entry has `routing` the statistics and `seq_no`, without `commit`, `retention_leases`, `shard_path`), `_segments`, `_recovery`, `_search_shards`, `_flush`, `_cache/clear`, `_resolve/index` | yes; `docs`, `store` and `segments` are measured, the operation counters this server does not keep are zero; `_flush` and `_cache/clear` are acknowledgements (segments are durable when published) |
| `_cluster/settings` (persistent / transient, `flat_settings`, `include_defaults`, `null` resets), `_cluster/state[/{metrics}[/{index}]]`, `_cluster/stats`, `_cluster/pending_tasks`, `_cluster/allocation/explain`, `_nodes`, `_nodes/stats`, `_license`, `_xpack` | yes; `search.max_buckets`, `search.default_search_timeout`, `indices.lifecycle.poll_interval` and `xpack.applications.rules.max_rules_per_ruleset` act; those of recovery, `logger.*`, `cluster.info.*` and `xpack.monitoring.collection.*` are stored and change nothing; any other is 400. Those of allocation (`cluster.routing.*`) are stored on a single node, which has nothing to place; in a cluster a value that would hold shards back or move them (`allocation.enable: none`, `allocation.exclude._name`) is refused, since shards are placed by rules of this server: a node that is stopped hands its shards over first |
| `_cluster/health` (`wait_for_status`, per index) | yes; in cluster mode `_cluster/state` prints the cluster's own routing state. `_cat/*`, `_nodes` (by names, roles, `_local`, `_master`; with the metrics asked for), `_recovery`, `_search_shards` and `_cluster/allocation/explain` describe every node and copy, whichever node is asked |
| `/{index}/_disk_usage` (`run_expensive_tasks`, `flush`), `/{index}/_field_usage_stats` (`fields`), `_shard_stores` and `/{index}/_shard_stores` (`status`) | yes; see "What shards take, and what is read of them" |
| `_cluster/reroute` (`move`, `cancel`, `allocate_replica`; `dry_run`, `explain`, `retry_failed`, `metric`), `_cluster/voting_config_exclusions`, `_info/{target}` | yes; see "Moving shards and masters" |
| snapshots: `_snapshot/{repo}` (`fs` under `path.repo`, `gcs`, `s3`), `_verify`, `_cleanup`, `_analyze`, `_verify_integrity`, create / list / `_status` / delete / `_clone` / `_restore` | yes, on a single node and in cluster mode; see "Snapshots" |
| `_search` GET/POST, `_count`, `_msearch` | yes |
| `_rank_eval` (`precision`, `recall`, `mean_reciprocal_rank`, `dcg`, `expected_reciprocal_rank`; `templates`, `metric_details`, `unrated_docs`, `failures`) | yes; a `template_id` that is not among `templates` is an error of the request (Elasticsearch: a null pointer, status 500) |
| `/{index}/_mvt/{field}/{zoom}/{x}/{y}` | yes, see [Vector tiles](#vector-tiles) |
| PIT: `POST /{index}/_pit?keep_alive`, search with `pit`, `DELETE /_pit` | yes |
| scroll: `?scroll=`, `POST /_search/scroll`, `DELETE /_search/scroll` (including `_all`) | yes; pages are continued by cursor, so a deep scroll costs the same per page as a shallow one; the total is exact, and `size: 0`, `search_after`, `request_cache` and `track_total_hits: false` are refused, as in Elasticsearch |
| `_analyze` (analyzer, field, tokenizer + filter) | yes, up to `index.analyze.max_token_count` tokens (10,000) |
| `preference=_shards:0,2` | yes; the other values are taken and change nothing, one that Elasticsearch does not know is a 400 |
| `?q=` with `df`, `default_operator`, `analyzer`, `lenient` on `_search` and `_count` (replaces the query of the body) | yes |
| `_delete_by_query`, `_update_by_query`, `_reindex` (`max_docs`, `conflicts`, `scroll_size` / `source.size`, `slice` by `_id`, `refresh`, `?q=`, `source._source`, `dest.op_type`) | yes, with scripts (see "Painless"); `max_docs` counts the documents that were changed; any other key, `sort` among them, is refused; `wait_for_completion=false` gives a task |
| `_reindex` from another cluster (`source.remote`: `host`, `username` and `password`, `api_key`, `headers`, `socket_timeout`, `connect_timeout`) | yes, from hosts the server was started with in `--reindex-remote-whitelist` (`reindex.remote.whitelist` of Elasticsearch, with `*`); certificates are checked against the public authorities or those of `--reindex-ssl-ca`. Tried with Elasticsearch 9.5.7, with and without security. The source is read from a point in time, so a page that got lost, or is larger than 100 MB (less where memory is small), is asked for again, in smaller pages if need be; a source without points in time (before 7.12) is read by a scroll, and then a lost page ends the copy. The mapping is not copied, as in Elasticsearch: create the index first. Refused where Elasticsearch takes them: a host with a user or a query string in it, `sort`, `runtime_mappings` |
| `_inference`: `PUT` (also `/_update`), `GET`, `POST`, `DELETE` of an endpoint, `_services` | embeddings (`text_embedding`) of a service with the API of OpenAI (`"service": "openai"`); `text_embedding`, `sparse_embedding` and `rerank` of one with the API of Hugging Face (`hugging_face`, `hugging_face_elser`), see "Inference and `semantic_text`" |
| `_transform`: `PUT`, `GET`, `DELETE`, `_update`, `_start`, `_stop`, `_reset`, `_schedule_now`, `_preview`, `_stats`, `_node_stats`, `_upgrade`, `set_upgrade_mode`; `_cat/transforms` | `pivot` and `latest`, once and continuous, see "Transforms" |
| index templates: `_index_template`, `_component_template`, `_template` (PUT / GET / HEAD / DELETE, `?create`, `_simulate_index`), applied to explicit and automatic index creation | yes, including data streams (a template with `data_stream`, then `PUT _data_stream/{name}` or a first write), `allow_auto_create`, `ignore_missing_component_templates`; layers are joined and templates checked when they are put as in ES. Refused: `frozen_after` of `lifecycle`, the options of `data_stream_options` but a failure store that is off, `runtime` fields of a mapping. |
| optimistic concurrency: `if_seq_no` + `if_primary_term` on `_doc`, `_create`, `DELETE` and bulk actions; `seq_no_primary_term` and `version` in search | yes |
| ingest pipelines | yes, see "Ingest pipelines" |
| indices options: `ignore_unavailable`, `allow_no_indices`, `expand_wildcards` (`open`, `closed`, `hidden`, `none`, `all`) | yes, for every API that takes index names, each with Elasticsearch's own defaults (`ixopts.rs`); names that start with a point are hidden unless `index.hidden` says otherwise |
| `_script_context`, `_script_language` | yes: the contexts and languages that are here (none of Watcher, of similarities or of analysis) |
| `_ssl/certificates` | yes: the certificate of this node, those that signed it and the files of the authorities. Written after the documentation, **not compared**: it needs TLS in the reference |
| `_cat/circuit_breaker` | yes, with the one limit there is (`parent`) for each node; `tripped` counts the requests refused with 429 |
| tasks: `GET /_tasks` (`actions`, `nodes`, `parent_task_id`, `group_by`), `GET /_tasks/{id}` (`wait_for_completion`, `timeout`), `POST /_tasks/_cancel`, `/_tasks/{id}/_cancel` (`actions`, `nodes`, `parent_task_id`, `wait_for_completion`), `_rethrottle` of `_reindex`, `_update_by_query` and `_delete_by_query` | yes, for what can run in the background with `wait_for_completion=false` (`_forcemerge`, the execution of an enrich policy) and for `_reindex`, `_update_by_query`, `_delete_by_query` whether their client waits or not. See [tasks](#tasks) below. The by-query requests show how far they are (`status`; in the list with `detailed`). Results of finished tasks are kept in memory (the last 1000) and are lost on restart; the documents that failed are shown whole only to who started the task; `_cat/tasks` answers an empty table |
| `GET /_reindex`, `GET /_reindex/{id}`, `POST /_reindex/{id}/_cancel` | yes: the same tasks, shown as Elasticsearch shows them there |
| `GET /_health_report`, `/_health_report/{indicator}` (`verbose`, `size`) | yes, see [health report](#health-report) below |
| a search ends with its client | yes: when the client closes the connection, when an async search is deleted and when the server stops, with `task_cancelled_exception`. In a cluster the part another node works on goes on until the first node closes the connection, for 60 s at most. Searches are not listed as tasks, so `_tasks/_cancel` does not reach them |
| `_async_search` (submit, get, status, delete) and `_query/async` | yes; the answers are kept in memory on the node that ran them until `keep_alive` ends (a second at least for `_async_search`, as in Elasticsearch), and are lost on restart; a search shows its result when it is done, not in parts; `POST _query/async/{id}/stop` ends the reading of a query, and the rest of its steps run on what it has read (`is_partial: true`; counts and sums that are answered from the index alone are whole). One user takes at most three quarters of the room for kept answers and of the 256 searches that may run at once; who has the privilege `cancel_task` may delete those of others |
| `/{index}/_clone/{target}`, `_split`, `_shrink` (`settings`, `aliases`, `max_primary_shard_size`, `wait_for_active_shards`, `timeout`) | yes, on a single node and in cluster mode: documents keep `_id`, `_version`, `_seq_no` and routing. The source must be blocked for writes and is checked again at the end. Its files are copied, never linked, so the copy takes the room of the source. The new index is there only when it is whole: a copy that fails or is killed leaves nothing. Differences: a request that runs out of its `timeout` answers `acknowledged: false` and the copy goes on, its index appears later (Elasticsearch shows a red one); a shrink in a cluster does not need a copy of every shard on one node; `index.number_of_routing_shards` is shown in the settings of the new index where it is not the default; `index.verified_before_close` of a closed source is not carried over |
| `POST /{index}/_downsample/{target}` (`fixed_interval`, `sampling_method`: `aggregate` or `last_value`, `timeout`) | yes, on a single node and in cluster mode, of an index with `index.mode: time_series` that is blocked for writes, also of one that is downsampled already: one document for each series and interval, gauges as `aggregate_metric_double` (or the last value), counters with their resets, labels with the last value, `_doc_count`, the settings `index.downsample.*`. The source is only read; what was read is counted against it, and the target is there only when it is whole. Differences: the `_id` of a document is made of its dimensions and its time in another way, its `_seq_no` is an ordinary one; an index with fields of the types `nested`, ranges, `geo_shape`, `join` or with dimensions in a `flattened` field is refused; an `exponential_histogram` is no type here. |
| data stream lifecycle (`lifecycle` of a template, `_data_stream/{name}/_lifecycle`, `_lifecycle/explain`, `_lifecycle/stats`), `_rollover?lazy` | yes: rollover, `data_retention` and `downsampling` with `downsampling_method`: an index is downsampled once its `index.time_series.end_time` has passed, and takes the place of the source in the stream; `frozen_after` — no. The errors and times of the last rounds are kept in the memory of the server that runs them (the leader of a cluster) |
| changes of data streams: `_data_stream/_modify`, `_migrate/{alias}`, `_promote/{name}`; `_data_stream/{name}/_settings`, `_mappings` (with `dry_run`) and `_options` | yes, see "Data streams" |
| `index.auto_expand_replicas` | yes |
| parts this server does not have, asked what there is of them: `_remote/info`, `_xpack/usage`, `_streams/status`, `/{index}/_ccr/info`, `/{index}/_rollup/data`; `_monitoring/bulk` | an empty answer, as Elasticsearch has with none made; making one is refused |
| ILM: policies, `index.lifecycle.*` settings, `_ilm/explain`, `retry`, `remove`, `move`, `start` / `stop` / `status` | yes on a single node (`ilmrun.rs`, `scripts/compat/ilm-run.txt`): phases by `min_age`, actions `rollover` (alias or data stream), `set_priority`, `readonly`, `forcemerge`, `allocate`, `migrate` (waits while replicas have nowhere to go, as on a one-node Elasticsearch), `delete`, `wait_for_snapshot`, `downsample` (the new index takes over the aliases, or the place in the data stream, and goes on with the policy; then the source is deleted), `unfollow` / `freeze` (nothing to do); `shrink`, `searchable_snapshot` put the index in the `ERROR` step; a step that failed is done again at every poll; `forcemerge` runs beside the loop, two indices at a time, and is seen in `_tasks`, and its `index_codec` is taken and changes nothing. In cluster mode the leader runs the policies; `migrate` does not wait, the cluster places replicas. A new version of a policy reaches the indices that are in a phase already when the phase has the same steps in it, `_ilm/move` takes only steps the policy has, and a client that rolls over at the same moment does not make a second rollover |
| `_sql` with pages, `_sql/close`, `_sql/async`, `_sql/translate` | yes, for the statements this server knows; see "SQL and field presentation: differences" |
| `_eql` | in part, see the stopped-tasks list; in the background with `wait_for_completion_timeout`, as `_async_search` (`_eql/search/{id}`, `_eql/search/status/{id}`, `DELETE`) |
| `_query/queries`, `_query/queries/{id}` | yes: the queries of ES\|QL at work on all nodes, also those whose client waits. One that is not there is 404, where Elasticsearch says 500 |
| ES\|QL (`_query`, `_query/async`, `_query/view`) | most of it, see "ES\|QL"; the rest is refused with 400 |

### Tasks

* A cancelled `_reindex`, `_update_by_query` or `_delete_by_query` finishes the batch in hand and answers as
  Elasticsearch does: 200, what was done, and `"canceled": "by user request"`. Its wait for `requests_per_second` ends at
  once, and so does the search for its documents (that of a request whose client waits goes on to its end).
* The execution of an enrich policy ends with `task_cancelled_exception` and leaves no index. A merge cannot be
  cancelled, as in Elasticsearch.
* `_rethrottle` takes a higher `requests_per_second` at once and a lower one with the next batch. Of a task that is none of
  the three it says `doesn't support this operation`; Elasticsearch answers with an exception of Java.
* `_tasks/_cancel` without a filter cancels all that can be cancelled and lists it. In Elasticsearch it cancels itself
  first, and the answer is `task_cancelled_exception`.
* There are no slices that run side by side (`slices`), so no task has a parent: `parent_task_id` finds nothing.
* A node of a version before 1.7 cannot cancel: it is listed in `node_failures`.

### Health report

All ten indicators that Elasticsearch 9.5.7 shows are there, in its order, with its texts, impacts and diagnoses. They
were recorded from it, but for what one could not be brought to: a master that changes or is away, an index that
stagnates in ILM, and a repository that is not allowed. Each is looked up when it is asked for (Elasticsearch takes some of them every half a minute or so).

* `master_is_stable`: red without a master, yellow after four changes in 30 minutes, as far as the node that is asked saw
  them. The other indicators are `unknown` while there is no master.
* `repository_integrity`: a repository is `corrupted` when its own file could not be read the last time it was used, and
  `invalid` when a node does not allow its place or endpoint. Clusters may share a repository here, so the reason that
  Elasticsearch gives (another cluster writes to it) does not exist, and the diagnosis is another.
* `disk`: by the default watermarks of Elasticsearch (90% and 95% full, unless 150 and 100 GB are free). The server itself
  has no watermarks: it neither moves shards away nor blocks indices, so a disk over the last one is red without a blocked
  index.
* `shards_capacity`: the limit is 1000 copies for each data node and cannot be changed. There is no `frozen` part.
* `file_settings` and `cluster_state_encryption`: there is neither here, and the answer is that of an Elasticsearch where
  none is set up.
* `data_stream_lifecycle`: a write index whose lifecycle failed ten times in a row.
* `ilm`: an index stagnates when its action and its step are older than a day, or its step failed more than 100 times;
  not one that waits for its rollover or a snapshot. The settings `health.*` cannot be set.
* `shards_availability`: the copies of an index that was just made count as `creating` (a primary for 5 s, a replica for
  25 s); `restarting` is always 0.

## Indexes and mappings

* index blocks (`scripts/compat/index-blocks.txt`): `index.blocks.write`, `read_only`, `read_only_allow_delete`,
  `metadata` as settings and through `PUT/DELETE <index>/_block/<block>`, with Elasticsearch's
  `cluster_block_exception` on document writes, mapping and settings changes, metadata reads and index deletion (429 where
  `read_only_allow_delete` is the only block in the way, else 403; that block leaves mappings to be changed).
  The `read` block is refused.
* `POST <index>/_close` and `_open`, with the answers and errors of Elasticsearch: no document of a closed index is read
  or written (400 `index_closed_exception`; 403 `cluster_block_exception` for `_update`, `_query` and `_eql`), wildcards
  leave it out unless `expand_wildcards` has `closed`, scrolls and points in time on it end. Its definition can be read
  and changed, static settings such as `codec` too, but not `index.analysis.*` (400). That it is closed is a setting
  (`index.verified_before_close`), so it lasts over restarts and is known to every node of a cluster. An index cannot be
  closed while a node older than 1.4.0 is in the cluster (400); one that comes back later gets no copy of a closed index and
  answers nothing from the one it had. A closed index stays in memory as an open one does: closing frees nothing. `wait_for_active_shards` is
  taken and not waited for;
* types: `keyword` (`ignore_above` → `_ignored`), `text` (analyzer / search_analyzer, multi-fields), `search_as_you_type`
  (`_2gram`, `_3gram`, `_4gram`, `_index_prefix`), `long`, `integer`, `short`, `byte`, `double`, `float`, `half_float`,
  `date` (the `format` of the field is what documents and queries are read by), `boolean`, `geo_point`,
  `geo_shape`, `scaled_float` (`scaling_factor`), `unsigned_long`, `date_nanos`, `wildcard`, `match_only_text`,
  `constant_keyword`, `token_count`, `flattened` (queries on the field and on `field.key`), `binary`, `ip`,
  `dense_vector` (see "Vectors and kNN search"), `nested` (see "Nested")
  and the range types `integer_range`, `long_range`, `float_range`, `double_range`, `date_range`, `ip_range`
  (see below), field `alias`; dotted fields and objects; `_mapping` prints the declared types and parameters
  back;
* an empty string in a numeric field is a null, as in ES (no value, or the `null_value`)
* field parameters: `null_value` (a multi-field has its own), `copy_to`, `ignore_malformed` (the field is listed in `_ignored`), `normalizer`
  (custom with `lowercase` / `uppercase` / `asciifolding` / `trim`, and the built-in `lowercase`), `fields`,
  `ignore_above`; object `enabled: false`; mapping `_meta`;
* `index`, `doc_values`, `store`, `coerce`, `ignore_z_value`, `depth_limit`, `enable_position_increments` and the index
  settings `index.mapping.coerce`, `index.mapping.ignore_malformed` and `index.mapping.ignore_above` do what they do in ES: a
  field that is neither indexed nor has doc values is not searched and is not there for `exists`, one without doc values is not
  sorted by nor aggregated, a value `coerce: false` does not take is refused. Their values are checked, and printed as ES
  prints them. An index that was made before keeps its documents; what is written from now on is held to its mapping.
* `norms`, `similarity` (`BM25`, `boolean`), `index_options`, `index_phrases`, `max_shingle_size`, `search_quote_analyzer`
  and `split_queries_on_whitespace` do what they do in ES, to the scores: without positions a phrase, a span and an interval
  are refused. (Up to 1.5.2 they were kept and printed only; in an index made by such a version a text with
  `index_options: docs` keeps the lengths of its documents until it is reindexed, and phrases of a text with
  `index_phrases` are scored by their words.) Refused where ES takes them: `norms: true` and `index_options: freqs` of a
  `keyword` or `flattened` field, `doc_values: true` and `fielddata_frequency_filter` of a `text` one. Differences:
  `combined_fields` over a `match_only_text` field scores a word by its boost; a phrase of a query string on a text with
  `index: false` finds nothing where ES fails the request;
* an object given to a field that takes none is refused as in ES (up to 1.5.2 `date_nanos`, `token_count`, `rank_feature`
  and `version` fields got fields below them), and so is an object or a point given as an array to a field with `copy_to`.
  Refused where ES takes them: `properties` of a `flattened` field, `store`, `doc_values` and `copy_to` of a `binary`
  one, `fields` of `rank_features`, `copy_to`
  of vectors, `doc_values: true` of `match_only_text`, the types `point`, `counted_keyword` and
  `passthrough`, a `locale` other than of English words with a format that writes words, and an
  `unsigned_long` above 9223372036854775807;
* `aggregate_metric_double` (`metrics`, `default_metric`, `ignore_malformed`, `time_series_metric: gauge`): `min`, `max`,
  `sum`, `avg` and `value_count` read the metrics, other aggregations and `missing` are refused with the error of ES; a
  query, a sort and `exists` read the one metric there is, or the average of `sum` and `value_count`. ES|QL and SQL do not
  read it. In a cluster every node that may be master has to be of version 1.7;
* `_doc_count`, a positive whole number, says for how many documents a document stands: the `doc_count` of buckets adds it
  up, hits and metrics do not, and a nested document counts as one, as in ES. `significant_terms` and `significant_text`
  count documents (ES may fail such a request). While a cluster is updated, nodes before 1.7 count such a document as one;
* the fields within a `geo_point` get its geohash of 12 letters, those within a `binary` field its text, and those within
  shapes, vectors and histograms nothing, as in ES. Points and shapes are neither sorted nor the key of a bucket (up to 1.5.2
  a sort and aggregations took their latitude), and `exists` of a field does not look at the fields within it;
* stored with the precision of a wider type: `unsigned_long` (as a signed 64-bit integer) and `date_nanos` (as
  milliseconds: two dates of one millisecond are equal in a sort). Sort values are printed in nanoseconds, and
  `search_after` takes them back. An `unsigned_long` of 9223372036854775807 sorts as a missing value and is printed as
  18446744073709551615 there;
* values have the form ES gives them: a `float` sorts by the digits it prints, `numeric_type` of a sort (`long`, `double`,
  `date`, `date_nanos`) changes the keys and is refused on other fields than numbers and dates, `top_hits` prints the same
  sort values as a search, `stored_fields` prints numbers, points (`1.5, 2.5`), shapes (WKB) and ranges (`[1 : 5)`) as they
  are stored, `null_value` of a `geo_point` is in the index and not in `fields`, a `geo_point` out of its bounds under
  `ignore_malformed` is brought into them, and `_field_caps` has the `meta` of a field. Differences: a `scaled_float` is
  the stored number divided by the factor, where ES multiplies by the inverse (3.3 here, 3.3000000000000003 there);
  `numeric_type` on a nested or a runtime field is refused;
* every parameter ES knows for a type of field is carried out or refused, and one it does not know is refused; a test asks for each
  of them (`mapeffect_tests.rs`). Kept and printed without an effect are those that have none in ES either (`time_series_*` of
  indices that are no time series, `similarity` of a `flattened` field, `synthetic_source_keep`: the source is kept as given) and
  those of speed (`eager_global_ordinals`, `index_prefixes`, `index_options` of vectors). `constant_keyword` is copied by
  `copy_to`, which ES leaves out; without a `value` in the mapping it takes that of the first document, as in ES;
* `ip`: IPv4 and IPv6 literals as Elasticsearch reads them (IPv4-mapped forms are IPv4, a zone id is dropped),
  arrays, `null_value`, `ignore_malformed`; `term` / `terms` / `match` with an address or a CIDR block, `range`
  (IPv4 ordered inside the IPv6 space), `exists`, `query_string` / `simple_query_string` terms and ranges;
  sorting (`_first` / `_last`, `mode` min / max, `search_after`); `fields`, `docvalue_fields`, script
  `doc['f'].value` and sort values print the canonical address; aggregations `terms` (`missing`, `include` /
  `exclude` lists, partitions), `cardinality`, `value_count`, `missing`, `composite` and `multi_terms` sources,
  `ip_range` (`from` / `to`, `mask`, `key`, `keyed`, `missing`) and `ip_prefix`. `index: false` together with
  `doc_values: false` refuses queries and `doc_values: false` refuses sorting and aggregations, as in ES; the
  parameters at their defaults are not printed. Not supported: a custom `missing` address in a sort (rejected, as ES does). Differences: `prefix` / fuzzy /
  regular-expression terms of a query string on an `ip` field match nothing where ES fails the request,
  `format` of `terms` is ignored where ES fails the request,
  `_explanation` describes a term as `field:address`;
* range types: a value is an object of `gt` / `gte` / `lt` / `lte` (any subset, read in order, `null` bounds,
  open ends), for `ip_range` also a CIDR block; arrays of ranges; numbers given as strings and fractions of
  integer bounds are coerced unless `coerce: false`; `date_range` reads its `format` and date math (no `now`),
  rounding incomplete dates by the side of the bound. Exclusive bounds become inclusive as in ES (integers
  step by one and wrap at the ends of the type, floating-point numbers step to the next number, addresses
  fail past the first or last one); a range whose lower bound is above the upper one fails the document.
  Parameters `coerce`, `index`, `doc_values`, `store`, `format` / `locale` (dates), `meta`, `copy_to` are
  checked and printed as ES prints them. Queries: `range` with `relation` `intersects` (default), `within`,
  `contains` (`format` and `time_zone` for dates), `term` (a point inside a range; for `ip_range` an address,
  a CIDR block is refused as in ES), `terms`, `exists`, the `match` family, `query_string` and
  `simple_query_string` terms and ranges; a document with several ranges matches by any one of them.
  `prefix`, `wildcard`, `regexp`, fuzzy queries, sorting, `collapse`, `index.sort` and `index: false` searches
  fail as in ES. `fields` prints every bound parsed by the type (dates by the mapping or the requested
  format, a CIDR block with its address in canonical form) and lists ranges with a `null` bound under
  `ignored_field_values`. Aggregations: `value_count`, `cardinality` and `missing` take the ranges of a
  document as one value; `histogram` (numeric and date ranges) and `date_histogram` (date ranges) count a
  document in every bucket one of its ranges covers, with `hard_bounds`; the other aggregations refuse the
  field with the ES error. Scripts can ask `doc['f'].size()`; reading the value fails as in ES. Differences:
  `docvalue_fields` is refused (ES prints the internal binary encoding as text, or fails, depending on the
  bytes); a histogram over a range that is open or wider than 1,048,576 buckets fails with
  `too_many_buckets_exception` (ES runs into its request circuit breaker, 429); `cardinality` above
  `precision_threshold` is an estimate over different hashes than ES's; a multi-field under a range field and
  `copy_to` fail every document that has a value (as in ES for `copy_to` and for sub-fields that cannot read
  an object; a range-typed sub-field, which ES would index, fails too); `_explanation` describes the query as `field:[from TO to]`; a `missing` parameter on the
  `missing` aggregation is ignored where ES fails the request;
* also accepted: `percolator` (and the `percolate` query), `join` (and `has_child` / `has_parent` /
  `parent_id`), `completion` (the `completion` suggester), `rank_feature` / `rank_features` (the
  `rank_feature` query), `sparse_vector` (the `sparse_vector` query with `query_vector`, or with `query` and `inference_id`), `semantic_text` (see "Inference and `semantic_text`"),
  `histogram`, `version`;
* not supported — rejected at mapping time: the Cartesian `point`;
* as in Elasticsearch since 1.7, for new requests (an index keeps the mapping it has, and its documents): a `rank_features` value
  may hold nulls and come in a list of objects, and its names have no dots; `rank_feature` and `histogram` take one value in a document;
  a `flattened` field takes objects only; the length of a term of a `keyword` field is that of the normalized text; a dynamic
  template with an unknown type is refused when it is sent; `match_pattern: regex` fits the whole name; dates such as `2015/09/02`
  are found by the dynamic mapping; `null_value` has to fit the type; a field alias cannot go into a nested object it is not in;
* dynamic mapping as in ES (string → text + keyword(256), integer → long, fractional → float), `dynamic: false/strict`,
  `dynamic: runtime` is refused, for objects too; a field keeps its type and its analyzer once it is mapped (400, as in ES);
  `dynamic_templates` (`match`, `path_match`, `match_mapping_type`), with `{name}` and `{dynamic_type}` anywhere in them;
* a change of a mapping is refused as in ES when it makes an object of a field or a field of an object, or changes a
  parameter the index was made by (`index`, `store`, `doc_values`, `null_value`, `normalizer`, `format`, `similarity`,
  `index_options` …); `ignore_above`, `copy_to`, `ignore_malformed`, `coerce`, `meta`, `search_analyzer` may change, and
  one that is left out goes back to its default;
* a mapping of a request (a new index, `_mapping`, templates, `_rollover`) that asks for what is not carried out is refused with
  400 and `not supported by this server`: `enabled: false` and `subobjects: false` at the root, `script` of some fields (see below), a `completion` or
  `percolator` field that `_source` leaves out, and the setting `index.mode: logsdb`. A parameter a type of field, `_source` or
  `_routing` does not have is refused as in ES. Up to 1.5.0 all of these were taken and passed over: indices made then stay as they
  are. `_source.mode: synthetic` and `index.mapping.source.mode: synthetic` are taken, and the source is stored as it was sent;
  `subobjects: false` of an object is kept and printed, but a field cannot be both a value and an object (`a` and `a.b`),
  neither in a mapping nor in one document (400, as in ES);
* `script` and `on_script_error` of a field of the types `long`, `double`, `keyword`, `date`, `date_nanos`, `ip`, `boolean` and
  `geo_point`: the values are made when a document is written, are searched, sorted and aggregated as any others and are not in
  `_source`; `fields` runs the script again, as ES does. Such scripts may read one another. Refused: a script of a field in a nested
  object, of a multi-field and in a dynamic template (ES takes the last two, and then refuses each document that brings a value), of a
  `geo_shape`, in another language than `painless`, and a value that is no finite number. A script that reads a field which the same
  document brings for the first time finds it here; ES refuses the document;
* names of fields that ES refuses (empty, blank, `.`, `a..b`, and `_id`, `_source` and the like at the top) are refused in documents
  and in mappings. A name that ends with a dot (`a.`), which ES takes for `a`, is refused too. Up to 1.5.2 all of them were taken: what
  is stored stays, but a new document with such a name is refused unless the field is in the mapping already;
* `_source` with `enabled: false`, `includes` and `excludes`, and `index.mapping.source.mode: disabled`: documents are shown, highlighted,
  updated, reindexed and read by scripts as in ES, without what is left out; doc values and fields with `store: true` still have it.
  **What is left out goes from the disk with the first merge of a segment**, as in Elasticsearch, whose copies need it until then:
  mostly the texts, whose indexes are merged without them (200,000 articles of Wikipedia: 190 MB with their sources, 105 MB with
  `enabled: false`). `_forcemerge` brings it about where there is more than one segment. What is still read stays in the files: values of
  fields other than `text` (doc values print them as they were written), fields with `store: true`, strings that a `keyword` field holds
  too (not those over its `ignore_above`), and everything in an index with `index.sort`. So it is no way to keep a secret from whoever
  can read the files. Up to 1.5.2 nothing was removed; those indexes get smaller with their next merges. When `enabled` goes from `true` to `false`, the documents
  written before are hidden too, as in ES;
* `_routing.required: true`: a request for a document without a routing fails with `routing_missing_exception`, as in ES;
* settings: `number_of_shards`, `number_of_replicas`, `refresh_interval` (including `-1` and `null`), `max_result_window`,
  `mapping.total_fields.limit`, `index.sort.*`, `analysis` (custom analyzers, tokenizers, filters);
* a template with the pattern `*` does not apply to hidden indices, as in ES;
* index settings are checked by the list of those ES 9.5.7 has, in `PUT /{index}`, templates and `PUT _settings`: unknown,
  private and ill-typed ones are 400, and so are those an open index cannot change (`?reopen=true` allows the static ones,
  and so does a closed index; but not `analysis` and `similarity`). A setting that is taken and has no effect here is still possible. Not
  supported, 400: a `similarity` other than BM25 with its default parameters, `char_filter` of a normalizer;
* sharding: `_id` → shard via murmur3 as in ES 9.5.7; results do not depend on the number of shards where they do not
  in ES either (exact aggregations); where ES does depend (terms estimates with `shard_size`, BM25 from shard statistics) —
  the same dependence is reproduced.

## Snapshots

**The stored format is ryntar's own.** A repository written by Elasticsearch cannot be read by ryntar, nor the
other way round; do not point both at one location. Snapshots made on a single node can be restored in a cluster
and back (except data streams, see below), and those made by version 1.0.0 stay readable. Version 1.0.0 and
this one can use one repository at the same time: they respect each other's locks, and 1.0.0 restores the snapshots
of this version that have state `SUCCESS` (without data streams and global state, and as far as it can read the
segments: checked with `keyword`, `text` and numeric fields). How it works and what it
guarantees: `docs/adr/0043-snapshots.md`.
The keys of the kv module are in the global state of snapshots made since 1.3.0; servers before it do not know them,
and their `_cleanup` and deletions leave them where they are. A snapshot is not deleted while a node restores it.

| request | options that work | refused or different |
|---|---|---|
| `PUT/POST /_snapshot/{repo}` | `verify`; types `fs`, `gcs`, `s3`; settings `readonly`, `max_snapshot_bytes_per_sec` (40 MB by default), `max_restore_bytes_per_sec`, `location`, and those of S3 below; `compress` is kept and has no effect | `url`, `azure`, `hdfs`, `source`: unknown type; `chunk_size`, `max_number_of_snapshots`: refused; credentials in the settings: refused. An extension: `max_snapshots` keeps the last N |
| `GET /_snapshot/{repo}`, `DELETE`, `_verify`, `_cleanup` | `GET`: names, lists, wildcards, exclusions, `_all`; `DELETE`: a name or one pattern, as in Elasticsearch | |
| `POST /_snapshot/{repo}/_analyze` | `blob_count`, `concurrency`, `register_operation_count`, `read_node_count`, `early_read_node_count`, `max_blob_size`, `max_total_data_size`, `seed`, `rare_action_probability`, `rarely_abort_writes`, `check_overwrite_protection`, `timeout`, `detailed` | see [checks of a repository](#checks-of-a-repository) below |
| `POST /_snapshot/{repo}/_verify_integrity` | `verify_blob_contents`, `max_bytes_per_sec`, `max_failed_shard_snapshots`, the five `*_concurrency` | see there |
| `PUT/POST /_snapshot/{repo}/{snapshot}` | `wait_for_completion`, `indices` (with data streams), `ignore_unavailable`, `expand_wildcards`, `allow_no_indices`, `include_global_state`, `metadata`, `partial`, `feature_states: []` / `["none"]` | other `feature_states`: refused. In cluster mode the captured shards are refreshed |
| `GET /_snapshot/{repo}/{snapshot}` | names, lists, wildcards, exclusions, `_all`, `_current`, several repositories; `verbose`, `ignore_unavailable`, `index_names`, `index_details`, `include_repository`, `sort`, `order`, `size`, `offset`, `after`, `from_sort_value`, `slm_policy_filter`, `state` | `index_details` counts ryntar's files and segments |
| `_status` | `/_snapshot/_status`, `/_snapshot/{repo}/_status`, `/_snapshot/{repo}/{snapshot}/_status`, `ignore_unavailable` | files and sizes are those of ryntar's segments |
| `DELETE /_snapshot/{repo}/{snapshot}` | names, lists, wildcards; a running snapshot is aborted | |
| `_restore` | `wait_for_completion`, `indices`, `ignore_unavailable`, `allow_no_indices`, `rename_pattern`, `rename_replacement`, `include_aliases`, `include_global_state`, `partial`, `index_settings`, `ignore_index_settings` | `rename_pattern` with look-around or backreferences, changes of `index.sort.*` and `index.analysis.*`: refused. Data streams: refused in cluster mode. A closed index of the same number of shards is replaced, and is open then; it gets a new `uuid` |
| `_slm/policy` (`PUT`, `GET`, `DELETE`, `_execute`), `_slm/_execute_retention`, `_slm/stats`, `_slm/status`, `_slm/start`, `_slm/stop` | `schedule` (a cron expression in UTC or a time such as `1h`), `name` with date math, `repository`, `config`, `retention` (`expire_after`, `min_count`, `max_count`), `unhealthy_if_no_snapshot_within`; the settings `slm.minimum_interval`, `slm.retention_schedule`, `slm.retention_duration`, `slm.health.failed_snapshot_warn_threshold` | see [lifecycle policies](#snapshot-lifecycle-policies) below |
| `PUT /_snapshot/{repo}/{snapshot}/_clone/{target}` | `indices`, `ignore_unavailable`, `expand_wildcards`, `allow_no_indices` and the other options of indices | no file is copied; each of the two snapshots can be deleted without the other. The clone has the global state of its source, as in Elasticsearch |
| `_mount` | | refused |

* A restored index appears when all of it is there. Without `wait_for_completion` the answer is `accepted` after the
  request, the snapshot and the presence of every file are checked; until the copy is finished the index does not
  exist (Elasticsearch shows it at once, with shards that recover). If the copy fails nothing appears, and the
  reason is in the server's log; with `wait_for_completion=true` it is the answer.
* A restored index keeps its `provided_name`, and index settings Elasticsearch does not have (`index.nosuch` in
  `index_settings`) are kept as `archived.index.nosuch`. The server tells them by the first part of the name: an
  unknown setting inside a known group (`index.merge.nosuch`) stays as it is.
* The indices of a restore are taken and named in the order of Elasticsearch. The indices of a snapshot are listed by
  name, and `metadata` is returned in the order it was sent: in Elasticsearch both orders differ from one
  process to the next.
* `include_global_state` covers the persistent cluster settings, index and component templates, legacy templates,
  ingest pipelines, ILM policies, SLM policies, enrich policies and stored scripts. A restore puts each of the last five in the place
  of all there are: those the snapshot does not have are deleted.
* A snapshot that is being restored cannot be deleted (503); retention leaves it for the next run.
* An index that is being copied cannot be deleted (`snapshot_in_progress_exception`) unless the snapshot has
  `partial: true`, as in Elasticsearch.
* A shard whose files cannot be read makes the snapshot `PARTIAL` and is listed under `failures`; one that cannot be captured at
  all ends the snapshot, unless the request has `partial: true`.
* A snapshot made in the background that fails before its end leaves no trace but a line in the server's log: it is not
  listed as `FAILED`.
* A node makes at most 100 snapshots at once; one more is refused (503 `concurrent_snapshot_execution_exception`).
* A server knows of the restores of its own cluster only: another one that shares the repository can delete a snapshot while
  it is being restored, and the restore fails then.
* A snapshot whose segments have a format newer than the server reads is refused before anything is copied (told since 1.7).
* A server that is shut down gives up the snapshots and restores it is making, without waiting for them.
* Servers that share a repository need clocks that agree to within a few minutes.

S3 settings: `bucket`, `base_path`, `client`, `endpoint`, `region`, `path_style_access`, `buffer_size` (the part of
a multipart upload, 5–64 MB, 8 MB by default), `server_side_encryption`, `storage_class`, `canned_acl`. Differences:
`endpoint`, `region` and `path_style_access` may be given in the repository and not only for the client (an endpoint
has to be allowed, see `docs/security.md`); `path_style_access` is true by default for endpoints that are not
Amazon's. The service must support conditional writes (`If-None-Match: *`), which the verification checks. Not
supported: credentials from instance metadata or a web identity, a certificate authority of one's own.

### Checks of a repository

Both can be cancelled as tasks (`cluster:admin/repository/analyze`, `cluster:admin/repository/verify_integrity`).

* `_analyze` writes under `temp-analysis-…` in the repository and deletes it at the end, also after a failure, a timeout or
  a cancellation; what a server leaves that is killed meanwhile has to be deleted by hand, as in Elasticsearch. It checks
  what ryntar needs: whole and ranged reads on every node, reads during a write, overwriting, writes that are broken off,
  lengths, lists, deletes, and objects that only one of many writers may create (its locks are made of them, so the
  operations on registers are that here). Copying of objects inside the storage is not checked: ryntar does not use it.
* At most 16 objects are worked on at the same time, whatever `concurrency` is; `register_operation_count` may be 100,000
  at most; an analysis that could fill more than nine tenths of what is free on the disk of an `fs` repository is refused.
  In a cluster, nodes of versions before 1.7 take no part.
* The same `seed` gives other objects than in Elasticsearch. An error has no `suppressed` ones.
* `_verify_integrity` changes nothing and holds no lock. The files are those of ryntar: `blob_name` is the whole name in the
  repository, a file is never in parts, and there is no `metadata_blob`. Files of the kv module are checked as well; they
  have no `index`. `generation` is the number of snapshots there were, and `final_repository_generation` that number and the
  changes seen meanwhile (Elasticsearch counts all changes the repository ever had). A `repository.json` that cannot be read
  is a finding too (`failed to load repository data`). The first 100,000 findings are listed, the others only counted.
* Without `verify_blob_contents=true` only the descriptions, the presence and the lengths of the files are checked, as in
  Elasticsearch.

### Snapshot lifecycle policies

Policies, answers and errors were compared with Elasticsearch 9.5.7 (209 requests, 153 cron expressions, and what its
retention left in 10 repositories). In a cluster the leader makes the snapshots. What is different:

* The retention deletes only snapshots that the server itself has marked as made by this policy of this cluster.
  Elasticsearch goes by `metadata.policy` alone: there a snapshot that somebody made with this field counts as one of the
  policy, and so does one of another cluster that has the same repository. Here both stay, and do not count. So do the
  snapshots that Elasticsearch has made.
* A time that passed less than ten minutes ago while no server could make the snapshot (the master changed, a single
  server was started again) is made up for, once. Elasticsearch leaves it out. Each time has one snapshot at most.
* A snapshot that ended with its server counts as a failure; whether it was finished after all is looked up in the
  repository.
* `15W` in a cron expression is the weekday nearest to the 15th, as the documentation of Elasticsearch says; 9.5.7 itself
  finds no time for most of them. Letters behind a value (`5x`) are refused, Elasticsearch does not read them.
* There is no history index: `slm.history_index_enabled` can only be `false`.
* A restore with `include_global_state` brings the policies back, without what they had done.
* A policy is refused until every master of a cluster is of version 1.7.

## Visibility and refresh

A write goes to the shard buffer; `refresh` (explicit, `?refresh=true|wait_for`, background per `refresh_interval`, default
1 s) atomically publishes a new snapshot. GET by `_id` is realtime (sees the buffer); search sees only what is published.
A buffer larger than 48 MB is flushed into an unpublished segment (visibility does not change).

## Merging

Segments are merged in the background by a tiered policy modelled on Lucene's `TieredMergePolicy`, with sizes
counted in live rows: 10 segments per tier, tiers 10 times apart, segments under 10,000 rows treated as that
size, no merged segment above 10,000,000 live rows, deleted rows reclaimed once they exceed 20% of a shard. Two
shards are merged at a time per node with two merges each, a single one with four, and fewer when memory is
short. `index.merge.*` settings are not read; `RYNTAR_BACKGROUND_MERGE=false` turns
the merger off. `_forcemerge` works as before. The segment layout therefore differs from Elasticsearch's, as
it does between two Elasticsearch nodes.

## Queries

`match_all`, `match_none`, `bool` (must / filter / should / must_not / `minimum_should_match`), `term`, `terms`,
`range` (numbers, keywords, dates, `gt/gte/lt/lte`), `exists`, `ids`, `prefix`, `wildcard`, `regexp`, `fuzzy`
(the last four with `case_insensitive` where Elasticsearch has it; constant score for the pattern queries),
all of these on `_id` too (`range` and `prefix` on `_id` are an error, as in ES), `constant_score`, `dis_max`, `match`
(operator, `minimum_should_match`, `fuzziness` AUTO / AUTO:l,h / 0..2, `prefix_length`, `max_expansions`, analyzer, synonyms),
`match_phrase` (slop), `match_phrase_prefix` (`slop`, `max_expansions`), `match_bool_prefix`, `multi_match` (`best_fields`, `most_fields`, `phrase`, `bool_prefix`,
`phrase_prefix`, `cross_fields`, `tie_breaker`, `minimum_should_match`, `slop`, `analyzer`, `^boost`, field
wildcards), `combined_fields`, `geo_bounding_box` (corners as two opposite points, four edges or WKT `BBOX`),
`geo_distance` (`distance` with units, `distance_type` arc / plane), `geo_shape` on shape and point fields
(`intersects`, `disjoint`, `within`, `contains`; envelope / polygon / point; `indexed_shape`; a `circle` with a
`radius` on point fields only), `geo_polygon`, `geo_grid` (`geohash`, `geotile` and `geohex` cells; H3 through the `h3o` crate). A `geo_shape` `shape` may be
given as a WKT string, with a third coordinate (left out) and with rings that are not closed (the index closes those only with
`coerce: true`).
A point is accepted as `{lat, lon}`, `[lon, lat]`, `"lat,lon"`, a geohash, WKT `POINT` or GeoJSON. A point beyond the
globe is refused by `geo_distance` and `geo_bounding_box`, as `validation_method` says (`STRICT`, `COERCE`,
`IGNORE_MALFORMED`), and an `envelope` beyond it by `geo_shape`; what lies on an edge of a box is inside.

An option a query does not know is refused, and one of the wrong kind too; numbers and booleans may be written as text.

Compound and scoring queries: `boosting`, `function_score` (`weight`, `field_value_factor` with every modifier,
`script_score`, `random_score`, decay `gauss` / `exp` / `linear` over numbers, dates and points (`multi_value_mode` `min` / `max` / `avg` /
`sum` / `median` over the distances of every value); per-function
`filter`; `score_mode`, `boost_mode`, `max_boost`, `min_score`), `script_score` (`min_score`), `script`,
`distance_feature` (dates and points), `pinned` (`ids` / `docs`), `terms_set` (`minimum_should_match_field`,
`_script`, or a constant), `more_like_this` (texts, artificial documents and stored documents; all the term
selection parameters), `wrapper`, `terms` lookup (`index`, `id`, `path`). `term` takes `case_insensitive`; `match`
and `multi_match` take `lenient` and `zero_terms_query`. A query with a `_name` is reported in the
`matched_queries` of the hits it matches.

Positional queries: `span_term`, `span_near`, `span_or`, `span_not` (`pre`, `post`, `dist`), `span_first`,
`span_containing`, `span_within`, `span_multi` (over `prefix`, `wildcard`, `regexp`), and `intervals` (`match`,
`prefix`, `wildcard`, `regexp`, `all_of`, `any_of` with `max_gaps`, `ordered` and the filters `containing`,
`contained_by`, `not_containing`, `not_contained_by`, `overlapping`, `not_overlapping`, `before`, `after`).

Search: `from`, `size`, `sort` (field asc/desc, `missing`, `mode` min / max / sum / avg / median, `_doc`,
`_shard_doc` (added to every sort of a search in a point in time), `_score` (alone and descending it is no sort: the
hits have scores and no sort values), `_geo_distance` with `unit` / `mode` / `distance_type` / `ignore_unmapped`, `_script` of
type number or string, multiple keys),
`_source` (true/false/includes/excludes; masks reach into arrays of objects; a `*` in includes stands for part of one name, `**` for any names, and with a `*` in excludes, in nested hits, in updates and beside `fields` a `*` goes over dots, all as in ES), `track_total_hits` (bool/number), `track_scores`, `search_after` (values of another JSON type are converted to the
sort field's type),
`post_filter`, `highlight` (unified: `fields`, at most 4096 of them, `pre_tags`/`post_tags`, `tags_schema`, `encoder`, `fragment_size`,
`number_of_fragments`, `no_match_size`, `order`, `highlight_query`, `require_field_match`, `max_analyzed_offset` and the index setting of
that name, `boundary_scanner` `sentence` and `word`; an unknown option is refused; `boundary_chars`, `boundary_max_scan`,
`boundary_scanner_locale`, `fragmenter`, `phrase_limit`, `fragment_offset`, `options` and `highlight_filter` are taken without effect, as
the unified highlighter does; it ends with the `timeout` of the search, after 10 s at the least, with 429),
`min_score` (applies to hits, the total and aggregations), `terminate_after` (`terminated_early` in the response),
`timeout` (checked between segments and within long work; `timed_out: true` with the partial result), `explain` (`_explanation` with the
BM25 breakdown of term scores in Lucene's wording; other queries are explained by their score and description),
`fields` and `docvalue_fields` (patterns, date, number and geometry `format`; values are read from `_source`, go through
the parsing of the field — date formats, normalizer, scaling, `copy_to` — and are presented by the mapped type), `stored_fields` (`_none_`, or a list of names and patterns: `_source` and fields with `store: true`), `script_fields`, `collapse` (keyword and
numeric fields, and beyond Elasticsearch `constant_keyword` and `wildcard`; a row with several values fails the request; `inner_hits` with a second
`collapse`, not on runtime fields), `rescore` (query rescorer: `window_size`, weights, `score_mode`), `indices_boost`,
`profile` (one entry per shard with the query-phase time; no per-clause breakdown; with a `knn` section also `dfs.knn` per clause), `stats` and `ext` (accepted).
The `knn` section: see "Vectors and kNN search". `runtime_mappings`: see `docs/stopped-tasks.md`. `suggest`: `completion`, `term`, `phrase` (see `docs/stopped-tasks.md`). A `completion` field of nested objects is not supported; options obey the filter of the alias that is searched (ES shows those of the whole index). Not supported: the highlighter types `plain` and `fvh`, `matched_fields` of other fields.
A request that some shards refuse (a field their index does not map, or maps as something else) gives the hits of the others, with
`_shards.failures`; it is an error when all shards fail, or with `allow_partial_search_results=false`.

Dates in `range`: date math (`now-1d/d`, `2026-01-01||+1M/M`; units `y M w d h H m s`), `format` (named formats
and Java-style patterns, `||`-separated), `time_zone` (what Java's `ZoneId.of` takes: offsets such as `+3`, `+03:00` and `UTC+3`, and IANA names such as `Europe/Berlin` in
their exact case, with daylight saving). Incomplete dates and each `/unit` round down
for `gte` / `lt` and up to the last millisecond for `gt` / `lte`, as in Elasticsearch: a month or a day that is not
given is the first one, so `lte: 2020` ends with the first of January and `lte: 2020||/y` with the year. `term`,
`terms` and `match` on a date find all of what is named (`2020-05-05` is the whole day). A `date_nanos` field reads them
the same way; ES refuses a date with an hour and no minutes there. A request that mentions
`now` is never served from the request cache.

`regexp` takes the Lucene syntax (anchored; `. ? + * | ( ) [ ] { }`, `"quoted"`, `@`, `#`, `\d \w \s`); the
optional operators `~` (complement), `&` (intersection) and `<n-m>` (interval) are rejected. Patterns are limited
to 1000 characters (`index.max_regex_length`). A pattern whose automaton takes more work than `max_determinized_states`
(10,000) allows is refused, as in ES; the text of the error does not count its states. A `lenient` `query_string` finds
nothing for a broken pattern.

`query_string`: boolean operators (`AND OR NOT && || !`, `+ -`) combined by Lucene's clause rule, `field:value`,
`field:(group)`, field patterns, phrases with `~slop`, wildcards, `/regex/`, `term~N`, ranges (`[a TO b]`,
`{a TO b}`, `field:>=10`; spaces may follow the colon), `^boost`, `_exists_:field`, escaping; parameters `default_field`, `fields` (with boosts),
`default_operator`, `analyzer`, `quote_analyzer`, `quote_field_suffix`, `lenient`, `minimum_should_match`,
`tie_breaker`, `type` (`best_fields`, `most_fields`, `phrase`), `phrase_slop`, `fuzziness`, `fuzzy_prefix_length`,
`fuzzy_max_expansions`, `fuzzy_transpositions`, `allow_leading_wildcard`, `escape`, `time_zone`, `boost`; an unknown
one is refused. Without a default field a word is searched in every field it can be a value of; a pattern of some
fields (`price*`) is an error for a value that one of them cannot hold, unless the query is `lenient`. A word the
analyzer drops is no clause. A syntax error is 400 `query_shard_exception`. `analyze_wildcard`, `rewrite` and
`fuzzy_rewrite` (a name there is) are taken and change nothing. The same holds for `rewrite` of `prefix`, `wildcard`,
`regexp`: every word that fits is looked for, where the `top_terms_N` ways of ES keep the best `N` words and find fewer
documents, and the score is the constant one, where `scoring_boolean` and the `top_terms` ways count the words. A `fuzzy`
query has the constant score with the `constant_score` ways, and its own with all others. In a `query_string` the words of a pattern are lower-cased (text) or go through the
normalizer (keyword), they are not analyzed.

`kql`: the language of Kibana's search box (`field:value`, `field:(a or b)`, ranges, `*`, `nested:{ .. }`, names with
patterns), with `case_insensitive`, `time_zone`, `default_field`, `boost`; `and` and `or` bind alike, as there. A syntax
error is 400 `query_shard_exception`.

`simple_query_string`: `+ | -`, `"phrase"`, `prefix*`, `( )`, `term~N`, `"phrase"~N`, read as Lucene's
`SimpleQueryParser` reads them; `fields`, `default_operator`, `analyzer`, `flags`, `lenient`, `minimum_should_match`,
`quote_field_suffix`, `fuzzy_prefix_length`, `fuzzy_max_expansions`, `fuzzy_transpositions`, `boost`; never a syntax
error. Groups nest up to 256 levels.

`has_child`, `has_parent`, `parent_id` (over a `join` field), `percolate` (over a `percolator` field) and
`rank_feature` are served.

* A `join` holds within an index: parents and children of other indices do not meet. An index without the `join` or
  `percolator` field a query or an aggregation names has no hits, where ES reports its shards as failed. `parent_id` scores
  by the children alone (in ES the parent's own document counts as one of them). A `has_child`
  or `has_parent` whose inner query matches more than 10,000 documents is refused.
* A stored query with a `more_like_this` of documents (`like` or `unlike` with an `_id`) is refused when it is
  stored.
* `percolate` reads the document as each index maps it. `boost` of the query has no effect, as in ES.

Not supported — a "not supported" error: `field_masking_span`, `span_multi` over `fuzzy`, intervals `fuzzy`
and `use_field`; `query_string` types `cross_fields`, `phrase_prefix`, `bool_prefix`;
`text_expansion`, `shape`; `inference_id` of a `sparse_vector` query (this server runs no models).

`sparse_vector` over a `sparse_vector` field: the sum of the products of the weights, as ES scores it; `prune` and
`pruning_config` (also by the defaults of `index_options`). The field has no doc values: sorts and aggregations on it
are refused as in ES.

`rule` (query rules): the `organic` query with the documents of the matching rules pinned on top or excluded, see
"Query rules, search applications, templates".

Where scores differ from Elasticsearch by construction: `combined_fields` finds the same documents but does not
blend term statistics across fields (BM25F), nor does `cross_fields` over fields of different analyzers or types
(over text fields of one analyzer it blends the document frequencies of each word as Elasticsearch does); `random_score` is a hash of the seed and the
document id, so the order is repeatable but not the one Elasticsearch produces.

Limits (ES defaults): 4096 clauses per query (`indices.query.bool.max_clause_count`), nesting depth 30
(`indices.query.bool.max_nested_depth`), 65536 values in `terms` (`index.max_terms_count`).

## Nested

Every object of a `nested` array is indexed on its own, so a query can require several conditions of the same
object. The objects of a segment live in tables next to it, one per nested path (their own columns, text
indices and `_source`, plus the row of the document — and of the enclosing object — of every object); the
documents themselves hold no value of a nested field. An index without nested fields has no table and is
unaffected. Compared with Elasticsearch 9.5.7 on one and three shards, with several segments, after updates and
deletes, after a force merge and after a restart (`scripts/bench_nested.py` measures it).

* Mapping: `type: nested` with `properties`, `include_in_parent`, `include_in_root` (the fields are indexed
  with the enclosing object or the document too, level by level as in Elasticsearch), `dynamic` (`true`,
  `false`, `strict`), `enabled: false`; nested inside nested; a dynamic template may map an object as nested.
  `index.mapping.nested_fields.limit` (100), `index.mapping.nested_parents.limit` (50) and `index.mapping.nested_objects.limit` (10000) with the ES errors.
  An object cannot become nested or the reverse, `include_in_parent` / `include_in_root` cannot change, and a
  `copy_to` may only go to the same nested object or to an enclosing level — refused as in ES.
* Documents: an array of objects, a single object, `null` and empty arrays; `_source` is untouched. Updates,
  deletes, `_update_by_query`, `_delete_by_query` and merges keep the objects with their document.
* At the document level a nested field has no value: `term`, `match`, `exists`, `query_string`, aggregations,
  `docvalue_fields` and scripts see nothing (unless `include_in_parent` / `include_in_root` put the values
  there), and a sort by it needs the `nested` context — all as in ES.
* The `nested` query: `path`, `query`, `score_mode` (`avg`, `sum`, `min`, `max`, `none`; scores are summed in
  double precision per document as Lucene's block join does), `boost`, `ignore_unmapped`, `_name`; nested inside
  nested, and a deeper path directly (`items.parts` from the document); any query inside, including `bool` with
  `must_not`, `exists` on the path, `ids`, `query_string`, `function_score`, `script_score`. BM25 statistics of a
  nested field are those of the nested objects of the shard (and of the documents too when the field is
  included in them), as Lucene computes them over its nested documents.
* `inner_hits`: default name (the path) and `name`, `from`, `size` (window up to 100), `sort`, `_source`
  (patterns are full paths, the result is the object), `fields` (grouped by object), `docvalue_fields`,
  `highlight`, `explain`, `version`, `script_fields`, `stored_fields`, `track_scores`; `_nested` with the
  field and offset of every level; `inner_hits` of a nested query inside the inner query; named queries of the
  inner query in the `matched_queries` of the inner hits.
* Sorting: `{"field": {"order", "mode", "missing", "nested": {"path", "filter", "max_children", "nested": {...}}}}`
  with the modes `min`, `max`, `sum`, `avg` (`median` is refused, as in ES).
* Aggregations: `nested` and `reverse_nested` (with and without `path`), with any aggregation inside; `top_hits`
  inside `nested` returns the objects with their `_nested` position.
* `fields` returns nested fields grouped by object under the outermost nested path, as ES does; highlighting
  works through a nested query; `collapse` on a nested field groups every document under `null`, as in ES.

Differences and what is refused:

* A `nested` query, aggregation or sort whose path does not lie inside the nested path it is used in (a
  sibling path, or an enclosing one) is refused with 400. Elasticsearch runs it: Lucene pairs such objects with
  whatever enclosing object follows them in the index, which depends on the order of the fields in `_source`.
* `_explanation` of a nested query has the Lucene wording, but the object numbers and ranges in it are rows of
  this server's tables, not Lucene document numbers (also inside `explain` of documents of an index with nested
  fields: Elasticsearch counts the nested objects in its document numbers).
* `dense_vector` inside a nested object: see "Vectors and kNN search".
* Refused with a clear error: `dynamic:
  runtime` on a nested object, `collapse` inside `inner_hits`, `max_children` of a nested sort that has
  further levels, `nested` in `_geo_distance` and `_script` sorts, and a nested sort on `geo_point` or
  `geo_shape` fields.
* Cluster mode: the tables are part of the segment files that are published and installed, and the per-shard
  results travel as before, but this has not been run against a multi-node cluster.

## Vectors and kNN search

**kNN search is approximate, as in Elasticsearch.** The vectors of a field in a segment have an HNSW graph
(`m`, `ef_construction` of `index_options`), which a query searches with `num_candidates` candidates, built on the int8
form of float vectors; the vectors found are then scored exactly, on the values as they were given. It may miss a
nearer vector: raise `num_candidates` to miss fewer. The graph is another one than that of Elasticsearch, so the two may
miss different vectors; where neither misses any, they return the same documents with the same scores. A search is
exact, every vector that passes the filter scored,

* for the `flat` index types and for a field with `index: false` in a script;
* in segments with fewer than 4096 vectors of the field;
* when the filter leaves few vectors: at most four times `num_candidates`, or less than a hundredth of the segment.

Segments with at most twenty times as many vectors as there are candidates, and those whose graph is not built yet, are
scanned on the int8 form (float vectors from 32 dimensions on), and the best of them scored exactly.

* Mapping: `dense_vector` with `dims` (1–4096; set by the first document when left out), `element_type`
  `float`, `byte`, `bit` (dims a multiple of 8, up to 32768), `index`, `similarity` (`cosine` by default,
  `dot_product`, `l2_norm`, `max_inner_product`; `l2_norm` only for bits), `index_options` (`hnsw`,
  `int8_hnsw`, `int4_hnsw`, `bbq_hnsw`, `flat`, `int8_flat`, `int4_flat`, `bbq_flat`, `bbq_disk` with `m`,
  `ef_construction`, `confidence_interval`, `rescore_vector`, `on_disk_rescore` — checked and printed as ES does; of these `m`, `ef_construction` and whether the type is a `flat` one change the search), `meta`. `_mapping` prints the defaults ES
  fills in (`int8_hnsw` below 384 dimensions, `bbq_hnsw` from 384, once the dimensions are known). The
  parameter errors are those of ES; a vector field cannot be redefined differently.
* Documents: an array of numbers; a base64 string of big-endian floats (4 or 2 bytes per dimension) for float
  vectors; a hexadecimal or base64 string for byte and bit vectors (read as ES reads them: base64 when it
  gives the expected length); `null`. Validation as in ES: dimensions, infinite values, zero length for
  `cosine`, unit length for `dot_product` (squared length within 0.001 of 1), integers in [-128, 127], one
  vector per field per document.
* `_source`: as in ES 9.5.7, vectors are left out unless the request asks (`_source.exclude_vectors: false`,
  `_source_exclude_vectors=false`, or an include pattern matching the field) or the index is created with
  `index.mapping.exclude_source_vectors: false`. An indexed vector is then printed as ES reads it back from
  its index: floats in single precision, a `cosine` vector as its normalised form times its length (the last
  digit may differ from what was written, exactly as in ES), bytes as integers; a vector that is not indexed
  as it was written. The same in `fields`, top hits, `GET`, `_mget`, `_source`; `docvalue_fields` prints the
  decoded vector as one value. The stored `_source` itself is kept whole (updates, `ctx._source` see it).
* The `knn` section of `_search` (an object or an array): `field`, `query_vector` (numbers, or hex for
  bytes and bits), `k` (default `size`), `num_candidates`, `filter`, `similarity`, `boost`, `_name`,
  `rescore_vector` (accepted: the vectors found are scored exactly already), `inner_hits` (of a vector in
  nested objects). The nearest `k` of all shards join the documents of `query`, scores added;
  paging, sorting, `post_filter`, `min_score`, aggregations, `collapse`, `rescore`, highlighting, `explain`
  and scroll work on the combined result. Such a search scores text queries with the statistics of all
  shards of the index, as ES does (it runs them as `dfs_query_then_fetch`). Retrievers `knn` and `standard`
  (`query`, `filter`) are read as the request they stand for; `rrf`, `linear`, `rescorer`,
  `text_similarity_reranker` and `random_reranker` rank the lists of the retrievers inside them, which may be such retrievers, too.
  `rrf` and `linear` take `query` with `fields` in the place of `retrievers`. Compared with Elasticsearch 9.5.7 with 470 requests on
  2027-01-01. What differs: in cluster mode these retrievers are refused, `explain` describes the score as that of a found
  document and not how it was made, and the place in the request that an error names is that of the outer key.
* Vectors in `nested` objects: every object has its own. `k` counts the enclosing documents, each found and scored by
  its nearest object, in the `knn` section and in a `knn` query inside a `nested` query; a `knn` query outside of it
  matches nothing, as in ES. A `filter` applies to the objects when it is about their fields, otherwise to the
  documents. `inner_hits` lists all objects of a hit, scored. When the filter itself is a `nested` query, ES gives
  misplaced objects in these `inner_hits`; here they are the objects of the hit.
* The `knn` query (anywhere in the query DSL): the nearest `k` of each shard (default: `size`, at most
  `num_candidates`), `filter`, `similarity`, `boost`, `_name`. For the `flat` index types it matches every
  vector that passes the filter and the similarity, as in ES.
* Scores as Lucene computes them, in single precision: `cosine` and float `dot_product` `(1 + s) / 2`,
  `l2_norm` `1 / (1 + d²)`, `max_inner_product` `s + 1` or `1 / (1 − s)` for negative `s`, byte
  `dot_product` `0.5 + s / (32768 · dims)`, bits `(dims − hamming) / dims`. A `similarity` limit is in the
  terms of the similarity (cosine, dot product, distance; bit differences for bits).
* Scripts: `cosineSimilarity`, `dotProduct`, `l1norm`, `l2norm`, `hamming` of a list (or hex string)
  parameter and a field name, in score scripts only (as in ES); `doc['f'].magnitude`,
  `doc['f'].vectorValue[i]`, `doc['f'].size()`.
* `exists` works; `term`, `terms`, `range`, the `match` family, `prefix` / `wildcard` / `regexp` / `fuzzy`,
  sorting, `collapse`, `index.sort` and every aggregation refuse a vector field with the ES error.
* Storage: the vectors of a segment are in its `.vec` file (per field one contiguous array, `cosine` vectors
  normalised with their lengths), listed in the segment meta; the file follows the segment through flush,
  merge, restart, and is uploaded and downloaded with it in cluster mode (replication, snapshots).

Differences from Elasticsearch:

* a graph of float vectors is built and searched on their int8 form, from 32 dimensions on; below, on the floats;
* scores agree to about 1e-7 relative, not always to the last bit (the order of float additions differs);
  documents with equal scores come in this server's document order;
* a field with a quantised index type (the default `int8_hnsw` / `bbq_hnsw`, `int4_*`, `bbq_*`) is scored
  from the full vectors here; ES scores from the quantised ones unless it rescores, so its scores for such a
  field differ in the third or fourth digit;
* **cluster mode**: the `knn` section of a search works (each clause finds its `k` nearest documents over all
  shards first), also with `profile`; the dimensions a first document gives a field without `dims` are recorded per node and not
  published in the cluster mapping;
* not supported (refused): `element_type: bfloat16`, `copy_to` on a vector field,
  `query_vector_builder`, the retrievers `pinned`, `rule` and
  `diversify`, `inner_hits` of a `knn` section in cluster mode, loops over `vectorValue` and the other methods of
  `doc['f']` in scripts, a change of `index_options` by a mapping update (ES allows some);
* a search over several indices with a `knn` section takes term statistics per index, ES over all of them;
* a decimal that lies exactly between two floats is rounded through double precision.

## Aggregations

`terms` (`size`, `shard_size`, `order` by `_count`/`_key`/sub-metric, `min_doc_count` — with `0`, every term of
the shard gets a bucket, as in ES —, `missing`, `include` /
`exclude` as a regular expression, a list of values or a partition, by `_index`),
`sum`, `min`, `max`, `avg`, `value_count`, `stats`, `extended_stats` (`sigma`), `cardinality`
(`precision_threshold`, `missing`; HyperLogLog++ with the linear counting and the bias correction of ES: the same
value as ES at every precision), `percentiles` (`percents`, `keyed`, `tdigest.compression`),
`percentile_ranks`, `missing`, `histogram` (`order`, `offset`, `extended_bounds`, `hard_bounds`, `missing`), `date_histogram` (`fixed_interval`, `calendar_interval` minute…year,
`time_zone` — offsets and IANA names with daylight saving, `format`, `extended_bounds`, `keyed`, `order`,
`hard_bounds`, `offset`, `missing`), `range`
(`keyed`, `missing`), `date_range` (date math, `format`, `time_zone`, `missing`), `ip_range` (`from` / `to`, `mask`, `key`, `keyed`,
`missing`), `ip_prefix` (`prefix_length`, `is_ipv6`, `append_prefix_length`, `keyed`, `min_doc_count`,
`missing`), `composite` (sources `terms`, `histogram`,
`date_histogram`, `geotile_grid`; `size`, `after`, `order`, `missing_bucket`, `missing_order`; a source over an array gives a bucket per value),
`multi_terms` (`size`, `shard_size`, `min_doc_count`, `missing`, `format`, `show_term_doc_count_error`, `order` by `_count` / `_key` / sub-metric; a
bucket per combination of the values of arrays), `filter`, `filters`, `global`, `top_hits` (`size`, `from`,
`sort` — every sort a search takes —, `_source`, `docvalue_fields`, `fields`, `script_fields`, `version`,
`seq_no_primary_term`, `max_score`), `median_absolute_deviation`, `boxplot`, `weighted_avg` (`missing`), `geo_bounds`
(`wrap_longitude`), `geo_centroid`, `nested` and `reverse_nested` (see "Nested"), nested aggregations.
Also `adjacency_matrix`, `variable_width_histogram`, `random_sampler`, `time_series` and, as pipeline aggregations,
`cumulative_cardinality` and `moving_percentiles`; `gap_policy` may be `keep_values`.

Pipeline aggregations: `bucket_script`, `bucket_sort` (`sort`, `from`, `size`, `gap_policy`), `bucket_selector`,
`cumulative_sum`, `derivative` (`unit`), `serial_diff` (`lag`), `moving_fn` (`window`, `shift`; the predefined
functions `MovingFunctions.max`, `min`, `sum`, `unweightedAvg`, `linearWeightedAvg`, `stdDev`, `ewma`),
`normalize` (every method), and the sibling ones — `avg_bucket`, `max_bucket`, `min_bucket`, `sum_bucket`,
`stats_bucket`, `extended_stats_bucket`, `percentiles_bucket` — with `buckets_path` through single-bucket
aggregations (`agg>filter>metric`) and `gap_policy` skip / insert_zeros.
At most 65536 buckets per response (`search.max_buckets`); `top_hits` window up to 100
(`index.max_inner_result_window`). Buckets can be ordered by any metric, including `percentiles[99]` and
`extended_stats.variance`.

Percentiles follow the Elasticsearch default digest: up to 2000 values per bucket (20 × compression) the result
is exact — linear interpolation between the two closest ranks; beyond that a t-digest (scale function k2) of
bounded size, whose answers are approximate and, as in Elasticsearch, not bit-identical between runs with a
different shard layout.

Sums (`sum`, `avg`, `stats`, `extended_stats`, `weighted_avg`, `t_test`, `rate`, `geo_centroid`) are added as
Elasticsearch adds them: one compensated sum per shard over its rows in order, then the plain results of the
shards in the order Elasticsearch reduces them. The last digit can still differ when the rows lie differently in the two stores (that of the value of a `t_test`, which comes out of series, anywhere), and
where Elasticsearch searches a shard in several slices at once (two or more large segments, more than 50,000
rows to a slice): it then reduces the slices first, which rounds once more and lists sibling aggregations in
the order of a Java hash map. The slices depend on the merges, the processors and the load of the node, so
Elasticsearch itself answers differently from one node to the next; this server always answers as a shard
searched in one slice, which is also what a shard merged to one segment gives.

Dates in aggregation responses (`key_as_string`, `from_as_string`, `value_as_string`, the keys of a
`multi_terms`) are printed by the `format` of the aggregation, else by the format of the field's mapping; the
bounds of a `date_range` without a `format` are read by the format of the field. An unknown pattern letter in a
`format` is refused as in ES. An `order` naming a sub-aggregation that does not exist, or a multi-value metric
without a metric name, fails with `invalid_path`.

Added on 2026-12-03 and compared with the reference request by request: `rare_terms`, `top_metrics`, `sampler`,
`diversified_sampler`, `significant_terms` (all heuristics but `script_heuristic`), `auto_date_histogram`, `geo_distance` (`origin`,
`unit`, `distance_type`, `keyed`, keyed ranges), `geohash_grid` (`precision` as a length or as a distance) and
`geotile_grid` (both with `size`, `shard_size`, `bounds`). The geo aggregations read the points as the
reference's doc values hold them (Lucene's 32-bit lattice). Differences: `auto_date_histogram` with
`minimum_interval: year` answers where the reference fails with a 500; the geo grids take no `missing`;
`bounds` of a geo grid without one of their corners, and with `top` below `bottom`, are refused; a range of `geo_distance` may have
a text and a number for its ends (a null pointer in Elasticsearch);
a point that lies within a rounding error of a tile edge may fall into the neighbouring tile
of a `geotile_grid` (the reference computes the tile row with its own approximation of the cosine).

`string_stats` (with `missing` and `show_distribution`), `matrix_stats` (`fields`, `missing`, `mode`) and `rate`
(a field's `sum` or `value_count`, or the document count, in a `date_histogram` with any `unit`) answer as the
reference does, to the bit, including its errors for the invalid unit and interval combinations. One known
difference: a `string_stats` distribution counts UTF-16 units, as the reference does, but a lone surrogate (half
of an emoji) is printed as U+FFFD, and two such halves share that one key.

`significant_text` reads the text of every document of the bucket from `_source` (the field, or
`source_fields`), analyzes it with the field's analyzer and takes each term once per document; the background
frequencies are the document frequencies of the field's index. Its `filter_duplicate_text: true` and
`background_filter` are refused.

Scripts (`{"source", "lang", "params"}`, a string, or the `id` of a stored one) in place of a `field`, or with one (the
script gets each of its values as `_value`), are taken by every aggregation where the reference takes them: `terms`,
`rare_terms`, `multi_terms`, `composite` sources, `histogram`, `date_histogram`, `range`, `date_range`, `missing`,
`diversified_sampler`, the metrics from `min` to `median_absolute_deviation`, `string_stats`, `rate`, `weighted_avg`
and `t_test`; `value_type` too. `scripted_metric` keeps lists, maps, sets and the `keySet()` of a map as its state, and an array as a list; a
`BigInteger` or a `Date` in it is refused. The answers and errors to some
500 requests were compared (`testdata/es_recorded_agg_scripts.jsonl`); see "Painless" for what a script may do. Different: `_score` in the script of an aggregation under one that collects its
documents afterwards (`sampler` and others) is refused; `value_type: ip`, a script over an `ip` field and maps whose
keys are numbers in the answer of a `scripted_metric` are answered, where the reference drops the connection.

Refused with a clear error (400 `not supported by this server`): the `hdr` percentile
method, and in a `top_hits`: `highlight`,
`explain`, `track_scores`, and `fields` / `docvalue_fields` for hits that are nested objects. The aggregations
Elasticsearch gives only under a paid licence (`geo_line`, `categorize_text`,
`frequent_item_sets`, `bucket_count_ks_test`, `bucket_correlation`, `change_point`) answer 403
`security_exception`, as the reference does. `geohex_grid` (H3 cells through the `h3o` crate, `precision`
0–15, default 5, `bounds`) is served although the basic-licence reference refuses it.

A date pattern has every letter of Java's `DateTimeFormatter`, optional parts in brackets and padding (`p`), and all
named formats of Elasticsearch are read and printed; a format that is none is refused when the mapping is made. The
whole names of time zones (`zzzz`, `v` and `vvvv` of a named zone) are not printed: such a request is refused. They are read,
except `IST` and the names of Kazakh cities; `BST` is the time of London in summer and winter, Elasticsearch takes it for UTC.
A number in a `range` or `term` query on a date is milliseconds, whatever the format of the field, unless the query has
a `format`; in a document, in a `date_range`, a decay or a `distance_feature`, and on a `date_range` field it is a text
that the format reads (`2024` is a year by the default one).

A `format` on a number field is a Java `DecimalFormat` pattern, printed as the reference prints it (the
symbols of `Locale.ROOT`, HALF_EVEN rounding, scientific and engineering notation, `%` / `‰`, negative
subpatterns): the `*_as_string` members of the metrics (`min` … `extended_stats`, `percentiles`, `boxplot`,
`median_absolute_deviation`, `weighted_avg`, `rate`), the keys of `terms`, `histogram` and `range` buckets
(the generated `range` keys too), and the values of the pipeline aggregations. A malformed pattern, or a `format`
on a field type that takes none, fails as in the reference; `cardinality`, `multi_terms` and the `terms` /
`histogram` sources of a `composite` refuse the option as it does. One difference: Java writes
`Double.MIN_VALUE` and a few other subnormal numbers with digits of its own (only `Double.MIN_VALUE` is
matched).

Known deviations in what is supported: `extended_stats` over a date field has no `*_as_string` members; a `composite` under a `terms`
aggregation is computed where ES refuses it; `bucket_script` and other pipelines add their values under `ip_prefix` too, where ES drops them; a `terms` over
an index with a number and another with a string in the field is always refused, where ES in some
orders of the indices answers with a part of the documents; the page of a `composite` with `missing_order: last` and
`after` ends with the bucket without a value, which ES leaves out of it; the `_doc` sort values
and the tie order of equal hits in a `top_hits` follow this server's document order, which is that of ES only
until segments merge. The `script_fields` of a
`top_hits` are computed for every document collected, not only for the hits returned, so a script that fails on
some document of the bucket fails the request.

## Painless

The language of the reference as a whole, in every context of a search (`script` and `script_score` queries,
`function_score`, `_script` sorting, `script_fields`, runtime fields, aggregations, `scripted_metric`, `bucket_script` /
`bucket_selector`, `terms_set`, the `script` filter of `intervals`) and of a change (`_update`, `_update_by_query`,
`_reindex`, the ingest `script` processor and `if` of a processor), and `_scripts/painless/_execute`:

* types and their compile errors: `def` and static types, `int` / `long` / `float` / `double` / `short` / `byte` / `char`
  with the promotion, the overflow and the integer division of Java, casts, boxes, constants folded (`1 / 0` does not
  compile), `instanceof`, arrays (`new int[n]`, initializers), list and map literals;
* statements: `if`, all loops, `try` / `catch` / `throw`, functions of the script's own, lambdas and method
  references, ternaries, `?:`, `?.`;
* the classes and methods each context allows (`painless/allow.txt`, taken from
  `GET _scripts/painless/_context`), streams, `String.format`, `StringBuilder`, `java.time`, `BigDecimal`, and
  `InternalSqlScriptUtils` / `InternalQlScriptUtils` that `_sql/translate` writes; those that compile and are not there
  are listed below;
* regular expressions (`=~`, `==~`, `/re/`, `Pattern`, `Matcher`) with the reference's `script.painless.regex.limit-factor`
  of 6; the work of a match is bounded too;
* `HashMap` / `HashSet` in the order of Java; `position` and `script_stack` of an error.

A script is held to a number of steps, to what it makes in memory, to a depth and to sizes of strings and collections;
the time limit and the cancelling of a search reach into it. It is limited to 65535 characters
(`script.max_size_in_bytes`). Scripts stored and pipelines made with versions before 1.4 keep running where they
relied on what the reference refuses; the same script inline is refused.

About 1,800 scripts and 1,100 requests were compared (`testdata/es_recorded_painless.jsonl`,
`testdata/es_recorded_script_requests.jsonl`). Different: the values of a range field cannot be read (the
reference gives their binary form); a lone half of a surrogate pair becomes U+FFFD where a string is cut there; the order
in which a comparator is asked; lists that are views or cannot be changed in Java are copies here
(`subList`, `Collections.unmodifiableList`), and so are parts of sorted maps and sets and those that go down (`headMap`,
`subSet`, `descendingMap` and the like), which refuse to be changed; a list, a map or a set that is a key of a map or is in a set is a copy
there, which later changes do not reach; `===` of two
variables with one large number (`def k = l`) is false; a `BigInteger` has at most 2^20 bits (Java: 2^31); the flag `c` (`CANON_EQ`) of a regular
expression changes nothing; a stream is at most 500 steps long; classes that are
allowed there and are not here do not compile (`painless/absent.txt` has all of them: `Calendar`, `TimeZone`, `Currency`,
`Formatter`, `HexFormat`, `Normalizer`, `MessageFormat`, `ChoiceFormat`, `BreakIterator`, `Collator`, `Bidi`, `ByteBuffer`,
`Character.UnicodeBlock` and `UnicodeScript`, `Spliterator`, `MonthDay`, `OffsetTime`, `DateTimeFormatterBuilder`,
`FormatStyle`, `ZoneRules`, `WeekFields`, `ValueRange`, the calendars of `java.time.chrono` and some smaller ones), and some
methods of the others say `not supported by this server` when they are called: the settings of `NumberFormat`,
`DecimalFormat` and `DateFormat`, all of `Locale` but its constants, the chronology, locale and zone of a
`DateTimeFormatter` with `ofLocalizedDate` and the like, `ZoneId.getRules`, `Clock.fixed` (see "Methods that are not there"); the texts of some parse errors; and the frames of Java in a
`script_stack`. Also: a stored script without `lang` is accepted (the reference refuses it), as is
`script` in an ordinary field of them, without a warning; a `BigDecimal` beyond the range of a double is
`null` in the answer; and `too_many_buckets` that is found when the parts of an answer are put together is not wrapped in
another error.

`"lang": "expression"` is one expression over numbers, where `doc['f']` is the value itself, a document without a value gives
0, a condition counts as 1 or 0, and the functions are bare: `abs`, `ceil`, `exp`, `floor`, `ln`, `log10`, `max`, `min`, `pow`, `sqrt`; other
functions of the expression language are refused. Parameters are called by their names alone (`factor`, not `params.factor`).

### Methods that are not there

The list of what a script may call is that of Elasticsearch, so these compile; a script that gets to one of them ends
with `not supported by this server: [class.method] in a script`:

* `Matcher`: `hitEnd`, `requireEnd`, `usePattern`, `useAnchoringBounds`, `useTransparentBounds` and the questions about them;
* `DecimalFormat` and `NumberFormat`: what changes one that was made or asks for its parts (`applyPattern`, `set…`, `get…`,
  `is…`), and `NumberFormat.getCurrencyInstance`; the pattern given to `new DecimalFormat(…)` is followed;
* `SimpleDateFormat` and `DateFormat`: `applyPattern`, `setLenient`, `setTimeZone`, `setCalendar` and the other `set…`;
* `Base64`: `getMimeEncoder(int, byte[])`, and `encode` / `decode` into an array that is given;
* whole classes: `Calendar`, `TimeZone`, `Collator`, `BreakIterator`, `Normalizer`, `Bidi`, `Currency`, `AttributedString`,
  `ByteBuffer` beyond what the reference's own scripts use, `Spliterator`, `java.time.zone` and `java.time.chrono` beyond
  the ISO calendar.

## Inference and `semantic_text`

The server runs no models. An endpoint of `_inference` names a service over HTTP. For embeddings that may be one with the API of
OpenAI: OpenAI itself, or one of your own, such as Ollama, LocalAI, vLLM or `llama.cpp`:

```
PUT /_inference/text_embedding/words
{"service": "openai", "service_settings": {"api_key": "...", "model_id": "nomic-embed-text", "url": "http://ollama:11434/v1/embeddings"}}
```

For sparse vectors and for reranking it is one with the API of Hugging Face: an inference endpoint there, or Text Embeddings
Inference on a machine of your own:

```
PUT /_inference/rerank/judge
{"service": "hugging_face", "service_settings": {"api_key": "...", "url": "http://tei:80/rerank"}}
PUT /_inference/sparse_embedding/splade
{"service": "hugging_face", "service_settings": {"api_key": "...", "url": "http://tei:80/embed_sparse"}}
```

The texts of a window (10, unless `rank_window_size` says more) go to the reranker in one request; Text Embeddings Inference takes 32 unless
it is started with a larger `--max-client-batch-size`. Its sparse vectors, which name words by their numbers, are read, too; Elasticsearch
refuses them.

Only hosts the server was started with are called: `--inference-hosts` / `RYNTAR_INFERENCE_HOSTS` (`host:port`, comma-separated,
`*` for any characters; `api.openai.com:443` by default, `none` for none). See [security.md](security.md).

A `semantic_text` field cuts its text into pieces (`chunking_settings`: `sentence`, `word`, `recursive`, `none`), asks the endpoint for
their vectors when a document is written, and is searched by `semantic`, `match` and `knn` queries. As in Elasticsearch: the vectors are not in `_source` unless asked for
(`_source.exclude_vectors: false`), an update of another field does not ask again, `copy_to` into the field, the highlighter `semantic`,
`index_options.dense_vector`, `search_inference_id`, a refusal of a change to an endpoint with another model, the type `text` in
`_field_caps`. The endpoint may give dense or sparse vectors; for sparse ones there are `index_options.sparse_vector` and the query
`sparse_vector`. In ES|QL the field is read as `text` and is searched by `match` and `:`.

How many texts go into a request follows from how fast the service has answered: 16 at first, up to 256, fewer for a model that runs on a
processor at home. A service that has not answered a request within 30 s gets fewer texts at a time; one that takes longer for a single text fails
the document. Tried with Ollama 0.40 (`all-minilm`, `nomic-embed-text`, on a processor) on 2026-12-31.

Compared with Elasticsearch 9.5.7 with 361 requests on 2026-12-30. What differs:

* three services, `openai`, `hugging_face` and `hugging_face_elser`: no `completion` and `chat_completion`, no stream;
  the endpoints Elasticsearch brings with it (`.elser-2-elasticsearch` and the like) are not there, so `inference_id` has to be given;
* the `knn` *section* of a search is refused on such a field, as in Elasticsearch: use the `knn` query;
* a few texts are cut a few words sooner or later: Chinese, emoji and abbreviations by `recursive` with `separators` of
  one's own, and words with a hyphen by `sentence`;
* `docs.count` counts documents, without the pieces;
* the vectors take room in the stored document beside the index of them (four bytes a number);
* the words of some errors, and the causes beneath them.

## Ingest pipelines

`PUT` / `GET` / `DELETE _ingest/pipeline/{id}` (wildcards, `if_version`, creation and modification times; a pipeline
that an index names as its default or final pipeline cannot be deleted), `_simulate` (also `verbose`) with an inline or a stored
pipeline. Pipelines run on `_bulk` (request-level and per-action `pipeline`) and on single-document indexing:
`?pipeline=`, `index.default_pipeline`, `index.final_pipeline`, `_none`; a pipeline may change `_index` and `_id`
or drop the document, and sees `_routing`. Differences: a write whose pipeline changes `_routing`, `_version`, `_version_type`,
`_if_seq_no`, `_if_primary_term` or `_dynamic_templates` is refused; `field_access_pattern` may be `classic` only. Stored in the cluster state in cluster mode.

Processors: `set`, `remove` (`keep`, with templates), `rename`, `lowercase`, `uppercase`, `trim`, `convert`, `split`, `join`,
`append`, `gsub`, `sort`, `json`, `kv`, `urldecode`, `html_strip`, `bytes`, `date`, `dissect`, `csv`,
`dot_expander`, `fail`, `drop`, `script`, `foreach`, `pipeline`, `grok` (`ecs_compatibility: v1` too), `uri_parts`, `fingerprint`,
`community_id`, `registered_domain`, `user_agent`, `geoip`, `ip_location`, `attachment`, `enrich`, `redact`, `network_direction`, `terminate`, `date_index_name`, `reroute` (`destination`, or data stream
`type` / `dataset` / `namespace` with field references and fallbacks; the target index's own pipelines run next,
with index cycle detection); `if` conditions, `on_failure`, `ignore_failure`,
`ignore_missing`, `{{field}}` templates. Compared with Elasticsearch through `_simulate` on 92 processor
configurations (88 agree; the rest are the processors listed below and the type of one JSON parse error) and
through indexing with every way of naming a pipeline. The newer processors have their own cases in
`scripts/compat/ingest-*.txt`, all matching Elasticsearch 9.5.7. Date math index names (`<logs-{now/d}>`)
resolve in request paths, bulk actions and the `_index` a pipeline sets.

`grok` has the whole library of Elasticsearch, without and with ECS (`GET _ingest/processor/grok` lists it). Patterns may
look ahead and behind, have atomic groups and possessive quantifiers; a field named more than once has all its values.
Texts are read by an engine that takes time in proportion to them, and only where a look at a place of the match says no,
or a pattern needs it, by one that tries one way after another. `redact` and `GROK` of ES|QL have the same patterns. Different:

* references to groups (`\1`, `\k<name>`) in a pattern are refused when the pipeline is put;
* Elasticsearch gives up a text after a second; here the second engine has a limit of steps instead, and takes texts up to
  400 KiB. The error is the same;
* ten patterns of ECS lost their brackets in Elasticsearch (`S3_ACCESS_LOG`, `ELB_URI`, `EXIM_REMOTE_HOST`, `IPTABLES`,
  `CISCOFW106023`, `CISCOFW106100`, `CISCOFW106100_2_3`, `CISCOFW733100`, `ZEEK_FILES_TX_HOSTS`, `ZEEK_FILES_RX_HOSTS`) and are
  refused there or find less than they are to. Here they are as in logstash-patterns-core, which they come from.

As in Elasticsearch, `{{field}}` escapes the value for JSON; `{{{field}}}` or a `media_type` of `text/plain` does not.
`html_strip` is a port of Lucene's `HTMLStripCharFilter`, `dissect` of Elasticsearch's parser. `date` reads names of
months and days in English (another `locale` is refused where a format has such names), half days, days of the year,
zone names, optional parts and `TAI64N`, and `output_format` writes those names in English; a text without a year is in this one. Some 2,450 requests to `_simulate`,
`PUT` and the write path were compared with Elasticsearch 9.5.7 on 2026-12-25. What is left differs in the wording of
errors, and in this: a bad `dissect` pattern or `script` configuration is a 400, where Elasticsearch answers with 500;
`sort` takes values of mixed types; the keys of a printed object are in the order of the document.

### user_agent

All options. The expressions are those of uap-core that Elasticsearch 9.5.7 has, with the newer crawlers it knows. 48,410
agents (the test files of uap-core, changed ones, and names of bots) were compared with Elasticsearch, the type of the
device included: no difference. `regex_file` names a file in `ingest-user-agent` of the configuration directory
(`--path-conf`), at most 5 MiB; it may be added or changed while the server runs. An expression with a lookaround, a back
reference or a possessive quantifier is refused, and of YAML such a file may have lists of `key: value` with values on one line.

### attachment

All options. Files are read by [ryntar-extract](https://github.com/ryntar/ryntar-extract), not by Apache Tika: PDF, Word, Excel and
PowerPoint (since 2007, and `.doc`, `.xls`, `.ppt` of 95 to 2003), OpenDocument, EPUB, RTF, HTML, XML and text. The configuration, its errors, the properties and the text
were compared with Elasticsearch 9.5.7, the last two over some 430 files of Tika's own tests. What is different:

* The words are the same for most files, not for all; line breaks and blanks between them are often others. Numbers of lists and names of
  files within a file are part of the text here; words that Tika tears apart or joins are whole.
* `content_length` counts the empty lines at both ends of a text too, as in Elasticsearch, and there may be some more or fewer of
  them: for PDF, RTF, HTML and PowerPoint the number is often a few characters less.
* **Text in an old encoding** (windows-1251, Shift_JIS, GBK) is read by what its bytes say. Elasticsearch takes a file without a
  `resource_name` for binary where a tenth of its bytes are not ASCII, and gives no text; with a name it may choose a wrong encoding
  (windows-1251 as `x-MacCyrillic`, whose letters are others). A few bytes that are no file at all may so have a text here.
* **Office files before 2007**: workbooks of Excel 4 and before are not read. A date that a file leaves empty is left out;
  Elasticsearch gives it as `1601-01-01T00:00:00Z`.
* Of a file whose type is known but has no text here (a picture, an archive) only `content_type` and `content_length` are set, as in
  Elasticsearch. Some rare types have another name or `text/plain`.
* `language` is found in another way and is left out where the text is too short to tell; Elasticsearch always names one.
* A character of two UTF-16 units is not cut in two by `indexed_chars`.
* An error of a file names another cause; that a file is encrypted is said in the same words.

Each file is read by a process of its own, a second start of the server's program, with a limit of memory (an eighth of the server's,
96 to 512 MiB) and of time (30 s for all pipelines of a document). A file that takes more is an error of its document. All of
them together take a quarter of the memory at most, others wait. A file unpacks to 256 MiB at most, its text has 64 MiB at most.

### geoip and ip_location

All options, for databases of MaxMind (`-City`, `-Country`, `-ASN`, `-Anonymous-IP`, `-Connection-Type`, `-Domain`,
`-Enterprise`, `-ISP`) and, in `ip_location`, of ipinfo.io. **The server has no database and downloads none**: put `.mmdb` files
into `ingest-geoip` of the configuration directory, or into the directory `--geoip-dir` / `RYNTAR_GEOIP_DIR` names, on
every node that takes writes. A file that is added, changed or removed is noticed with the next document; replace one by renaming a
new file over it. Without the file a document gets the tag `_geoip_database_unavailable_<file>` as in Elasticsearch, and
`download_database_on_pipeline_creation` changes nothing.

`GET _ingest/geoip/stats` answers as an Elasticsearch whose downloader is off, for the node that is asked;
`GET _ingest/ip_location/database` lists the files; `PUT` there is refused, as nothing is downloaded. Some 18,400
documents were compared through 37 databases (the test files of MaxMind, and own ones for ipinfo). Different: the words of the errors
about damaged files, and a file whose search tree is longer than the file is refused as a whole.

### Transforms

`_transform` searches some indices and keeps in another one a document for each group of theirs with aggregations over it (`pivot`), or
the newest document of each group (`latest`): once, or continuously (`sync`), with `retention_policy`, a pipeline and aliases of the
destination, and all `settings`. Compared with 9.5.7 on 483 requests. The `_id` of a document is the one Elasticsearch gives the group, so
a destination that Elasticsearch began can be gone on with.

A continuous transform takes at each checkpoint the documents whose time lies between the last bound and `now - delay`, and computes the
groups they belong to anew. A document that becomes visible later than `delay` after its time is not noticed, as in Elasticsearch: `delay`
has to be longer than `refresh_interval` and what clients take to send. In a cluster the node that leads runs all transforms, four at
a time; when it goes, the next one goes on where the pass was. A transform reads and writes with the rights its author had when it was
made or changed last.

What differs:

* A group or aggregation by a script, `geo_line`, and what `composite` and the aggregations do not have here are refused. A runtime field
  of the source does the same as a script in a group.
* A field with several values: Elasticsearch computes a group from only a part of its documents when another group of the same document
  has changed. Here only the groups that changed are written.
* `min` and `max` of a date are written in ISO format, also of a field with a format of its own: the mapping that is made for the
  destination has the default format, and Elasticsearch writes there what it then reads as another time.
* The mapping of the destination follows the documents: a `missing` with aggregations below it is an object (`long` in Elasticsearch,
  which refuses its own documents then), a range with a `key` has the name of the key, and a group by a `scaled_float` is a `double`.
* `use_point_in_time` is taken and has no effect: a pass reads what is there when each page is asked for.
* An endpoint that changes something, and `_preview`, ask for the role `admin`; `manage_transform` and `monitor_transform`
  alone do not open them. Whoever may read may see the transforms there are.
* While `set_upgrade_mode` is on, every request that changes a transform is refused (409); turning it on waits for what is being
  written (`timeout`, 30 seconds) and answers 408 if that goes on.
* `delete_dest_index` deletes an index, also the write index behind an alias; a data stream is refused.
* `_schedule_now`, `_stop` and a change take effect within half a second. The counters of a pass that runs are written down every 10 seconds
  and at its end; those of `trigger_count` at the end of a checkpoint.
* In errors, the positions of the outer parts of a definition can differ by a few characters; a `_preview` gives them in the text that
  was sent.

### enrich

`_enrich/policy` (`PUT`, `GET`, `DELETE`, `POST .../_execute` with `wait_for_completion`), `_enrich/_stats`, and the processor with
all options. Policies are of the type `match`, `range` or `geo_match`, with a `query`. A run writes an index
`.enrich-<policy>-<time>`, which takes the place of the last one at once; that one is deleted. The alias `.enrich-<policy>` leads to it.
In a cluster the policies are in the cluster state, every data node gets a copy of the index, and any node can run the pipeline.
A policy that a pipeline names cannot be deleted. Values of a bulk request are looked up 256 at once, and
what was found stays in a cache of 16 MiB per process until the policy runs again.

Some 3,800 definitions, runs and lookups were compared with Elasticsearch 9.5.7. What is left differs in the wording of
errors, and in this:

* A run reads the source indices one after another by their names, and each shard by itself. So the first matches are those
  Elasticsearch gives, unless it merged the segments of a source in another order.
* Elasticsearch remembers a lookup without its `shape_relation` and `orientation`: a second processor with another one gets
  the answer of the first until the policy runs again. Here each is asked for itself.
* A null in a list to match is an error 500 in both; which of its two texts Elasticsearch gives changes from call to call.
* A policy whose `indices` is an empty text is 404, not 403.

### redact

All options; the patterns are those of `grok`. Elasticsearch needs a paid licence for it, so it follows the public
documentation and **was not compared** with a running one; the errors of its configuration were (585 cases; the words
about a bad regular expression differ). `skip_if_unlicensed` is accepted and changes nothing: there is no licence to miss
here. Where matches overlap or touch they become one, with the name of the longest. A pattern without a name
(`%{IP}` instead of `%{IP:CLIENT}`) is an error for a document in which it finds something.

Not implemented (a pipeline that uses one is refused): `inference`, `circle`, `geo_grid`, `cef`,
`set_security_user`. Processors may be nested 100 deep in a pipeline, and pipelines may call each other 10 deep.

## What shards take, and what is read of them

`POST /{index}/_disk_usage?run_expensive_tasks=true` measures the files of one copy of each shard, in Ryntar's own
format: the parts of a field and the parts of all fields add up to `store_size_in_bytes`, which is what `_stats` has as
the size of the store. The values of a column and its dictionary are `doc_values`; postings, the terms of a text and the sorted index of
strings `inverted_index`; the sorted index of numbers and that of geo points `points`. What
belongs to no field (heads of the files, what fills them up, the list of the segments) is under `_source`, `stored_fields`.
There is no `_nested_path`, `_primary_term` or `_field_names`, as nothing is kept for them.

`GET /{index}/_field_usage_stats` counts, for each copy of a shard since it was opened, the requests that read a part of a
field. A search counts a field once in a shard, whether it was read by a query, a sort, an aggregation or for a hit;
Elasticsearch counts twice where the query and the hits of a search of several shards both read it. What is counted is
what Ryntar reads, which is not always what Lucene reads. In 62 recorded requests the fields and their `any` were the same
but for two requests; of the kinds of reads, these differ:

- a query of a `keyword` counts `doc_values` too, as the dictionary of a column is there, and so do ranges of numbers,
  dates and points; prefixes and lists of terms count no `term_frequencies`, which are read for scores only;
- a sum, a script or `exists` of a number counts no `points`, and `exists` no `terms`: the column alone is read;
- `terms` aggregations may count `terms` and `postings`, and `cardinality` does not;
- a document read by its id counts no `stored_fields` of `_id`; `_explain` counts `_source`; `_termvectors` counts nothing
  of the field, as its terms come from `_source`.

`GET /_shard_stores` and `/{index}/_shard_stores` list the nodes with a copy; a copy on a node that is away is not
listed, as in Elasticsearch, and there is no `store_exception`; a node has no `min_index_version` and
`max_index_version`.

## Moving shards and masters

`POST /_cluster/reroute` takes `move`, `cancel` and `allocate_replica`, in a cluster; on a single node each of them is
answered as Elasticsearch with one node does, as there is nowhere to move a shard to. A move makes a new copy first. The old
one goes, and gives its role to the new one, once that has every write. A copy that was moved or allocated stays there: the
balancer moves others, until a data node joins that was not there. Differences:

- `cancel` of a primary (`allow_primary`) is refused unless another copy has started that takes its place. Elasticsearch
  would recover the shard from the same disk.
- `allocate_stale_primary` and `allocate_empty_primary` answer as Elasticsearch while the primary is assigned, and are
  refused when it is not: a shard without copies is opened from the store by any data node, without a command, and what
  these two accept to lose is not lost.
- `decisions` lists the rules Ryntar has (`replica_after_primary_active`, `enable`, `node_version`, `node_shutdown`,
  `same_shard`), not the other twenty of Elasticsearch. Zones are kept apart by the balancer, not by a command.
- `retry_failed` has nothing to do: a copy that could not be made is tried again all the time.
- A copy that is being moved is shown as a replica that initializes; `relocating_shards` stays 0.
- The body may have 10,000 commands at most.

`POST` and `DELETE /_cluster/voting_config_exclusions` take masters out of the vote, so that they can be stopped for good.
The masters of a cluster are those of `--masters`; an excluded one keeps the state and may be asked, but it neither votes nor
leads. The vote is taken from one after another, and only while most of those that stay answer: a request that would leave
no majority changes nothing and ends with `timeout_exception`, as in Elasticsearch. After `DELETE` a master votes again as
soon as it answers and has the whole log. On a single node the list is kept, and its only node cannot be excluded.

Commands that change something, and exclusions, are refused (400) while a master of version 1.6 or older belongs to the cluster.

`GET /_info/{http,ingest,thread_pool,script,_all}` adds up the numbers of all nodes: open connections and those since the
start, documents that went through pipelines (without `processors` and the sizes in bytes of each), compiled scripts. `clients`,
`compilations_history` and the thread pools other than `search` are not kept, and are empty or 0.

## Not served

Checked on 2027-01-02, one request for each path of the specification of 9.5.7. These APIs of its free Basic licence have no
endpoint here:

* `_nodes/hot_threads` and `_nodes/usage`;
* `_security/enroll/*`, `_security/settings` and `_security/stats`;
* `_text_structure`, `_simulate/ingest`, `_ilm/migrate_to_data_tiers`, `_create_from` and `_migration/*`;
* `_rollup/*`, which Elasticsearch itself has given up for downsampling;
* data sources and datasets of ES|QL, behavioural analytics, `_connector/*`, `_features`, `_dangling`, `_fleet/*`;
* streamed answers of `_inference`.

Nor is there anything of the paid licences: sign-in with SAML, OpenID Connect and certificates, `_ml/*` (this server runs no models; `_inference` calls services outside),
`_watcher`, `_ccr`, `_graph`, `_logstash`, searchable snapshots. There is no cross-cluster search: `cluster:index` names are
read as ordinary index names, no remote cluster can be set. Bodies in YAML, CBOR and SMILE are refused: JSON only. Also not
served: the `plain` and `fvh` highlighters, the Cartesian `point` type, the `passthrough` type, failure stores of data streams.
Kibana 9.5.7 works in its main parts: see [kibana.md](kibana.md).

## Vector tiles

`_mvt` gives a tile of the format of Mapbox (version 2) with the layers `hits`, `aggs` and `meta`, for `geo_point` and
`geo_shape` fields: `grid_agg` (`geotile`, `geohex`), `grid_precision`, `grid_type`, `extent`, `buffer`, `exact_bounds`,
`size`, `sort`, `fields`, `query`, `runtime_mappings`, `track_total_hits`, `with_labels`, and the metric aggregations
Elasticsearch takes here. Compared by decoding the tiles of both. What differs:

* Lines and polygons are made simpler and cut at the edge of the tile by other code: the same outline may have a point
  more or less, by about one step of the tile, and its rings may begin at another point.
* With `with_labels` the label of a shape whose centre is outside of it is another point on the shape.
* Shapes are ordered by size in a cluster only when all its masters are of 1.7; before that, tiles of `geo_shape` fields
  without a `sort` are refused.

## Roles, service accounts and role mappings

These are there when clients sign in ([security.md](security.md)). They were compared with Elasticsearch 9.5.7 with its
security on, in its free licence. What differs:

* The place in the text (`[1:20]`, `line`, `col`) is left out of the errors about a body, and a body that is no JSON has an
  error of its own words.
* `POST /_security/role` with many roles takes and refuses each for itself, as Elasticsearch does. A name that `PUT
  /_security/role/{name}` refuses is refused here too (Elasticsearch takes any name there), and so are `remote_indices`,
  `remote_cluster` and regular expressions as names of indices.
* `GET /_security/service` tells the accounts and their roles word for word. What they may do here is in `security.md`.
* A token of a service account is one of the index (`_service_account_index`); the file of tokens, `service_tokens`, is
  not read: `file_tokens` is always empty. There can be 10,000 tokens.
* Role mappings are checked and stored, and give nobody a role: there is no realm here they apply to. Their rules may be
  nested 100 deep. A stored script in a template must be a mustache template.
* `_clear_cache` has nothing to clear: a change counts from the next request on. `default_file` and `default_native` are
  the realms there are; another one fails on every node, as in Elasticsearch.

## Data streams

`_data_stream/_modify` does all of its actions or none of them, and `_migrate` turns an alias into a stream in one step,
also in a cluster. The settings and mappings of a stream (`PUT _data_stream/{name}/_settings`, `_mappings`) lie over its
template when its next index is made, whoever asks for it (a rollover, a lazy one, a policy, the lifecycle), and are in
snapshots. The same settings as in Elasticsearch can be given: `index.number_of_shards` (for the next index),
`index.number_of_replicas` (for the index that is written to, too), `index.refresh_interval`, `index.lifecycle.name` and
`index.lifecycle.prefer_ilm` (for all indices).

What differs:

* There are no failure stores. `_options` and `data_stream_options` take one that is off; `enabled: true`, a `lifecycle`
  of it and `failure_store: true` in an action of `_modify` are refused.
* `_modify` asks for the privilege `manage` on the streams and on the indices its actions name: the documents of an index
  that is added are shown to everybody who may read the stream.
* `_modify`, `_migrate` and the statistics of the lifecycle are refused while a master, settings and mappings of a
  stream while any node, is of a version before 1.7, or is away and may be.
* The aliases of a stream are kept with its indices: `GET {index}/_alias` of an index that was added shows them.
* `_migrate` of an alias of a data stream, and an action of `_modify` without an index, are a 400; Elasticsearch fails
  with a 500.
* A backing index that is deleted does not raise the `generation` of its stream.
* A document may be written to a backing index by the name of that index; Elasticsearch refuses it.
* The settings of a backing index do not name `index.hidden`, and its mapping not `_data_stream_timestamp`; the index is
  hidden all the same while its name begins with `.ds-`.

## Query rules, search applications, templates

`rrf`, query rules and search applications need a paid licence in Elasticsearch: their answers follow its
documentation and code and **were not compared** with a running one. Search templates were.

* `_query_rules/{set}` (`PUT`, `GET`, `DELETE`, list), `_query_rules/{set}/_rule/{id}`, `_query_rules/{set}/_test`:
  rules `pinned` and `exclude` with `ids` or `docs`, criteria of every type, `priority`; at most
  `xpack.applications.rules.max_rules_per_ruleset` rules in a set (100).
* `_application/search_application/{name}` (`PUT`, `GET`, `DELETE`, list), `_search`, `_render_query`. The template is
  a mustache script; `dictionary` is refused. Behavioural analytics is not served.
* `_search/template`, `_render/template`, stored scripts with `lang: mustache`: variables, sections, inverted
  sections, `toJson`, `join`, `url`, default values. `_msearch/template`, also with an index: the templates are read before the
  first search runs, and an error of one is that of its answer, as in Elasticsearch.

## Text analysis

Analyzers: `standard`, `simple`, `stop`, `whitespace`, `keyword`, the language analyzers `arabic`, `armenian`,
`basque`, `bengali`, `brazilian`, `bulgarian`, `catalan`, `cjk`, `czech`, `danish`, `dutch`, `english`, `estonian`,
`finnish`, `french`, `galician`, `german`, `greek`, `hindi`, `hungarian`, `indonesian`, `irish`, `italian`,
`latvian`, `lithuanian`, `norwegian`, `persian`, `portuguese`, `romanian`, `russian`, `serbian`, `sorani`,
`spanish`, `swedish`, `turkish`, and `icu_analyzer`, `smartcn`, `kuromoji`, `nori`, `thai`. The language analyzers
use Lucene's default stop word lists; a definition of one of them (`{"type": "german", ...}`) may give `stopwords` /
`stopwords_path`, `standard` also `max_token_length`, `kuromoji` also `mode` and a user dictionary, `nori` also
`decompound_mode`, `stoptags` and a user dictionary; a non-empty `stem_exclusion` is refused. All Snowball stemmers are generated from the
Snowball revision Lucene 10.5.2 uses (the bundled `rust-stemmers` versions differed on Danish, Dutch, Finnish,
French and German words); the Greek and Brazilian stemmers are ports of Lucene's. The `stemmer` token filter
(`language` or `name`) takes the languages these give, plus `english` / `porter`, `porter2`, `light_english` / `kstem`, `german2`,
`possessive_english` and the `light_*` stemmers of French, German, Italian, Portuguese and Spanish; the other
languages Elasticsearch knows (`minimal_*`, `light_russian`, `spanish_plural`, ...)
are refused, and an unknown one gives the reference's `Invalid stemmer class specified` error. The `snowball`
filter takes the Snowball class names. Each was compared with Elasticsearch on
thousands of words built from its own suffix tables (2,500 to 74,000 per language), with no difference.
A word of more than 4096 bytes is not stemmed by the Snowball stemmers: it stays as it is.
`_analyze` over an array of texts numbers positions and offsets as Elasticsearch does (a position gap of 100,
none for the plugin analyzers; one offset unit between values), reports the `type` the tokenizer or filter gives, and `positionLength` when it is
not 1. It takes `tokenizer`, `filter` and `char_filter` by name or as inline definitions; without a tokenizer the
text is one token (a normalizer). `normalizer` names one of the index, `field` may be a keyword field with one.
`explain` and `attributes` are refused.

Tokenizers: `standard` (`max_token_length`), `letter`, `icu_tokenizer`, `keyword`, `whitespace` (`max_token_length`),
`edge_ngram` (`token_chars`: the classes, names of Unicode general categories, `custom` with `custom_token_chars`), `thai`, `smartcn_tokenizer`, `kuromoji_tokenizer` (`mode` normal / search /
extended, `discard_punctuation`, `discard_compound_token`), `nori_tokenizer` (`decompound_mode` none / discard /
mixed, `discard_punctuation`).

Filters: `lowercase` (`language`: greek, irish, turkish), `icu_normalizer` (`name`: nfkc_cf, nfkc, nfc),
`icu_folding`, `asciifolding` (`preserve_original`) — each compared with ES on every character up to U+1FFFF; those of
Unicode 17 differ, ES 9.5.7 does not know them; `unicode_set_filter` is refused —, `stop`
(a named list, a list or a file; `ignore_case`), `porter_stem`, `kstem`, snowball stemmers, `decimal_digit`, `synonym`,
`synonym_graph`, `flatten_graph`, `word_delimiter`, `word_delimiter_graph`, `dictionary_decompounder`,
`keyword_marker`, `stemmer_override`, `keep`, `elision`, `edge_ngram` (`side`, `preserve_original`), `shingle`, `cjk_width`,
`kuromoji_baseform`, `kuromoji_part_of_speech` (`stoptags`), `kuromoji_stemmer` (`minimum_length`), `ja_stop`,
`hiragana_uppercase`, `katakana_uppercase`, `kuromoji_readingform` (`use_romaji`), `kuromoji_number`,
`kuromoji_completion` (`mode` index / query; at most 4,096 spellings of one token), `nori_part_of_speech`
(`stoptags`), `nori_readingform`, `nori_number`, `smartcn_stop`.

Character filters: `mapping`, `kuromoji_iteration_mark`. Others (`html_strip`, `pattern_replace`,
`icu_normalizer`) are refused.

A tokenizer or filter may be given by name or as an inline definition, in index settings and in `_analyze`.

The dictionary analyzers are ports of the reference implementations over the same data (see
[THIRD-PARTY.md](../THIRD-PARTY.md)) and were compared with Elasticsearch token by token — terms, positions and
offsets:

| analyzer | how it cuts | compared on |
|---|---|---|
| `standard` (and the language analyzers built on it) | Lucene's `StandardTokenizer` grammar as a scanner over Unicode 12.1 word-break, script and emoji classes; long tokens are cut at the scanner's buffer | every code point alone, 14,000 random strings over all character classes, 6,000 strings of Hebrew letters and quotes, tokens over `max_token_length` |
| `icu_analyzer`, `icu_tokenizer` | NFKC case folding of the whole text, Unicode word rules, the ICU dictionary engines for Chinese/Japanese (cheapest path over `cjdict`) and Thai/Lao/Khmer/Burmese | bench vocabulary in 8 languages, hard cases, texts over the 1024-character buffer |
| `smartcn` | Lucene's hidden Markov model segmenter over its core and bigram dictionaries | same |
| `kuromoji` | Viterbi lattice over IPADIC with Lucene's search mode: a long word on the best path is costed again with a penalty and gives way to its parts | same, plus 5,000 words and word sequences sampled from the dictionary, and every tokenizer mode |
| `nori` | Viterbi lattice over mecab-ko-dic, compounds and inflected words come apart into morphemes | same, plus 5,000 dictionary samples and every decompound mode |
| `thai` | the Java runtime's sentence and word break rules and its Thai dictionary (longest words that cover a run, with backtracking) | same, plus 7,500 random Thai strings, including text the dictionary cannot cover |

`kuromoji_tokenizer` takes inline `user_dictionary_rules` (`surface,segments,readings,part of speech`): the longest
user word at a position replaces the system dictionary there and comes out as its segments
(`scripts/compat/kuromoji-user-dict.txt`); `nori_tokenizer` takes `user_dictionary_rules` (`word [segment...]`) the
same way, as common nouns (`scripts/compat/nori-user-dict.txt`). Both take the rules from a file too
(`user_dictionary`). A filter that reads dictionary attributes (part of speech, base form, reading) right after the
tokenizer is applied inside it; elsewhere the words carry their attributes along.

Refused with an error rather than ignored: `nbest_cost` / `nbest_examples`, `keywords_pattern`, `remove_trailing: false` of `stop`, `hyphenation_decompounder`, options of `cjk_bigram`,
and the tokenizers and filters not listed here.

### Synonyms

`synonym` and `synonym_graph` take groups (`a, b c`), explicit rules (`a b => c, d e`), `expand`, `lenient`,
`format: wordnet`, escapes and comments, inline or from `synonyms_path`. The rules are analysed with the tokenizer
and the filters before the synonym filter, with the exceptions and the errors of Elasticsearch (a
`word_delimiter_graph`, `shingle` or similar filter before it "cannot be used to parse synonyms"). An `updateable`
filter may only be used by a search analyzer.

`synonyms_set` takes the rules from one set or several of `_synonyms`: `_synonyms` (the list, `from` / `size`),
`_synonyms/{set}` and `_synonyms/{set}/{rule}` (`PUT`, `GET`, `DELETE`, `refresh`). A change reaches the search analyzers
of every open index that uses the set, on every node, before the answer; with `refresh=false` it waits for
`_reload_search_analyzers`. The sets are part of the cluster state, and of the global state of a snapshot. A set has at
most 100,000 rules, and one that an open index uses is not deleted. Two differences: a set that is not there is one
without rules, as in Elasticsearch, but with `lenient: false` an index whose sets are not there or have rules that its
analyzer cannot read is refused when it is created (Elasticsearch makes an index whose shards do not start); and in a
cluster the sets need masters of 1.7.

### Token graphs in queries

A token may stand at the position of the one before it and may span several positions: synonyms, word parts,
compounds of `nori` (`mixed`) and of the `kuromoji` search modes, edge n-grams, shingles. Queries are built from that
graph as Elasticsearch builds them: single terms at one position count as one term (`SynonymQuery`), a multi-word
way through the graph is a phrase (or, with `auto_generate_synonyms_phrase_query: false`, all its words), a
`match_phrase` is a row of adjacent spans, or with a `slop` one phrase for each way. This holds for `match`,
`match_phrase`, `match_phrase_prefix`, `match_bool_prefix`, `query_string`, `simple_query_string`, the field-centric types
of `multi_match`, and `intervals` `match`. Not built from the graph: `multi_match` of type `cross_fields` and
`combined_fields`, the shingle subfields of `search_as_you_type`, `more_like_this` and suggesters, which take the
tokens as plain terms. A graph that stands for more texts than the limit of clauses is refused.

Highlighting marks a phrase (one with a `slop` and `match_phrase_prefix` too) as one piece, and the words of a
multi-word synonym one by one when the phrase was searched as adjacent spans (`match_phrase` over a token graph), as
Elasticsearch does. Only clauses that match the document are marked: the words of a `match` with `operator: and`, or
of a `bool` inside `should` or `dis_max`, are left alone when the clause as a whole does not match; inside a filter,
`constant_score` or a clause with `boost: 0` optional clauses beside required ones are not marked. A query with a
`nested` or `knn` part is highlighted by its terms, whatever clause they are in, and the words of a phrase one by one. (Those of a
`match_phrase` with a `slop` that stand in the other order are marked where the phrase matches, by ES also a little further
apart.) The words of
`span_*` queries and `intervals` are marked where the query matches (Elasticsearch marks the words of a `span_not` everywhere).

`intervals` follow Lucene's interval iterators (minimal intervals, `max_gaps`, the choice of the next interval in an
unordered or ordered group), so they find and score the same documents. A filter is copied into every alternative of
its rule: more than 262,144 parts (a thousand alternatives with 262 rules in the filter) are refused with 400, where
Elasticsearch only limits the number of alternatives.

### Files with words

`synonyms_path`, `stopwords_path`, `keywords_path`, `keep_words_path`, `rules_path`, `mappings_path`,
`word_list_path`, `protected_words_path`, `type_table_path`, `articles_path`, `stoptags_path` and `user_dictionary`
name a file relative to the configuration directory: `--path-conf DIR` or `RYNTAR_PATH_CONF` (the `config/`
directory of Elasticsearch). Without it these settings are refused.

* A path stays in the directory: absolute paths, `..` and links that lead out of it are refused, and so is
  anything but a regular file. A file is UTF-8, at most 5 MiB; the files of one index are at most 10 MiB together.
* Whoever may create an index or call `_analyze` can learn the words of the files through the tokens, as in
  Elasticsearch: keep nothing else in that directory, above all no credentials.
* A filter that names a file and has the words inline too takes the file, as in Elasticsearch.
* Errors name the setting and the path as it was given, where Elasticsearch writes the absolute path below its own
  `config` directory, and an absolute path is refused without the `not_entitled_exception` cause. As in Elasticsearch, a rule that cannot be parsed is shown; never other
  contents of the file.
* The text of the files is read when the index is created and kept with the index: in the catalog of a single
  node, in the cluster state, in snapshots. An index therefore opens and analyses the same way when a file was
  changed or removed, and on nodes that do not have it. This differs from Elasticsearch, which reads the files again
  whenever it opens an index, and cannot open the index without them.
* `POST /{index}/_reload_search_analyzers` reads the files of the `updateable` filters again (in a cluster: the files of
  the node that takes the request, for all nodes). When one of them cannot be read or parsed, nothing changes. The
  other files are read again only by making a new index.

### Indexes made by earlier versions

An index remembers the version its analysis settings were made with, and one made before this was introduced keeps
its tokens: `synonym` / `synonym_graph` put all words of a group one after another, character filters and the options
of the built-in analyzers are ignored, and filters that read dictionary attributes act in the tokenizer wherever
they stand. An index made before 1.3.2 keeps the older rules of `asciifolding`, `icu_folding`, `icu_normalizer` and
`icu_analyzer` for the letters they treated otherwise (the final sigma of Greek, `й`), its `whitespace` does not cut
at 255 characters, its keyword normalizers change case by the rules for whole words, and the options of
`edge_ngram`, `lowercase`, `whitespace` and the ICU filters it was given are not read. Its queries do not follow token graphs either (synonym groups are phrases, as they were), except `intervals`. Only the types
and position lengths `_analyze` shows are new. Reindexing brings the rest.

Scores are computed the same way for all indexes; see "Scores" below for what changed in them.

### Scores

A query is brought to the form Lucene scores before it runs: nested `should` lists are joined, conjunctions are
merged into the outer one, equal clauses count once with the sum of their boosts, a boost goes down to the
clauses, a `dis_max` of one clause is that clause. The sums are Lucene's: the required clauses and the optional ones
are added separately in double precision, each sum is rounded to a float, and then the two are added. Versions before
this one added all clauses in one sum, so the last digit of the score of a `bool` with `must` and `should`, of
nested `bool`, `dis_max` and `multi_match` queries may differ from what they gave.

Other queries that answer differently than before, on indexes of every version:

* `intervals`: their scores, and `match` with a word named twice, which now must stand twice.
* `span_*`: `span_near` finds the spans Lucene's iterators find and weighs them by its widths (an unordered one by
  the length of the whole window), the positions left inside a nested span no longer count against the `slop` of the
  outer one, so more documents match; a word that no document has weighs nothing; the words `span_multi` stands for
  count in the weight.
* `match_phrase` and `match_phrase_prefix` with a `slop` and a word named twice: the word must stand twice.
* `match` with a word named twice: one clause with twice the boost (the last digit).
* `multi_match` of type `most_fields` or `bool_prefix` with a `tie_breaker`: it is applied.
* A `boost` that is not a power of two: the last digit (the boost is multiplied by k1 + 1 before the idf).
* A key beside the field of `match`, `term`, `prefix`, `range` and the other queries of one field (`boost`, `_name`, a
  second field) is an error, as in Elasticsearch; before, `boost` and `_name` there were ignored or taken. Only
  `terms` takes them there (`terms_set` refuses them with its own message). A boost of a clause inside a span query
  is an error too.
* `terms` on a `text` field finds the documents with any of the terms (before, it found none).
* `bool` without clauses scores every document 1, as `match_all` (before, 0).
* `multi_match` of type `cross_fields` over text fields of one analyzer: the document frequencies of each word are
  blended over the fields (the scores change).
* `span_near` with `in_order: false`: of two clauses at the same place, the one that moves on is the one Lucene
  moves, which can change how often a document matches.
* Highlighting of `match_phrase_prefix` with a `slop`: the last word is the terms it expands to, so repeated words
  are found as Lucene finds them.
* `match_bool_prefix`: `analyzer`, `operator`, `minimum_should_match` and `fuzziness` (of all words but the last, with
  `prefix_length` and `max_expansions`) are taken into account, and a last word with
  something after it, a space or a removed stop word, is a whole word and not a prefix.

* `minimum_should_match` above the number of clauses or words: nothing matches (before, all of them had to).
* `term`, `terms` and `match` on a `date`: all of the day, hour or minute that is named (before, its first millisecond).
* Dates without a month or a day as a bound that rounds up: see "Dates in `range`" above.
* Bounds of `range` on `float` and `half_float` are rounded to the width of the field, and a `half_float` holds the
  number of 16 bits that ES shows. Integers are compared with all their digits, and a bound that is no number of the
  type (`2147483648` on an `integer`) is refused.
* `multi_match` searches numeric, date and boolean fields, too; a text that is no value of them is refused unless
  `lenient` is set, which it is by itself for all fields (`*`). `cross_fields` takes the fields of each analyzer apart.
* `match` with a `fuzziness` on a `keyword` field is fuzzy, and refused on numbers, dates and the like.
* `term` on a `boolean` scores by how rare the value is. `ids` takes a `boost`.
* `max_expansions`, `prefix_length` and `slop` that are no number, or out of range, are refused.

A last digit still differs where two words of a fuzzy `match` stand for the same indexed word: Lucene joins the two.

BM25 with Lucene arithmetic (float, SmallFloat norms, k1 + 1 in the weight) — `_score` matches ES to 1e-5.

## SQL and field presentation: differences

* `_sql`: a chain of more than 1,000 operators, `MIN` / `MAX` of a text or keyword and `SELECT` without `FROM` are
  refused; `date_nanos` have milliseconds. `params` with values, `runtime_mappings`, `catalog`, `project_routing`, a
  `time_zone` other than UTC, `index_include_frozen` and `allow_partial_search_results` that are true, and the formats
  `yaml`, `cbor` and `smile` (also the binary answers the JDBC, ODBC and CLI clients ask for) are refused, too.
* `_sql` with `fetch_size`: the rows come in pages, each with a `cursor` (the header `Cursor` for `csv`, `tsv` and `txt`)
  until there are no more, as they were when the first page was read, whatever is written meanwhile. A cursor lives for
  `page_timeout` after each page, is that of the credential that asked (for another one it is not there) and can be read
  at any node. It keeps a point in time open and counts among them; `_sql/close` frees it. The rights are looked at again
  for every page. What is ordered by an aggregate is computed once, and its rows are kept like an asynchronous answer, on
  one node: they are gone when that node is, and after their last page (Elasticsearch gives that page again).
* `_sql` with `wait_for_completion_timeout`: asynchronous, with `keep_on_completion` and `keep_alive`, under the limits of
  asynchronous searches. `GET _sql/async/{id}` and `_sql/async/status/{id}`; it is deleted with
  `DELETE _sql/async/delete/{id}`, the path Elasticsearch has.
* `_sql/translate`: the search Elasticsearch gives for the same statement; the names of aggregations are numbers made by
  this server. It may nest or order conditions that mean the same in another way, and translates `NOT` of a boolean
  column, where Elasticsearch fails. Conditions on computed values or between columns, `NULL` in a comparison, `HAVING`
  with arithmetic, `ORDER BY` a computed column, `NULLS FIRST / LAST` and the options of `MATCH` and `QUERY` are refused.
* `fields`: values that `copy_to` brings from several fields may come in another order; `docvalue_fields: ["*"]` leaves out the fields without doc values.
* `_termvectors`, `_mtermvectors`: text fields only, whatever their `term_vector` (Elasticsearch leaves out the fields without
  stored vectors when no `fields` are given, and the positions that are not stored);
  `filter`, `per_field_analyzer`, `dfs`, `version` and `version_type` are refused; the statistics are those of the
  index (Elasticsearch: of one shard) and left out for an alias with a filter.
* `_validate/query`: errors are given as `type: reason`; `all_shards` is not looked at.

## ES|QL

`POST /_query`, `POST /_query/async` and views (`_query/view/{name}`). The language is that of 9.5.7: the answers, the
warnings and the texts of the errors were compared with a real one, function by function over the types, with null and
with several values (some 9,900 recorded answers are tests: `testdata/es_recorded_esql*.jsonl`).

* Commands: `FROM` with `METADATA` and patterns, `ROW`, `SHOW INFO`, `WHERE`, `EVAL`, `STATS ... BY` with a `WHERE` of
  every aggregate, `INLINE STATS`, `SORT`, `LIMIT` (`BY` too), `KEEP`, `DROP`, `RENAME`, `MV_EXPAND`, `DISSECT`, `GROK`;
  `SET time_zone`.
* `params`: by position (`?`, `?1`), by name (`?name`), and `??name` for names of fields and functions.
* Functions: of numbers, texts, dates (with spans of time, `NOW`, `DATE_TRUNC`, `BUCKET` by a span or by a number of
  buckets), addresses, versions, several values (`MV_*`), ranges of dates, conditions (`CASE`, `COALESCE`,
  `GREATEST`, ...), `JSON_EXTRACT`, `FIELD_EXTRACT`, hashes, conversions (`::` too), and geo (`ST_*`, `TO_GEO*`).
  Aggregates: `COUNT`, `COUNT_DISTINCT`, `MIN`, `MAX`, `SUM`, `AVG`, `MEDIAN`, `MEDIAN_ABSOLUTE_DEVIATION`,
  `PERCENTILE`, `STD_DEV`, `VARIANCE`, `WEIGHTED_AVG`, `VALUES`, `TOP`, `FIRST`, `LAST`, `EARLIEST`, `LATEST`, `SAMPLE`,
  `PRESENT`, `ABSENT`, `ST_CENTROID_AGG`, `ST_EXTENT_AGG`. A name nobody knows gets the "did you mean" of Elasticsearch.
* Full text: `MATCH`, `field:"text"`, `MATCH_PHRASE`, `QSTR`, `KQL` with their options, `METADATA _score` and `SCORE()`,
  in the places Elasticsearch allows (`WHERE`, the `WHERE` of an aggregate, `EVAL` within `SCORE`) and with its scores.
  They are searches of the index (the queries of `_search`), also within `OR` and beside other functions; `MATCH` of a
  column that no index has compares the values. The scores are those of each shard, as in a search.
* A view cannot be made while a node older than 1.4.0 is in the cluster (400): that one would give its name to an alias or
  an index. What a user may not read fails behind a view, too, and the error names it, as in Elasticsearch.
* A condition of indexed fields and constants alone is answered by the index and compares as it does, as in Elasticsearch:
  `x == -0.0` does not find 0.0 there, where a value is worked out for every row (`COALESCE(x == -0.0, false)`) it does.
* Views and indices together in `FROM`, with the columns of all of them; a view that does not fit the others is refused
  with the text of Elasticsearch.
* Several values of a field: a function gives null and a warning, `STATS ... BY` puts the row into the group of each.
* Fields: `keyword`, `constant_keyword`, `wildcard`, `text`, numbers with `unsigned_long` and `scaled_float`, `boolean`,
  `date`, `date_nanos`, `ip`, `version`, `geo_point`, `geo_shape`, `flattened`, as they are indexed (`null_value`,
  `ignore_above`, normalizer, `copy_to`, precision of the type). A field that has another type in another index has to be
  converted, as in Elasticsearch. Types Elasticsearch does not read either are `unsupported` and null.

Refused with 400, never answered in another way:

* full text over a view together with others, when another command than `WHERE` and `SORT` is before it; full text for
  scores and within conditions as long as a node older than 1.4 is in the cluster;
* `ENRICH`, `LOOKUP JOIN`, `FORK`, `FUSE`, `SAMPLE` as a command, `CHANGE_POINT`, `RERANK`, `COMPLETION`, `URI_PARTS`,
  `REGISTERED_DOMAIN`, `USER_AGENT`, `IP_LOCATION`, `TS` and the functions of time series, `CATEGORIZE`, `DECAY`,
  `CHUNK`, `SPARKLINE`;
* subqueries in `FROM` and `IN`;
* a query that reads a `dense_vector`, `histogram`, `date_range`, `aggregate_metric_double` or `shape` field of which
  documents have values: name the other fields with `KEEP`;
* `ST_SIMPLIFY` and `ST_GEOMETRYTYPE` of several shapes in one document, `TO_GEOPOINT` of a text with another shape;
* a `format` other than json, `profile`, `SET unmapped_fields` other than the default, `approximation`, months and days
  in another language than English.

Known differences: a `text` field that was added to the mapping after a document finds it by its words (they are
indexed from `_source`, unless it left them out and a merge removed them; Elasticsearch indexes only what comes later); the score of a key of a `flattened` field counts
the documents with that key, not those with any; what is similar to an unknown name is looked for among all fields, not
only those the query names; of several problems in a query the first is told, not all ("Found 2 problems"); groups without a
`SORT`, and rows that are equal by it, may come in another order; an `unsigned_long` ends at 2^63-1; functions that need
a paid licence there (`ST_GEOHEX` of shapes, `ST_EXTENT_AGG` of shapes, ...) answer here; the statistics
(`documents_found`, `cpu_nanos`, ...) are counts of this server; a condition with a constant that the field cannot have
(`dn == TO_DATETIME("9999-12-31")` of a `date_nanos`) finds the rows it holds for, where Elasticsearch refuses it in a
`WHERE` and answers it in an `EVAL`; a function that fails for a row says "evaluation of [...] failed, treating result
as null" also where Elasticsearch, whose function reads the field itself, says "warnings during evaluation of [...]".

How it runs: conditions the index can answer are part of the search. The rows
are read from doc values on the nodes of the shards, whatever index, alias or number of nodes; only a column that has
none (a plain `text`, `geo_shape`, a field with `doc_values: false`) is read from `_source`, and only that one.
1M log rows on one Mac: groups, percentiles and sorts take 0.12-0.4 s on one server, 0.16-0.2 s on three nodes with three
shards (4.0-4.4 s when the rows came from `_source`), the same through a filtered alias; with one `text` column 1.35 s and
0.9 s. `COUNT(*)` alone reads nothing on one server without a filter; elsewhere it counts the rows, 0.1 s here. Groups are kept in memory that counts
against the limit of searches (refused beyond it, as for aggregations), and a query ends when its client closes the connection or `_query/async/{id}` is deleted. A
query without a `LIMIT` gives 1,000 rows, one with it 10,000 at most; a `LIMIT` before other commands takes as many as
it says. The full `geopoint` corpus of Rally (60M documents) was not run.

## Rally

Elastic Rally 2.13.0 runs against this server: `esrally race --pipeline=benchmark-only --target-hosts=HOST:PORT
--track=NAME`. Checked on 2026-12-03 in `--test-mode` (1,000 documents per corpus), default challenge of each
track, on an empty server. Rally expects an empty cluster: several tracks search all indices, so indices left
by another race make their queries fail.

| track | result | operations that fail, and why |
|---|---|---|
| `geonames` | passes, 30 operations, no errors | — |
| `http_logs` | passes, 31 operations, no errors | — (the default challenge has no `grok` pipeline; `grok` is implemented) |
| `pmc` | passes, 7 operations, no errors | — |
| `nested` | passes, 8 operations, no errors | — |
| `dense_vector` | passes, 11 operations, no errors | — |
| `nyc_taxis` | passes, 8 operations, no errors | — |
| `metricbeat` | finishes, all 7 operations pass (test mode, 2026-12-05) | — |
| `geopointshape` | finishes, all 21 operations pass (test mode, 2026-12-05) | — |
| `geoshape` | finishes, all 54 operations pass (test mode, 2026-12-05) | — |
| `eql` | finishes, all 25 operations pass (test mode, 2026-12-05) | — |
| `geopoint` | finishes, all 62 operations pass | — (ES 9.5.7 under a basic licence refuses the 3 `geohex` operations) |

What Rally reads besides the track's own requests: `_nodes/stats` and `_nodes` (telemetry), `_stats?level=shards`
(summary), `_forcemerge?wait_for_completion=false` with `GET /_tasks/{id}` (tracks that merge in `polling`
mode), `profile` of a search with a `knn` section (`dense_vector` reads `dfs.knn[].vector_operations_count`,
here the number of vectors a query was compared with).

Numbers Rally prints that mean nothing here, because the server does not keep these counters: cumulative
indexing, merge, refresh and flush times and counts, GC times, segment memory. Throughput, latency, service
time, error rate, store size and segment count are real.

### `geopoint` per operation (2026-12-04, test mode)

| operations | ES 9.5.7 (basic) | ryntar |
|---|---|---|
| 59 operations: indexing, `geo_shape` / `geo_bounding_box` / `geo_distance` / `geo_polygon` / `geo_grid` queries, `geohash_grid` / `geotile_grid` / `geo_centroid` aggregations, their `*-esql` forms | success | success; responses match the reference (rows without `SORT` as a set) |
| `geoGrid_geohex-esql`, `geoGrid_aggs_geohex-esql` | `verification_exception`, licence non-compliant | success (2026-12-05) |
| `geoGrid_aggs_geohex` | 403 `security_exception` | success (2026-12-05) |

## Known differences

1. **The ICU tokenizer on rare characters.** `icu_tokenizer` and `icu_analyzer` match Elasticsearch on the bench
   languages and the hard cases, but which single characters are words is decided by current Unicode properties,
   while the reference runs rule tables compiled into Lucene's ICU module from older data. About 8,700 code points
   differ when given alone: Tangut, Khitan and Nushu ideographs, hentaigana, a few Southeast Asian scripts without
   a dictionary, symbols that were pictographs in older emoji data, letters added in Unicode 17. The `standard`
   tokenizer has no such difference: it runs Lucene's grammar over the Unicode 12.1 tables the grammar is compiled
   against, and agrees with the reference on every code point.
2. **Files with words** (`synonyms_path`, `user_dictionary`, ...) are kept with the index when it is created and are not
   read again when the index is opened, see [Files with words](#files-with-words).
3. **Arrays** of keyword, numeric, date and boolean values and arrays of objects are supported with the
   Elasticsearch doc-values semantics (ADR-0033): any value matches a query, sorting takes the smallest value
   ascending and the largest descending, metrics see every value, a bucket counts a document once. Arrays of
   `geo_point` values too: a geo query matches when some point does (`within` when all do), `_geo_distance`
   sorts and decay functions take the nearest point (or the `mode`), `geo_bounds` / `geo_centroid` see every
   point, a grid or distance bucket counts a document once. Distances that are sorted, scored or aggregated are
   Lucene's `SloppyMath.haversinMeters` over the 32-bit doc values, to the bit. Arrays of objects are flattened
   unless the field is `nested`.
4. **`reason` texts** in errors match in meaning and type, but not always verbatim (for example, the position `[1:17]`
   in a field parse error).
5. **Cluster mode** (`--masters`) places replicas and survives the loss of a data node (ADR-0032). A cluster of
   several nodes needs an object store that all of them reach: `--store` (`RYNTAR_STORE`) with
   `gcs://bucket/prefix`, or `file:///a/shared/folder`. A shard whose nodes are all lost is read from there. A single
   node keeps `number_of_replicas` > 0 unassigned and reports `yellow`, as single-node ES does. Cross-cluster
   features are absent in both modes. In a cluster `_stats` takes the numbers of every shard from the node of its
   primary; `percolate` queries, `suggest` (term and phrase suggestions of every shard reduced as Elasticsearch
   reduces them), data streams, rollover, the `_block` API and index lifecycle policies (run by the leader) work as
   on a single node. `_cluster/stats`, `_segments`, `_cat/segments`, `_cat/shards[/{index}]` and the statistics of
   `_termvectors` take every shard from the node of its primary. A change that a node has not applied within its time is
   made and answered with `acknowledged: false`. `index.unassigned.node_left.delayed_timeout` is not applied: the copies
   of a node that left are made on others at once. `_ryntar/termstats` is refused, it knows the shards of one node only.
6. **Results with several segments in a shard**: the metric summation order is the same as ES's for one segment;
   after `_forcemerge?max_num_segments=1` (as in the bench) the match is exact when the merged segment keeps
   the documents in the order they were indexed. Floating-point sums of sub-aggregations reduced over several
   shards (for example under `composite`) can differ in the last digit.
7. **Stricter than Elasticsearch by design**: HTTP framing (see the HTTP table), deadlines for slow clients, the
   limit on open points in time, and the role required for an unclassified write endpoint (`admin`).
   A document id may contain a slash when it is sent encoded (`%2F`), as in Elasticsearch.
8. **Unknown query parameters** are ignored; Elasticsearch refuses them with 400.
9. **`version` fields**: pre-release versions in which one identifier continues another with a hyphen
   (`1.0.0-a.b` and `1.0.0-a-b`) sort the other way round. A version with a number of more than 25 digits is taken as a
   text that is no version, and sorts after all versions.
10. **Durability**: as in Elasticsearch, a write is on the disk before it is acknowledged. In cluster mode every
   acknowledged bulk is journaled in the object store (ADR-0032); a single node keeps a journal for each index
   (ADR-0046) and does the operations in it again after a crash. Of the settings `index.translog.*` these have an effect
   on a single node: `durability` (`request`, or `async`: a crash of the machine may then lose the writes of the last
   `sync_interval`, a crash of the process alone does not) and `flush_threshold_size` (512 MB). The buffers become
   segments every 30 seconds at least, also with `refresh_interval: -1` (the documents are then visible, too).
   A journal damaged before its end makes its index unavailable (503); its files stay as they are.

11. **Dates with a space** (`2024-05-06 10:00:00`) are taken by a `date` field of the default format, which
   Elasticsearch refuses; dynamic mapping makes no date field of them, as in Elasticsearch.

### Mapping and `geo_shape` notes (2026-12-05)

* A field alias may point to a field declared after it in the same mapping.
* `geo_shape` values may be GeoJSON or WKT of every type but `CIRCLE`, and arrays of them. A shape over the date line is
  split there as in Elasticsearch.
* Coordinates of documents and of `geo_shape` queries are rounded to the lattice of Lucene. A point on any border of a
  polygon belongs to it, one on the border of a hole does not; a shape around a hole is not `within` the polygon; `within`
  a line is refused. Lucene cuts polygons into triangles, and for shapes that only touch at a corner, or run along an
  edge of a concave polygon, its answer may depend on the cut: there ryntar may answer otherwise.
* `geo_grid` queries and the `geohash_grid` / `geotile_grid` / `geohex_grid` aggregations run on `geo_shape`
  fields: a shape counts in every cell it intersects (at most 65,536 cells per shape, otherwise an error).
  ES needs a paid licence for the aggregations on shapes.
* ES|QL reads `geo_shape` columns (points, lines, polygons, multipolygons, envelopes) and the `ST_*` relations on
  them; `ST_ENVELOPE`, `ST_SIMPLIFY` (Douglas–Peucker), `ST_EXTENT_AGG`, and `ST_CENTROID_AGG` over shapes.
* `geo_shape` values may also be `LINESTRING` / `MULTILINESTRING` (WKT or GeoJSON). `geo_bounds` and
  `geo_centroid` run on `geo_shape` fields; the centroid weighs polygons by area and lines by length, and only
  the highest dimension counts, as in ES (planar weights, so the last digits may differ from ES).
* `dynamic` set on a plain object (not only on a `nested` one) governs the new fields under it.

### EQL notes (2026-12-05)

* As in Elasticsearch, an event without a timestamp is found by a query of events, and is in no sequence.
* An EQL search ends after 90 s, an ES|QL query after 10 minutes, with 429 `timeout_exception`.

* Functions `startsWith`, `endsWith`, `stringContains`, `concat`, `length`, `between` and their `~` forms. Every shard
  evaluates them over its columns, as the scripts Elasticsearch makes of them: on every value of a field that has
  several, and a comparison of a value that is not there is false, so `not f(x)` finds the events without `x`.
  `*` and `?` in the text of `stringContains` and `endsWith` are characters (Elasticsearch takes them for wildcards).
* `:` takes a pattern or a list of them, for fields and for functions that give texts.
* `size` goes before the pipes, from the end of the first of them (as in Elasticsearch); then the pipes apply in order.
  `any where true | head n` gives the earliest events; Elasticsearch gives the latest ones when a condition is always true.
* A sequence reads at most 10,000 events of each stage (otherwise an error). Events of the same time are in the order
  of the index; without `head` Elasticsearch may pair them otherwise.
* Refused: `like`, `regex`, `in~`, arithmetic, `?field` in a condition, comments, `` `quoted` `` names, `runs`,
  missing events, samples.
* Optional join keys (`by ?field`): an event without the field joins as null. An event without a required
  key takes no part in a sequence.
