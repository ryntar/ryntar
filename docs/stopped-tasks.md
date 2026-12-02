# Stopped tasks (2026-12-02)

Work was paused to save the usage allowance before the large-scale tests. This file lists what was in progress
and what is left. Everything verified is on `main`; the bench suite matches Elasticsearch 9.5.7 on 498 of 498
requests.

## 1. Rally against coredb — started, no code yet (highest priority)

Goal: `esrally race --pipeline=benchmark-only --target-hosts=<coredb>` completes, first on the `geonames` track in
`--test-mode`, then `nyc_taxis`, `http_logs`, `pmc`, `nested`, `geopoint`, `dense_vector`.

* Nothing was changed in the code for this task. `docs/rally/geonames-es.md` holds a full `geonames` run against
  Elasticsearch 9.5.7 (5,731 s); there is no coredb result yet.
* One attempt was made, against the published image `ryntar/ryntar:0.1.0-alpine3.24`, not against `main`: Rally
  2.13.0 failed after 31 s, before any load, with `KeyError: 'jvm'` at `esrally/telemetry.py:1967`
  (`node["jvm"]["gc"]["collectors"]` read from `GET /_nodes/stats`). That image is older than `main`: `main`
  already returns a `jvm` section with an empty `gc.collectors` (`admin.rs`), so build the server from `main` and
  expect the first failure to be somewhere else. Rebuild and push the image once Rally passes.
* Rally is installed for the user: `~/.local/bin/esrally` (`uv tool install --python 3.13 esrally`, 2.13.0). The
  `geonames` data is downloaded (`~/.rally/benchmarks/data/geonames`, 3.6 GB). The command that was used:
  `esrally race --track=geonames --pipeline=benchmark-only --target-hosts=localhost:9211
  --kill-running-processes --on-error=continue --report-format=markdown --report-file=docs/rally/<name>.md`.
* Expected to be missing: the tasks API (`GET _tasks`, `_tasks/{id}`, `_cat/tasks`, `wait_for_completion=false`),
  which Rally polls to wait for merges.
* Known blockers per track, not to be implemented as part of this task: `http_logs` needs the `grok` ingest
  processor, `nyc_taxis` needs `auto_date_histogram`, `geopoint` needs geo grids.
* The stopped container `coredb-rally` (port 9211, volume `coredb_rally_data`) runs the 0.1.0 image and holds the
  stand's small seed, not track data; remove both and start a container or a local binary built from `main`.

## 2. Missing aggregations — about 10-15% done, unverified

Branch `wip/missing-aggregations` (one commit on top of `main`): the first lines of `rare_terms`, a new
`crates/cdb-server/src/aggs/` directory and edits in five files. It builds; no test, comparison or benchmark was
run on it. Treat it as a sketch — starting again from `main` is as reasonable as continuing it.

Order that was planned: `rare_terms`, `top_metrics`, `sampler` / `diversified_sampler`, `significant_terms`,
`auto_date_histogram`, `geohash_grid` / `geotile_grid` (and making `geo_bounds` / `geo_centroid` print the
reference's numbers: it aggregates quantised doc values), then the cheap ones (`matrix_stats`, `t_test`,
`string_stats`, `rate`, numeric `format`).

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

* **Open reliability defect: segments and file descriptors grow under overwrite.** In an 85-minute soak on three
  data nodes the segment count went from about 170 to 330 and open descriptors from about 600 to 1,070 without
  levelling off (`docs/prod-readiness.md`, soak tables): merges lag behind an overwrite workload. Fix the merge
  policy, then repeat the soak; it was only partial.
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

## 4. Stale lines in `compatibility.md`

The API table still says that ingest pipelines and `script` in `_update` are unsupported, and the search section
lists `knn` as unsupported. All three exist (see "Ingest pipelines", "Painless", "Vectors and kNN search").

## 5. GitHub Actions

Both workflows (`ci.yml`, `docker.yml`) start only by hand (`workflow_dispatch`): automatic runs on every push
used up the monthly allowance. Run `gh workflow run ci` before a release, and restore the triggers when the
allowance allows.
