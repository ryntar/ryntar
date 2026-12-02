# Stopped tasks (2026-12-02)

Work was paused to save the usage allowance before the large-scale tests. This file lists what was in progress
and what is left. Everything verified is on `main`; the bench suite matches Elasticsearch 9.5.7 on 498 of 498
requests.

## 1. Rally against coredb — started, no code yet (highest priority)

Goal: `esrally race --pipeline=benchmark-only --target-hosts=<coredb>` completes, first on the `geonames` track in
`--test-mode`, then `nyc_taxis`, `http_logs`, `pmc`, `nested`, `geopoint`, `dense_vector`.

* Nothing was changed in the code. Rally has never been run against coredb from this line of work;
  `docs/rally/geonames-es.md` holds results for Elasticsearch itself only.
* Expected to be missing: the tasks API (`GET _tasks`, `_tasks/{id}`, `_cat/tasks`, `wait_for_completion=false`),
  which Rally polls to wait for merges; possibly fields of `_nodes/stats` that its telemetry reads.
* Known blockers per track, not to be implemented as part of this task: `http_logs` needs the `grok` ingest
  processor, `nyc_taxis` needs `auto_date_histogram`, `geopoint` needs geo grids.
* A Docker volume `coredb_rally_data` from another session's attempt may hold track data.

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

## 4. Stale lines in `compatibility.md`

The API table still says that ingest pipelines and `script` in `_update` are unsupported, and the search section
lists `knn` as unsupported. All three exist (see "Ingest pipelines", "Painless", "Vectors and kNN search").

## 5. GitHub Actions

Both workflows (`ci.yml`, `docker.yml`) start only by hand (`workflow_dispatch`): automatic runs on every push
used up the monthly allowance. Run `gh workflow run ci` before a release, and restore the triggers when the
allowance allows.
