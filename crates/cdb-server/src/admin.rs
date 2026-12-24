//! Introspection and administration APIs of a node: `_stats`, `_segments`, `_cat/*`, `_cluster/*`, `_nodes/*`,
//! `_resolve/index`, cluster settings and the informational endpoints clients probe (`_license`, `_xpack`).
//! Numbers come from the shards this node holds.
use crate::api::{body_json, format_bytes, ok, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::Index;
use cdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};

/// Process start, for uptimes.
static STARTED: cdb_common::sync::LazyLock<(std::time::Instant, u128)> =
    cdb_common::sync::LazyLock::new(|| (std::time::Instant::now(), crate::util::now_ms()));

pub fn mark_started() {
    let _ = &*STARTED;
}

/// What one index (or one shard copy) holds on this node.
#[derive(serde::Serialize, serde::Deserialize, Clone)]
pub(crate) struct IndexNumbers {
    pub(crate) docs: u64,
    deleted: u64,
    bytes: u64,
    segments: u64,
    /// shards merging now
    merging: u64,
}

impl IndexNumbers {
    const ZERO: IndexNumbers = IndexNumbers {
        docs: 0,
        deleted: 0,
        bytes: 0,
        segments: 0,
        merging: 0,
    };

    fn add(&mut self, o: &IndexNumbers) {
        self.docs += o.docs;
        self.deleted += o.deleted;
        self.bytes += o.bytes;
        self.segments += o.segments;
        self.merging += o.merging;
    }
}

/// What each shard of an index holds on this node.
pub(crate) fn shard_numbers(i: &Index) -> Vec<IndexNumbers> {
    i.shards
        .iter()
        .map(|s| {
            let mut n = IndexNumbers::ZERO;
            let snap = s.snapshot();
            for st in &snap.segs {
                n.docs += st.live_count();
                n.deleted += st.deletes.as_ref().map_or(0, |d| d.len());
                n.segments += 1;
            }
            n.bytes = i.shard_store_bytes(s.id, &snap);
            n.merging = s.merging_now() as u64;
            n
        })
        .collect()
}

fn numbers(_srv: &Server, i: &Index) -> IndexNumbers {
    let mut n = IndexNumbers::ZERO;
    shard_numbers(i).iter().for_each(|s| n.add(s));
    n
}

/// (store bytes, largest primary shard in bytes, most documents of a primary shard) of an index.
pub(crate) fn rollover_numbers(_srv: &Server, i: &Index) -> (u64, u64, u64) {
    rollover_numbers_of(&shard_numbers(i))
}

/// Total size, largest primary shard size and largest primary shard document count.
pub(crate) fn rollover_numbers_of(shards: &[IndexNumbers]) -> (u64, u64, u64) {
    let total = shards.iter().map(|s| s.bytes).sum();
    let size = shards.iter().map(|s| s.bytes).max().unwrap_or(0);
    let docs = shards.iter().map(|s| s.docs).max().unwrap_or(0);
    (total, size, docs)
}

fn replicas(i: &Index) -> u32 {
    i.settings.read().map(|s| s.replicas).unwrap_or(0)
}

/// The copies nowhere to be found that one answer lists one by one: an index may ask for 2^31 of each shard.
pub(crate) const MAX_LISTED: usize = 20_000;

/// How many of `n` such copies are listed, `left` being those the answer has room for.
pub(crate) fn list_some(left: &mut usize, n: usize) -> usize {
    let n = n.min(*left);
    *left -= n;
    n
}

/// Health of an index on a single node: replicas have nowhere to go, so an index that asks for them is yellow.
fn health_of(i: &Index) -> &'static str {
    if replicas(i) > 0 {
        "yellow"
    } else {
        "green"
    }
}

pub(crate) fn shards_header(list: &[Arc<Index>]) -> J {
    let primaries: u64 = list.iter().map(|i| i.shard_count() as u64).sum();
    let total: u64 = list
        .iter()
        .map(|i| i.shard_count() as u64 * (1 + replicas(i) as u64))
        .sum();
    json!({"total": total, "successful": primaries, "failed": 0})
}

/// The statistics object of `_stats` for a set of numbers. Counters this server does not keep are zero.
fn stats_object(n: &IndexNumbers, shards: u64, metrics: &Option<Vec<&str>>) -> J {
    let all: [(&str, J); 20] = [
        (
            "docs",
            json!({"count": n.docs, "deleted": n.deleted, "total_size_in_bytes": n.bytes}),
        ),
        ("shard_stats", json!({"total_count": shards})),
        (
            "store",
            json!({"size_in_bytes": n.bytes, "total_data_set_size_in_bytes": n.bytes, "reserved_in_bytes": 0}),
        ),
        (
            "indexing",
            json!({
                "index_total": 0, "index_time_in_millis": 0, "index_current": 0, "index_failed": 0,
                "index_failed_due_to_version_conflict": 0, "delete_total": 0, "delete_time_in_millis": 0,
                "delete_current": 0, "noop_update_total": 0, "is_throttled": false, "throttle_time_in_millis": 0,
                "write_load": 0.0, "recent_write_load": 0.0, "peak_write_load": 0.0
            }),
        ),
        (
            "get",
            json!({
                "total": 0, "time_in_millis": 0, "exists_total": 0, "exists_time_in_millis": 0,
                "missing_total": 0, "missing_time_in_millis": 0, "current": 0
            }),
        ),
        (
            "search",
            json!({
                "open_contexts": 0, "query_total": 0, "query_time_in_millis": 0, "query_current": 0,
                "query_failure": 0, "fetch_total": 0, "fetch_time_in_millis": 0, "fetch_current": 0,
                "fetch_failure": 0, "scroll_total": 0, "scroll_time_in_millis": 0, "scroll_current": 0,
                "suggest_total": 0, "suggest_time_in_millis": 0, "suggest_current": 0, "recent_search_load": 0.0
            }),
        ),
        (
            "merges",
            json!({
                // (vector graphs still built for new segments count as merges under way)
                "current": n.merging + crate::vectors::graphs_pending() as u64, "current_docs": 0,
                "current_size_in_bytes": 0,
                "total": 0, "total_time_in_millis": 0,
                "total_docs": 0, "total_size_in_bytes": 0, "total_stopped_time_in_millis": 0,
                "total_throttled_time_in_millis": 0, "total_auto_throttle_in_bytes": 20971520
            }),
        ),
        (
            "refresh",
            json!({
                "total": 0, "total_time_in_millis": 0, "external_total": 0, "external_total_time_in_millis": 0,
                "listeners": 0
            }),
        ),
        (
            "flush",
            json!({
                "total": 0, "periodic": 0, "total_time_in_millis": 0, "total_time_excluding_waiting_on_lock_in_millis": 0
            }),
        ),
        ("warmer", json!({"current": 0, "total": 0, "total_time_in_millis": 0})),
        (
            "query_cache",
            json!({
                "memory_size_in_bytes": 0, "total_count": 0, "hit_count": 0, "miss_count": 0, "cache_size": 0,
                "cache_count": 0, "evictions": 0
            }),
        ),
        (
            "fielddata",
            json!({"memory_size_in_bytes": 0, "evictions": 0, "global_ordinals": {"build_time_in_millis": 0}}),
        ),
        ("completion", json!({"size_in_bytes": 0})),
        (
            "segments",
            json!({
                "count": n.segments, "memory_in_bytes": 0, "terms_memory_in_bytes": 0,
                "stored_fields_memory_in_bytes": 0, "term_vectors_memory_in_bytes": 0, "norms_memory_in_bytes": 0,
                "points_memory_in_bytes": 0, "doc_values_memory_in_bytes": 0, "index_writer_memory_in_bytes": 0,
                "version_map_memory_in_bytes": 0, "fixed_bit_set_memory_in_bytes": 0,
                "max_unsafe_auto_id_timestamp": -1, "file_sizes": {}
            }),
        ),
        (
            "translog",
            json!({
                "operations": 0, "size_in_bytes": 0, "uncommitted_operations": 0, "uncommitted_size_in_bytes": 0,
                "earliest_last_modified_age": 0
            }),
        ),
        (
            "request_cache",
            json!({"memory_size_in_bytes": 0, "evictions": 0, "hit_count": 0, "miss_count": 0}),
        ),
        (
            "recovery",
            json!({
                "current_as_source": 0, "current_as_source_queued": 0, "current_as_target": 0,
                "current_as_target_queued": 0, "current_from_store": 0, "current_from_store_queued": 0,
                "throttle_time_in_millis": 0
            }),
        ),
        (
            "bulk",
            json!({
                "total_operations": 0, "total_time_in_millis": 0, "total_size_in_bytes": 0, "avg_time_in_millis": 0,
                "avg_size_in_bytes": 0
            }),
        ),
        (
            "dense_vector",
            json!({"value_count": 0, "off_heap": {
                "total_size_bytes": 0, "total_veb_size_bytes": 0, "total_vec_size_bytes": 0, "total_veq_size_bytes": 0,
                "total_vex_size_bytes": 0, "total_cenivf_size_bytes": 0, "total_clivf_size_bytes": 0
            }}),
        ),
        ("sparse_vector", json!({"value_count": 0})),
    ];
    let mut out = Map::new();
    for (name, v) in all {
        // shard_stats belongs to the complete set only
        let wanted = match metrics {
            None => true,
            Some(m) => m.contains(&name) || (name != "shard_stats" && m.contains(&"_all")),
        };
        if wanted {
            out.insert(name.to_string(), v);
        }
    }
    J::Object(out)
}

/// The `indices` section of a node's stats: that of `_stats`, with the mapping counters after `bulk`.
fn node_indices_stats(n: &IndexNumbers, shards: u64) -> J {
    let J::Object(all) = stats_object(n, shards, &None) else {
        return J::Null;
    };
    let mut out = Map::new();
    for (k, v) in all {
        let bulk = k == "bulk";
        out.insert(k, v);
        if bulk {
            out.insert(
                "mappings".into(),
                json!({
                    "total_count": 0, "total_estimated_overhead_in_bytes": 0, "total_segments": n.segments,
                    "total_segment_fields": 0, "average_fields_per_segment": 0
                }),
            );
        }
    }
    J::Object(out)
}

/// `GET /_stats`, `/_stats/{metric}`, `/{index}/_stats`, `/{index}/_stats/{metric}`; `level` is `cluster`,
/// `indices` (the default) or `shards`.
pub fn stats(srv: &Server, req: &Request, expr: Option<&str>, metric: Option<&str>) -> EsResult<Response> {
    stats_with(srv, req, expr, metric, &|i| Ok(shard_numbers(i)))
}

/// `_stats` with the numbers of every shard of an index taken from `numbers` (in cluster mode, from the
/// nodes that hold the primaries).
pub(crate) fn stats_with(
    srv: &Server,
    req: &Request,
    expr: Option<&str>,
    metric: Option<&str>,
    numbers: &dyn Fn(&Index) -> EsResult<Vec<IndexNumbers>>,
) -> EsResult<Response> {
    let level = req.param("level").unwrap_or("indices");
    if !["cluster", "indices", "shards"].contains(&level) {
        return Err(EsError::illegal(format!(
            "level parameter must be one of [cluster] or [indices] or [shards] but was [{level}]"
        )));
    }
    const KNOWN: [&str; 21] = [
        "_all",
        "docs",
        "store",
        "indexing",
        "get",
        "search",
        "merge",
        "merges",
        "refresh",
        "flush",
        "warmer",
        "query_cache",
        "fielddata",
        "completion",
        "segments",
        "translog",
        "request_cache",
        "recovery",
        "bulk",
        "dense_vector",
        "sparse_vector",
    ];
    let metrics: Option<Vec<&str>> = match metric {
        None => None,
        Some(m) => {
            let list: Vec<&str> = m.split(',').map(|x| if x == "merge" { "merges" } else { x }).collect();
            if let Some(bad) = list.iter().find(|x| !KNOWN.contains(x)) {
                return Err(EsError::illegal(format!(
                    "request [/_stats/{m}] contains unrecognized metric: [{bad}]"
                )));
            }
            if list.contains(&"_all") {
                None
            } else {
                Some(list)
            }
        }
    };
    let list = srv.cat().resolve(expr.unwrap_or("_all"), true)?;
    let mut total = IndexNumbers::ZERO;
    let mut indices = Map::new();
    let mut shard_total = 0u64;
    for i in &list {
        let per_shard = numbers(i)?;
        let mut n = IndexNumbers::ZERO;
        per_shard.iter().for_each(|s| n.add(s));
        let shards = i.shard_count() as u64;
        let s = stats_object(&n, shards, &metrics);
        let mut entry = json!({"uuid": i.uuid, "health": health_of(i), "status": "open", "primaries": s, "total": s});
        if level == "shards" {
            let mut by_shard = Map::new();
            for (id, sn) in per_shard.iter().enumerate() {
                let mut copy = Map::new();
                copy.insert(
                    "routing".to_string(),
                    json!({"state": "STARTED", "primary": true, "node": crate::obs::node_id(), "relocating_node": null}),
                );
                if let J::Object(o) = stats_object(sn, 1, &metrics) {
                    copy.extend(o);
                }
                by_shard.insert(id.to_string(), json!([copy]));
            }
            entry["shards"] = J::Object(by_shard);
        }
        indices.insert(i.name.clone(), entry);
        total.add(&n);
        shard_total += shards;
    }
    let all = stats_object(&total, shard_total, &metrics);
    let mut out = json!({"_shards": shards_header(&list), "_all": {"primaries": all, "total": all}});
    if level != "cluster" {
        out["indices"] = J::Object(indices);
    }
    ok(out)
}

/// The segments of a shard: `{"n", "docs", "deleted", "bytes"}` each.
pub(crate) fn segment_rows(s: &crate::index::Shard) -> Vec<J> {
    s.snapshot()
        .segs
        .iter()
        .enumerate()
        .map(|(n, st)| {
            json!({"n": n, "docs": st.live_count(), "deleted": st.deletes.as_ref().map_or(0, |d| d.len()),
                   "bytes": st.seg.store_bytes(None)})
        })
        .collect()
}

/// One shard of `_segments`, from its `segment_rows`.
pub(crate) fn segments_shard_json(node: &str, rows: &[J]) -> J {
    let mut segs = Map::new();
    for g in rows {
        let n = g["n"].as_u64().unwrap_or(0);
        segs.insert(
            format!("_{n}"),
            json!({
                "generation": n, "num_docs": g["docs"], "deleted_docs": g["deleted"], "size_in_bytes": g["bytes"],
                "committed": true, "search": true, "version": "10.5.2", "compound": false, "attributes": {}
            }),
        );
    }
    json!({
        "routing": {"state": "STARTED", "primary": true, "node": node},
        "num_committed_segments": rows.len(), "num_search_segments": rows.len(),
        "segments": segs
    })
}

/// `GET /_segments`, `/{index}/_segments`.
pub fn segments(srv: &Server, expr: Option<&str>) -> EsResult<Response> {
    let list = srv.cat().resolve(expr.unwrap_or("_all"), true)?;
    let mut indices = Map::new();
    for i in &list {
        let mut shards = Map::new();
        for s in &i.shards {
            shards.insert(
                s.id.to_string(),
                json!([segments_shard_json(crate::obs::node_id(), &segment_rows(s))]),
            );
        }
        indices.insert(i.name.clone(), json!({ "shards": shards }));
    }
    ok(json!({"_shards": shards_header(&list), "indices": indices}))
}

/// `GET /_recovery`, `/{index}/_recovery`: every shard of a single node is recovered from its own store.
pub fn recovery(srv: &Server, expr: Option<&str>) -> EsResult<Response> {
    let list = srv.cat().resolve(expr.unwrap_or("_all"), true)?;
    let mut out = Map::new();
    for i in &list {
        let n = numbers(srv, i);
        let shards: Vec<J> = i
            .shards
            .iter()
            .map(|s| {
                json!({
                    "id": s.id, "type": "EXISTING_STORE", "stage": "DONE", "primary": true,
                    "start_time_in_millis": STARTED.1 as u64, "stop_time_in_millis": STARTED.1 as u64,
                    "total_time_in_millis": 0,
                    "source": {"bootstrap_new_history_uuid": false},
                    "target": {"id": crate::obs::node_id(), "host": "127.0.0.1", "name": srv.conf.node_name},
                    "index": {
                        "size": {"total_in_bytes": n.bytes, "reused_in_bytes": n.bytes, "recovered_in_bytes": 0, "percent": "100.0%"},
                        "files": {"total": n.segments, "reused": n.segments, "recovered": 0, "percent": "100.0%"},
                        "total_time_in_millis": 0, "source_throttle_time_in_millis": 0, "target_throttle_time_in_millis": 0
                    },
                    "translog": {"recovered": 0, "total": 0, "percent": "100.0%", "total_on_start": 0, "total_time_in_millis": 0},
                    "verify_index": {"check_index_time_in_millis": 0, "total_time_in_millis": 0}
                })
            })
            .collect();
        out.insert(i.name.clone(), json!({ "shards": shards }));
    }
    ok(J::Object(out))
}

/// `GET|POST /{index}/_search_shards`.
pub fn search_shards(srv: &Server, expr: Option<&str>) -> EsResult<Response> {
    let list = srv.cat().resolve(expr.unwrap_or("_all"), true)?;
    let mut shards = Vec::new();
    let mut indices = Map::new();
    for i in &list {
        indices.insert(i.name.clone(), json!({}));
        for s in &i.shards {
            shards.push(json!([{
                "state": "STARTED", "primary": true, "node": crate::obs::node_id(), "relocating_node": null,
                "shard": s.id, "index": i.name, "allocation_id": {"id": format!("{}-{}", i.uuid, s.id)}
            }]));
        }
    }
    ok(json!({"nodes": {crate::obs::node_id(): node_brief(srv)}, "indices": indices, "shards": shards}))
}

fn node_brief(srv: &Server) -> J {
    json!({
        "name": srv.conf.node_name, "ephemeral_id": crate::obs::node_id(),
        "transport_address": "127.0.0.1:9300", "external_id": srv.conf.node_name,
        "attributes": {}, "roles": ROLES, "version": srv.conf.version
    })
}

const ROLES: [&str; 3] = ["data", "ingest", "master"];

/// `POST /_flush`, `/{index}/_flush`, `_cache/clear` and the like: operations whose effect this storage engine
/// has continuously (segments are durable when published), acknowledged for the shards addressed.
pub fn acknowledge_shards(srv: &Server, expr: Option<&str>) -> EsResult<Response> {
    let list = srv.cat().resolve(expr.unwrap_or("_all"), true)?;
    ok(json!({ "_shards": shards_header(&list) }))
}

/// `GET /_resolve/index/{expr}`.
pub fn resolve_index(srv: &Server, expr: &str) -> EsResult<Response> {
    let cat = srv.cat();
    let matches = |name: &str| {
        expr.split(',')
            .any(|p| p == name || ((crate::util::named(p, name) || p == "_all") && !name.starts_with(".ds-")))
    };
    let mut indices = Vec::new();
    for (name, _) in cat.indices.iter().filter(|(n, _)| matches(n)) {
        let mut aliases: Vec<&String> = cat
            .aliases
            .iter()
            .filter(|(_, m)| m.contains_key(name))
            .map(|(a, _)| a)
            .filter(|a| crate::scope::visible(&cat, a))
            .collect();
        aliases.sort();
        let mut e = json!({"name": name});
        if !aliases.is_empty() {
            e["aliases"] = json!(aliases);
        }
        e["attributes"] = json!(["open"]);
        e["mode"] = json!("standard");
        indices.push(e);
    }
    let aliases: Vec<J> = cat
        .aliases
        .iter()
        .filter(|(a, _)| matches(a))
        .map(|(a, m)| json!({"name": a, "indices": m.keys().collect::<Vec<_>>()}))
        .collect();
    let streams: Vec<J> = cat
        .meta
        .get("data_streams")
        .into_iter()
        .flatten()
        .filter(|(n, _)| matches(n))
        .map(|(n, d)| json!({"name": n, "backing_indices": d["indices"], "timestamp_field": "@timestamp"}))
        .collect();
    if indices.is_empty() && aliases.is_empty() && streams.is_empty() && !expr.contains('*') && expr != "_all" {
        return Err(EsError::index_not_found(expr));
    }
    ok(json!({"indices": indices, "aliases": aliases, "data_streams": streams}))
}

// ---------------------------------------------------------------------------------------------------------
// cluster

/// `GET /_cluster/settings`.
pub fn cluster_settings_get(srv: &Server, req: &Request) -> EsResult<Response> {
    let m = srv.meta("cluster_settings");
    let section = |name: &str| -> J {
        let flat = m.get(name).map_or_else(|| json!({}), |s| (**s).clone());
        if req.flag("flat_settings") {
            flat
        } else {
            nest(&flat)
        }
    };
    let mut out = json!({"persistent": section("persistent"), "transient": section("transient")});
    if req.flag("include_defaults") {
        let defaults = json!({
            "search.max_buckets": crate::query::limits::MAX_BUCKETS.to_string(),
            "search.default_search_timeout": "-1",
            "indices.query.bool.max_clause_count": crate::query::limits::MAX_CLAUSE_COUNT.to_string(),
            "action.auto_create_index": "true",
            "action.destructive_requires_name": crate::util::destructive_requires_name().to_string(),
            "cluster.name": srv.conf.cluster_name
        });
        out["defaults"] = if req.flag("flat_settings") {
            defaults
        } else {
            nest(&defaults)
        };
    }
    ok(out)
}

fn nest(flat: &J) -> J {
    crate::mapping::nest_settings(flat.as_object().into_iter().flatten())
}

/// Nested settings as flat dotted keys.
fn flatten(prefix: &str, v: &J, out: &mut crate::btree::BTreeMap<String, J>) {
    match v {
        J::Object(o) => {
            for (k, x) in o {
                let p = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten(&p, x, out);
            }
        }
        other if !prefix.is_empty() => {
            out.insert(prefix.to_string(), other.clone());
        }
        _ => {}
    }
}

/// Cluster settings that only describe shard allocation / logging / recovery: on a single node they have
/// nothing to change, so they are stored and echoed as ES does.
const NOOP_SETTING_PREFIXES: &[&str] = &[
    "cluster.routing.allocation.",
    "cluster.routing.rebalance.",
    "cluster.info.",
    "logger.",
    "indices.recovery.",
    "xpack.monitoring.collection.",
];

/// Refuses a cluster setting ES does not know (as ES does) or one whose effect this server does not
/// implement (unless the value is the one in effect), instead of acknowledging it silently.
fn check_cluster_setting(section: &str, key: &str, value: &str) -> EsResult<()> {
    if key == "indices.lifecycle.poll_interval" {
        if crate::util::parse_duration(value).is_none() {
            return Err(EsError::illegal(format!(
                "failed to parse setting [{key}] with value [{value}] as a time value: unit is missing or unrecognized"
            )));
        }
        return Ok(());
    }
    if NOOP_SETTING_PREFIXES.iter().any(|p| key.starts_with(p)) {
        return Ok(());
    }
    if key == "search.default_search_timeout" {
        if value != "-1" && crate::util::parse_duration(value).is_none() {
            return Err(EsError::illegal(format!(
                "failed to parse setting [{key}] with value [{value}] as a time value: unit is missing or unrecognized"
            )));
        }
        return Ok(());
    }
    if key == "xpack.applications.rules.max_rules_per_ruleset" {
        return match value.parse::<i64>() {
            Ok(n) if (1..=1000).contains(&n) => Ok(()),
            Ok(n) => Err(EsError::illegal(format!(
                "Failed to parse value [{n}] for setting [{key}] must be {}",
                if n < 1 { ">= 1" } else { "<= 1000" }
            ))),
            Err(_) => Err(EsError::illegal(format!(
                "Failed to parse value [{value}] for setting [{key}]"
            ))),
        };
    }
    if key == "search.max_buckets" {
        return match value.parse::<i64>() {
            Ok(n) if n >= 0 => Ok(()),
            Ok(n) => Err(EsError::illegal(format!(
                "Failed to parse value [{n}] for setting [{key}] must be >= 0"
            ))),
            Err(_) => Err(EsError::illegal(format!(
                "Failed to parse value [{value}] for setting [{key}]"
            ))),
        };
    }
    let effective = match key {
        "action.destructive_requires_name" => crate::util::destructive_requires_name().to_string(),
        "action.auto_create_index" => "true".to_string(),
        _ => return Err(EsError::illegal(format!("{section} setting [{key}], not recognized"))),
    };
    if value == effective {
        Ok(())
    } else {
        Err(EsError::illegal(format!(
            "{section} setting [{key}] cannot be changed on this server: only the value [{effective}] is supported"
        )))
    }
}

/// Applies the dynamic cluster settings this server implements (`search.max_buckets`,
/// `search.default_search_timeout`), transient over
/// persistent over the default, from the cluster settings in force.
pub fn sync_cluster_settings(srv: &Server) {
    let cs = srv.meta("cluster_settings");
    let n = ["transient", "persistent"]
        .iter()
        .find_map(|s| cs.get(*s)?.get("search.max_buckets")?.as_str()?.parse::<usize>().ok())
        .unwrap_or(crate::query::limits::MAX_BUCKETS);
    crate::query::limits::set_max_buckets(n);
    let t = ["transient", "persistent"]
        .iter()
        .find_map(|s| {
            cs.get(*s)?
                .get("search.default_search_timeout")?
                .as_str()
                .map(String::from)
        })
        .and_then(|v| crate::util::parse_duration(&v));
    crate::query::limits::set_default_search_timeout(t);
}

/// `PUT /_cluster/settings`: settings are stored (and returned) as given; `null` removes one.
pub fn cluster_settings_put(srv: &Server, req: &Request) -> EsResult<Response> {
    let body = body_json(req)?;
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("request body is required"))?;
    if let Some(k) = o.keys().find(|k| !matches!(k.as_str(), "persistent" | "transient")) {
        return Err(EsError::parsing(format!(
            "[cluster_update_settings_request] unknown field [{k}]"
        )));
    }
    if !o.contains_key("persistent") && !o.contains_key("transient") {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: no settings to update;",
        ));
    }
    // (validated as a whole first: a refused setting changes nothing)
    let text = |v: &J| match v {
        J::String(s) => J::String(s.clone()),
        other => J::String(other.to_string()),
    };
    // (and the answer is made first: a long name above many settings is a copy of it in each of theirs, and nothing is
    // refused any more once the first section is changed)
    let mut out = json!({"acknowledged": true, "persistent": {}, "transient": {}});
    let mut changes = Vec::new();
    for section in ["persistent", "transient"] {
        let Some(change) = o.get(section) else { continue };
        let mut flat = crate::btree::BTreeMap::new();
        flatten("", change, &mut flat);
        for (k, v) in &flat {
            let text = match v {
                J::Null => continue,
                J::String(s) => s.clone(),
                other => other.to_string(),
            };
            check_cluster_setting(section, k, &text)?;
        }
        let applied: Map<String, J> = flat
            .iter()
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| (k.clone(), text(v)))
            .collect();
        let applied = J::Object(applied);
        out[section] = if req.flag("flat_settings") {
            applied
        } else {
            nest(&applied)
        };
        changes.push((section, flat));
    }
    let answer = ok(out)?;
    for (section, flat) in changes {
        srv.meta_change("cluster_settings", section, |stored| {
            let mut current: Map<String, J> = stored.and_then(|v| v.as_object().cloned()).unwrap_or_default();
            for (k, v) in &flat {
                if !v.is_null() {
                    current.insert(k.clone(), text(v));
                    continue;
                }
                // `a.b.*: null` resets a group
                match k.strip_suffix('*') {
                    Some(prefix) => current.retain(|name, _| !name.starts_with(prefix)),
                    None => {
                        current.remove(k);
                    }
                }
            }
            Ok(J::Object(current))
        })?;
    }
    Ok(answer)
}

/// `GET /_cluster/state[/{metrics}[/{indices}]]` of a single node.
pub fn cluster_state(srv: &Server, req: &Request, metrics: Option<&str>, expr: Option<&str>) -> EsResult<Response> {
    let flat = req.flag("flat_settings");
    // (before the catalog: the templates are read under the same lock, and a writer between two readers of one thread
    // would wait for the first and keep out the second)
    let templates = srv.templates();
    let cat = srv.cat();
    let list = cat.resolve(expr.unwrap_or("_all"), true)?;
    let node = crate::obs::node_id();
    let wanted = |m: &str| metrics.is_none_or(|x| x == "_all" || x.split(',').any(|p| p == m));
    let mut out = Map::new();
    out.insert("cluster_name".into(), json!(srv.conf.cluster_name));
    out.insert("cluster_uuid".into(), json!(srv.cluster_uuid));
    if wanted("version") {
        out.insert("version".into(), json!(1));
        out.insert("state_uuid".into(), json!(srv.cluster_uuid));
    }
    if wanted("master_node") {
        out.insert("master_node".into(), json!(node));
    }
    if wanted("blocks") {
        out.insert("blocks".into(), json!({}));
    }
    if wanted("nodes") {
        out.insert("nodes".into(), json!({ node: node_brief(srv) }));
    }
    if wanted("metadata") {
        let mut indices = Map::new();
        for i in &list {
            let aliases: Vec<&String> = cat
                .aliases
                .iter()
                .filter(|(_, m)| m.contains_key(&i.name))
                .map(|(a, _)| a)
                .collect();
            let settings = i.settings.read().map(|s| s.shown(&i.name, flat)).unwrap_or(J::Null);
            indices.insert(
                i.name.clone(),
                json!({
                    "version": 1, "mapping_version": 1, "settings_version": 1, "aliases_version": 1,
                    "routing_num_shards": crate::util::routing_num_shards(i.shard_count()),
                    "state": "open", "settings": settings,
                    "mappings": {"_doc": i.mapping().to_json()},
                    "aliases": aliases,
                    "primary_terms": (0..i.shard_count()).map(|s| (s.to_string(), json!(crate::index::PRIMARY_TERM))).collect::<Map<String, J>>(),
                    "in_sync_allocations": (0..i.shard_count()).map(|s| (s.to_string(), json!([format!("{}-{s}", i.uuid)]))).collect::<Map<String, J>>()
                }),
            );
        }
        out.insert(
            "metadata".into(),
            json!({
                "cluster_uuid": srv.cluster_uuid, "cluster_uuid_committed": true,
                "cluster_coordination": {"term": 1, "last_committed_config": [node], "last_accepted_config": [node], "voting_config_exclusions": []},
                "templates": templates.get(crate::templates::Kind::Legacy, None).unwrap_or_else(|_| json!({})),
                "indices": indices,
                "index-graveyard": {"tombstones": []}
            }),
        );
    }
    if wanted("routing_table") {
        let mut indices = Map::new();
        for i in &list {
            let mut shards = Map::new();
            for s in &i.shards {
                shards.insert(s.id.to_string(), json!([shard_routing(i, s.id, true, Some(node))]));
            }
            indices.insert(i.name.clone(), json!({ "shards": shards }));
        }
        out.insert("routing_table".into(), json!({ "indices": indices }));
    }
    if wanted("routing_nodes") {
        let assigned: Vec<J> = list
            .iter()
            .flat_map(|i| i.shards.iter().map(move |s| shard_routing(i, s.id, true, Some(node))))
            .collect();
        let mut left = MAX_LISTED;
        let mut unassigned = Vec::new();
        for i in &list {
            for s in &i.shards {
                let n = list_some(&mut left, replicas(i) as usize);
                unassigned.extend((0..n).map(|_| shard_routing(i, s.id, false, None)));
            }
        }
        // (moved, not copied)
        let nodes = crate::util::object([(node, J::Array(assigned))]);
        out.insert(
            "routing_nodes".into(),
            crate::util::object([("unassigned", J::Array(unassigned)), ("nodes", nodes)]),
        );
    }
    ok(J::Object(out))
}

fn shard_routing(i: &Index, shard: u32, primary: bool, node: Option<&str>) -> J {
    match node {
        Some(n) => json!({
            "state": "STARTED", "primary": primary, "node": n, "relocating_node": null, "shard": shard,
            "index": i.name, "allocation_id": {"id": format!("{}-{shard}", i.uuid)}
        }),
        None => json!({
            "state": "UNASSIGNED", "primary": primary, "node": null, "relocating_node": null, "shard": shard,
            "index": i.name, "recovery_source": {"type": "PEER"},
            "unassigned_info": {"reason": "INDEX_CREATED", "delayed": false, "allocation_status": "no_attempt"}
        }),
    }
}

/// `GET /_cluster/stats`.
pub fn cluster_stats(srv: &Server) -> EsResult<Response> {
    cluster_stats_with(srv, None)
}

/// What `_cluster/stats` says of a cluster of several nodes, instead of this node alone.
pub(crate) struct ClusterNumbers<'a> {
    /// The numbers of the shards of an index, each from the node of its primary.
    pub numbers: &'a dyn Fn(&Index) -> EsResult<Vec<IndexNumbers>>,
    pub status: &'static str,
    /// (all copies started, primaries started)
    pub shards: (u64, u64),
    /// (nodes, data, master-eligible, coordinating only)
    pub nodes: (u64, u64, u64, u64),
}

pub(crate) fn cluster_stats_with(srv: &Server, c: Option<ClusterNumbers>) -> EsResult<Response> {
    let list: Vec<Arc<Index>> = srv.cat().indices.values().cloned().collect();
    let mut total = IndexNumbers {
        docs: 0,
        deleted: 0,
        bytes: 0,
        segments: 0,
        merging: 0,
    };
    let mut shards = 0u64;
    let mut yellow = false;
    for i in &list {
        let n = match &c {
            Some(c) => {
                let mut t = IndexNumbers::ZERO;
                (c.numbers)(i)?.iter().for_each(|s| t.add(s));
                t
            }
            None => numbers(srv, i),
        };
        total.docs += n.docs;
        total.deleted += n.deleted;
        total.bytes += n.bytes;
        total.segments += n.segments;
        shards += i.shard_count() as u64;
        yellow |= replicas(i) > 0;
    }
    let mem = crate::obs::process_rss().unwrap_or(0);
    let status = c.as_ref().map_or(if yellow { "yellow" } else { "green" }, |c| c.status);
    let (all_shards, primaries) = c.as_ref().map_or((shards, shards), |c| c.shards);
    let (nodes, data, master, coord) = c.as_ref().map_or((1, 1, 1, 0), |c| c.nodes);
    let replication = if primaries == 0 {
        0.0
    } else {
        (all_shards - primaries) as f64 / primaries as f64
    };
    ok(json!({
        "_nodes": {"total": nodes, "successful": nodes, "failed": 0},
        "cluster_name": srv.conf.cluster_name, "cluster_uuid": srv.cluster_uuid,
        "timestamp": crate::util::now_ms() as u64,
        "status": status,
        "indices": {
            "count": list.len(),
            "shards": {
                "total": all_shards, "primaries": primaries, "replication": replication,
                "index": {
                    "shards": {"min": if list.is_empty() { 0 } else { list.iter().map(|i| i.shard_count()).min().unwrap_or(0) },
                               "max": list.iter().map(|i| i.shard_count()).max().unwrap_or(0),
                               "avg": if list.is_empty() { 0.0 } else { shards as f64 / list.len() as f64 }},
                    "primaries": {"min": 0, "max": 0, "avg": 0.0}, "replication": {"min": 0.0, "max": 0.0, "avg": 0.0}
                }
            },
            "docs": {"count": total.docs, "deleted": total.deleted, "total_size_in_bytes": total.bytes},
            "store": {"size_in_bytes": total.bytes, "total_data_set_size_in_bytes": total.bytes, "reserved_in_bytes": 0},
            "fielddata": {"memory_size_in_bytes": 0, "evictions": 0},
            "query_cache": {"memory_size_in_bytes": 0, "total_count": 0, "hit_count": 0, "miss_count": 0, "cache_size": 0, "cache_count": 0, "evictions": 0},
            "completion": {"size_in_bytes": 0},
            "segments": {"count": total.segments, "memory_in_bytes": 0},
            "mappings": {"total_field_count": list.iter().map(|i| i.mapping().fields.len()).sum::<usize>(), "field_types": [], "runtime_field_types": []},
            "analysis": {"char_filter_types": [], "tokenizer_types": [], "filter_types": [], "analyzer_types": [], "built_in_char_filters": [], "built_in_tokenizers": [], "built_in_filters": [], "built_in_analyzers": []},
            "versions": [{"version": srv.conf.version, "index_count": list.len(), "primary_shard_count": shards, "total_primary_bytes": total.bytes}]
        },
        "nodes": {
            "count": {"total": nodes, "coordinating_only": coord, "data": data, "ingest": nodes - coord, "master": master},
            "versions": [srv.conf.version],
            "os": {"available_processors": std::thread::available_parallelism().map_or(1, |n| n.get()), "allocated_processors": std::thread::available_parallelism().map_or(1, |n| n.get()), "names": [{"name": std::env::consts::OS, "count": 1}], "mem": {"total_in_bytes": 0, "free_in_bytes": 0, "used_in_bytes": mem}},
            "process": {"cpu": {"percent": 0}, "open_file_descriptors": {"min": crate::obs::open_fds().unwrap_or(0), "max": crate::obs::open_fds().unwrap_or(0), "avg": crate::obs::open_fds().unwrap_or(0)}},
            "jvm": {"max_uptime_in_millis": STARTED.0.elapsed().as_millis() as u64, "versions": [], "mem": {"heap_used_in_bytes": mem, "heap_max_in_bytes": srv.budget.limit()}, "threads": srv.pool.current_num_threads()},
            "fs": {"total_in_bytes": 0, "free_in_bytes": 0, "available_in_bytes": 0},
            "plugins": [], "network_types": {"transport_types": {}, "http_types": {"ryntar": 1}},
            "discovery_types": if c.is_some() { json!({"multi-node": nodes}) } else { json!({"single-node": 1}) },
            "packaging_types": [{"flavor": "default", "type": "ryntar", "count": nodes}],
            "ingest": {"number_of_pipelines": 0, "processor_stats": {}}
        }
    }))
}

/// `GET /_nodes[/...]`: description of this node.
pub fn nodes_info(srv: &Server, req: &Request) -> EsResult<Response> {
    let mut settings = json!({"cluster.name": srv.conf.cluster_name, "node.name": srv.conf.node_name});
    if !req.flag("flat_settings") {
        settings = nest(&settings);
    }
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    ok(json!({
        "_nodes": {"total": 1, "successful": 1, "failed": 0},
        "cluster_name": srv.conf.cluster_name,
        "nodes": {crate::obs::node_id(): {
            "name": srv.conf.node_name, "transport_address": "127.0.0.1:9300", "host": "127.0.0.1", "ip": "127.0.0.1",
            "version": srv.conf.version, "build_flavor": "default", "build_type": "ryntar", "build_hash": "ryntar",
            "roles": ROLES, "attributes": {},
            "settings": settings,
            "os": {"name": std::env::consts::OS, "arch": std::env::consts::ARCH, "available_processors": cpus, "allocated_processors": cpus},
            "process": {"id": std::process::id(), "mlockall": false},
            "jvm": {"pid": std::process::id(), "version": "n/a", "vm_name": "none (native)", "start_time_in_millis": STARTED.1 as u64, "mem": {"heap_max_in_bytes": srv.budget.limit()}},
            "thread_pool": {"search": {"type": "fixed", "size": srv.pool.current_num_threads(), "queue_size": 1000}},
            "transport": {"bound_address": ["127.0.0.1:9300"], "publish_address": "127.0.0.1:9300", "profiles": {}},
            "http": {"bound_address": ["127.0.0.1:9200"], "publish_address": "127.0.0.1:9200", "max_content_length_in_bytes": 104857600},
            "plugins": [], "modules": [], "ingest": {"processors": []}, "aggregations": {}
        }}
    }))
}

/// `GET /_nodes/stats[/...]`.
pub fn nodes_stats(srv: &Server) -> EsResult<Response> {
    let list: Vec<Arc<Index>> = srv.cat().indices.values().cloned().collect();
    let mut total = IndexNumbers {
        docs: 0,
        deleted: 0,
        bytes: 0,
        segments: 0,
        merging: 0,
    };
    let mut shards = 0u64;
    for i in &list {
        let n = numbers(srv, i);
        total.docs += n.docs;
        total.deleted += n.deleted;
        total.bytes += n.bytes;
        total.segments += n.segments;
        shards += i.shard_count() as u64;
    }
    let rss = crate::obs::process_rss().unwrap_or(0);
    let heap_max = srv.budget.limit();
    let used = srv.budget.used();
    ok(json!({
        "_nodes": {"total": 1, "successful": 1, "failed": 0},
        "cluster_name": srv.conf.cluster_name,
        "nodes": {crate::obs::node_id(): {
            "timestamp": crate::util::now_ms() as u64, "name": srv.conf.node_name,
            "transport_address": "127.0.0.1:9300", "host": "127.0.0.1", "ip": "127.0.0.1:9300", "roles": ROLES,
            "attributes": {},
            "indices": node_indices_stats(&total, shards),
            "os": {"timestamp": crate::util::now_ms() as u64, "cpu": {"percent": 0}, "mem": {"total_in_bytes": 0, "free_in_bytes": 0, "used_in_bytes": rss, "free_percent": 0, "used_percent": 0}},
            "process": {"timestamp": crate::util::now_ms() as u64, "open_file_descriptors": crate::obs::open_fds().unwrap_or(0), "max_file_descriptors": 0, "cpu": {"percent": 0, "total_in_millis": 0}, "mem": {"total_virtual_in_bytes": rss}},
            "jvm": {
                "timestamp": crate::util::now_ms() as u64, "uptime_in_millis": STARTED.0.elapsed().as_millis() as u64,
                "mem": {"heap_used_in_bytes": used, "heap_used_percent": (used * 100).checked_div(heap_max).unwrap_or(0), "heap_committed_in_bytes": rss, "heap_max_in_bytes": heap_max, "non_heap_used_in_bytes": 0, "non_heap_committed_in_bytes": 0, "pools": {}},
                "threads": {"count": srv.pool.current_num_threads(), "peak_count": srv.pool.current_num_threads()},
                "gc": {"collectors": {}}, "buffer_pools": {}, "classes": {}
            },
            "thread_pool": {"search": {"threads": srv.pool.current_num_threads(), "queue": 0, "active": 0, "rejected": 0, "largest": srv.pool.current_num_threads(), "completed": 0}},
            "fs": {"timestamp": crate::util::now_ms() as u64, "total": {"total_in_bytes": 0, "free_in_bytes": 0, "available_in_bytes": 0}, "data": []},
            "transport": {"server_open": 0, "total_outbound_connections": 0, "rx_count": 0, "rx_size_in_bytes": 0, "tx_count": 0, "tx_size_in_bytes": 0},
            "http": {"current_open": 0, "total_opened": 0},
            "breakers": {"parent": {"limit_size_in_bytes": heap_max, "limit_size": format_bytes(heap_max as u64), "estimated_size_in_bytes": used, "estimated_size": format_bytes(used as u64), "overhead": 1.0, "tripped": 0}},
            "script": {"compilations": 0, "cache_evictions": 0, "compilation_limit_triggered": 0},
            "discovery": {"cluster_state_queue": {"total": 0, "pending": 0, "committed": 0}},
            "ingest": {"total": {"count": 0, "time_in_millis": 0, "current": 0, "failed": 0}, "pipelines": {}}
        }}
    }))
}

/// `GET /_cluster/pending_tasks`.
pub fn pending_tasks() -> EsResult<Response> {
    ok(json!({"tasks": []}))
}

/// `GET|POST /_cluster/allocation/explain`: explains the first unassigned shard (a replica that has no second
/// node to live on), or says that there is none.
pub fn allocation_explain(srv: &Server, req: &Request) -> EsResult<Response> {
    let body = body_json(req)?;
    let cat = srv.cat();
    let target = match body.get("index").and_then(|x| x.as_str()) {
        Some(name) => {
            let i = cat.indices.get(name).ok_or_else(|| EsError::index_not_found(name))?;
            let primary = body.get("primary").and_then(|x| x.as_bool()).unwrap_or(false);
            Some((
                i.clone(),
                body.get("shard").and_then(|x| x.as_u64()).unwrap_or(0) as u32,
                primary,
            ))
        }
        None => cat
            .indices
            .values()
            .find(|i| replicas(i) > 0)
            .map(|i| (i.clone(), 0, false)),
    };
    let Some((i, shard, primary)) = target else {
        return Err(EsError::illegal(
            "There are no unassigned shards in this cluster. Specify an assigned shard in the request body to explain its allocation.",
        ));
    };
    if primary || replicas(&i) == 0 {
        return ok(json!({
            "index": i.name, "shard": shard, "primary": true, "current_state": "started",
            "current_node": {"id": crate::obs::node_id(), "name": srv.conf.node_name, "transport_address": "127.0.0.1:9300"},
            "can_remain_on_current_node": "yes", "can_rebalance_cluster": "no", "can_rebalance_to_other_node": "no",
            "rebalance_explanation": "Elasticsearch is not allowed to allocate or rebalance this shard to another node. If you expect this shard to be rebalanced to another node, find this node in the node-by-node explanation and address the reasons which prevent Elasticsearch from rebalancing this shard there."
        }));
    }
    ok(json!({
        "index": i.name, "shard": shard, "primary": false, "current_state": "unassigned",
        "unassigned_info": {"reason": "INDEX_CREATED", "last_allocation_status": "no_attempt"},
        "can_allocate": "no",
        "allocate_explanation": "Elasticsearch isn't allowed to allocate this shard to any of the nodes in the cluster. Choose a node to which you expect this shard to be allocated, find this node in the node-by-node explanation, and address the reasons which prevent Elasticsearch from allocating this shard there.",
        "node_allocation_decisions": [{
            "node_id": crate::obs::node_id(), "node_name": srv.conf.node_name, "transport_address": "127.0.0.1:9300",
            "node_decision": "no",
            "deciders": [{"decider": "same_shard", "decision": "NO", "explanation": format!("a copy of this shard is already allocated to this node [[{}][{shard}], node[{}], [P], s[STARTED]]", i.name, crate::obs::node_id())}]
        }]
    }))
}

/// `GET /_license`, `/_xpack`: there is no licensing; clients that ask get the open tier.
pub fn license(srv: &Server) -> EsResult<Response> {
    ok(json!({"license": {
        "status": "active", "uid": srv.cluster_uuid, "type": "basic",
        "issue_date_in_millis": STARTED.1 as u64, "max_nodes": 1000, "max_resource_units": null,
        "issued_to": srv.conf.cluster_name, "issuer": "ryntar", "start_date_in_millis": -1
    }}))
}

pub fn xpack(srv: &Server) -> EsResult<Response> {
    ok(json!({
        "build": {"hash": "ryntar", "date": "2026-12-01T00:00:00.000Z"},
        "license": {"uid": srv.cluster_uuid, "type": "basic", "mode": "basic", "status": "active"},
        "features": {
            "security": {"available": true, "enabled": crate::auth::clients_enabled()},
            "sql": {"available": false, "enabled": false},
            "ilm": {"available": false, "enabled": false},
            "ml": {"available": false, "enabled": false}
        },
        "tagline": "You know, for X"
    }))
}

// ---------------------------------------------------------------------------------------------------------
// _cat

fn hms(epoch_s: u64) -> String {
    let d = epoch_s % 86_400;
    format!("{:02}:{:02}:{:02}", d / 3600, d % 3600 / 60, d % 60)
}

/// Sorts table rows by the `s` parameter (`column[:desc]`, comma-separated).
fn sort_rows(req: &Request, cols: &[&str], rows: &mut [Vec<String>]) {
    let Some(spec) = req.param("s") else { return };
    let keys: Vec<(usize, bool)> = spec
        .split(',')
        .filter_map(|k| {
            let (name, desc) = match k.rsplit_once(':') {
                Some((n, o)) => (n, o == "desc"),
                None => (k, false),
            };
            cols.iter().position(|c| *c == name).map(|i| (i, desc))
        })
        .collect();
    rows.sort_by(|a, b| {
        for (i, desc) in &keys {
            let o = match (a[*i].parse::<f64>(), b[*i].parse::<f64>()) {
                (Ok(x), Ok(y)) => x.total_cmp(&y),
                (Ok(_), Err(_)) => std::cmp::Ordering::Less,
                (Err(_), Ok(_)) => std::cmp::Ordering::Greater,
                _ => a[*i].cmp(&b[*i]),
            };
            let o = if *desc { o.reverse() } else { o };
            if o != std::cmp::Ordering::Equal {
                return o;
            }
        }
        std::cmp::Ordering::Equal
    });
}

pub(crate) fn table(req: &Request, cols: &[&str], rows: Vec<Vec<String>>) -> EsResult<Response> {
    aligned(req, cols, cols.len(), rows)
}

/// A table whose columns from `right` on are aligned to the right.
fn aligned(req: &Request, cols: &[&str], right: usize, mut rows: Vec<Vec<String>>) -> EsResult<Response> {
    if req.flag("help") {
        let width = cols.iter().map(|c| c.len()).max().unwrap_or(0);
        let text: String = cols.iter().map(|c| format!("{c:<width$} | | {c}\n")).collect();
        return Ok(Response::text(200, text));
    }
    sort_rows(req, cols, &mut rows);
    Server::cat_aligned(req, cols, right, rows)
}

/// `GET /_cat` and the `_cat/*` tables that describe a single node.
pub fn cat(srv: &Server, req: &Request, parts: &[&str]) -> EsResult<Response> {
    let now_s = (crate::util::now_ms() / 1000) as u64;
    let node = crate::obs::node_id();
    let name = srv.conf.node_name.as_str();
    match parts {
        [] => {
            let list = [
                "aliases",
                "allocation",
                "component_templates",
                "count",
                "fielddata",
                "health",
                "indices",
                "master",
                "nodeattrs",
                "nodes",
                "pending_tasks",
                "plugins",
                "recovery",
                "repositories",
                "segments",
                "shards",
                "snapshots",
                "tasks",
                "templates",
                "thread_pool",
            ];
            let mut out = String::from("=^.^=\n");
            for l in list {
                out.push_str(&format!("/_cat/{l}\n"));
            }
            Ok(Response::text(200, out))
        }
        ["health"] => {
            let list: Vec<Arc<Index>> = srv.cat().indices.values().cloned().collect();
            let primaries: u64 = list.iter().map(|i| i.shard_count() as u64).sum();
            let unassigned: u64 = list.iter().map(|i| i.shard_count() as u64 * replicas(i) as u64).sum();
            let pct = if primaries + unassigned == 0 {
                100.0
            } else {
                primaries as f64 * 100.0 / (primaries + unassigned) as f64
            };
            table(
                req,
                &[
                    "epoch",
                    "timestamp",
                    "cluster",
                    "status",
                    "node.total",
                    "node.data",
                    "shards",
                    "pri",
                    "relo",
                    "init",
                    "unassign",
                    "unassign.pri",
                    "pending_tasks",
                    "max_task_wait_time",
                    "active_shards_percent",
                ],
                vec![vec![
                    now_s.to_string(),
                    hms(now_s),
                    srv.conf.cluster_name.clone(),
                    if unassigned > 0 {
                        "yellow".into()
                    } else {
                        "green".into()
                    },
                    "1".into(),
                    "1".into(),
                    primaries.to_string(),
                    primaries.to_string(),
                    "0".into(),
                    "0".into(),
                    unassigned.to_string(),
                    "0".into(),
                    "0".into(),
                    "-".into(),
                    format!("{pct:.1}%"),
                ]],
            )
        }
        ["count"] | ["count", _] => {
            // (a count as any other: through the filters of aliases, and from every node)
            let path = parts.get(1).map_or("/_count".to_string(), |i| {
                format!("/{}/_count", crate::util::url_encode(i))
            });
            let n = srv.dispatch("GET", &path, vec![], &J::Null)?["count"].clone();
            table(
                req,
                &["epoch", "timestamp", "count"],
                vec![vec![now_s.to_string(), hms(now_s), n.to_string()]],
            )
        }
        ["master"] => table(
            req,
            &["id", "host", "ip", "node"],
            vec![vec![node.into(), "127.0.0.1".into(), "127.0.0.1".into(), name.into()]],
        ),
        ["nodes"] => {
            let heap_max = srv.budget.limit().max(1);
            table(
                req,
                &[
                    "ip",
                    "heap.percent",
                    "ram.percent",
                    "cpu",
                    "load_1m",
                    "load_5m",
                    "load_15m",
                    "node.role",
                    "master",
                    "name",
                ],
                vec![vec![
                    "127.0.0.1".into(),
                    (srv.budget.used() * 100 / heap_max).to_string(),
                    "0".into(),
                    "0".into(),
                    "0.00".into(),
                    "0.00".into(),
                    "0.00".into(),
                    "dim".into(),
                    "*".into(),
                    name.into(),
                ]],
            )
        }
        ["nodeattrs"] => table(req, &["node", "host", "ip", "attr", "value"], vec![]),
        ["plugins"] => table(req, &["name", "component", "version"], vec![]),
        ["pending_tasks"] => table(req, &["insertOrder", "timeInQueue", "priority", "source"], vec![]),
        ["tasks"] => table(
            req,
            &[
                "action",
                "task_id",
                "parent_task_id",
                "type",
                "start_time",
                "timestamp",
                "running_time",
                "ip",
                "node",
            ],
            vec![],
        ),
        ["fielddata"] | ["fielddata", _] => table(req, &["id", "host", "ip", "node", "field", "size"], vec![]),
        ["repositories"] => aligned(req, &["id", "type"], 1, crate::snapshot::cat_repositories(srv)),
        ["snapshots"] | ["snapshots", _] => aligned(
            req,
            &[
                "id",
                "repository",
                "status",
                "start_epoch",
                "start_time",
                "end_epoch",
                "end_time",
                "duration",
                "indices",
                "successful_shards",
                "failed_shards",
                "total_shards",
            ],
            2,
            crate::snapshot::cat_snapshots(srv, req, parts.get(1).copied().unwrap_or("_all"))?,
        ),
        ["thread_pool"] | ["thread_pool", _] => table(
            req,
            &["node_name", "name", "active", "queue", "rejected"],
            vec![
                vec![name.into(), "search".into(), "0".into(), "0".into(), "0".into()],
                vec![name.into(), "write".into(), "0".into(), "0".into(), "0".into()],
            ],
        ),
        ["allocation"] | ["allocation", _] => {
            let list: Vec<Arc<Index>> = srv.cat().indices.values().cloned().collect();
            let shards: u64 = list.iter().map(|i| i.shard_count() as u64).sum();
            let unassigned: u64 = list.iter().map(|i| i.shard_count() as u64 * replicas(i) as u64).sum();
            let bytes: u64 = list.iter().map(|i| numbers(srv, i).bytes).sum();
            let mut rows = vec![vec![
                shards.to_string(),
                "0".into(),
                format_bytes(bytes),
                format_bytes(bytes),
                crate::obs::disk_used().map_or("".into(), format_bytes),
                "".into(),
                "".into(),
                "".into(),
                "127.0.0.1".into(),
                "127.0.0.1".into(),
                name.into(),
                "dim".into(),
            ]];
            if unassigned > 0 {
                let mut r = vec![String::new(); 12];
                r[0] = unassigned.to_string();
                r[10] = "UNASSIGNED".into();
                rows.push(r);
            }
            table(
                req,
                &[
                    "shards",
                    "shards.undesired",
                    "disk.indices.forecast",
                    "disk.indices",
                    "disk.used",
                    "disk.avail",
                    "disk.total",
                    "disk.percent",
                    "host",
                    "ip",
                    "node",
                    "node.role",
                ],
                rows,
            )
        }
        ["shards"] | ["shards", _] => {
            let list = srv.cat().resolve(parts.get(1).copied().unwrap_or("_all"), true)?;
            let mut rows = Vec::new();
            let mut left = MAX_LISTED;
            for i in &list {
                for s in &i.shards {
                    let snap = s.snapshot();
                    let bytes = i.shard_store_bytes(s.id, &snap);
                    rows.push(vec![
                        i.name.clone(),
                        s.id.to_string(),
                        "p".into(),
                        "STARTED".into(),
                        snap.docs().to_string(),
                        format_bytes(bytes),
                        format_bytes(bytes),
                        "127.0.0.1".into(),
                        name.to_string(),
                    ]);
                    for _ in 0..list_some(&mut left, replicas(i) as usize) {
                        rows.push(vec![
                            i.name.clone(),
                            s.id.to_string(),
                            "r".into(),
                            "UNASSIGNED".into(),
                            String::new(),
                            String::new(),
                            String::new(),
                            String::new(),
                            String::new(),
                        ]);
                    }
                }
            }
            table(
                req,
                &[
                    "index", "shard", "prirep", "state", "docs", "store", "dataset", "ip", "node",
                ],
                rows,
            )
        }
        ["segments"] | ["segments", _] => {
            let list = srv.cat().resolve(parts.get(1).copied().unwrap_or("_all"), true)?;
            let mut rows = Vec::new();
            for i in &list {
                for s in &i.shards {
                    for g in segment_rows(s) {
                        rows.push(segment_cat_row(&i.name, s.id as usize, "127.0.0.1", &g));
                    }
                }
            }
            segments_table(req, rows)
        }
        ["recovery"] | ["recovery", _] => {
            let list = srv.cat().resolve(parts.get(1).copied().unwrap_or("_all"), true)?;
            let rows = list
                .iter()
                .flat_map(|i| {
                    i.shards.iter().map(move |s| {
                        vec![
                            i.name.clone(),
                            s.id.to_string(),
                            "0s".into(),
                            "existing_store".into(),
                            "done".into(),
                            "n/a".into(),
                            "n/a".into(),
                            "127.0.0.1".into(),
                            name.to_string(),
                        ]
                    })
                })
                .collect();
            table(
                req,
                &[
                    "index",
                    "shard",
                    "time",
                    "type",
                    "stage",
                    "source_host",
                    "source_node",
                    "target_host",
                    "target_node",
                ],
                rows,
            )
        }
        ["templates"] | ["templates", _] | ["component_templates"] | ["component_templates", _] => {
            let t = srv.templates();
            let pattern = parts.get(1).copied();
            let keep = |n: &str| pattern.is_none_or(|p| p == n || crate::util::named(p, n));
            if parts[0] == "component_templates" {
                let all = t.get(crate::templates::Kind::Component, None).unwrap_or(J::Null);
                let rows = all["component_templates"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|c| keep(c["name"].as_str().unwrap_or("")))
                    .map(|c| {
                        let tpl = &c["component_template"]["template"];
                        let count = |k: &str| tpl[k].as_object().map_or(0, |o| o.len()).to_string();
                        vec![
                            c["name"].as_str().unwrap_or("").to_string(),
                            c["component_template"]["version"]
                                .as_u64()
                                .map_or(String::new(), |v| v.to_string()),
                            count("aliases"),
                            tpl["mappings"]["properties"]
                                .as_object()
                                .map_or(0, |o| o.len())
                                .to_string(),
                            count("settings"),
                            "0".into(),
                            "[]".into(),
                        ]
                    })
                    .collect();
                return table(
                    req,
                    &[
                        "name",
                        "version",
                        "alias_count",
                        "mapping_count",
                        "settings_count",
                        "metadata_count",
                        "included_in",
                    ],
                    rows,
                );
            }
            let mut rows = Vec::new();
            let composable = t.get(crate::templates::Kind::Index, None).unwrap_or(J::Null);
            for c in composable["index_templates"].as_array().into_iter().flatten() {
                let n = c["name"].as_str().unwrap_or("");
                if !keep(n) {
                    continue;
                }
                let it = &c["index_template"];
                let list = |v: &J| {
                    format!(
                        "[{}]",
                        v.as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|x| x.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                rows.push(vec![
                    n.to_string(),
                    list(&it["index_patterns"]),
                    it["priority"].as_u64().map_or(String::new(), |v| v.to_string()),
                    it["version"].as_u64().map_or(String::new(), |v| v.to_string()),
                    list(&it["composed_of"]),
                ]);
            }
            let legacy = t.get(crate::templates::Kind::Legacy, None).unwrap_or(J::Null);
            for (n, it) in legacy.as_object().into_iter().flatten() {
                if !keep(n) {
                    continue;
                }
                let patterns = it["index_patterns"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|x| x.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                rows.push(vec![
                    n.clone(),
                    format!("[{patterns}]"),
                    it["order"].as_i64().unwrap_or(0).to_string(),
                    it["version"].as_u64().map_or(String::new(), |v| v.to_string()),
                    String::new(),
                ]);
            }
            rows.sort();
            table(
                req,
                &["name", "index_patterns", "order", "version", "composed_of"],
                rows,
            )
        }
        _ => Err(EsError::new(
            400,
            "illegal_argument_exception",
            format!(
                "request [{}] contains unrecognized parameter or endpoint: not supported by this server",
                req.path
            ),
        )),
    }
}

/// A row of `_cat/segments` from one of `segment_rows`.
pub(crate) fn segment_cat_row(index: &str, shard: usize, ip: &str, g: &J) -> Vec<String> {
    let n = g["n"].as_u64().unwrap_or(0);
    vec![
        index.to_string(),
        shard.to_string(),
        "p".into(),
        ip.to_string(),
        format!("_{n}"),
        n.to_string(),
        g["docs"].as_u64().unwrap_or(0).to_string(),
        g["deleted"].as_u64().unwrap_or(0).to_string(),
        format_bytes(g["bytes"].as_u64().unwrap_or(0)),
        "0".into(),
        "true".into(),
        "true".into(),
        "10.5.2".into(),
        "false".into(),
    ]
}

pub(crate) fn segments_table(req: &Request, rows: Vec<Vec<String>>) -> EsResult<Response> {
    table(
        req,
        &[
            "index",
            "shard",
            "prirep",
            "ip",
            "segment",
            "generation",
            "docs.count",
            "docs.deleted",
            "size",
            "size.memory",
            "committed",
            "searchable",
            "version",
            "compound",
        ],
        rows,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_settings_nest_by_dots() {
        assert_eq!(
            nest(&json!({"a.b.c": "1", "a.b.d": "2", "x": "3"})),
            json!({"a": {"b": {"c": "1", "d": "2"}}, "x": "3"})
        );
        assert_eq!(hms(3_725), "01:02:05");
    }
}
