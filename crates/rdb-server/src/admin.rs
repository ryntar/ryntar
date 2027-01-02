//! Introspection and administration APIs of a node: `_stats`, `_segments`, `_cat/*`, `_cluster/*`, `_nodes/*`,
//! `_resolve/index`, cluster settings and the informational endpoints clients probe (`_license`, `_xpack`).
//! Numbers come from the shards this node holds.
use crate::api::{body_json, format_bytes, ok, Server};
use crate::btree::BTreeSet;
use crate::cat::{size, Cell};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::Index;
use crate::ixopts::IndicesOptions;
use rdb_common::sync::atomic::Ordering::Relaxed;
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};

/// Process start, for uptimes.
pub(crate) static STARTED: rdb_common::sync::LazyLock<(std::time::Instant, u128)> =
    rdb_common::sync::LazyLock::new(|| (std::time::Instant::now(), crate::util::now_ms()));

pub fn mark_started() {
    let _ = &*STARTED;
}

/// When the server began to run, in milliseconds.
pub(crate) fn started_ms() -> i64 {
    STARTED.1 as i64
}

/// How long the server has been running.
pub(crate) fn up() -> std::time::Duration {
    STARTED.0.elapsed()
}

/// What one index (or one shard copy) holds on this node.
#[derive(serde::Serialize, serde::Deserialize, Clone)]
pub(crate) struct IndexNumbers {
    pub(crate) docs: u64,
    pub(crate) deleted: u64,
    pub(crate) bytes: u64,
    pub(crate) segments: u64,
    /// shards merging now
    merging: u64,
    /// operations and bytes in the journal
    journal: (u64, u64),
    /// operations of clients since the index was opened (a node before 1.5.0 does not tell)
    #[serde(default)]
    pub(crate) written: u64,
    /// operations of the shard so far (`None` of a node before 1.6.0)
    #[serde(default)]
    pub(crate) operations: Option<u64>,
}

impl IndexNumbers {
    const ZERO: IndexNumbers = IndexNumbers {
        docs: 0,
        deleted: 0,
        bytes: 0,
        segments: 0,
        merging: 0,
        journal: (0, 0),
        written: 0,
        operations: None,
    };

    fn add(&mut self, o: &IndexNumbers) {
        self.docs += o.docs;
        self.deleted += o.deleted;
        self.bytes += o.bytes;
        self.segments += o.segments;
        self.merging += o.merging;
        self.written += o.written;
        self.journal = (self.journal.0 + o.journal.0, self.journal.1 + o.journal.1);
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
            n.written = s.written();
            n.operations = s.operations();
            // (there is one for all shards of the index)
            if s.id == 0 {
                n.journal = i.journal_size();
            }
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

pub(crate) fn replicas(i: &Index) -> u32 {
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
    i.health()
}

/// The shards of an index, as `_stats` tells of them.
pub(crate) struct ShardsOf {
    /// of each primary; `None`: it gave none
    pub numbers: Vec<Option<IndexNumbers>>,
    pub health: &'static str,
    /// the copies that are started
    pub started: u64,
    /// where the primaries are
    pub nodes: Vec<Option<String>>,
}

/// Adds shards that failed to a `_shards` object.
pub(crate) fn add_failures(shards: &mut J, failed: Vec<J>) {
    if failed.is_empty() {
        return;
    }
    shards["failed"] = (shards["failed"].as_u64().unwrap_or(0) + failed.len() as u64).into();
    match shards["failures"].as_array_mut() {
        Some(l) => l.extend(failed),
        None => shards["failures"] = J::Array(failed),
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
                "operations": n.journal.0, "size_in_bytes": n.journal.1, "uncommitted_operations": n.journal.0,
                "uncommitted_size_in_bytes": n.journal.1,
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
    stats_with(srv, req, expr, metric, &|i| ShardsOf {
        numbers: shard_numbers(i).into_iter().map(Some).collect(),
        health: health_of(i),
        started: i.shard_count() as u64,
        nodes: vec![Some(crate::obs::node_id().to_string()); i.shard_count() as usize],
    })
}

/// `_stats` with the numbers of every shard of an index taken from `numbers` (in cluster mode, from the
/// nodes that hold the primaries).
pub(crate) fn stats_with(
    srv: &Server,
    req: &Request,
    expr: Option<&str>,
    metric: Option<&str>,
    of: &dyn Fn(&Index) -> ShardsOf,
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
    let (mut started, mut failures) = (0, Vec::new());
    for i in &list {
        let there = of(i);
        started += there.started;
        let per_shard = there.numbers;
        let mut n = IndexNumbers::ZERO;
        per_shard.iter().flatten().for_each(|s| n.add(s));
        let missing = per_shard.iter().enumerate().filter(|(_, s)| s.is_none());
        failures.extend(missing.map(|(sh, _)| {
            let e = EsError::new(
                503,
                "no_shard_available_action_exception",
                format!("[{}][{sh}] the primary shard gave no numbers", i.name),
            );
            json!({"shard": sh, "index": i.name, "status": "SERVICE_UNAVAILABLE", "reason": e.cause()})
        }));
        let shards = i.shard_count() as u64;
        let s = stats_object(&n, shards, &metrics);
        let mut entry =
            json!({"uuid": i.uuid, "health": there.health, "status": i.state(), "primaries": s, "total": s});
        if level == "shards" {
            let mut by_shard = Map::new();
            for (id, sn) in per_shard.iter().enumerate() {
                let Some(sn) = sn else { continue };
                let mut copy = Map::new();
                copy.insert(
                    "routing".to_string(),
                    json!({"state": "STARTED", "primary": true, "node": there.nodes.get(id), "relocating_node": null}),
                );
                if let J::Object(o) = stats_object(sn, 1, &metrics) {
                    copy.extend(o);
                }
                if let Some(n) = sn.operations {
                    let last = n as i64 - 1;
                    let seq = json!({"max_seq_no": last, "local_checkpoint": last, "global_checkpoint": last});
                    copy.insert("seq_no".into(), seq);
                }
                by_shard.insert(id.to_string(), json!([copy]));
            }
            entry["shards"] = J::Object(by_shard);
        }
        indices.insert(i.name.clone(), entry);
        total.add(&n);
        shard_total += shards;
    }
    let all = match list.is_empty() {
        true => json!({}),
        false => stats_object(&total, shard_total, &metrics),
    };
    let mut shards = shards_header(&list);
    shards["successful"] = started.saturating_sub(failures.len() as u64).into();
    add_failures(&mut shards, failures);
    let mut out = json!({"_shards": shards, "_all": {"primaries": all, "total": all}});
    if level != "cluster" {
        out["indices"] = J::Object(indices);
    }
    ok(out)
}

/// The segments of a shard: `{"n", "docs", "deleted", "bytes"}` each.
pub(crate) fn segment_rows(s: &crate::index::Shard) -> Vec<J> {
    let snap = s.snapshot();
    let bytes = snap.store_bytes();
    let segs = snap.segs.iter().zip(bytes).enumerate();
    segs.map(|(n, (st, bytes))| {
        json!({"n": n, "docs": st.live_count(), "deleted": st.deletes.as_ref().map_or(0, |d| d.len()), "bytes": bytes})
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

fn node_brief(srv: &Server) -> J {
    json!({
        "name": srv.conf.node_name, "ephemeral_id": crate::obs::node_id(),
        "transport_address": "127.0.0.1:9300", "external_id": srv.conf.node_name,
        "attributes": {}, "roles": ROLES, "version": srv.conf.version
    })
}

const ROLES: [&str; 4] = ["data", "ingest", "master", "transform"];

/// `POST /_flush`, `/{index}/_flush`, `_cache/clear` and the like: operations whose effect this storage engine
/// has continuously (segments are durable when published), acknowledged for the shards addressed.
pub fn acknowledge_shards(srv: &Server, expr: Option<&str>) -> EsResult<Response> {
    let list = srv.cat().resolve(expr.unwrap_or("_all"), true)?;
    ok(json!({ "_shards": shards_header(&list) }))
}

/// The aliases of each index, in their order.
fn aliases_by_index(cat: &crate::index::Catalog) -> std::collections::HashMap<&str, Vec<&String>> {
    let mut of: std::collections::HashMap<&str, Vec<&String>> = Default::default();
    for (a, m) in &cat.aliases {
        crate::util::paced(1 + m.len());
        m.keys().for_each(|i| of.entry(i.as_str()).or_default().push(a));
    }
    of
}

/// `GET /_resolve/index/{expr}`.
pub fn resolve_index(srv: &Server, expr: &str, req: &Request) -> EsResult<Response> {
    let modes = req.param("mode").map(|m| m.split(',').collect::<Vec<_>>());
    if modes.is_some_and(|m| !m.contains(&"standard")) {
        return ok(json!({"indices": [], "aliases": [], "data_streams": []}));
    }
    // (all that follows without the lock)
    let cat = std::sync::Arc::clone(&srv.cat());
    let o = crate::ixopts::now();
    // (the names as they are: an alias or a stream does not stand for its indices here)
    let (mut indices, mut aliases, mut streams) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    let mut wild = false;
    for p in expr.split(',').filter(|p| !p.is_empty()) {
        // (what it finds is copied each time)
        crate::util::name_steps(100 * (cat.indices.len() + cat.aliases.len()));
        let (p, not) = match p.strip_prefix('-') {
            Some(p) if wild => (p, true),
            _ => (p, false),
        };
        let p = if p == "_all" { "*" } else { p };
        wild |= p.contains('*');
        let like = |o| {
            (
                cat.indices_like(p, o).cloned().collect::<BTreeSet<String>>(),
                cat.aliases_like(p, o)
                    .map(|a| a.0.clone())
                    .collect::<BTreeSet<String>>(),
                cat.streams_like(p, o)
                    .map(|s| s.0.clone())
                    .collect::<BTreeSet<String>>(),
            )
        };
        if not {
            let (i, a, s) = like(&IndicesOptions::ALL);
            indices.retain(|n| !i.contains(n));
            aliases.retain(|n| !a.contains(n));
            streams.retain(|n| !s.contains(n));
        } else if p.contains('*') && o.expands() {
            let (i, a, s) = like(&o);
            if i.is_empty() && a.is_empty() && s.is_empty() && !o.allow_no_indices {
                return Err(EsError::index_not_found(p));
            }
            indices.extend(i);
            aliases.extend(a);
            streams.extend(s);
        } else if cat.indices.contains_key(p) {
            indices.insert(p.to_string());
        } else if cat.aliases.contains_key(p) {
            aliases.insert(p.to_string());
        } else if crate::datastream::is_in(&cat.meta, p) {
            streams.insert(p.to_string());
        } else if !o.ignore_unavailable {
            return Err(EsError::index_not_found(p));
        }
    }
    let by_index = aliases_by_index(&cat);
    let of = |name: &str, i: &crate::index::Index| {
        let aliases = by_index.get(name).into_iter().flatten().copied();
        let aliases: Vec<&String> = aliases.filter(|a| crate::scope::visible(&cat, a)).collect();
        let mut e = json!({"name": name});
        if !aliases.is_empty() {
            e["aliases"] = json!(aliases);
        }
        let state = if i.is_closed() { "closed" } else { "open" };
        e["attributes"] = match i.is_hidden() {
            true if i.is_closed() => json!([state, "hidden"]),
            true => json!(["hidden", state]),
            false => json!([state]),
        };
        let all = cat.meta.get(crate::datastream::SECTION).into_iter().flatten();
        let mut stream = all.filter(|(_, d)| d["indices"].as_array().is_some_and(|l| l.iter().any(|x| x == name)));
        if let Some((s, _)) = stream.next() {
            e["data_stream"] = json!(s);
        }
        e["mode"] = json!("standard");
        e
    };
    let indices: Vec<J> = indices
        .iter()
        .filter_map(|n| Some(of(n, cat.indices.get(n)?)))
        .collect();
    let aliases = aliases.iter().filter_map(|a| Some((a, cat.aliases.get(a)?)));
    let aliases: Vec<J> = aliases
        .map(|(a, m)| json!({"name": a, "indices": m.keys().collect::<Vec<_>>()}))
        .collect();
    let docs = cat.meta.get(crate::datastream::SECTION);
    let streams = streams.iter().filter_map(|n| Some((n, docs?.get(n)?)));
    let streams: Vec<J> = streams
        .map(|(n, d)| json!({"name": n, "backing_indices": d["indices"], "timestamp_field": "@timestamp"}))
        .collect();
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
        let mut defaults = json!({
            "search.max_buckets": crate::query::limits::MAX_BUCKETS.to_string(),
            "search.default_search_timeout": "-1",
            "indices.query.bool.max_clause_count": crate::query::limits::MAX_CLAUSE_COUNT.to_string(),
            "action.auto_create_index": "true",
            "action.destructive_requires_name": crate::util::destructive_requires_name().to_string(),
            "cluster.name": srv.conf.cluster_name
        });
        for (k, v) in crate::slmrun::SETTINGS {
            defaults[k] = json!(v);
        }
        out["defaults"] = if req.flag("flat_settings") {
            defaults
        } else {
            nest(&defaults)
        };
    }
    ok(out)
}

pub(crate) fn nest(flat: &J) -> J {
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

/// Cluster settings that only describe logging / recovery / monitoring: they are stored and echoed as ES does.
const NOOP_SETTING_PREFIXES: &[&str] = &[
    "cluster.info.",
    "logger.",
    "indices.recovery.",
    "xpack.monitoring.collection.",
];

/// The settings of shard allocation under `cluster.routing.`; on a single node they have nothing to change.
const ALLOCATION_SETTINGS: &[&str] = &[
    "allocation.allow_rebalance",
    "allocation.cluster_concurrent_frozen_rebalance",
    "allocation.cluster_concurrent_rebalance",
    "allocation.enable",
    "allocation.enforce_default_tier_preference",
    "allocation.node_concurrent_incoming_recoveries",
    "allocation.node_concurrent_outgoing_recoveries",
    "allocation.node_concurrent_recoveries",
    "allocation.node_initial_primaries_recoveries",
    "allocation.same_shard.host",
    "allocation.total_shards_per_node",
    "allocation.total_shards_per_node.frozen",
    "allocation.type",
    "allocation.unthrottle_replica_assignment_in_simulation",
    "rebalance.enable",
    "use_adaptive_replica_selection",
];

/// Groups of them: those that say which nodes may hold shards first.
const PLACING_SETTINGS: [&str; 4] = [
    "allocation.include.",
    "allocation.exclude.",
    "allocation.require.",
    "allocation.awareness.",
];
const ALLOCATION_GROUPS: [&str; 8] = [
    "allocation.balance.",
    "allocation.desired_balance.",
    "allocation.disk.",
    "allocation.estimated_heap.",
    "allocation.index_balance_decider.",
    "allocation.index_balance_metrics.",
    "allocation.stats.",
    "allocation.write_load_decider.",
];

/// A setting of shard allocation. This server places shards by rules of its own: in a cluster (`cluster`) a value that
/// would move shards, or keep them where they are, is refused, for who sets it waits for that before a node is stopped.
fn check_allocation_setting(section: &str, key: &str, value: &str, cluster: bool) -> EsResult<()> {
    let of = key.strip_prefix("cluster.routing.").unwrap_or(key);
    let places = PLACING_SETTINGS.iter().any(|p| of.starts_with(p));
    if !places && !ALLOCATION_SETTINGS.contains(&of) && !ALLOCATION_GROUPS.iter().any(|p| of.starts_with(p)) {
        return Err(EsError::illegal(format!("{section} setting [{key}], not recognized")));
    }
    let known: Option<(&str, &[&str])> = match of {
        "allocation.enable" => Some((
            "allocation.decider.EnableAllocationDecider.Allocation",
            &["all", "primaries", "new_primaries", "none"],
        )),
        "rebalance.enable" => Some((
            "allocation.decider.EnableAllocationDecider.Rebalance",
            &["all", "primaries", "replicas", "none"],
        )),
        _ => None,
    };
    let value = value.trim();
    if let Some((of, _)) = known.filter(|(_, k)| !k.contains(&value.to_ascii_lowercase().as_str())) {
        return Err(EsError::illegal(format!(
            "No enum constant org.elasticsearch.cluster.routing.{of}.{}",
            value.to_uppercase()
        )));
    }
    let idle = match known {
        Some(_) => value.eq_ignore_ascii_case("all"),
        None => !places || matches!(value, "" | "[]"),
    };
    if cluster && !idle {
        return Err(EsError::illegal(format!(
            "{section} setting [{key}] cannot be [{value}] on this server: shards are placed by rules of its own; to take \
             a node out of the cluster stop it, it hands its shards over first"
        )));
    }
    Ok(())
}

/// Refuses a cluster setting ES does not know (as ES does) or one whose effect this server does not
/// implement (unless the value is the one in effect), instead of acknowledging it silently.
fn check_cluster_setting(section: &str, key: &str, value: &str, cluster: bool) -> EsResult<()> {
    let of = key.strip_suffix(".lifecycle.poll_interval");
    if matches!(of, Some("indices" | "data_streams")) {
        let time = crate::util::time_value(key, value)?;
        if time.is_none_or(|t| t < std::time::Duration::from_secs(1)) {
            return Err(EsError::illegal(format!(
                "failed to parse value [{value}] for setting [{key}], must be >= [1s]"
            )));
        }
        return Ok(());
    }
    if key.starts_with("cluster.routing.") {
        return check_allocation_setting(section, key, value, cluster);
    }
    if NOOP_SETTING_PREFIXES.iter().any(|p| key.starts_with(p)) {
        return Ok(());
    }
    if key == "search.default_search_timeout" {
        return crate::util::time_value(key, value).map(|_| ());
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
            Ok(n) if (0..=i32::MAX as i64).contains(&n) => Ok(()),
            Ok(n) => Err(EsError::illegal(format!(
                "Failed to parse value [{n}] for setting [{key}] must be {}",
                if n < 0 { ">= 0" } else { "<= 2147483647" }
            ))),
            Err(_) => Err(EsError::illegal(format!(
                "Failed to parse value [{value}] for setting [{key}]"
            ))),
        };
    }
    if let Some(checked) = crate::slmrun::check_setting(key, value) {
        return checked;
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
    if let Some((k, v)) = o.iter().find(|(_, v)| !v.is_object() && !v.is_null()) {
        return Err(EsError::parsing(format!(
            "[cluster_update_settings_request] [{k}] is an object, not [{}]",
            crate::vectors::token_name(v)
        )));
    }
    // (validated as a whole first: a refused setting changes nothing)
    let text = |v: &J| match v {
        J::String(s) => J::String(s.clone()),
        J::Array(a) => a.iter().map(crate::mapping::json_word).collect(),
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
            check_cluster_setting(section, k, &text, srv.node.get().is_some())?;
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
        if !flat.is_empty() {
            changes.push((section, flat));
        }
    }
    if changes.is_empty() {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: no settings to update;",
        ));
    }
    let answer = ok(out)?;
    let change = |flat: &crate::btree::BTreeMap<String, J>, stored: Option<&J>| {
        let mut current: Map<String, J> = stored.and_then(|v| v.as_object().cloned()).unwrap_or_default();
        for (k, v) in flat {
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
        J::Object(current)
    };
    let names: Vec<&str> = changes.iter().map(|(section, _)| *section).collect();
    srv.meta_change_all("cluster_settings", &names, |at, stored| {
        Ok(change(&changes[at].1, stored))
    })?;
    Ok(answer)
}

/// `GET /_cluster/state[/{metrics}[/{indices}]]` of a single node.
pub fn cluster_state(srv: &Server, req: &Request, metrics: Option<&str>, expr: Option<&str>) -> EsResult<Response> {
    cluster_state_with(srv, req, metrics, expr, None)
}

/// What the state of a cluster of several nodes says of them, instead of this node alone.
pub(crate) struct StateOf<'a> {
    pub version: u64,
    pub master: Option<String>,
    pub masters: Vec<String>,
    /// (id, address, data, master-eligible)
    pub nodes: Vec<(String, String, bool, bool)>,
    /// The copies of a shard: (node, whether it is the primary, whether it is started).
    pub copies: &'a dyn Fn(&Index, u32) -> Vec<(Option<String>, bool, bool)>,
}

pub(crate) fn cluster_state_with(
    srv: &Server,
    req: &Request,
    metrics: Option<&str>,
    expr: Option<&str>,
    c: Option<StateOf>,
) -> EsResult<Response> {
    let flat = req.flag("flat_settings");
    // (before the catalog: the templates are read under the same lock, and a writer between two readers of one thread
    // would wait for the first and keep out the second)
    let templates = srv.templates();
    let cat = std::sync::Arc::clone(&srv.cat());
    let list = cat.resolve(expr.unwrap_or("_all"), true)?;
    let node = crate::obs::node_id();
    let wanted = |m: &str| metrics.is_none_or(|x| x == "_all" || x.split(',').any(|p| p == m));
    let mut out = Map::new();
    out.insert("cluster_name".into(), json!(srv.conf.cluster_name));
    out.insert("cluster_uuid".into(), json!(srv.cluster_uuid()));
    if wanted("version") {
        out.insert("version".into(), json!(c.as_ref().map_or(1, |c| c.version)));
        out.insert("state_uuid".into(), json!(srv.cluster_uuid()));
    }
    if wanted("master_node") {
        let master = c.as_ref().map_or(Some(node), |c| c.master.as_deref());
        out.insert("master_node".into(), json!(master));
    }
    if wanted("blocks") {
        let of = list.iter().map(|i| (i.name.as_str(), i.blocks_shown()));
        let set: Map<String, J> = (of.filter(|(_, b)| !b.is_empty()))
            .map(|(n, b)| (n.to_string(), J::Object(b)))
            .collect();
        let blocks = match set.is_empty() {
            true => json!({}),
            false => json!({"indices": set}),
        };
        out.insert("blocks".into(), blocks);
    }
    if wanted("nodes") {
        let nodes = match &c {
            None => json!({ node: node_brief(srv) }),
            Some(c) => {
                let one = |(id, addr, data, master): &(String, String, bool, bool)| {
                    let roles = [
                        ("data", *data),
                        ("ingest", true),
                        ("master", *master),
                        ("transform", *data),
                    ];
                    let roles: Vec<&str> = roles.iter().filter(|r| r.1).map(|r| r.0).collect();
                    let brief = json!({
                        "name": id, "ephemeral_id": id, "transport_address": addr, "external_id": id,
                        "attributes": {}, "roles": roles, "version": srv.conf.version
                    });
                    (id.clone(), brief)
                };
                J::Object(c.nodes.iter().map(one).collect())
            }
        };
        out.insert("nodes".into(), nodes);
    }
    if wanted("metadata") {
        let mut indices = Map::new();
        let masters = c.as_ref().map_or_else(|| vec![node.to_string()], |c| c.masters.clone());
        let by_index = aliases_by_index(&cat);
        for i in &list {
            let aliases: Vec<&String> = by_index.get(i.name.as_str()).cloned().unwrap_or_default();
            let settings = i.settings.read().map(|s| s.shown(&i.name, flat)).unwrap_or(J::Null);
            indices.insert(
                i.name.clone(),
                json!({
                    "version": 1, "mapping_version": 1, "settings_version": 1, "aliases_version": 1,
                    "routing_num_shards": crate::util::routing_num_shards(i.shard_count()),
                    "state": i.state(), "settings": settings,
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
                "cluster_uuid": srv.cluster_uuid(), "cluster_uuid_committed": true,
                "cluster_coordination": {"term": 1, "last_committed_config": masters, "last_accepted_config": masters, "voting_config_exclusions": crate::voting::listed(srv)},
                "templates": templates.get(crate::templates::Kind::Legacy, None).unwrap_or_else(|_| json!({})),
                "indices": indices,
                "index-graveyard": {"tombstones": []}
            }),
        );
    }
    // (as many as there are of the replicas that no node has)
    let mut left = MAX_LISTED;
    let mut copies = |i: &Index, shard: u32| -> Vec<(Option<String>, J)> {
        let mut all: Vec<(Option<String>, J)> = match &c {
            None => vec![(Some(node.to_string()), shard_routing(i, shard, true, Some(node)))],
            Some(c) => (c.copies)(i, shard)
                .into_iter()
                .map(|(at, primary, started)| {
                    let mut r = shard_routing(i, shard, primary, at.as_deref());
                    if at.is_some() && !started {
                        r["state"] = "INITIALIZING".into();
                    }
                    (at, r)
                })
                .collect(),
        };
        let missing = (1 + replicas(i) as usize).saturating_sub(all.len());
        let missing = list_some(&mut left, missing);
        all.extend((0..missing).map(|_| (None, shard_routing(i, shard, false, None))));
        all
    };
    if wanted("routing_table") {
        let mut indices = Map::new();
        for i in &list {
            let mut shards = Map::new();
            for s in &i.shards {
                let all: Vec<J> = copies(i, s.id).into_iter().map(|(_, r)| r).collect();
                shards.insert(s.id.to_string(), J::Array(all));
            }
            indices.insert(i.name.clone(), json!({ "shards": shards }));
        }
        out.insert("routing_table".into(), json!({ "indices": indices }));
    }
    if wanted("routing_nodes") && c.is_some() {
        let (mut nodes, mut unassigned) = (Map::new(), Vec::new());
        for i in &list {
            for s in &i.shards {
                for (at, r) in copies(i, s.id) {
                    match at {
                        None => unassigned.push(r),
                        Some(at) => {
                            if let Some(l) = nodes.entry(at).or_insert_with(|| json!([])).as_array_mut() {
                                l.push(r);
                            }
                        }
                    }
                }
            }
        }
        out.insert(
            "routing_nodes".into(),
            crate::util::object([("unassigned", J::Array(unassigned)), ("nodes", J::Object(nodes))]),
        );
    } else if wanted("routing_nodes") {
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
    /// The same of an index.
    pub of_index: &'a dyn Fn(&Index) -> (u64, u64),
    /// (nodes, data, master-eligible, coordinating only)
    pub nodes: (u64, u64, u64, u64),
}

pub(crate) fn cluster_stats_with(srv: &Server, c: Option<ClusterNumbers>) -> EsResult<Response> {
    let list: Vec<Arc<Index>> = srv.cat().indices.values().cloned().collect();
    let mut total = IndexNumbers::ZERO;
    let mut shards = 0u64;
    let health = Index::health_of_all(&list);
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
    }
    // (least, most and on average of an index)
    let each = |of: &dyn Fn(&Index) -> f64| {
        let all: Vec<f64> = list.iter().map(|i| of(i)).collect();
        let least = all.iter().copied().reduce(f64::min).unwrap_or(0.0);
        let most = all.iter().copied().reduce(f64::max).unwrap_or(0.0);
        (least, most, all.iter().sum::<f64>() / all.len().max(1) as f64)
    };
    let whole = |(least, most, avg): (f64, f64, f64)| json!({"min": least as u64, "max": most as u64, "avg": avg});
    let started = |i: &Index| match &c {
        Some(c) => (c.of_index)(i),
        None => (i.shard_count() as u64, i.shard_count() as u64),
    };
    let of_replicas = each(&|i| match started(i) {
        (_, 0) => 0.0,
        (all, primaries) => (all - primaries) as f64 / primaries as f64,
    });
    let pipelines = srv.with_meta("pipelines", |m| m.map_or(0, |m| m.len()));
    let mem = crate::obs::process_rss().unwrap_or(0);
    let status = c.as_ref().map_or(health, |c| c.status);
    let (all_shards, primaries) = c.as_ref().map_or((shards, shards), |c| c.shards);
    let (nodes, data, master, coord) = c.as_ref().map_or((1, 1, 1, 0), |c| c.nodes);
    let replication = if primaries == 0 {
        0.0
    } else {
        (all_shards - primaries) as f64 / primaries as f64
    };
    ok(json!({
        "_nodes": {"total": nodes, "successful": nodes, "failed": 0},
        "cluster_name": srv.conf.cluster_name, "cluster_uuid": srv.cluster_uuid(),
        "timestamp": crate::util::now_ms() as u64,
        "status": status,
        "indices": {
            "count": list.len(),
            "shards": {
                "total": all_shards, "primaries": primaries, "replication": replication,
                "index": {
                    "shards": whole(each(&|i| started(i).0 as f64)),
                    "primaries": whole(each(&|i| started(i).1 as f64)),
                    "replication": {"min": of_replicas.0, "max": of_replicas.1, "avg": of_replicas.2}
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
            "count": {"total": nodes, "coordinating_only": coord, "data": data, "ingest": nodes - coord, "master": master, "transform": master},
            "versions": [srv.conf.version],
            "os": {"available_processors": std::thread::available_parallelism().map_or(1, |n| n.get()), "allocated_processors": std::thread::available_parallelism().map_or(1, |n| n.get()), "names": [{"name": std::env::consts::OS, "count": 1}], "mem": {"total_in_bytes": 0, "free_in_bytes": 0, "used_in_bytes": mem}},
            "process": {"cpu": {"percent": 0}, "open_file_descriptors": {"min": crate::obs::open_fds().unwrap_or(0), "max": crate::obs::open_fds().unwrap_or(0), "avg": crate::obs::open_fds().unwrap_or(0)}},
            "jvm": {"max_uptime_in_millis": STARTED.0.elapsed().as_millis() as u64, "versions": [], "mem": {"heap_used_in_bytes": mem, "heap_max_in_bytes": srv.budget.limit()}, "threads": srv.pool.current_num_threads()},
            "fs": {"total_in_bytes": 0, "free_in_bytes": 0, "available_in_bytes": 0},
            "plugins": [], "network_types": {"transport_types": {}, "http_types": {"ryntar": 1}},
            "discovery_types": if c.is_some() { json!({"multi-node": nodes}) } else { json!({"single-node": 1}) },
            "packaging_types": [{"flavor": "default", "type": "ryntar", "count": nodes}],
            "ingest": {"number_of_pipelines": pipelines, "processor_stats": {}}
        }
    }))
}

/// What `_nodes` tells of this node (name, address, roles and attributes are of the [`crate::layout`]).
/// Where this server listens: the address of the listener, and the one that others are told.
pub(crate) static HTTP_AT: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();

pub(crate) fn node_info(srv: &Server) -> J {
    let (bound, told) = HTTP_AT
        .get()
        .map_or(("127.0.0.1:9200", "127.0.0.1:9200"), |(b, t)| (b, t));
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    json!({
        "version": srv.conf.version, "build_flavor": "default", "build_type": "ryntar", "build_hash": "ryntar",
        "settings": {"cluster.name": srv.conf.cluster_name, "node.name": srv.conf.node_name},
        "os": {"name": std::env::consts::OS, "arch": std::env::consts::ARCH, "available_processors": cpus, "allocated_processors": cpus},
        "process": {"id": std::process::id(), "mlockall": false},
        "jvm": {"pid": std::process::id(), "version": "n/a", "vm_name": "none (native)", "start_time_in_millis": STARTED.1 as u64, "mem": {"heap_max_in_bytes": srv.budget.limit()}},
        "thread_pool": {"search": {"type": "fixed", "size": srv.pool.current_num_threads(), "queue_size": 1000}},
        "transport": {"bound_address": ["127.0.0.1:9300"], "publish_address": "127.0.0.1:9300", "profiles": {}},
        "http": {"bound_address": [bound], "publish_address": told, "max_content_length_in_bytes": 104857600},
        "plugins": [], "modules": [], "ingest": {"processors": []}, "aggregations": {}
    })
}

/// What `_nodes/stats` tells of this node.
/// How many requests this node refused for want of memory.
pub(crate) static TRIPPED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn node_stats(srv: &Server) -> J {
    let list: Vec<Arc<Index>> = srv.cat().indices.values().cloned().collect();
    let mut total = IndexNumbers::ZERO;
    let mut shards = 0u64;
    for i in &list {
        total.add(&numbers(srv, i));
        shards += i.shard_count() as u64;
    }
    let rss = crate::obs::process_rss().unwrap_or(0);
    let heap_max = srv.budget.limit();
    let used = srv.budget.used();
    json!({
            "timestamp": crate::util::now_ms() as u64,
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
            "http": {"current_open": crate::http::CONNECTIONS.0.load(Relaxed), "total_opened": crate::http::CONNECTIONS.1.load(Relaxed)},
            "breakers": {"parent": {"limit_size_in_bytes": heap_max, "limit_size": format_bytes(heap_max as u64), "estimated_size_in_bytes": used, "estimated_size": format_bytes(used as u64), "overhead": 1.0, "tripped": TRIPPED.load(std::sync::atomic::Ordering::Relaxed)}},
            "script": {"compilations": crate::script::COMPILED.load(Relaxed), "cache_evictions": 0, "compilation_limit_triggered": 0},
            "discovery": {"cluster_state_queue": {"total": 0, "pending": 0, "committed": 0}},
            "ingest": crate::ingest::stats(srv)
    })
}

/// `GET /_cluster/pending_tasks`.
pub fn pending_tasks() -> EsResult<Response> {
    ok(json!({"tasks": []}))
}

/// `GET /_license`, `/_xpack`: there is no licensing; clients that ask get the open tier.
pub fn license(srv: &Server) -> EsResult<Response> {
    ok(json!({"license": {
        "status": "active", "uid": srv.cluster_uuid(), "type": "basic",
        "issue_date": crate::datemath::format_date(None, STARTED.1 as i64, &crate::tz::Zone::UTC),
        "issue_date_in_millis": STARTED.1 as u64, "max_nodes": 1000, "max_resource_units": null,
        "issued_to": srv.conf.cluster_name, "issuer": "ryntar", "start_date_in_millis": -1
    }}))
}

pub fn xpack(srv: &Server) -> EsResult<Response> {
    ok(json!({
        "build": {"hash": "ryntar", "date": "2026-12-01T00:00:00.000Z"},
        "license": {"uid": srv.cluster_uuid(), "type": "basic", "mode": "basic", "status": "active"},
        "features": crate::absent::features(),
        "tagline": "You know, for X"
    }))
}

// ---------------------------------------------------------------------------------------------------------
// _cat

pub(crate) fn hms(epoch_s: u64) -> String {
    let d = epoch_s % 86_400;
    format!("{:02}:{:02}:{:02}", d / 3600, d % 3600 / 60, d % 60)
}

pub(crate) fn table<C: Into<Cell>>(req: &Request, cols: &[&str], rows: Vec<Vec<C>>) -> EsResult<Response> {
    crate::cat::table(req, cols, cols.len(), rows)
}

/// `GET /_cat` and the `_cat/*` tables that describe a single node.
pub fn cat(srv: &Server, req: &Request, parts: &[&str]) -> EsResult<Response> {
    let now_s = (crate::util::now_ms() / 1000) as u64;
    match parts {
        [] => {
            let list = [
                "aliases",
                "allocation",
                "circuit_breaker",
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
                "transforms",
            ];
            let mut out = String::from("=^.^=\n");
            for l in list {
                out.push_str(&format!("/_cat/{l}\n"));
            }
            Ok(Response::text(200, out))
        }
        ["health"] => crate::layout::cat_health(srv, req),
        ["count"] | ["count", _] => {
            // (a count as any other: through the filters of aliases, and from every node)
            let path = parts.get(1).map_or("/_count".to_string(), |i| {
                format!("/{}/_count", crate::util::url_encode(i))
            });
            let taken = ["q", "df", "default_operator", "analyzer", "lenient"];
            let query = req.query.iter().filter(|(k, _)| taken.contains(&k.as_str()));
            let n =
                srv.dispatch("GET", &path, query.cloned().collect(), &crate::api::body_json(req)?)?["count"].clone();
            table(
                req,
                &["epoch", "timestamp", "count"],
                vec![vec![now_s.to_string(), hms(now_s), n.to_string()]],
            )
        }
        ["master"] => crate::layout::cat_master(srv, req),
        ["nodes"] => crate::layout::cat_nodes(srv, req),
        ["circuit_breaker"] => crate::layout::cat_breakers(srv, req, None),
        ["circuit_breaker", names] => crate::layout::cat_breakers(srv, req, Some(names)),
        ["nodeattrs"] => table::<&str>(req, &["node", "host", "ip", "attr", "value"], vec![]),
        ["plugins"] => table::<&str>(req, &["name", "component", "version"], vec![]),
        ["pending_tasks"] => table::<&str>(req, &["insertOrder", "timeInQueue", "priority", "source"], vec![]),
        ["tasks"] => table::<&str>(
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
        ["fielddata"] | ["fielddata", _] => table::<&str>(req, &["id", "host", "ip", "node", "field", "size"], vec![]),
        ["transforms"] => crate::transform::cat(srv, req, None),
        ["transforms", ids] => crate::transform::cat(srv, req, Some(ids)),
        ["repositories"] => crate::cat::table(req, &["id", "type"], 1, crate::snapshot::cat_repositories(srv)),
        ["snapshots"] | ["snapshots", _] => crate::cat::table(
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
        ["thread_pool"] | ["thread_pool", _] => {
            let asked = parts.get(1).copied().unwrap_or("*");
            let wanted = |pool: &str| asked.split(',').any(|p| crate::util::named(p, pool));
            let pools: Vec<&str> = ["search", "write"].into_iter().filter(|p| wanted(p)).collect();
            let nodes = crate::layout::members(srv);
            let row = |node: &str, pool: &str| vec![node.to_string(), pool.into(), "0".into(), "0".into(), "0".into()];
            let rows = nodes
                .iter()
                .flat_map(|n| pools.iter().map(|p| row(&n.name, p)))
                .collect();
            table::<String>(req, &["node_name", "name", "active", "queue", "rejected"], rows)
        }
        ["allocation"] | ["allocation", _] => crate::layout::cat_allocation(srv, req, parts.get(1).copied()),
        ["shards"] | ["shards", _] => crate::layout::cat_shards(srv, req, parts.get(1).copied()),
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
        ["recovery"] | ["recovery", _] => crate::layout::cat_recovery(srv, req, parts.get(1).copied()),
        ["templates"] | ["templates", _] | ["component_templates"] | ["component_templates", _] => {
            let t = srv.templates();
            let pattern = parts.get(1).copied();
            let keep = |n: &str| pattern.is_none_or(|p| p == n || crate::util::named(p, n));
            if parts[0] == "component_templates" {
                let all = t.get(crate::templates::Kind::Component, None).unwrap_or(J::Null);
                let composable = t.get(crate::templates::Kind::Index, None).unwrap_or(J::Null);
                let mut users: std::collections::HashMap<&str, Vec<&str>> = std::collections::HashMap::new();
                for c in composable["index_templates"].as_array().into_iter().flatten() {
                    let parts = c["index_template"]["composed_of"].as_array();
                    for part in parts.into_iter().flatten().filter_map(J::as_str) {
                        users.entry(part).or_default().extend(c["name"].as_str());
                    }
                }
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
                            c["component_template"]["_meta"]
                                .as_object()
                                .map_or(0, |o| o.len())
                                .to_string(),
                            format!(
                                "[{}]",
                                c["name"]
                                    .as_str()
                                    .and_then(|n| users.get(n))
                                    .map_or(String::new(), |u| u.join(", "))
                            ),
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
pub(crate) fn segment_cat_row(index: &str, shard: usize, ip: &str, g: &J) -> Vec<Cell> {
    let n = g["n"].as_u64().unwrap_or(0);
    vec![
        index.into(),
        shard.to_string().into(),
        "p".into(),
        ip.into(),
        format!("_{n}").into(),
        n.to_string().into(),
        g["docs"].as_u64().unwrap_or(0).to_string().into(),
        g["deleted"].as_u64().unwrap_or(0).to_string().into(),
        size(g["bytes"].as_u64().unwrap_or(0)),
        "0".into(),
        "true".into(),
        "true".into(),
        "10.5.2".into(),
        "false".into(),
    ]
}

pub(crate) fn segments_table(req: &Request, rows: Vec<Vec<Cell>>) -> EsResult<Response> {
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
