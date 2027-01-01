//! `percolator` fields and the `percolate` query: documents that hold queries, found by the documents those
//! queries match.
//!
//! A stored query is checked when it is indexed (it must parse, and name only mapped fields) and kept in
//! `_source`. The `percolate` query is rewritten on the coordinator: the given documents are indexed into a
//! temporary hidden index with the target's mapping, every stored query (at most `MAX_QUERIES`) runs against
//! it, and the query becomes one over the ids of the queries that matched, each scored with its best score
//! there. The slots of the documents each query matched are reported in `_percolator_document_slot`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;

const MAX_QUERIES: usize = 10_000;

/// Bound on the documents of one `percolate` query: each is indexed into the temporary index.
const MAX_DOCUMENTS: usize = 10_000;

/// Deletes the temporary index when percolation ends, also when it unwinds from a panic.
struct TempIndex<'a> {
    srv: &'a Server,
    name: String,
}

impl Drop for TempIndex<'_> {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        let _ = crate::memgov::apart(|| self.srv.delete_index(&self.name));
        live().remove(&self.name);
    }
}

/// The temporary indices of the queries that run now.
fn live() -> rdb_common::sync::MutexGuard<'static, std::collections::HashSet<String>> {
    static LIVE: rdb_common::sync::LazyLock<rdb_common::sync::Mutex<std::collections::HashSet<String>>> =
        rdb_common::sync::LazyLock::new(Default::default);
    LIVE.lock().unwrap_or_else(|p| p.into_inner())
}

/// Whether `name` is the temporary index of a query that runs on this node: the cluster state does not have it.
pub fn is_live(name: &str) -> bool {
    name.starts_with(TEMP_PREFIX) && live().contains(name)
}

/// At the start: deletes the temporary indices of queries that a crash ended. (They are in the catalog as any other, so
/// that their files are known.)
pub fn sweep(srv: &Server) {
    // (nothing but the name that `percolate` makes: somebody may have an index of their own that begins so)
    let ours = |name: &str| {
        let parts = name.strip_prefix(TEMP_PREFIX).map(|n| n.split('-').collect::<Vec<_>>());
        parts.is_some_and(|p| p.len() == 3 && p.iter().all(|x| !x.is_empty() && x.bytes().all(|b| b.is_ascii_digit())))
    };
    let hidden = |i: &Index| i.settings.read().is_ok_and(|s| s.raw["index.hidden"] == true);
    let left: Vec<_> = srv
        .cat()
        .indices
        .values()
        .filter(|i| ours(&i.name) && hidden(i))
        .cloned()
        .collect();
    for i in left {
        if let Err(e) = srv.delete_this_index(&i) {
            crate::snapshot::warn("the index of a broken-off percolate query cannot be deleted", &e);
        }
    }
}

/// The name prefix of the temporary indices documents are percolated in.
const TEMP_PREFIX: &str = ".percolate-";

/// The field of a hit with the documents a stored query matches.
pub const SLOT: &str = "_percolator_document_slot";

/// The slots each matching stored query matched, by its index and id: the name of the `percolate` query, and the slots.
#[derive(Default)]
pub struct Slots {
    by: HashMap<(String, String), Vec<(Option<String>, roaring::RoaringBitmap)>>,
    /// how many `percolate` queries the request has
    queries: usize,
}

impl Slots {
    pub fn is_empty(&self) -> bool {
        self.by.is_empty()
    }

    /// About the bytes they take.
    pub fn held(&self) -> usize {
        let of = |v: &Vec<(Option<String>, roaring::RoaringBitmap)>| -> usize {
            v.iter().map(|(_, s)| s.serialized_size() + 96).sum()
        };
        self.by.iter().map(|((i, id), v)| i.len() + id.len() + 96 + of(v)).sum()
    }
}

/// A stored query's error as a document parsing error at `pos` (a place mark, see `error::DOC_POS`).
fn wrap_doc_error(e: EsError, pos: &str, path: &str, v: &J) -> EsError {
    let mut out = EsError::document_parsing(format!("[{pos}] failed to parse: {}", e.reason));
    out.extra.push(("caused_by".into(), J::Object(e.cause())));
    out.inner = Some(Box::new(e));
    out.doc_at = Some(Box::new((path.to_string(), v.clone())));
    out
}

/// Places counted in the query alone (line 1) become places in the document: column marks shifted by
/// where the query starts (see `error::DOC_SHIFT`).
fn shift(e: &mut EsError) -> Option<String> {
    let line = e
        .extra
        .iter()
        .find(|(k, _)| k == "line")
        .and_then(|(_, v)| v.as_u64())?;
    let col = e.extra.iter().find(|(k, _)| k == "col").and_then(|(_, v)| v.as_u64())?;
    if line != 1 {
        return None;
    }
    let mark = format!("{}{col};", crate::error::DOC_SHIFT);
    for (k, v) in e.extra.iter_mut() {
        if k == "col" {
            *v = J::String(mark.clone());
        }
        if let Some(J::String(r)) = v.get_mut("reason") {
            if let Some(rest) = r.strip_prefix("[1:") {
                if let Some((n, tail)) = rest.split_once(']') {
                    if let Ok(c) = n.parse::<u64>() {
                        *r = format!("[1:{}{c};]{tail}", crate::error::DOC_SHIFT);
                    }
                }
            }
        }
    }
    Some(format!("1:{mark}"))
}

/// Fields a query names (keys of leaf queries and `field` / `fields` values), for the mapping check.
fn fields_of(q: &J, out: &mut Vec<String>) {
    const COMPOUND: [&str; 8] = [
        "bool",
        "must",
        "should",
        "filter",
        "must_not",
        "dis_max",
        "constant_score",
        "boosting",
    ];
    let Some(o) = q.as_object() else {
        if let J::Array(a) = q {
            a.iter().for_each(|x| fields_of(x, out));
        }
        return;
    };
    for (k, v) in o {
        match k.as_str() {
            "match"
            | "match_phrase"
            | "match_phrase_prefix"
            | "term"
            | "terms"
            | "range"
            | "prefix"
            | "wildcard"
            | "regexp"
            | "fuzzy"
            | "match_bool_prefix" => {
                if let Some(f) = v
                    .as_object()
                    .and_then(|m| m.keys().find(|k| !matches!(k.as_str(), "boost" | "_name")))
                {
                    out.push(f.clone());
                }
            }
            "exists" => {
                if let Some(f) = v.get("field").and_then(|f| f.as_str()) {
                    out.push(f.to_string());
                }
            }
            k if COMPOUND.contains(&k) || k == "queries" || k == "positive" || k == "negative" || k == "query" => {
                fields_of(v, out)
            }
            _ => {}
        }
    }
}

/// Checks a stored query when its document is indexed.
pub fn check_query(index: &Index, path: &str, v: &J) -> EsResult<()> {
    use crate::error::{DOC_AFTER_COL, DOC_AFTER_LINE, DOC_POS};
    if !v.is_object() {
        let mut e = EsError::parsing("[_na] query malformed, must start with start_object");
        e.extra.push(("line".into(), J::String(DOC_AFTER_LINE.into())));
        e.extra.push(("col".into(), J::String(DOC_AFTER_COL.into())));
        return Err(wrap_doc_error(e, &format!("{DOC_AFTER_LINE}:{DOC_AFTER_COL}"), path, v));
    }
    let mapping = index.mapping();
    crate::query::parse(v).map_err(|mut e| {
        // (positions are counted in the query itself here, then shifted to where it starts)
        e.place(&serde_json::to_vec(v).unwrap_or_default());
        let pos = shift(&mut e).unwrap_or_else(|| DOC_POS.to_string());
        wrap_doc_error(e, &pos, path, v)
    })?;
    let mut fields = Vec::new();
    fields_of(v, &mut fields);
    if let Some(f) = fields.iter().find(|f| mapping.get(f).is_none()) {
        let mut e = EsError::new(
            400,
            "query_shard_exception",
            format!("No field mapping can be found for the field with name [{f}]"),
        );
        e.extra.push(("index_uuid".into(), J::String(index.uuid.clone())));
        e.extra.push(("index".into(), J::String(index.name.clone())));
        return Err(wrap_doc_error(e, DOC_POS, path, v));
    }
    Ok(())
}

fn shard_error(reason: String) -> EsError {
    EsError::new(400, "query_shard_exception", reason)
}

fn too_many() -> EsError {
    EsError::unsupported(format!("percolating over more than {MAX_QUERIES} stored queries"))
}

/// Indices that read documents alike.
struct Alike {
    indices: Vec<String>,
    /// the temporary index: their mapping (without percolator fields) and analysis
    create: J,
    analysis: Option<(u32, crate::analysis_files::Files)>,
}

impl Alike {
    fn of(srv: &Server, index: &Index) -> Alike {
        let name = &index.name;
        let (mapping, settings) = crate::scope::with_names([name.clone()], || {
            let path = |what: &str| format!("/{}/{what}", crate::util::url_encode(name));
            let get = |what: &str| srv.call("GET", &path(what), vec![], &J::Null).1;
            (get("_mapping"), get("_settings"))
        });
        let mut props = mapping[name]["mappings"].clone();
        if let Some(p) = props.get_mut("properties").and_then(|p| p.as_object_mut()) {
            p.retain(|_, v| v.get("type").and_then(|t| t.as_str()) != Some("percolator"));
        }
        // (the documents are written without a routing)
        if let Some(p) = props.as_object_mut() {
            p.remove("_routing");
        }
        let limits = settings[name]["settings"]["index"]["mapping"].clone();
        let analysis = settings[name]["settings"]["index"]["analysis"].clone();
        let mut create = json!({"mappings": props, "settings": {"index": {"number_of_shards": 1, "number_of_replicas": 0, "hidden": true}}});
        if !analysis.is_null() {
            create["settings"]["index"]["analysis"] = analysis;
        }
        if !limits.is_null() {
            create["settings"]["index"]["mapping"] = limits;
        }
        let of = index.settings.read().ok();
        Alike {
            indices: vec![name.clone()],
            create,
            analysis: of.map(|s| (s.analysis_version, s.analysis_files.clone())),
        }
    }

    /// The stored queries of these indices that match one of the documents: index, id, slots and the best score. `only`:
    /// the target has other indices, too.
    fn percolate(
        &self,
        srv: &Server,
        target: &str,
        field: &str,
        docs: &[J],
        only: Option<&Vec<String>>,
    ) -> EsResult<Vec<(String, String, roaring::RoaringBitmap, f64)>> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let temp = format!(
            "{TEMP_PREFIX}{}-{}-{}",
            std::process::id(),
            crate::util::now_ms(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        live().insert(temp.clone());
        let _guard = TempIndex {
            srv,
            name: temp.clone(),
        };
        // (the index is part of this search alone, which may be ended at any allocation after each of these steps:
        // `_guard` deletes it)
        crate::memgov::apart(|| srv.create_index_like(&temp, &self.create, self.analysis.clone(), true))?;
        crate::scope::with_names([temp.clone()], || {
            for (slot, d) in docs.iter().enumerate() {
                let path = format!("/{temp}/_doc/{slot}");
                let (status, v) = crate::memgov::apart(|| srv.call("PUT", &path, vec![], d));
                if status >= 400 {
                    return Err(crate::docapi::error_of(status, &v));
                }
            }
            let path = format!("/{temp}/_refresh");
            let (status, v) = crate::memgov::apart(|| srv.call("POST", &path, vec![], &J::Null));
            if status >= 400 {
                return Err(crate::docapi::error_of(status, &v));
            }
            // every stored query
            let mut filter = vec![json!({"exists": {"field": field}})];
            if let Some(names) = only {
                filter.push(json!({"terms": {"_index": names}}));
            }
            let stored = crate::join::search_wide(
                srv,
                target,
                json!({"size": MAX_QUERIES, "track_total_hits": MAX_QUERIES + 1, "query": {"bool": {"filter": filter}}, "sort": ["_doc"]}),
            )?;
            if stored["hits"]["total"]["value"].as_u64().unwrap_or(0) > MAX_QUERIES as u64 {
                return Err(too_many());
            }
            let mut found = Vec::new();
            for h in stored["hits"]["hits"].as_array().into_iter().flatten() {
                crate::util::in_time();
                let src = crate::util::source_of(h);
                let Some(q) = value_at(&src, field) else { continue };
                // (a search of its own: each was accepted by itself, and how many there may be has its own limit)
                let one = json!({"size": docs.len(), "query": q, "_source": false, "track_total_hits": false});
                let search = || srv.dispatch("POST", &format!("/{temp}/_search"), vec![], &one);
                let res = crate::join::whole(crate::util::names_anew(search)?)?;
                let hits = res["hits"]["hits"].as_array().into_iter().flatten();
                let mut slots = roaring::RoaringBitmap::new();
                let mut best = 0.0;
                for x in hits {
                    slots.extend(x["_id"].as_str().and_then(|i| i.parse::<u32>().ok()));
                    best = x["_score"].as_f64().map_or(best, |s| s.max(best));
                }
                if slots.is_empty() {
                    continue;
                }
                crate::memgov::made(slots.serialized_size() + 256, "percolate");
                let of = |k: &str| h[k].as_str().unwrap_or_default().to_string();
                found.push((of("_index"), of("_id"), slots, best));
            }
            Ok(found)
        })
    }
}

/// `percolate` → the stored queries that match the given documents; their slots go into `slots`.
pub fn rewrite(srv: &Server, target: &str, body: &J, slots: &mut Slots) -> EsResult<J> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("[percolate] query malformed, no start_object after query name"))?;
    for k in o.keys() {
        if !matches!(
            k.as_str(),
            "field"
                | "document"
                | "documents"
                | "index"
                | "id"
                | "routing"
                | "preference"
                | "version"
                | "name"
                | "boost"
                | "_name"
        ) {
            return Err(EsError::parsing(format!("[percolate] query does not support [{k}]")));
        }
    }
    let field = o
        .get("field")
        .and_then(|f| f.as_str())
        .ok_or_else(|| EsError::illegal("[field] is a required argument"))?;
    // (`boost` changes nothing, as in Elasticsearch: a query scores as it does on the documents)
    let name = o.get("name").and_then(|n| n.as_str()).map(String::from);
    let docs: Vec<J> = match (o.get("document"), o.get("documents"), o.get("id")) {
        (Some(d), None, None) => vec![d.clone()],
        (None, Some(J::Array(a)), None) => {
            if a.len() > MAX_DOCUMENTS {
                return Err(EsError::illegal(format!(
                    "[percolate] query accepts at most [{MAX_DOCUMENTS}] documents but got [{}]",
                    a.len()
                )));
            }
            a.clone()
        }
        (None, None, Some(id)) => {
            let index = o.get("index").and_then(|i| i.as_str()).unwrap_or(target);
            let id = id.as_str().map(String::from).unwrap_or_else(|| id.to_string());
            let params = ["routing", "preference"]
                .into_iter()
                .filter_map(|k| o.get(k).filter(|v| !v.is_null()).map(|v| (k.to_string(), v)))
                .map(|(k, v)| (k, v.as_str().map(String::from).unwrap_or_else(|| v.to_string())))
                .collect();
            let (status, v) = srv.call(
                "GET",
                &format!(
                    "/{}/_doc/{}",
                    crate::util::url_encode(index),
                    crate::util::url_encode(&id)
                ),
                params,
                &J::Null,
            );
            if status != 200 {
                return Err(crate::docapi::error_of(status, &v));
            }
            if let Some(want) = o.get("version").and_then(|v| crate::mapping::num(Some(v))) {
                let now = v["_version"].as_u64().unwrap_or(0);
                if now != want {
                    return Err(EsError::new(
                        409,
                        "version_conflict_engine_exception",
                        format!("[{id}]: version conflict, current version [{now}] is different than the one provided [{want}]"),
                    ));
                }
            }
            vec![v["_source"].clone()]
        }
        _ => {
            return Err(EsError::illegal(
                "[document], [documents] or [id] must be specified, and only one of them",
            ))
        }
    };
    slots.queries += 1;
    // the field must be a percolator field of the target
    let named = match target.starts_with(crate::join::PIT) {
        true => None,
        false => crate::scope::narrow(srv, "POST", "_search", Some(target))?,
    };
    let target = named.as_deref().unwrap_or(target);
    let indices = crate::join::indices_of(srv, target)?;
    if indices.is_empty() {
        return Ok(json!({"match_none": {}}));
    }
    // the indices with this field; those that read documents alike together
    let mut groups: Vec<Alike> = Vec::new();
    let mut unfit = None;
    for index in &indices {
        let why = match index.mapping().get(field) {
            Some(f) if f.declared.as_deref() == Some("percolator") => None,
            Some(f) => Some(format!(
                "expected field [{field}] to be of type [percolator], but is of type [{}]",
                f.type_name()
            )),
            None => Some(format!("field [{field}] does not exist")),
        };
        if why.is_some() {
            unfit = unfit.or(why);
            continue;
        }
        let of = Alike::of(srv, index);
        match groups
            .iter_mut()
            .find(|g| g.create == of.create && g.analysis == of.analysis)
        {
            Some(g) => g.indices.push(index.name.clone()),
            None => groups.push(of),
        }
    }
    if let (true, Some(why)) = (groups.is_empty(), unfit) {
        return Err(shard_error(why));
    }
    let mut found: Vec<(String, String, f64)> = Vec::new();
    for g in &groups {
        let only = (g.indices.len() < indices.len()).then_some(&g.indices);
        for (index, id, s, best) in g.percolate(srv, target, field, &docs, only)? {
            let of = slots.by.entry((index.clone(), id.clone())).or_default();
            of.retain(|(n, _)| *n != name);
            of.push((name.clone(), s));
            found.push((index, id, best));
        }
        if found.len() > MAX_QUERIES {
            return Err(too_many());
        }
    }
    let mut by: indexmap::IndexMap<String, Vec<(String, f64)>> = Default::default();
    for (index, id, s) in found {
        by.entry(index).or_default().push((id, s));
    }
    let mut q = crate::join::scored_in(by, indices.len() > 1, None, (1.0, false), None);
    if let Some(n) = o.get("_name") {
        q = json!({"bool": {"must": [q], "_name": n}});
    }
    Ok(q)
}

/// Adds `_percolator_document_slot` to the hits of matching stored queries.
pub fn fill_hits(out: &mut J, slots: &Slots) {
    if slots.by.is_empty() {
        return;
    }
    for h in out["hits"]["hits"].as_array_mut().into_iter().flatten() {
        let key = (
            h["_index"].as_str().unwrap_or_default().to_string(),
            h["_id"].as_str().unwrap_or_default().to_string(),
        );
        for (name, s) in slots.by.get(&key).into_iter().flatten() {
            let fields = h
                .as_object_mut()
                .map(|o| o.entry("fields").or_insert_with(|| J::Object(Map::new())));
            if let Some(J::Object(f)) = fields {
                // (`name` tells several `percolate` queries of one request apart)
                let mut field = SLOT.to_string();
                if let Some(n) = name.as_ref().filter(|_| slots.queries > 1) {
                    field = format!("{field}_{n}");
                }
                // (as text: a value of its own for every slot of ten thousand is much)
                let mut text = String::from(crate::util::raw_mark());
                crate::memgov::take(s.len() as usize * 6, "percolate");
                text.push('[');
                for (i, slot) in s.iter().enumerate() {
                    if i > 0 {
                        text.push(',');
                    }
                    text.push_str(&slot.to_string());
                }
                text.push(']');
                f.insert(field, text.into());
            }
        }
    }
}

/// The value at a dotted path of a document.
fn value_at<'a>(src: &'a J, path: &str) -> Option<&'a J> {
    if let Some(v) = src.get(path) {
        return Some(v);
    }
    let mut cur = src;
    for part in path.split('.') {
        cur = cur.get(part)?;
    }
    Some(cur)
}
