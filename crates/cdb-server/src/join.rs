//! `join` fields: parent/child relations between documents of one index, and the queries over them.
//!
//! A document names its relation in the field (`"q"` or `{"name": "a", "parent": "1"}`). The field itself
//! holds the relation name; a child also puts its parent's id in the hidden keyword field
//! `<field>#<parent relation>`. (Elasticsearch puts a parent's own id there too; here only children have it.)
//!
//! `has_child`, `has_parent` and `parent_id` are rewritten on the coordinator (see `rewrite`): the inner query
//! runs as a search of its own, and the query becomes one over the ids it found, scored as Elasticsearch
//! scores it. At most `MAX_MATCHES` inner matches are taken; more is refused.

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;
use crate::mapping::FieldDef;

const MAX_MATCHES: usize = 10_000;

/// The relations of a join field: (parent, child) pairs.
pub fn relations(def: &FieldDef) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (parent, children) in def
        .extra
        .get("relations")
        .and_then(|r| r.as_object())
        .into_iter()
        .flatten()
    {
        match children {
            J::String(c) => out.push((parent.clone(), c.clone())),
            J::Array(a) => {
                for c in a.iter().filter_map(|c| c.as_str()) {
                    out.push((parent.clone(), c.to_string()));
                }
            }
            _ => {}
        }
    }
    out
}

/// Checks the mapping of a join field.
pub fn check_mapping(path: &str, v: &J) -> EsResult<()> {
    if path.contains('.') {
        return Err(EsError::mapper_parsing(format!(
            "join field [{path}] cannot be added inside an object or in a multi-field"
        )));
    }
    let Some(r) = v.get("relations").and_then(|r| r.as_object()) else {
        return Ok(());
    };
    let mut seen = crate::btree::BTreeSet::new();
    for (p, c) in r {
        let list: Vec<&str> = match c {
            J::String(s) => vec![s.as_str()],
            J::Array(a) => a.iter().filter_map(|x| x.as_str()).collect(),
            _ => {
                return Err(EsError::mapper_parsing(format!(
                    "[relations] of join field [{path}] must map names to names"
                )))
            }
        };
        for c in list {
            if !seen.insert(c.to_string()) {
                return Err(EsError::mapper_parsing(format!("[{c}] cannot have multiple parents")));
            }
        }
        let _ = p;
    }
    Ok(())
}

/// A document parsing error about the join value `v` of field `path` (placed in the document's text later).
fn doc_error(why: String, path: &str, v: &J) -> EsError {
    let mut e = EsError::document_parsing(format!("[{}] failed to parse: {why}", crate::error::DOC_POS));
    e.doc_at = Some(Box::new((path.to_string(), v.clone())));
    e.extra
        .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
    e
}

/// What a document's join value indexes: the relation name, and (for a child) the parent field and id.
pub fn values(def: &FieldDef, v: &J) -> EsResult<(String, Option<(String, String)>)> {
    let field = &def.path;
    let (name, parent) = match v {
        J::String(s) => (s.clone(), None),
        J::Object(o) => {
            let name = o
                .get("name")
                .and_then(|n| n.as_str())
                .map(String::from)
                .unwrap_or_default();
            let parent = o.get("parent").map(|p| match p {
                J::String(s) => s.clone(),
                other => other.to_string(),
            });
            (name, parent)
        }
        _ => {
            return Err(doc_error(
                format!("join field [{field}] must be a string or an object"),
                field,
                v,
            ))
        }
    };
    let rels = relations(def);
    let parent_of = rels.iter().find(|(_, c)| *c == name).map(|(p, _)| p.clone());
    let is_parent = rels.iter().any(|(p, _)| *p == name);
    if parent_of.is_none() && !is_parent {
        return Err(doc_error(
            format!("unknown join name [{name}] for field [{field}]"),
            field,
            v,
        ));
    }
    match (parent_of, parent) {
        (Some(p), Some(id)) => Ok((name, Some((format!("{field}#{p}"), id)))),
        (Some(_), None) => Err(doc_error(
            format!("[parent] is missing for join field [{field}]"),
            field,
            v,
        )),
        (None, Some(_)) => Err(doc_error(
            format!("[parent] is not allowed for join field [{field}] of relation [{name}]: it has no parent"),
            field,
            v,
        )),
        (None, None) => Ok((name, None)),
    }
}

/// A child document must be written with a routing (its parent's), as in Elasticsearch.
pub fn routing_check(index: &Index, doc: &J, routed: bool) -> EsResult<()> {
    if routed {
        return Ok(());
    }
    let m = index.mapping();
    for f in m.fields.values().filter(|f| f.declared.as_deref() == Some("join")) {
        let v = doc.get(&f.path);
        let child = v
            .and_then(|v| v.get("name"))
            .and_then(|n| n.as_str())
            .is_some_and(|n| relations(f).iter().any(|(_, c)| c == n));
        if child {
            return Err(doc_error(
                format!("[routing] is missing for join field [{}]", f.path),
                &f.path,
                v.unwrap_or(&J::Null),
            ));
        }
    }
    Ok(())
}

/// The join field of the target and its relations.
pub fn join_field_of(srv: &Server, target: &str) -> EsResult<Option<(String, Vec<(String, String)>)>> {
    join_field(srv, target)
}

fn join_field(srv: &Server, target: &str) -> EsResult<Option<(String, Vec<(String, String)>)>> {
    let named = match target.starts_with(PIT) {
        true => None,
        false => crate::scope::narrow(srv, "POST", "_search", Some(target))?,
    };
    let target = named.as_deref().unwrap_or(target);
    let indices = match target.strip_prefix(PIT) {
        Some(id) => srv.pit_indices(id)?,
        None => srv.cat().resolve(target, true)?,
    };
    for i in indices {
        let m = i.mapping();
        if let Some(f) = m.fields.values().find(|f| f.declared.as_deref() == Some("join")) {
            return Ok(Some((f.path.clone(), relations(f))));
        }
    }
    Ok(None)
}

/// Before the id of a point in time where a search has it in the place of index names: what is searched for the request
/// inside it goes to the same shards, through the same filters.
pub(crate) const PIT: &str = "\u{0}pit:";

/// What a request without index names searches: the point in time of its body, or everything.
pub(crate) fn target_of(idx: Option<&str>, body: &J) -> String {
    match (idx, body["pit"]["id"].as_str()) {
        (Some(i), _) => i.to_string(),
        (None, Some(id)) => format!("{PIT}{id}"),
        (None, None) => "_all".to_string(),
    }
}

/// A search of `target` for the request it belongs to: an index expression, or a point in time ([`PIT`]).
pub(crate) fn search_in(srv: &Server, target: &str, mut body: J) -> EsResult<J> {
    let path = match target.strip_prefix(PIT) {
        Some(id) => {
            body["pit"] = json!({ "id": id });
            "/_search".to_string()
        }
        None => format!("/{}/_search", crate::util::url_encode(target)),
    };
    whole(srv.dispatch("POST", &path, vec![], &body)?)
}

/// The answer of a search inside another one: with a part of its hits the outer one would be wrong without a sign.
/// (A field that some indices do not have fails there, as it always did: they have nothing to give.)
pub(crate) fn whole(res: J) -> EsResult<J> {
    let failures = res["_shards"]["failures"].as_array();
    let failed = failures
        .into_iter()
        .flatten()
        .find(|f| !crate::search::is_unmapped_reason(&f["reason"]));
    if let Some(f) = failed {
        let why = &f["reason"];
        let short = why["type"] == "circuit_breaking_exception";
        return Err(EsError::new(
            match (short, why["type"].as_str()) {
                (true, _) => 429,
                (_, Some("illegal_argument_exception" | "query_shard_exception" | "script_exception")) => 400,
                _ => 503,
            },
            if short {
                "circuit_breaking_exception"
            } else {
                "search_phase_execution_exception"
            },
            format!(
                "an inner search of the request has no answer of the shard [{}] of [{}]: {}",
                f["shard"],
                f["index"].as_str().unwrap_or(""),
                why["reason"].as_str().unwrap_or("")
            ),
        ));
    }
    if res["timed_out"].as_bool() == Some(true) {
        return Err(EsError::new(
            504,
            "timeout_exception",
            "an inner search of the request did not end in the time a search has",
        ));
    }
    Ok(res)
}

fn shard_error(reason: String) -> EsError {
    EsError::new(400, "query_shard_exception", reason)
}

/// Runs a query and gives `(id, score, _source)` of every match.
fn matches(srv: &Server, target: &str, query: J, scores: bool) -> EsResult<Vec<(String, f64, J)>> {
    let req = json!({
        "size": MAX_MATCHES,
        "query": query,
        "track_total_hits": MAX_MATCHES + 1,
        "sort": if scores { json!(["_score"]) } else { json!(["_doc"]) },
        "track_scores": scores
    });
    let res = search_in(srv, target, req)?;
    let hits = res["hits"]["hits"].as_array().cloned().unwrap_or_default();
    if res["hits"]["total"]["value"].as_u64().unwrap_or(0) > MAX_MATCHES as u64 {
        return Err(EsError::unsupported(format!(
            "join queries whose inner query matches more than {MAX_MATCHES} documents"
        )));
    }
    Ok(hits
        .into_iter()
        .map(|h| {
            let src = match &h["_source"] {
                J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                    serde_json::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                }
                v => v.clone(),
            };
            (
                h["_id"].as_str().unwrap_or_default().to_string(),
                h["_score"].as_f64().unwrap_or(1.0),
                src,
            )
        })
        .collect())
}

/// Documents among `ids` (by `field`, or by `_id` when `field` is None), each scored with its own score.
fn scored(ids: Vec<(String, f64)>, field: Option<&str>, boost: f64, constant: bool, filter: J) -> J {
    if ids.is_empty() {
        return json!({"match_none": {}});
    }
    let by = |values: Vec<&String>| match field {
        Some(f) => json!({"terms": {f: values}}),
        None => json!({"ids": {"values": values}}),
    };
    if constant {
        let values: Vec<&String> = ids.iter().map(|(i, _)| i).collect();
        return json!({"constant_score": {"filter": {"bool": {"filter": [by(values), filter]}}, "boost": boost}});
    }
    let should: Vec<J> = ids
        .iter()
        .map(|(id, s)| json!({"constant_score": {"filter": by(vec![id]), "boost": s * boost}}))
        .collect();
    json!({"bool": {"should": should, "minimum_should_match": 1, "filter": [filter]}})
}

fn opts<'a>(name: &str, body: &'a J, allowed: &[&str]) -> EsResult<&'a Map<String, J>> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing(format!("[{name}] query malformed, no start_object after query name")))?;
    for k in o.keys() {
        if k == "inner_hits" && name == "parent_id" {
            return Err(EsError::unsupported(format!("[{name}] inner_hits")));
        }
        if k != "inner_hits" && !allowed.contains(&k.as_str()) {
            return Err(EsError::parsing(format!("[{name}] query does not support [{k}]")));
        }
    }
    Ok(o)
}

fn named(mut q: J, o: &Map<String, J>) -> J {
    if let Some(n) = o.get("_name") {
        q = json!({"bool": {"must": [q], "_name": n}});
    }
    q
}

/// The `inner_hits` of a join query, filled in after the search (see [`fill_inner_hits`]).
pub struct InnerSpec {
    name: String,
    /// `true`: the children of each hit; `false`: its parent
    children: bool,
    field: String,
    /// the type of the inner documents
    typ: String,
    /// the parent relation of the children (`has_child`)
    parent: String,
    query: J,
    opts: Map<String, J>,
}

thread_local! {
    static INNER: std::cell::RefCell<Vec<InnerSpec>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Runs a rewrite; with its result the inner hits the join queries in it asked for (searches nest: those of
/// enclosing ones are kept aside).
pub fn with_inner<T>(f: impl FnOnce() -> T) -> (T, Vec<InnerSpec>) {
    let kept = crate::util::lend(&INNER, Vec::new());
    let r = f();
    (r, kept.end().unwrap_or_default())
}

fn want_inner(o: &Map<String, J>, children: bool, field: &str, typ: &str, parent: &str, query: &J) -> EsResult<()> {
    let Some(ih) = o.get("inner_hits") else { return Ok(()) };
    let opts = ih
        .as_object()
        .cloned()
        .ok_or_else(|| EsError::parsing("[inner_hits] must be an object"))?;
    for k in opts.keys() {
        if !matches!(
            k.as_str(),
            "name" | "from" | "size" | "sort" | "_source" | "version" | "seq_no_primary_term"
        ) {
            return Err(EsError::unsupported(format!(
                "[inner_hits] option [{k}] of a join query"
            )));
        }
    }
    let name = opts.get("name").and_then(|n| n.as_str()).unwrap_or(typ).to_string();
    INNER.with(|v| {
        v.borrow_mut().push(InnerSpec {
            name,
            children,
            field: field.to_string(),
            typ: typ.to_string(),
            parent: parent.to_string(),
            query: query.clone(),
            opts,
        })
    });
    Ok(())
}

/// Adds the inner hits of join queries to the hits of a search response.
pub fn fill_inner_hits(srv: &Server, target: &str, out: &mut J, specs: &[InnerSpec]) -> EsResult<()> {
    if specs.is_empty() {
        return Ok(());
    }
    let Some(hits) = out.pointer_mut("/hits/hits").and_then(|h| h.as_array_mut()) else {
        return Ok(());
    };
    for h in hits {
        let id = h["_id"].as_str().unwrap_or_default().to_string();
        let index = h["_index"].as_str().unwrap_or(target).to_string();
        let mut all = Map::new();
        for s in specs {
            let link = if s.children {
                json!({"term": {format!("{}#{}", s.field, s.parent): id}})
            } else {
                // the hit's parent, from its join field (in the hit, or read with the hit's routing)
                let src = match h.get("_source").filter(|x| x.get(&s.field).is_some()) {
                    Some(x) => x.clone(),
                    None => {
                        let routing: Vec<(String, String)> = h["_routing"]
                            .as_str()
                            .map(|r| vec![("routing".to_string(), r.to_string())])
                            .unwrap_or_default();
                        srv.dispatch(
                            "GET",
                            &format!(
                                "/{}/_doc/{}",
                                crate::util::url_encode(&index),
                                crate::util::url_encode(&id)
                            ),
                            routing,
                            &J::Null,
                        )
                        .ok()
                        .map(|d| d["_source"].clone())
                        .unwrap_or(J::Null)
                    }
                };
                match src.get(&s.field).and_then(|j| j.get("parent")) {
                    Some(p) => {
                        json!({"ids": {"values": [p.as_str().map(String::from).unwrap_or_else(|| p.to_string())]}})
                    }
                    None => json!({"match_none": {}}),
                }
            };
            let mut req = json!({
                "query": {"bool": {"must": [s.query], "filter": [{"term": {s.field.clone(): s.typ}}, link]}},
                "from": s.opts.get("from").cloned().unwrap_or(json!(0)),
                "size": s.opts.get("size").cloned().unwrap_or(json!(3)),
                "track_total_hits": true,
            });
            for k in ["sort", "_source", "version", "seq_no_primary_term"] {
                if let Some(v) = s.opts.get(k) {
                    req[k] = v.clone();
                }
            }
            // (at the same point in time, of the same index)
            let res = if target.starts_with(PIT) {
                if let Some(J::Array(f)) = req.pointer_mut("/query/bool/filter") {
                    f.push(json!({"term": {"_index": index}}));
                }
                search_in(srv, target, req)?
            } else {
                search_in(srv, &index, req)?
            };
            all.insert(s.name.clone(), json!({"hits": res["hits"].clone()}));
        }
        h["inner_hits"] = J::Object(all);
    }
    Ok(())
}

/// `has_child` → the parents of the children the inner query matches.
pub fn has_child(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    let o = opts(
        "has_child",
        body,
        &[
            "type",
            "query",
            "score_mode",
            "min_children",
            "max_children",
            "ignore_unmapped",
            "boost",
            "_name",
        ],
    )?;
    let typ = o
        .get("type")
        .and_then(|t| t.as_str())
        .ok_or_else(|| EsError::parsing("[has_child] requires 'type' field"))?;
    let inner = o
        .get("query")
        .cloned()
        .ok_or_else(|| EsError::parsing("[has_child] requires 'query' field"))?;
    let boost = o.get("boost").and_then(|b| b.as_f64()).unwrap_or(1.0);
    let mode = o.get("score_mode").and_then(|m| m.as_str()).unwrap_or("none");
    if !matches!(mode, "none" | "avg" | "max" | "min" | "sum") {
        return Err(EsError::illegal(format!(
            "No score mode for child query [{mode}] found"
        )));
    }
    let min = o.get("min_children").and_then(|m| m.as_u64()).unwrap_or(1);
    let max = o.get("max_children").and_then(|m| m.as_u64()).unwrap_or(u64::MAX);
    let ignore = o.get("ignore_unmapped").and_then(|b| b.as_bool()).unwrap_or(false);
    let Some((field, rels)) = join_field(srv, target)? else {
        if ignore {
            return Ok(json!({"match_none": {}}));
        }
        return Err(shard_error("[has_child] no join field has been configured".into()));
    };
    let Some((parent, _)) = rels.iter().find(|(_, c)| c == typ).cloned() else {
        if ignore {
            return Ok(json!({"match_none": {}}));
        }
        return Err(shard_error(format!(
            "[has_child] join field [{field}] doesn't hold [{typ}] as a child"
        )));
    };
    want_inner(o, true, &field, typ, &parent, &inner)?;
    let q = json!({"bool": {"must": [inner], "filter": [{"term": {field.clone(): typ}}]}});
    let found = matches(srv, target, q, mode != "none")?;
    // per parent: count and the scores of its children
    let mut per: indexmap::IndexMap<String, (u64, Vec<f64>)> = Default::default();
    for (_, s, src) in found {
        let Some(p) = src.get(&field).and_then(|j| j.get("parent")) else {
            continue;
        };
        let p = p.as_str().map(String::from).unwrap_or_else(|| p.to_string());
        let e = per.entry(p).or_default();
        e.0 += 1;
        e.1.push(s);
    }
    let ids: Vec<(String, f64)> = per
        .into_iter()
        .filter(|(_, (n, _))| *n >= min && *n <= max)
        .map(|(id, (n, s))| {
            let score = match mode {
                "sum" => s.iter().sum(),
                "max" => s.iter().cloned().fold(f64::MIN, f64::max),
                "min" => s.iter().cloned().fold(f64::MAX, f64::min),
                "avg" => s.iter().sum::<f64>() / n as f64,
                _ => 1.0,
            };
            (id, score as f32 as f64)
        })
        .collect();
    let filter = json!({"term": {field: parent}});
    Ok(named(scored(ids, None, boost, mode == "none", filter), o))
}

/// `has_parent` → the children of the parents the inner query matches.
pub fn has_parent(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    let o = opts(
        "has_parent",
        body,
        &["parent_type", "query", "score", "ignore_unmapped", "boost", "_name"],
    )?;
    let typ = o
        .get("parent_type")
        .and_then(|t| t.as_str())
        .ok_or_else(|| EsError::parsing("[has_parent] query requires 'parent_type' field"))?;
    let inner = o
        .get("query")
        .cloned()
        .ok_or_else(|| EsError::parsing("[has_parent] query requires 'query' field"))?;
    let boost = o.get("boost").and_then(|b| b.as_f64()).unwrap_or(1.0);
    let score = o.get("score").and_then(|b| b.as_bool()).unwrap_or(false);
    let ignore = o.get("ignore_unmapped").and_then(|b| b.as_bool()).unwrap_or(false);
    let Some((field, rels)) = join_field(srv, target)? else {
        if ignore {
            return Ok(json!({"match_none": {}}));
        }
        return Err(shard_error("[has_parent] no join field has been configured".into()));
    };
    let children: Vec<String> = rels.iter().filter(|(p, _)| p == typ).map(|(_, c)| c.clone()).collect();
    if children.is_empty() {
        if ignore {
            return Ok(json!({"match_none": {}}));
        }
        return Err(shard_error(format!(
            "[has_parent] join field [{field}] doesn't hold [{typ}] as a parent"
        )));
    }
    want_inner(o, false, &field, typ, "", &inner)?;
    let q = json!({"bool": {"must": [inner], "filter": [{"term": {field.clone(): typ}}]}});
    let found = matches(srv, target, q, score)?;
    let ids: Vec<(String, f64)> = found.into_iter().map(|(id, s, _)| (id, s)).collect();
    let link = format!("{field}#{typ}");
    let filter = json!({"terms": {field: children}});
    Ok(named(scored(ids, Some(&link), boost, !score, filter), o))
}

/// `parent_id` → the children of one parent.
pub fn parent_id(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    let o = opts("parent_id", body, &["type", "id", "ignore_unmapped", "boost", "_name"])?;
    let typ = o
        .get("type")
        .and_then(|t| t.as_str())
        .ok_or_else(|| EsError::parsing("[parent_id] query requires 'type' field"))?;
    let id = match o.get("id") {
        Some(J::String(s)) => s.clone(),
        Some(other) => other.to_string(),
        None => return Err(EsError::parsing("[parent_id] query requires 'id' field")),
    };
    let ignore = o.get("ignore_unmapped").and_then(|b| b.as_bool()).unwrap_or(false);
    let Some((field, rels)) = join_field(srv, target)? else {
        if ignore {
            return Ok(json!({"match_none": {}}));
        }
        return Err(shard_error("[parent_id] no join field has been configured".into()));
    };
    let Some((parent, _)) = rels.iter().find(|(_, c)| c == typ).cloned() else {
        if ignore {
            return Ok(json!({"match_none": {}}));
        }
        return Err(shard_error(format!(
            "[parent_id] join field [{field}] doesn't hold [{typ}] as a child"
        )));
    };
    let mut term = json!({"term": {format!("{field}#{parent}"): {"value": id}}});
    if let Some(b) = o.get("boost") {
        term[format!("{field}#{parent}")]["boost"] = b.clone();
    }
    Ok(named(
        json!({"bool": {"must": [term], "filter": [{"term": {field: typ}}]}}),
        o,
    ))
}

#[cfg(test)]
mod whole_tests {
    use super::*;

    #[test]
    fn a_part_of_an_inner_search_is_no_answer() {
        let of = |shards: J, late: bool| whole(json!({"_shards": shards, "timed_out": late, "hits": {"hits": [1]}}));
        let failed =
            |typ: &str| json!({"failures": [{"shard": 1, "index": "i", "reason": {"type": typ, "reason": "r"}}]});
        assert!(of(json!({"failed": 0}), false).is_ok());
        // (only a sort on a field an index does not have leaves out nothing)
        let mut unmapped = failed("query_shard_exception");
        assert_eq!(of(unmapped.clone(), false).unwrap_err().status, 400);
        unmapped["failures"][0]["reason"]["reason"] = json!("No mapping found for [f] in order to sort on");
        assert!(of(unmapped, false).is_ok());
        assert_eq!(of(failed("circuit_breaking_exception"), false).unwrap_err().status, 429);
        assert_eq!(of(failed("i_o_exception"), false).unwrap_err().status, 503);
        assert_eq!(of(json!({"failed": 0}), true).unwrap_err().status, 504);
    }
}
