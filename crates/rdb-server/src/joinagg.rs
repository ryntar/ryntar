//! `children` and `parent` aggregations, done on the coordinator: the aggregation is replaced by one that
//! collects the ids of the joined documents of each bucket (parents' `_id`s, or children's parent ids),
//! and after the search each such bucket gets the joined documents aggregated by a search of its own.
use crate::api::Server;
use crate::error::{EsError, EsResult};
use serde_json::{json, Map, Value as J};

/// The internal field name a `terms` aggregation collects `_id`s by.
pub const ID_FIELD: &str = "\u{1}_id";

/// The most joined documents one bucket can have.
const MAX_IDS: usize = 65_536;

/// Buckets whose joined documents are asked for with one search.
const TOGETHER: usize = 100;

/// A replaced aggregation.
pub struct JoinAgg {
    /// the name of the hidden id collector, which marks the replaced aggregation in the response
    marker: String,
    /// the query of the joined documents, given their ids
    children: bool,
    /// the join fields with the relation: the indices, the field, the parent of the child
    fields: Vec<(crate::join::Joined, String)>,
    child: String,
    subs: Option<J>,
    meta: Option<J>,
}

fn mentions(v: &J) -> bool {
    match v {
        J::Object(o) => o.iter().any(|(k, x)| k == "children" || k == "parent" || mentions(x)),
        J::Array(a) => a.iter().any(mentions),
        _ => false,
    }
}

/// The aggregation of `level` that an element of a path begins with: the longest name that it is, or that a property (`.x`,
/// `[x]`) follows.
fn first_of<'a>(level: &'a J, element: &str) -> Option<&'a J> {
    let level = level.as_object()?;
    let ends = element
        .char_indices()
        .filter(|(_, c)| matches!(c, '.' | '['))
        .map(|(i, _)| i);
    let ends = ends.chain([element.len()]).collect::<Vec<_>>();
    ends.into_iter().rev().find_map(|n| level.get(&element[..n]))
}

/// Whether `path`, from the aggregations `level` on, leads into a `children` or `parent` aggregation.
fn into_join(mut level: &J, path: &str) -> bool {
    for element in path.split('>') {
        let Some(def) = first_of(level, element.trim()) else {
            return false;
        };
        if def.get("children").is_some() || def.get("parent").is_some() {
            return true;
        }
        level = below(def);
    }
    false
}

fn below(def: &J) -> &J {
    def.get("aggs").or_else(|| def.get("aggregations")).unwrap_or(&J::Null)
}

/// An error where a pipeline or the order of buckets asks for what is in one of these aggregations: its documents are
/// counted when all buckets are there already.
fn goes_through(aggs: &J) -> EsResult<()> {
    let refuse = |level: &J, path: &str| match into_join(level, path) {
        true => Err(EsError::unsupported(format!(
            "the path [{path}] through a [children] or [parent] aggregation"
        ))),
        false => Ok(()),
    };
    for def in aggs.as_object().into_iter().flatten().map(|(_, d)| d) {
        goes_through(below(def))?;
        for (kind, body) in def.as_object().into_iter().flatten() {
            if matches!(kind.as_str(), "aggs" | "aggregations") {
                continue;
            }
            // (a pipeline names those beside it, an order those within its buckets)
            let beside = |p: &str| refuse(aggs, p);
            match &body["buckets_path"] {
                J::String(p) => beside(p)?,
                J::Array(a) => a.iter().filter_map(|p| p.as_str()).try_for_each(beside)?,
                J::Object(o) => o.values().filter_map(|p| p.as_str()).try_for_each(beside)?,
                _ => {}
            }
            let orders = match &body["order"] {
                J::Array(a) => &a[..],
                o => std::slice::from_ref(o),
            };
            for (path, _) in orders.iter().filter_map(|o| o.as_object()).flatten() {
                refuse(below(def), path)?;
            }
        }
    }
    Ok(())
}

pub fn rewrite(srv: &Server, body: &mut J, target: &str) -> EsResult<Vec<JoinAgg>> {
    let mut out = Vec::new();
    for key in ["aggs", "aggregations"] {
        if let Some(a) = body.get_mut(key) {
            if mentions(a) {
                goes_through(a)?;
                walk(srv, a, target, &mut out, 0)?;
            }
        }
    }
    Ok(out)
}

/// The type a `children` or `parent` aggregation names; the definition has nothing else beside it that is not one of an
/// aggregation.
fn child_type(name: &str, kind: &str, def: &Map<String, J>) -> EsResult<String> {
    let kinds = || {
        def.keys()
            .filter(|k| !matches!(k.as_str(), "aggs" | "aggregations" | "meta"))
    };
    if let (Some(first), Some(second)) = (kinds().next(), kinds().nth(1)) {
        let why = format!("Found two aggregation type definitions in [{name}]: [{first}] and [{second}]");
        return Err(EsError::parsing(why).at_value(second));
    }
    if def.contains_key("aggs") && def.contains_key("aggregations") {
        let why = format!("Found two sub aggregation definitions under [{name}]");
        return Err(EsError::parsing(why).at_value(name));
    }
    let Some(params) = def[kind].as_object() else {
        let is = crate::vectors::token_name(&def[kind]);
        let why = format!("Expected [START_OBJECT] under [{kind}], but got a [{is}] in [{name}]");
        return Err(EsError::parsing(why).at_value(kind));
    };
    for (k, v) in params {
        let why = match (k.as_str(), v) {
            ("type", J::String(_)) => continue,
            (_, J::String(_)) => format!("Unknown key for a VALUE_STRING in [{name}]: [{k}]."),
            _ => format!("Unexpected token {} in [{name}].", crate::vectors::token_name(v)),
        };
        return Err(EsError::parsing(why).at_value(k));
    }
    let ty = params.get("type").and_then(|t| t.as_str()).map(String::from);
    ty.ok_or_else(|| {
        let why = format!("Missing [child_type] field for {kind} aggregation [{name}]");
        EsError::parsing(why).at_end(&[name, kind])
    })
}

fn walk(srv: &Server, v: &mut J, target: &str, out: &mut Vec<JoinAgg>, depth: usize) -> EsResult<()> {
    let Some(named) = v.as_object_mut() else { return Ok(()) };
    if depth > 64 {
        return Err(EsError::illegal(
            "aggregations are nested too deeply for a [children]/[parent] aggregation",
        ));
    }
    for (name, def) in named.iter_mut() {
        let Some(o) = def.as_object_mut() else { continue };
        let kind = ["children", "parent"].into_iter().find(|k| o.contains_key(*k));
        let Some(kind) = kind else {
            for key in ["aggs", "aggregations"] {
                if let Some(a) = o.get_mut(key) {
                    walk(srv, a, target, out, depth + 1)?;
                }
            }
            continue;
        };
        let ty = child_type(name, kind, o)?;
        let (all, _) = crate::join::join_fields(srv, target)?;
        let subs = o.get("aggs").or_else(|| o.get("aggregations")).cloned();
        let meta = o.get("meta").cloned();
        let fields: Vec<(crate::join::Joined, String)> = all
            .into_iter()
            .filter_map(|j| {
                let parent = j.relations.iter().find(|(_, c)| *c == ty)?.0.clone();
                Some((j, parent))
            })
            .collect();
        if fields.is_empty() {
            // (no such child relation: no document joins)
            let mut node = json!({"filter": {"match_none": {}}});
            if let Some(mut s) = subs {
                walk(srv, &mut s, target, out, depth + 1)?;
                node["aggs"] = s;
            }
            if let Some(m) = meta {
                node["meta"] = m;
            }
            *def = node;
            continue;
        }
        // (no name of the request, nor a field of a document)
        let marker = format!("__join{}_{}", out.len(), crate::util::new_id());
        let (by_index, by_id) = own_names();
        let children = kind == "children";
        // (the ids by index: documents of different indices do not join; and by join field)
        let mut types = Vec::new();
        let mut aggs = Map::new();
        for (i, (j, parent)) in fields.iter().enumerate() {
            let (typ, ids) = match children {
                true => (parent, ID_FIELD.to_string()),
                false => (&ty, format!("{}#{parent}", j.field)),
            };
            let of = json!({"bool": {"filter": [{"term": {j.field.clone(): typ}}, {"terms": {"_index": j.indices}}]}});
            aggs.insert(
                format!("{marker}_{i}"),
                json!({"filter": of, "aggs": {by_index: {
                    "terms": {"field": "_index", "size": j.indices.len()},
                    "aggs": {by_id: {"terms": {"field": ids, "size": MAX_IDS}}}
                }}}),
            );
            types.push(of);
        }
        aggs.insert(marker.clone(), json!({"filter": {"match_none": {}}}));
        let node = json!({"filter": {"bool": {"should": types, "minimum_should_match": 1}}, "aggs": aggs});
        *def = node;
        out.push(JoinAgg {
            marker,
            children,
            fields,
            child: ty,
            subs,
            meta,
        });
    }
    Ok(())
}

/// The names of the aggregations that collect the ids: nobody else knows them.
fn own_names() -> (&'static str, &'static str) {
    static NAMES: rdb_common::sync::OnceLock<(String, String)> = rdb_common::sync::OnceLock::new();
    let (a, b) = NAMES.get_or_init(|| {
        let id = crate::util::new_id();
        (format!("__join_index_{id}"), format!("__join_ids_{id}"))
    });
    (a, b)
}

/// Whether an aggregation of this name collects the ids of joined documents: its buckets are not those of the request.
pub(crate) fn is_own(name: &str) -> bool {
    name.starts_with("__join_") && (name == own_names().0 || name == own_names().1)
}

/// The documents joined to the bucket that a replaced aggregation `j` stands in: their query.
fn joined(j: &JoinAgg, node: &Map<String, J>, ids_taken: &mut usize) -> EsResult<J> {
    let mut any = Vec::new();
    for (i, (join, parent)) in j.fields.iter().enumerate() {
        let found = node.get(&format!("{}_{i}", j.marker));
        let found =
            found.ok_or_else(|| EsError::new(500, "illegal_state_exception", "no ids of the joined documents"))?;
        let (by_index, by_id) = own_names();
        let found = &found[by_index]["buckets"];
        for b in found.as_array().into_iter().flatten() {
            let ids = &b[by_id];
            if ids["sum_other_doc_count"].as_u64().unwrap_or(0) > 0 {
                return Err(EsError::unsupported(format!(
                    "[children] / [parent] aggregations over more than {MAX_IDS} documents of a bucket"
                )));
            }
            let ids = ids["buckets"].as_array().into_iter().flatten();
            let ids: Vec<&J> = ids.map(|x| &x["key"]).collect();
            *ids_taken += ids.len();
            let (typ, by) = match j.children {
                true => (&j.child, json!({"terms": {format!("{}#{parent}", join.field): ids}})),
                false => (parent, json!({"ids": {"values": ids}})),
            };
            any.push(json!({"bool": {"filter": [
                {"term": {"_index": b["key"]}}, {"term": {join.field.clone(): typ}}, by
            ]}}));
        }
    }
    Ok(match any.is_empty() {
        true => json!({"match_none": {}}),
        false => json!({"bool": {"filter": [{"bool": {"should": any, "minimum_should_match": 1}}]}}),
    })
}

/// Replaces the collectors in the response by the aggregations of the joined documents.
pub fn fill(srv: &Server, target: &str, out: &mut J, list: &[JoinAgg]) -> EsResult<()> {
    let Some(aggs) = out.get_mut("aggregations").filter(|_| !list.is_empty()) else {
        return Ok(());
    };
    for j in list {
        // (one inside another is a part of the request for it: these stand beside each other)
        let mut nodes = Vec::new();
        nodes_of(aggs, &j.marker, 0, &mut nodes);
        let (mut asked, mut queries, mut ids) = (Vec::new(), Vec::new(), 0);
        for node in nodes {
            queries.push(joined(j, node, &mut ids)?);
            node.clear();
            asked.push(node);
            if queries.len() == TOGETHER || ids >= MAX_IDS {
                answer(srv, target, j, &mut asked, &mut queries)?;
                ids = 0;
            }
        }
        answer(srv, target, j, &mut asked, &mut queries)?;
    }
    Ok(())
}

/// The nodes of the response where the aggregation with this marker stands, one for each bucket around it.
fn nodes_of<'a>(v: &'a mut J, marker: &str, depth: usize, out: &mut Vec<&'a mut Map<String, J>>) {
    if depth > 200 {
        return;
    }
    match v {
        J::Object(o) => match o.contains_key(marker) {
            true => out.push(o),
            false => o.values_mut().for_each(|x| nodes_of(x, marker, depth + 1, out)),
        },
        J::Array(a) => a.iter_mut().for_each(|x| nodes_of(x, marker, depth + 1, out)),
        _ => {}
    }
}

/// Asks for the joined documents of several buckets with one search, and puts what it finds into `nodes`.
fn answer(
    srv: &Server,
    target: &str,
    j: &JoinAgg,
    nodes: &mut Vec<&mut Map<String, J>>,
    queries: &mut Vec<J>,
) -> EsResult<()> {
    let mut queries = std::mem::take(queries);
    let mut found: Vec<J> = Vec::new();
    match queries.len() {
        0 => return Ok(()),
        1 => {
            let mut req = json!({"size": 0, "track_total_hits": true, "query": queries.remove(0)});
            if let Some(s) = &j.subs {
                req["aggs"] = s.clone();
            }
            let mut res = crate::join::search_in(srv, target, req)?;
            let mut bucket = Map::new();
            bucket.insert("doc_count".into(), res["hits"]["total"]["value"].take());
            if let Some(J::Object(a)) = res.get_mut("aggregations").map(J::take) {
                bucket.extend(a);
            }
            found.push(J::Object(bucket));
        }
        _ => {
            let mut by = json!({"filters": {"filters": queries}});
            if let Some(s) = &j.subs {
                by["aggs"] = s.clone();
            }
            // (without a score, as the documents of one bucket are)
            let all = json!({"bool": {"filter": [{"match_all": {}}]}});
            let req = json!({"size": 0, "track_total_hits": false, "query": all, "aggs": {"b": by}});
            let mut res = crate::join::search_in(srv, target, req)?;
            if let J::Array(buckets) = res["aggregations"]["b"]["buckets"].take() {
                found = buckets;
            }
        }
    }
    if found.len() != nodes.len() {
        return Err(EsError::new(
            500,
            "illegal_state_exception",
            "the joined documents of some buckets have no answer",
        ));
    }
    for (node, bucket) in nodes.drain(..).zip(found) {
        if let Some(m) = &j.meta {
            node.insert("meta".into(), m.clone());
        }
        if let J::Object(b) = bucket {
            node.extend(b);
        }
    }
    Ok(())
}
