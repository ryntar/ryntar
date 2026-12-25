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

pub fn rewrite(srv: &Server, body: &mut J, target: &str) -> EsResult<Vec<JoinAgg>> {
    let mut out = Vec::new();
    for key in ["aggs", "aggregations"] {
        if let Some(a) = body.get_mut(key) {
            if mentions(a) {
                walk(srv, a, target, &mut out, 0)?;
            }
        }
    }
    Ok(out)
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
        let ty = o[kind]
            .get("type")
            .and_then(|t| t.as_str())
            .ok_or_else(|| EsError::parsing(format!("Missing [child_type] field for {kind} aggregation [{name}]")))?
            .to_string();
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
            if let Some(s) = subs {
                node["aggs"] = s;
            }
            if let Some(m) = meta {
                node["meta"] = m;
            }
            *def = node;
            continue;
        }
        let marker = format!("__join{}", out.len());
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
                json!({"filter": of, "aggs": {"index": {
                    "terms": {"field": "_index", "size": j.indices.len()},
                    "aggs": {"ids": {"terms": {"field": ids, "size": MAX_IDS}}}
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

/// Replaces the collectors in the response by the aggregations of the joined documents.
pub fn fill(srv: &Server, target: &str, out: &mut J, list: &[JoinAgg]) -> EsResult<()> {
    if list.is_empty() {
        return Ok(());
    }
    if let Some(a) = out.get_mut("aggregations") {
        fill_node(srv, target, a, list, 0)?;
    }
    Ok(())
}

fn fill_node(srv: &Server, target: &str, v: &mut J, list: &[JoinAgg], depth: usize) -> EsResult<()> {
    if depth > 200 {
        return Ok(());
    }
    match v {
        J::Object(o) => {
            if let Some(j) = list.iter().find(|j| o.contains_key(&j.marker)) {
                let mut any = Vec::new();
                for (i, (join, parent)) in j.fields.iter().enumerate() {
                    let found = &o[&format!("{}_{i}", j.marker)]["index"]["buckets"];
                    for b in found.as_array().into_iter().flatten() {
                        let ids = &b["ids"];
                        if ids["sum_other_doc_count"].as_u64().unwrap_or(0) > 0 {
                            return Err(EsError::unsupported(format!(
                                "[children] / [parent] aggregations over more than {MAX_IDS} documents of a bucket"
                            )));
                        }
                        let ids = ids["buckets"].as_array().into_iter().flatten();
                        let ids: Vec<&J> = ids.map(|x| &x["key"]).collect();
                        let (typ, by) = match j.children {
                            true => (&j.child, json!({"terms": {format!("{}#{parent}", join.field): ids}})),
                            false => (parent, json!({"ids": {"values": ids}})),
                        };
                        any.push(json!({"bool": {"filter": [
                            {"term": {"_index": b["key"]}}, {"term": {join.field.clone(): typ}}, by
                        ]}}));
                    }
                }
                let query = match any.is_empty() {
                    true => json!({"match_none": {}}),
                    false => json!({"bool": {"filter": [{"bool": {"should": any, "minimum_should_match": 1}}]}}),
                };
                let mut req = json!({"size": 0, "track_total_hits": true, "query": query});
                if let Some(s) = &j.subs {
                    req["aggs"] = s.clone();
                }
                let res = crate::join::search_in(srv, target, req)?;
                let mut node = Map::new();
                if let Some(m) = &j.meta {
                    node.insert("meta".into(), m.clone());
                }
                node.insert("doc_count".into(), res["hits"]["total"]["value"].clone());
                if let Some(J::Object(a)) = res.get("aggregations") {
                    for (k, x) in a {
                        node.insert(k.clone(), x.clone());
                    }
                }
                *o = node;
                return Ok(());
            }
            for x in o.values_mut() {
                fill_node(srv, target, x, list, depth + 1)?;
            }
        }
        J::Array(a) => {
            for x in a {
                fill_node(srv, target, x, list, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}
