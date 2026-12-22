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
    field: String,
    parent: String,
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
        let Some((field, rels)) = crate::join::join_field_of(srv, target)? else {
            return Err(EsError::illegal(format!("[{kind}] no join field has been configured")));
        };
        let subs = o.get("aggs").or_else(|| o.get("aggregations")).cloned();
        let meta = o.get("meta").cloned();
        let Some((parent, child)) = rels.into_iter().find(|(_, c)| *c == ty) else {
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
        };
        let marker = format!("__join{}", out.len());
        let children = kind == "children";
        let (filter_type, id_field) = if children {
            (parent.clone(), ID_FIELD.to_string())
        } else {
            (child.clone(), format!("{field}#{parent}"))
        };
        let mut aggs = Map::new();
        aggs.insert(marker.clone(), json!({"terms": {"field": id_field, "size": MAX_IDS}}));
        let node = json!({"filter": {"term": {field.clone(): filter_type}}, "aggs": aggs});
        *def = node;
        out.push(JoinAgg {
            marker,
            children,
            field,
            parent,
            child,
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
                let ids = &o[&j.marker];
                if ids["sum_other_doc_count"].as_u64().unwrap_or(0) > 0 {
                    return Err(EsError::unsupported(format!(
                        "[children] / [parent] aggregations over more than {MAX_IDS} documents of a bucket"
                    )));
                }
                let ids: Vec<J> = ids["buckets"]
                    .as_array()
                    .map(|b| b.iter().map(|x| x["key"].clone()).collect())
                    .unwrap_or_default();
                let query = if j.children {
                    json!({"bool": {"filter": [
                        {"term": {j.field.clone(): j.child}},
                        {"terms": {format!("{}#{}", j.field, j.parent): ids}}
                    ]}})
                } else {
                    json!({"bool": {"filter": [{"term": {j.field.clone(): j.parent}}, {"ids": {"values": ids}}]}})
                };
                let mut req = json!({"size": 0, "track_total_hits": true, "query": query});
                if let Some(s) = &j.subs {
                    req["aggs"] = s.clone();
                }
                let res = crate::join::in_time(srv.dispatch(
                    "POST",
                    &format!("/{}/_search", crate::util::url_encode(target)),
                    vec![],
                    &req,
                )?)?;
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
