//! Rewriting a request body on the coordinator before it is parsed: the parts of a query that refer to other
//! documents are replaced by what they refer to, so shards (which only see their own data) get a
//! self-contained query.
//!
//! - `terms` lookup (`{"terms": {"field": {"index", "id", "path"}}}`) → the values at `path` of that document;
//! - `more_like_this` items `{"_index", "_id"}` → the same item with the document body in `doc`;
//! - `rule` → the organic query with the documents the matching query rules pin or exclude;
//! - `geo_shape` with `indexed_shape` → the shape stored in that document.
use crate::api::Server;
use crate::error::{EsError, EsResult};
use serde_json::{json, Value as J};

/// `_source` of a document, or `None` when the document (or its index) does not exist.
fn fetch(srv: &Server, index: &str, id: &str, routing: Option<&str>) -> EsResult<Option<J>> {
    let query = routing
        .map(|r| vec![("routing".to_string(), r.to_string())])
        .unwrap_or_default();
    let (status, v) = srv.call(
        "GET",
        &format!(
            "/{}/_doc/{}",
            crate::util::url_encode(index),
            crate::util::url_encode(id)
        ),
        query,
        &J::Null,
    );
    match status {
        200 => Ok(Some(v["_source"].clone())),
        404 => Ok(None),
        _ => Err(crate::docapi::error_of(status, &v)),
    }
}

/// Whether the body mentions anything this pass rewrites (a cheap test that spares ordinary requests the walk).
fn mentions(body: &J) -> bool {
    fn walk(v: &J) -> bool {
        match v {
            J::Object(o) => o.iter().any(|(k, x)| {
                matches!(
                    k.as_str(),
                    "more_like_this"
                        | "indexed_shape"
                        | "has_child"
                        | "has_parent"
                        | "parent_id"
                        | "percolate"
                        | "rule"
                        | "rule_query"
                ) || (k == "terms" && x.as_object().is_some_and(|t| t.values().any(|f| f.is_object())))
                    || walk(x)
            }),
            J::Array(a) => a.iter().any(walk),
            _ => false,
        }
    }
    walk(body)
}

/// What a rewrite leaves for the response: the document slots of percolated queries.
#[derive(Default)]
pub struct Rewritten {
    pub slots: crate::percolate::Slots,
}

pub fn rewrite(srv: &Server, body: &mut J, default_index: Option<&str>) -> EsResult<Rewritten> {
    let mut out = Rewritten::default();
    if !mentions(body) {
        return Ok(out);
    }
    struct Forget;
    impl Drop for Forget {
        fn drop(&mut self) {
            forget();
        }
    }
    let _forget = Forget;
    let _work = OneRequest::new();
    if let Some(q) = body.get_mut("query") {
        percolate(srv, q, default_index, &mut out.slots, 0)?;
    }
    for key in ["query", "post_filter", "retriever"] {
        if let Some(q) = body.get_mut(key) {
            query(srv, q, default_index, 0)?;
        }
    }
    for key in ["aggs", "aggregations"] {
        if let Some(a) = body.get_mut(key) {
            aggs(srv, a, default_index, 0)?;
        }
    }
    // the second query of a rescorer
    match body.get_mut("rescore") {
        Some(J::Array(list)) => {
            for r in list {
                if let Some(q) = r.pointer_mut("/query/rescore_query") {
                    query(srv, q, default_index, 0)?;
                }
            }
        }
        Some(r) => {
            if let Some(q) = r.pointer_mut("/query/rescore_query") {
                query(srv, q, default_index, 0)?;
            }
        }
        None => {}
    }
    Ok(out)
}

/// Whether a query of this name holds fields, texts or parameters and no queries: what is in it may be called as a query
/// is (`{"term": {"parent_id": "a"}}`).
fn is_leaf(query: &str) -> bool {
    matches!(
        query,
        "term"
            | "terms_set"
            | "range"
            | "prefix"
            | "wildcard"
            | "regexp"
            | "fuzzy"
            | "exists"
            | "ids"
            | "match"
            | "match_phrase"
            | "match_phrase_prefix"
            | "match_bool_prefix"
            | "match_all"
            | "match_none"
            | "multi_match"
            | "combined_fields"
            | "query_string"
            | "simple_query_string"
            | "intervals"
            | "span_term"
            | "geo_distance"
            | "geo_bounding_box"
            | "geo_polygon"
            | "geo_grid"
            | "shape"
            | "distance_feature"
            | "rank_feature"
            | "sparse_vector"
            | "semantic"
            | "script"
    )
}

/// `percolate` queries anywhere in a query tree.
fn percolate(
    srv: &Server,
    v: &mut J,
    default_index: Option<&str>,
    slots: &mut crate::percolate::Slots,
    depth: usize,
) -> EsResult<()> {
    if depth > 64 {
        return Ok(());
    }
    match v {
        J::Object(o) if o.len() == 1 && o.contains_key("percolate") => {
            let x = o["percolate"].clone();
            *v = crate::percolate::rewrite(srv, default_index.unwrap_or("_all"), &x, slots)?;
        }
        J::Object(o) => {
            for (k, x) in o.iter_mut() {
                if !is_leaf(k) && k != "terms" && k != "geo_shape" {
                    percolate(srv, x, default_index, slots, depth + 1)?;
                }
            }
        }
        J::Array(a) => {
            for x in a {
                percolate(srv, x, default_index, slots, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Aggregations hold queries in `filter` and `filters`; everything else in them is left alone (an
/// aggregation is called `terms` too).
fn aggs(srv: &Server, v: &mut J, default_index: Option<&str>, depth: usize) -> EsResult<()> {
    let Some(named) = v.as_object_mut() else { return Ok(()) };
    if depth > 64 {
        return Ok(());
    }
    for def in named.values_mut() {
        let Some(o) = def.as_object_mut() else { continue };
        for (k, x) in o.iter_mut() {
            match k.as_str() {
                "aggs" | "aggregations" => aggs(srv, x, default_index, depth + 1)?,
                "filter" => query(srv, x, default_index, depth + 1)?,
                "filters" => match x.get_mut("filters") {
                    Some(J::Object(m)) => {
                        for q in m.values_mut() {
                            query(srv, q, default_index, depth + 1)?;
                        }
                    }
                    Some(J::Array(a)) => {
                        for q in a {
                            query(srv, q, default_index, depth + 1)?;
                        }
                    }
                    _ => {}
                },
                _ => {}
            }
        }
    }
    Ok(())
}

/// A query and the queries inside it.
fn query(srv: &Server, v: &mut J, default_index: Option<&str>, depth: usize) -> EsResult<()> {
    if depth > 64 {
        return Ok(());
    }
    match v {
        J::Array(a) => {
            for x in a {
                query(srv, x, default_index, depth + 1)?;
            }
        }
        J::Object(o)
            if o.len() == 1
                && o.keys()
                    .any(|k| matches!(k.as_str(), "has_child" | "has_parent" | "parent_id")) =>
        {
            let (k, x) = o.iter().next().map(|(k, x)| (k.clone(), x.clone())).unwrap_or_default();
            let target = default_index.unwrap_or("_all");
            *v = match k.as_str() {
                "has_child" => crate::join::has_child(srv, target, &x)?,
                "has_parent" => crate::join::has_parent(srv, target, &x)?,
                _ => crate::join::parent_id(srv, target, &x)?,
            };
        }
        // (a field may be called so too)
        J::Object(o)
            if o.len() == 1
                && o.iter().any(|(k, x)| {
                    matches!(k.as_str(), "rule" | "rule_query")
                        && (x.get("organic").is_some() || x.get("ruleset_ids").is_some())
                }) =>
        {
            let x = o.values().next().cloned().unwrap_or(J::Null);
            *v = RULES.with(|w| crate::qrules::rewrite(srv, &x, &mut w.borrow_mut()))?;
            query(srv, v, default_index, depth + 1)?;
        }
        J::Object(o) => {
            for (k, x) in o.iter_mut() {
                match k.as_str() {
                    "terms" => terms_lookup(srv, x)?,
                    "more_like_this" => {
                        for part in ["like", "unlike"] {
                            if let Some(items) = x.get_mut(part) {
                                like_docs(srv, items, default_index)?;
                            }
                        }
                    }
                    "geo_shape" => indexed_shape(srv, x)?,
                    k if is_leaf(k) => {}
                    _ => query(srv, x, default_index, depth + 1)?,
                }
            }
        }
        _ => {}
    }
    Ok(())
}

thread_local! {
    /// The documents [`fetched`] so far: a request may name one any number of times.
    static FETCHED: std::cell::RefCell<Fetched> = Default::default();
    /// What the `rule` queries of the request may still take, all together.
    static RULES: std::cell::RefCell<crate::qrules::Work> = Default::default();
}

#[derive(Default)]
struct Fetched {
    docs: std::collections::HashMap<String, std::rc::Rc<Looked>>,
    bytes: usize,
    lookups: usize,
}

/// A document of a lookup (`None`: there is none), and about the memory it takes.
struct Looked {
    doc: Option<J>,
    bytes: usize,
}

/// [`fetch`] for one of many lookups of a request ([`forget`] ends it).
fn fetched(srv: &Server, index: &str, id: &str, routing: Option<&str>) -> EsResult<std::rc::Rc<Looked>> {
    /// Documents kept for the lookups that follow.
    const KEPT: usize = 32 << 20;
    let key = json!([index, id, routing]).to_string();
    let (known, lookups) = FETCHED.with_borrow_mut(|f| {
        f.lookups += 1;
        (f.docs.get(&key).cloned(), f.lookups)
    });
    // (each is a clause at least)
    crate::query::limits::check_clauses(lookups)?;
    if let Some(d) = known {
        return Ok(d);
    }
    let doc = fetch(srv, index, id, routing)?;
    let bytes = doc.as_ref().map_or(0, crate::util::json_heap);
    let d = std::rc::Rc::new(Looked { doc, bytes });
    FETCHED.with_borrow_mut(|f| {
        if f.bytes + bytes > KEPT {
            f.docs.clear();
            f.bytes = 0;
        }
        f.bytes += bytes + key.len() + 128;
        f.docs.insert(key, d.clone());
    });
    Ok(d)
}

fn forget() {
    FETCHED.take();
}

/// The searches on this thread are parts of one request while it lives, as those of an `_msearch` and those within a
/// query are: what their `rule` queries may take is counted together.
pub struct OneRequest(std::marker::PhantomData<*const ()>);

thread_local! {
    static REQUESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl OneRequest {
    #[allow(clippy::new_without_default)]
    pub fn new() -> OneRequest {
        if REQUESTS.get() == 0 {
            crate::util::count_names(true);
        }
        REQUESTS.set(REQUESTS.get() + 1);
        OneRequest(std::marker::PhantomData)
    }
}

impl Drop for OneRequest {
    fn drop(&mut self) {
        REQUESTS.set(REQUESTS.get() - 1);
        if REQUESTS.get() == 0 {
            RULES.with(|w| *w.borrow_mut() = Default::default());
            crate::util::count_names(false);
        }
    }
}

/// Values of a document at a dotted path, flattened.
fn values_at(source: &J, path: &str) -> Vec<J> {
    let mut found = Vec::new();
    crate::hitfields::source_values(source, path, &mut found);
    found.into_iter().cloned().collect()
}

fn terms_lookup(srv: &Server, terms: &mut J) -> EsResult<()> {
    let Some(o) = terms.as_object_mut() else { return Ok(()) };
    for (field, spec) in o.iter_mut() {
        let Some(s) = spec.as_object() else { continue };
        if matches!(field.as_str(), "boost" | "_name") {
            continue;
        }
        let get = |k: &str| -> EsResult<&str> {
            s.get(k)
                .and_then(|x| x.as_str())
                .ok_or_else(|| EsError::illegal(format!("[terms] query lookup element requires specifying the {k}")))
        };
        let (index, id, path) = (get("index")?, get("id")?, get("path")?);
        let routing = s.get("routing").and_then(|x| x.as_str());
        let found = fetched(srv, index, id, routing)?;
        let values = match &found.doc {
            Some(src) => {
                crate::memgov::take(found.bytes, "terms");
                values_at(src, path)
            }
            None => vec![],
        };
        if values.len() > crate::query::limits::MAX_TERMS_COUNT {
            return Err(EsError::illegal(format!(
                "The number of terms [{}] used in the Terms Query request has exceeded the allowed maximum of [{}]. This maximum can be set by changing the [index.max_terms_count] index level setting.",
                values.len(),
                crate::query::limits::MAX_TERMS_COUNT
            )));
        }
        *spec = J::Array(values);
    }
    Ok(())
}

fn like_docs(srv: &Server, items: &mut J, default_index: Option<&str>) -> EsResult<()> {
    let one = |item: &mut J| -> EsResult<()> {
        let Some(o) = item.as_object_mut() else { return Ok(()) };
        if o.contains_key("doc") {
            return Ok(());
        }
        let Some(id) = o.get("_id").and_then(|x| x.as_str()).map(String::from) else {
            return Ok(());
        };
        let index = o
            .get("_index")
            .and_then(|x| x.as_str())
            .or(default_index)
            .ok_or_else(|| EsError::illegal("[more_like_this] a document reference requires [_index]"))?
            .to_string();
        let routing = o
            .get("routing")
            .or(o.get("_routing"))
            .and_then(|x| x.as_str())
            .map(String::from);
        match fetched(srv, &index, &id, routing.as_deref()) {
            Ok(doc) => {
                if let Some(src) = &doc.doc {
                    crate::memgov::take(doc.bytes, "more_like_this");
                    o.insert("doc".into(), src.clone());
                }
            }
            // (a document the caller may not read is as one that is not there)
            Err(e) if e.status != 403 => return Err(e),
            _ => {}
        }
        Ok(())
    };
    match items {
        J::Array(a) => a.iter_mut().try_for_each(one),
        other => one(other),
    }
}

fn indexed_shape(srv: &Server, geo_shape: &mut J) -> EsResult<()> {
    let Some(o) = geo_shape.as_object_mut() else {
        return Ok(());
    };
    for (field, spec) in o.iter_mut() {
        if matches!(field.as_str(), "boost" | "_name" | "ignore_unmapped") {
            continue;
        }
        let Some(ix) = spec.get("indexed_shape").cloned() else {
            continue;
        };
        let get = |k: &str| ix.get(k).and_then(|x| x.as_str());
        let (Some(index), Some(id)) = (get("index"), get("id")) else {
            return Err(EsError::illegal(
                "[geo_shape] [indexed_shape] requires [index] and [id]",
            ));
        };
        let path = get("path").unwrap_or("shape");
        let found = fetched(srv, index, id, get("routing"))?;
        let mut cur = found
            .doc
            .as_ref()
            .ok_or_else(|| EsError::illegal(format!("Shape with ID [{id}] not found")))?;
        crate::memgov::take(found.bytes, "geo_shape");
        for part in path.split('.') {
            cur = cur.get(part).unwrap_or(&J::Null);
        }
        if cur.is_null() {
            return Err(EsError::illegal(format!(
                "Shape with name [{id}] found but missing {path} field"
            )));
        }
        let relation = spec.get("relation").cloned();
        *spec = json!({ "shape": cur });
        if let Some(r) = relation {
            spec["relation"] = r;
        }
    }
    Ok(())
}
