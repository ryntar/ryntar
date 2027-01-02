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

/// `_source` of a document, or `None` when there is none; an index that does not exist is an error.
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
        404 if v.get("error").is_none() => Ok(None),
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
                        | "random_sampler"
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

/// `{"script": {"id": "..."}}` somewhere in a part of a search.
fn is_stored(k: &str, v: &J) -> bool {
    k == "script" && ["id", "stored"].iter().any(|k| v.get(k).is_some_and(J::is_string))
}

/// Whether what `o` has under `k` is the client's data: the parameters of a script, or a document.
fn is_data(o: &serde_json::Map<String, J>, k: &str) -> bool {
    let any = |names: &[&str]| names.iter().any(|n| o.contains_key(*n));
    match k {
        "params" => any(&["source", "id", "inline", "stored", "lang"]) || crate::painless::has_params(o),
        "document" | "documents" => o.contains_key("field"),
        "doc" => any(&["_index", "_id", "fields", "routing"]) || o.len() == 1 && !o.values().any(names_script),
        _ => false,
    }
}

/// (what a name given by the client stands for, in `script_fields` and as a runtime field)
fn names_script(v: &J) -> bool {
    v.get("script").is_some()
}

fn has_stored(v: &J) -> bool {
    match v {
        J::Object(o) => o
            .iter()
            .any(|(k, v)| is_stored(k, v) || !is_data(o, k) && has_stored(v)),
        J::Array(a) => a.iter().any(has_stored),
        _ => false,
    }
}

/// Puts the stored scripts where their names are.
fn stored(v: &mut J, srv: &Server) -> EsResult<()> {
    match v {
        J::Object(o) => {
            let data: Vec<String> = o.keys().filter(|k| is_data(o, k)).cloned().collect();
            let mut parts = o.iter_mut().filter(|(k, _)| !data.contains(k));
            parts.try_for_each(|(k, v)| match is_stored(k, v) {
                true => {
                    *v = srv.script_def(v)?;
                    Ok(())
                }
                false => stored(v, srv),
            })
        }
        J::Array(a) => a.iter_mut().try_for_each(|v| stored(v, srv)),
        _ => Ok(()),
    }
}

/// Puts the queries of `wrapper` queries in their places: what stands in them is prepared as any other. One that cannot be
/// read stays, and is refused where queries are read.
fn unwrap(v: &mut J, mut depth: usize) -> EsResult<()> {
    deeper(&mut depth)?;
    match v {
        J::Object(o) => {
            let wrapped = (o.len() == 1)
                .then(|| {
                    o.get("wrapper")?
                        .as_object()
                        .filter(|w| w.len() == 1)?
                        .get("query")?
                        .as_str()
                })
                .flatten()
                .and_then(|q| crate::auth::base64_decode(q.trim()))
                .and_then(|q| crate::jsonin::from_slice::<J>(&q).ok())
                .filter(J::is_object);
            if let Some(q) = wrapped {
                *v = q;
                return unwrap(v, depth);
            }
            for (k, x) in o.iter_mut() {
                let other = matches!(
                    k.as_str(),
                    "terms" | "geo_shape" | "params" | "more_like_this" | "_source"
                );
                if !is_leaf(k) && !other {
                    unwrap(x, depth)?;
                }
            }
            Ok(())
        }
        J::Array(a) => a
            .iter_mut()
            .filter(|x| !x.is_number())
            .try_for_each(|x| unwrap(x, depth)),
        _ => Ok(()),
    }
}

/// Whether a `wrapper` is mentioned anywhere.
fn has_wrapper(v: &J) -> bool {
    match v {
        J::Object(o) => o.contains_key("wrapper") || o.values().any(has_wrapper),
        J::Array(a) => a.iter().any(has_wrapper),
        _ => false,
    }
}

pub fn rewrite(srv: &Server, body: &mut J, default_index: Option<&str>) -> EsResult<Rewritten> {
    let mut out = Rewritten::default();
    if has_wrapper(body) {
        unwrap(body, 0)?;
    }
    crate::painless::from_client(body)?;
    if let Some(k) = ["__runtime_cols", "__runtime_fields"]
        .into_iter()
        .find(|k| body.get(k).is_some())
    {
        let token = crate::vectors::token_name(&body[k]);
        return Err(EsError::parsing(format!("Unknown key for a {token} in [{k}].")).at_value(k));
    }
    if let Some(b) = body.get_mut("indices_boost") {
        boosts(srv, b)?;
    }
    for key in ["aggs", "aggregations"] {
        if let Some(a) = body.get_mut(key) {
            crate::aggs::scripts::stored(a, &|def| srv.script_def(def)).map_err(|e| match e.at.is_some() {
                true => e,
                false => EsError::shard_failure(e, default_index.unwrap_or_default()),
            })?;
        }
    }
    for inner in each(body.get_mut("collapse").and_then(|c| c.get_mut("inner_hits"))) {
        for key in ["sort", "script_fields", "highlight"] {
            if let Some(v) = inner.get_mut(key).filter(|v| has_stored(v)) {
                stored(v, srv)?;
            }
        }
    }
    for key in [
        "query",
        "post_filter",
        "highlight",
        "rescore",
        "sort",
        "script_fields",
        "runtime_mappings",
        "knn",
        "retriever",
        "aggs",
        "aggregations",
    ] {
        if let Some(v) = body.get_mut(key).filter(|v| has_stored(v)) {
            stored(v, srv).map_err(|e| {
                // (how it is written, which is read before any shard is asked)
                if e.at.is_some() {
                    return e;
                }
                let e = match key {
                    "query" | "post_filter" => crate::rowscript::no_query(e),
                    _ => e,
                };
                EsError::shard_failure(e, default_index.unwrap_or_default())
            })?;
        }
    }
    crate::retrievers::simplify(srv, body, default_index)?;
    crate::semantic::rewrite(srv, body, default_index)?;
    if !mentions(body) {
        return Ok(out);
    }
    // (a query may run a search of its own, which is rewritten within this one and counts with it)
    struct Within;
    impl Drop for Within {
        fn drop(&mut self) {
            DEPTH.set(DEPTH.get() - 1);
            if DEPTH.get() == 0 {
                forget();
            }
        }
    }
    DEPTH.set(DEPTH.get() + 1);
    let _within = Within;
    let _work = OneRequest::new();
    if let Some(q) = body.get_mut("query") {
        percolate(srv, q, default_index, &mut out.slots, 0)?;
    }
    for key in ["query", "post_filter", "retriever"] {
        if let Some(q) = body.get_mut(key) {
            query(srv, q, default_index, 0)?;
        }
    }
    for knn in each(body.get_mut("knn")) {
        if let Some(q) = knn.get_mut("filter") {
            query(srv, q, default_index, 0)?;
        }
    }
    beside(srv, body, default_index)?;
    for inner in each(body.get_mut("collapse").and_then(|c| c.get_mut("inner_hits"))) {
        beside(srv, inner, default_index)?;
    }
    for key in ["aggs", "aggregations"] {
        if let Some(a) = body.get_mut(key) {
            aggs(srv, a, default_index, 0)?;
        }
    }
    // the second query of a rescorer
    for r in each(body.get_mut("rescore")) {
        if let Some(q) = r.pointer_mut("/query/rescore_query") {
            query(srv, q, default_index, 0)?;
        }
    }
    Ok(out)
}

/// The elements of a list, or the one that stands for a list.
fn each(v: Option<&mut J>) -> &mut [J] {
    match v {
        Some(J::Array(a)) => a,
        Some(v) => std::slice::from_mut(v),
        None => &mut [],
    }
}

/// The queries of what a search and a `top_hits` aggregation have beside their query: of the highlighter and of a sort
/// by nested objects.
fn beside(srv: &Server, body: &mut J, default_index: Option<&str>) -> EsResult<()> {
    if let Some(h) = body.get_mut("highlight") {
        if let Some(q) = h.get_mut("highlight_query") {
            query(srv, q, default_index, 0)?;
        }
        for f in each(h.get_mut("fields")) {
            for options in f.as_object_mut().into_iter().flat_map(|f| f.values_mut()) {
                if let Some(q) = options.get_mut("highlight_query") {
                    query(srv, q, default_index, 0)?;
                }
            }
        }
    }
    for s in each(body.get_mut("sort")) {
        for (name, by) in s.as_object_mut().into_iter().flatten() {
            // (the fields of `_geo_distance` stand beside its options)
            let mut nested = match name.as_str() {
                "nested" => Some(by),
                _ => by.get_mut("nested"),
            };
            let mut depth = 0;
            while let Some(n) = nested {
                deeper(&mut depth)?;
                if let Some(q) = n.get_mut("filter") {
                    query(srv, q, default_index, 0)?;
                }
                nested = n.get_mut("nested");
            }
        }
    }
    Ok(())
}

/// Counts a level more: a body nested deeper than any that is read is refused, not left half done.
fn deeper(depth: &mut usize) -> EsResult<()> {
    const DEEPEST: usize = 256;
    *depth += 1;
    if *depth > DEEPEST {
        return Err(EsError::illegal(
            "The nested depth of the query exceeds the maximum nested depth for queries",
        ));
    }
    Ok(())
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
            | "kql"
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
            | "gauss"
            | "exp"
            | "linear"
    )
}

/// `percolate` queries anywhere in a query tree.
fn percolate(
    srv: &Server,
    v: &mut J,
    default_index: Option<&str>,
    slots: &mut crate::percolate::Slots,
    mut depth: usize,
) -> EsResult<()> {
    deeper(&mut depth)?;
    match v {
        J::Object(o) if o.len() == 1 && o.contains_key("percolate") => {
            let x = o["percolate"].clone();
            *v = crate::percolate::rewrite(srv, default_index.unwrap_or("_all"), &x, slots)?;
        }
        J::Object(o) => {
            for (k, x) in o.iter_mut() {
                if !is_leaf(k) && !matches!(k.as_str(), "terms" | "geo_shape" | "more_like_this") {
                    percolate(srv, x, default_index, slots, depth)?;
                }
            }
        }
        J::Array(a) => {
            for x in a {
                percolate(srv, x, default_index, slots, depth)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Aggregations hold queries in `filter`, `filters` and some options; everything else in them is left alone (an
/// aggregation is called `terms` too).
fn aggs(srv: &Server, v: &mut J, default_index: Option<&str>, mut depth: usize) -> EsResult<()> {
    let Some(named) = v.as_object_mut() else { return Ok(()) };
    deeper(&mut depth)?;
    for def in named.values_mut() {
        let Some(o) = def.as_object_mut() else { continue };
        for (k, x) in o.iter_mut() {
            match k.as_str() {
                "aggs" | "aggregations" => aggs(srv, x, default_index, depth)?,
                "filter" => query(srv, x, default_index, depth)?,
                "significant_terms" | "significant_text" => {
                    if let Some(q) = x.get_mut("background_filter") {
                        query(srv, q, default_index, depth)?;
                    }
                }
                "t_test" => {
                    for side in ["a", "b"] {
                        if let Some(q) = x.get_mut(side).and_then(|s| s.get_mut("filter")) {
                            query(srv, q, default_index, depth)?;
                        }
                    }
                }
                "top_hits" => beside(srv, x, default_index)?,
                // (one seed for all shards, and the one that is shown)
                "random_sampler" => {
                    if let Some(o) = x.as_object_mut().filter(|o| !o.contains_key("seed")) {
                        o.insert("seed".into(), crate::aggs::random_seed().into());
                    }
                }
                "filters" | "adjacency_matrix" => match x.get_mut("filters") {
                    Some(J::Object(m)) => {
                        for q in m.values_mut() {
                            query(srv, q, default_index, depth)?;
                        }
                    }
                    Some(J::Array(a)) => {
                        for q in a {
                            query(srv, q, default_index, depth)?;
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
fn query(srv: &Server, v: &mut J, default_index: Option<&str>, mut depth: usize) -> EsResult<()> {
    deeper(&mut depth)?;
    match v {
        J::Array(a) => {
            for x in a {
                query(srv, x, default_index, depth)?;
            }
        }
        J::Object(o)
            if o.len() == 1
                && o.keys()
                    .any(|k| matches!(k.as_str(), "has_child" | "has_parent" | "parent_id")) =>
        {
            let (k, x) = o.iter().next().map(|(k, x)| (k.clone(), x.clone())).unwrap_or_default();
            let target = default_index.unwrap_or("_all");
            one_more()?;
            *v = match k.as_str() {
                "has_child" => crate::join::has_child(srv, target, &x)?,
                "has_parent" => crate::join::has_parent(srv, target, &x)?,
                _ => crate::join::parent_id(srv, target, &x)?,
            };
        }
        // (those of the query itself were done before: only they tell the slots of the documents, as only they do in
        // Elasticsearch)
        J::Object(o) if o.len() == 1 && o.contains_key("percolate") => {
            let mut unused = crate::percolate::Slots::default();
            one_more()?;
            *v = crate::percolate::rewrite(srv, default_index.unwrap_or("_all"), &o["percolate"], &mut unused)?;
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
            query(srv, v, default_index, depth)?;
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
                    _ => query(srv, x, default_index, depth)?,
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
    /// The rewrites that run one within another.
    static DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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

/// Counts a search that is a part of the request, with its lookups: each is a clause at least.
fn one_more() -> EsResult<()> {
    crate::util::in_time();
    crate::query::limits::check_clauses(FETCHED.with_borrow_mut(|f| {
        f.lookups += 1;
        f.lookups
    }))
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

/// Puts the names of the indices in place of the aliases that `indices_boost` names; the shards know of none.
fn boosts(srv: &Server, given: &mut J) -> EsResult<()> {
    let list: Vec<(String, J)> = match given {
        J::Array(a) if a.iter().all(|e| e.as_object().is_some_and(|o| o.len() == 1)) => std::mem::take(a)
            .into_iter()
            .filter_map(|e| match e {
                J::Object(o) => o.into_iter().next(),
                _ => None,
            })
            .collect(),
        // (the parser says what is wrong)
        _ => return Ok(()),
    };
    let cat = srv.cat();
    let mut out = Vec::with_capacity(list.len());
    let mut seen = std::collections::HashSet::new();
    for (name, boost) in list {
        for i in cat.resolve(&name, false)? {
            crate::util::try_name_steps(4)?;
            // (the first that names an index holds)
            if seen.insert(i.name.clone()) {
                out.push(serde_json::json!({ i.name.as_str(): boost }));
            }
        }
    }
    *given = J::Array(out);
    Ok(())
}

fn terms_lookup(srv: &Server, terms: &mut J) -> EsResult<()> {
    let Some(o) = terms.as_object_mut() else { return Ok(()) };
    for (field, spec) in o.iter_mut() {
        let Some(s) = spec.as_object() else { continue };
        if matches!(field.as_str(), "boost" | "_name") {
            continue;
        }
        if let Some(k) = s
            .keys()
            .find(|k| !matches!(k.as_str(), "index" | "id" | "path" | "routing"))
        {
            return Err(EsError::x_content(format!("[{{pos}}] [terms_lookup] unknown field [{k}]")).at_key(k));
        }
        let text = |k: &str| match s.get(k) {
            Some(J::String(t)) => Some(t.clone()),
            Some(n @ J::Number(_)) => Some(n.to_string()),
            _ => None,
        };
        let get = |k: &str| text(k).ok_or_else(|| EsError::illegal(format!("Required [{k}]")));
        let (index, id, path) = (get("index")?, get("id")?, get("path")?);
        let found = fetched(srv, &index, &id, text("routing").as_deref())?;
        let values = match &found.doc {
            Some(src) => {
                crate::memgov::take(found.bytes, "terms");
                values_at(src, &path)
            }
            None => vec![],
        };
        *spec = J::Array(values);
    }
    Ok(())
}

/// A text that names something: a number or a boolean is read as its text.
fn text_of(v: Option<&J>) -> EsResult<Option<String>> {
    match v {
        None => Ok(None),
        Some(v @ (J::String(_) | J::Number(_) | J::Bool(_))) => Ok(Some(crate::query::value_text(v))),
        Some(v) => {
            let token = crate::query::token_name(v);
            Err(EsError::illegal(format!("Expected text but found {token}")))
        }
    }
}

fn like_docs(srv: &Server, items: &mut J, default_index: Option<&str>) -> EsResult<()> {
    let one = |item: &mut J| -> EsResult<()> {
        let Some(o) = item.as_object_mut() else { return Ok(()) };
        if o.contains_key("doc") {
            return Ok(());
        }
        let Some(id) = text_of(o.get("_id"))? else {
            return Ok(());
        };
        let index = text_of(o.get("_index"))?
            .or(default_index.map(String::from))
            .ok_or_else(|| EsError::illegal("[more_like_this] a document reference requires [_index]"))?;
        let routing = text_of(o.get("routing").or(o.get("_routing")))?;
        match fetched(srv, &index, &id, routing.as_deref()) {
            Ok(doc) => {
                if let Some(src) = &doc.doc {
                    crate::memgov::take(doc.bytes, "more_like_this");
                    o.insert("doc".into(), src.clone());
                }
            }
            // (an index that is not there, or that the caller may not read, is as a document that is not there)
            Err(e) if !matches!(e.status, 403 | 404) => return Err(e),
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
        let get = |k: &str| text_of(ix.get(k));
        let index = get("index")?.unwrap_or_else(|| "shapes".into());
        let id = get("id")?.ok_or_else(|| EsError::illegal("either shape or indexedShapeId is required"))?;
        let path = get("path")?.unwrap_or_else(|| "shape".into());
        let found = fetched(srv, &index, &id, get("routing")?.as_deref())?;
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
