//! The `retriever` section of a search.
//!
//! `standard` and `knn` are other spellings of the plain search and are rewritten to it. The retrievers over others
//! (`rrf`, `linear`, `rescorer`, `random_reranker`, `text_similarity_reranker`) first find the best documents of each
//! inner one, over all shards, and rank them; the search proper then returns these documents with their new scores, while
//! the total and the aggregations cover everything the inner retrievers match.
//!
//! `rrf` and `linear` may have a `query` with `fields` in the place of the inner ones, which are made of them before the
//! request is read ([`simplify`]).
use crate::api::Server;
use crate::chunking::Chunking;
use crate::error::{EsError, EsResult};
use crate::inference::{self, Endpoint};
use crate::query::{value_text, Q};
use crate::search::{Cand, SearchReq, ShardExec};
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;

const DEFAULT_WINDOW: usize = 10;
/// the default of `index.max_result_window`
const MAX_WINDOW: usize = 10_000;

#[derive(Clone, Debug)]
enum Kind {
    /// reciprocal rank fusion: a document scores the sum of `weight / (constant + rank)`
    Rrf { constant: u32, weights: Vec<f32> },
    /// scores out of a random generator (`seed` plus the number of the document)
    Random { seed: Option<i64> },
    /// the inner retriever, rescored: its request has the rescorers, or this one, which is over its documents
    Rescorer { over: Option<Box<SearchReq>> },
    /// the sum of `weight * score`, each list with its scores made alike first
    Linear { parts: Vec<(f32, Normalizer)> },
    /// a model outside says how well the texts of the documents fit a question
    Similarity(Box<Similarity>),
}

/// How the scores of a list are made to compare with those of others.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Normalizer {
    None,
    /// the least one is 0, the greatest 1
    MinMax,
    /// divided by the length of the vector of all
    L2,
}

#[derive(Clone, Debug)]
struct Similarity {
    field: String,
    inference_id: String,
    /// see [`Compound::resolve`]
    endpoint: Option<EsResult<Endpoint>>,
    text: String,
    /// only the best pieces of each text are sent: how many, and how it is cut
    chunks: Option<(usize, Chunking)>,
    /// what the model says at least
    min_score: Option<f32>,
    /// when the model fails, the documents stay as they are
    lenient: bool,
}

/// A retriever over others.
#[derive(Clone, Debug)]
pub struct Compound {
    kind: Kind,
    /// the searches of the inner retrievers
    inner: Vec<SearchReq>,
    /// what it is, and what the inner ones are
    names: (&'static str, Vec<String>),
    pub window: usize,
    /// what a document has to score in the end
    min_score: Option<f32>,
    name: Option<String>,
}

/// What an inner retriever found: its documents, best first, and the query of everything it matches.
struct Found {
    page: Vec<Cand>,
    all: Q,
}

fn only_retriever(r: &J) -> EsResult<(&str, &J)> {
    let o = r
        .as_object()
        .ok_or_else(|| EsError::x_content("[retriever] must be an object with one retriever"))?;
    let mut it = o.iter();
    let Some((kind, body)) = it.next() else {
        return Err(EsError::parsing("retriever malformed, empty clause found"));
    };
    if it.next().is_some() {
        return Err(EsError::parsing(format!(
            "[{kind}] malformed retriever, expected [END_OBJECT] but found [FIELD_NAME]"
        )));
    }
    Ok((kind, body))
}

fn object<'v>(kind: &str, body: &'v J) -> EsResult<&'v Map<String, J>> {
    body.as_object()
        .ok_or_else(|| EsError::x_content(format!("[{kind}] retriever must be an object")))
}

fn known(kind: &str, body: &Map<String, J>, keys: &[&str]) -> EsResult<()> {
    match body.keys().find(|k| !keys.contains(&k.as_str())) {
        Some(k) => Err(EsError::x_content(format!("[{{pos}}] [{kind}] unknown field [{k}]")).at_key(k)),
        None => Ok(()),
    }
}

/// The request with a `standard` or `knn` retriever as the sections it stands for; `None` when there is nothing
/// to replace.
pub fn expand(request: &Map<String, J>) -> EsResult<Option<Map<String, J>>> {
    let Some(r) = request.get("retriever") else {
        return Ok(None);
    };
    for other in ["query", "knn", "search_after", "terminate_after", "sort", "rescore"] {
        if request.contains_key(other) {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: 1: cannot specify [retriever] and [{other}];"),
            ));
        }
    }
    let (kind, body) = only_retriever(r)?;
    let mut out = request.clone();
    match kind {
        "standard" => {
            let body = object(kind, body)?;
            known(
                kind,
                body,
                &[
                    "query",
                    "filter",
                    "search_after",
                    "terminate_after",
                    "sort",
                    "min_score",
                    "collapse",
                    "_name",
                ],
            )?;
            let mut query = body.get("query").cloned().unwrap_or(json!({"match_all": {}}));
            if let Some(f) = body.get("filter") {
                query = json!({"bool": {"must": [query], "filter": f}});
            }
            if let Some(n) = body.get("_name") {
                query = json!({"bool": {"must": [query], "_name": n}});
            }
            out.insert("query".into(), query);
            for k in ["search_after", "terminate_after", "sort", "min_score", "collapse"] {
                if let Some(v) = body.get(k) {
                    out.insert(k.into(), v.clone());
                }
            }
        }
        "knn" => {
            let mut body = object(kind, body)?.clone();
            if body.contains_key("inner_hits") {
                return Err(EsError::x_content("[1:1] [knn] unknown field [inner_hits]"));
            }
            if let Some(m) = body.shift_remove("min_score") {
                out.insert("min_score".into(), m);
            }
            out.insert("knn".into(), J::Object(body));
        }
        _ => return Ok(None),
    }
    out.shift_remove("retriever");
    Ok(Some(out))
}

/// Adds filters to the ones an inner retriever has.
fn narrow(retriever: &mut J, filters: &[J]) {
    if filters.is_empty() {
        return;
    }
    let bodies = retriever.as_object_mut().into_iter().flat_map(|o| o.values_mut());
    for body in bodies.filter_map(|b| b.as_object_mut()) {
        let mut all = filter_list(body.get("filter"));
        all.extend_from_slice(filters);
        body.insert("filter".into(), J::Array(all));
    }
}

fn filter_list(f: Option<&J>) -> Vec<J> {
    match f {
        None | Some(J::Null) => vec![],
        Some(J::Array(l)) => l.clone(),
        Some(one) => vec![one.clone()],
    }
}

fn not_valid(all: &[String]) -> EsError {
    let all: Vec<String> = all
        .iter()
        .enumerate()
        .map(|(i, w)| format!("{}: {w};", i + 1))
        .collect();
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: {}", all.concat()),
    )
}

/// The value of `key` in the retriever `kind` cannot be read, because of `why`.
fn unread(kind: &str, key: &str, why: EsError) -> EsError {
    let mut e = EsError::x_content(format!("[{{pos}}] [{kind}] failed to parse field [{key}]")).at_value(key);
    e.extra.push(("caused_by".into(), J::Object(why.cause())));
    e
}

/// What all of `what` together says is wrong, because of `why`.
pub(crate) fn unbuilt(what: &str, why: EsError) -> EsError {
    let mut e = EsError::x_content(format!("Failed to build [{what}] after last required field arrived"));
    e.extra.push(("caused_by".into(), J::Object(why.cause())));
    e
}

fn no_number(v: &J) -> EsError {
    EsError::new(
        400,
        "number_format_exception",
        format!("For input string: \"{}\"", value_text(v)),
    )
}

fn float(v: &J) -> EsResult<f32> {
    let n = v.as_f64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()));
    n.map(|n| n as f32).ok_or_else(|| no_number(v))
}

/// A text of the retriever `kind`.
fn text<'b>(kind: &str, body: &'b Map<String, J>, k: &str) -> EsResult<Option<&'b str>> {
    match body.get(k) {
        None => Ok(None),
        Some(J::String(s)) => Ok(Some(s)),
        Some(v) => {
            let token = crate::vectors::token_name(v);
            let why = format!("[{{pos}}] [{kind}] {k} doesn't support values of type: {token}");
            Err(EsError::x_content(why).at_value(k))
        }
    }
}

fn normalizer(v: &J) -> EsResult<Normalizer> {
    let name = value_text(v);
    match name.to_ascii_lowercase().as_str() {
        "none" => Ok(Normalizer::None),
        "minmax" => Ok(Normalizer::MinMax),
        "l2_norm" => Ok(Normalizer::L2),
        _ => Err(EsError::illegal(format!("Unknown normalizer [{name}]"))),
    }
}

fn weight(v: Option<&J>) -> EsResult<f32> {
    let w = v.map_or(Ok(1.0), float)?;
    match w >= 0.0 {
        true if w.is_infinite() => Err(EsError::illegal("[weight] must be a finite float")),
        true => Ok(w),
        false => Err(EsError::illegal("[weight] must be non-negative")),
    }
}

/// One of the retrievers of a `linear` one.
fn component(one: &J, default: Normalizer) -> EsResult<(J, f32, Normalizer)> {
    const NAME: &str = "retriever-component";
    let o = one
        .as_object()
        .ok_or_else(|| EsError::x_content(format!("[{NAME}] must be an object")))?;
    if let Some(k) = o
        .keys()
        .find(|k| !["retriever", "weight", "normalizer"].contains(&k.as_str()))
    {
        return Err(EsError::x_content(format!("[{{pos}}] [{NAME}] unknown field [{k}]")).at_key(k));
    }
    let inner = o
        .get("retriever")
        .ok_or_else(|| EsError::illegal("Required [retriever]"))?;
    let normalizer = match o.get("normalizer") {
        None => default,
        Some(n) => normalizer(n).map_err(|e| unread(NAME, "normalizer", e))?,
    };
    let weight = weight(o.get("weight")).map_err(|e| match e.typ == "number_format_exception" {
        true => unread(NAME, "weight", e),
        false => unbuilt(NAME, e),
    })?;
    Ok((inner.clone(), weight, normalizer))
}

fn similarity(body: &Map<String, J>) -> EsResult<Similarity> {
    const KIND: &str = "text_similarity_reranker";
    let chunks = match body.get("chunk_rescorer") {
        None | Some(J::Null) => None,
        Some(J::Object(o)) => {
            let fail = |e: EsError| unread(KIND, "chunk_rescorer", e);
            let size = match o.get("size") {
                None => 1,
                Some(v) => v
                    .as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                    .ok_or_else(|| fail(unread("chunk_rescorer", "size", no_number(v))))?,
            };
            if size < 1 {
                let why = format!("size must be greater than 0, was: {size}");
                return Err(unbuilt(KIND, EsError::illegal(why)));
            }
            let cut = match o.get("chunking_settings") {
                None | Some(J::Null) => Chunking::Word { max: 300, overlap: 20 },
                Some(c) => Chunking::parse(c).map_err(|e| fail(unbuilt("chunk_rescorer", e)))?,
            };
            Some((size as usize, cut))
        }
        Some(v) => {
            let token = crate::vectors::token_name(v);
            let why = format!("[{{pos}}] [{KIND}] chunk_rescorer doesn't support values of type: {token}");
            return Err(EsError::x_content(why).at_value("chunk_rescorer"));
        }
    };
    let need = |k: &str| {
        let v = text(KIND, body, k)?;
        v.map(String::from)
            .ok_or_else(|| EsError::illegal(format!("Required [{k}]")))
    };
    let inference_id = text(KIND, body, "inference_id")?.unwrap_or(".rerank-v1-elasticsearch");
    let min_score = body.get("min_score").filter(|v| !v.is_null()).map(float).transpose();
    let lenient = body.get("allow_rerank_failures").map(|v| {
        crate::sparse::boolean(v).ok_or_else(|| {
            let v = value_text(v);
            let why = format!("Failed to parse value [{v}] as only [true] or [false] are allowed.");
            unread(KIND, "allow_rerank_failures", EsError::illegal(why))
        })
    });
    Ok(Similarity {
        field: need("field")?,
        inference_id: inference_id.to_string(),
        endpoint: None,
        text: need("inference_text")?,
        chunks,
        min_score: min_score.map_err(|e| unread(KIND, "min_score", e))?,
        lenient: lenient.transpose()?.unwrap_or(false),
    })
}

/// The retriever over others a request has, once [`expand`] has left it in place.
pub fn compound(request: &Map<String, J>, params: &[(String, String)]) -> EsResult<Option<Arc<Compound>>> {
    let Some(r) = request.get("retriever") else {
        return Ok(None);
    };
    let (kind, body) = only_retriever(r)?;
    match kind {
        "rrf" | "linear" | "random_reranker" | "rescorer" | "text_similarity_reranker" => {}
        "pinned" | "rule" | "diversify" => return Err(EsError::unsupported(format!("retriever [{kind}]"))),
        _ => return Err(EsError::parsing(format!("unknown retriever [{kind}]")).at_value(kind)),
    }
    let called = [
        "rrf",
        "linear",
        "random_reranker",
        "rescorer",
        "text_similarity_reranker",
    ];
    let called = called.into_iter().find(|k| *k == kind).unwrap_or("");
    let body = object(kind, body)?;
    let int = |k: &str, default: i64| -> EsResult<i64> {
        match body.get(k) {
            None => Ok(default),
            Some(v) if !v.is_number() && !v.is_string() => {
                let token = crate::vectors::token_name(v);
                let why = format!("[{{pos}}] [{kind}] {k} doesn't support values of type: {token}");
                Err(EsError::x_content(why).at_value(k))
            }
            Some(_) => crate::query::int_option(
                kind,
                &J::Object(Map::from_iter([(k.to_string(), body[k].clone())])),
                k,
                0,
            )
            .map(i64::from)
            .map_err(|e| unread(kind, k, e)),
        }
    };
    let filters = filter_list(body.get("filter"));
    let mut window = int("rank_window_size", DEFAULT_WINDOW as i64)?;
    let mut rescore = None;
    let mut min_score = None;
    let mut retrievers: Vec<J> = Vec::new();
    let list = || -> EsResult<&Vec<J>> {
        // (see `simplify`)
        if ["query", "fields"].iter().any(|k| body.contains_key(*k)) {
            return Err(EsError::unsupported(format!(
                "[query] of the retriever [{kind}] in this place"
            )));
        }
        body.get("retrievers")
            .and_then(|l| l.as_array())
            .filter(|l| !l.is_empty())
            .ok_or_else(|| not_valid(&[format!("[{kind}] must provide [retrievers] or [query]")]))
    };
    let mut parsed = match kind {
        "rrf" => {
            known(
                kind,
                body,
                &[
                    "retrievers",
                    "query",
                    "fields",
                    "rank_constant",
                    "rank_window_size",
                    "filter",
                    // (read, and passed over, by Elasticsearch)
                    "min_score",
                    "_name",
                ],
            )?;
            let constant = int("rank_constant", 60)?;
            let list = list()?;
            if constant < 0 {
                return Err(EsError::illegal(
                    "[rank_constant] must be greater or equal to [0] for [rrf]",
                ));
            }
            let mut weights = Vec::with_capacity(list.len());
            for one in list {
                // (`{"retriever": .., "weight": ..}`, or the retriever itself)
                let Some(o) = one.as_object() else {
                    let token = crate::query::lexed(one);
                    let token = if one.is_number() { "VALUE_NUMBER" } else { token };
                    return Err(EsError::parsing(format!("expected object but found [{token}]")));
                };
                let (r, w) = match o.get("retriever") {
                    Some(r) => {
                        if let Some(k) = o.keys().find(|k| !matches!(k.as_str(), "retriever" | "weight")) {
                            let why = format!("unknown field [{k}], expected [retriever] or [weight]");
                            return Err(EsError::parsing(why).at_value(k));
                        }
                        (r, o.get("weight"))
                    }
                    None => {
                        if let Some(k) = o.keys().nth(1) {
                            return Err(EsError::parsing(format!("unknown field [{k}] after retriever")).at_value(k));
                        }
                        (one, None)
                    }
                };
                weights.push(weight(w)?);
                retrievers.push(r.clone());
            }
            Kind::Rrf {
                constant: constant.min(u32::MAX as i64) as u32,
                weights,
            }
        }
        "linear" => {
            known(
                kind,
                body,
                &[
                    "retrievers",
                    "query",
                    "fields",
                    "normalizer",
                    "rank_window_size",
                    "filter",
                    "min_score",
                    "_name",
                ],
            )?;
            let default = body.get("normalizer").filter(|n| !n.is_null()).map(normalizer);
            let default = default.transpose().map_err(|e| unbuilt(kind, e))?;
            let default = default.unwrap_or(Normalizer::None);
            let mut parts = Vec::new();
            for one in list()? {
                let (r, w, n) = component(one, default).map_err(|e| unread(kind, "retrievers", e))?;
                parts.push((w, n));
                retrievers.push(r);
            }
            Kind::Linear { parts }
        }
        _ => {
            let inner = body
                .get("retriever")
                .ok_or_else(|| EsError::illegal("Required [retriever]"))?;
            if !inner.is_object() && kind == "text_similarity_reranker" {
                let token = crate::vectors::token_name(inner);
                let why = format!("[{{pos}}] [{kind}] retriever doesn't support values of type: {token}");
                return Err(EsError::x_content(why).at_value("retriever"));
            }
            retrievers.push(inner.clone());
            match kind {
                "rescorer" => {
                    known(kind, body, &["retriever", "rescore", "filter", "min_score", "_name"])?;
                    let r = body
                        .get("rescore")
                        .ok_or_else(|| EsError::illegal("Required [rescore]"))?;
                    // the largest window of the rescorers is what is kept
                    let list = match r {
                        J::Array(l) => &l[..],
                        one => std::slice::from_ref(one),
                    };
                    let mut most = None;
                    for r in list {
                        let size = match r.get("window_size") {
                            Some(v) if !v.is_number() && !v.is_string() => Err(no_number(v)),
                            _ => crate::query::int_option("rescore", r, "window_size", DEFAULT_WINDOW as i32),
                        };
                        let size = size.map_err(|e| {
                            let mut e = unread(kind, "rescore", e);
                            (e.typ, e.reason) = ("parsing_exception".into(), e.reason.replace("[{pos}] ", ""));
                            e
                        })?;
                        most = most.max(Some(size as i64));
                    }
                    window = most.unwrap_or(DEFAULT_WINDOW as i64);
                    rescore = Some(r.clone());
                    Kind::Rescorer { over: None }
                }
                "text_similarity_reranker" => {
                    known(
                        kind,
                        body,
                        &[
                            "retriever",
                            "field",
                            "inference_id",
                            "inference_text",
                            "rank_window_size",
                            "min_score",
                            "filter",
                            "chunk_rescorer",
                            "allow_rerank_failures",
                            "_name",
                        ],
                    )?;
                    Kind::Similarity(Box::new(similarity(body)?))
                }
                _ => {
                    known(
                        kind,
                        body,
                        &["retriever", "field", "seed", "rank_window_size", "filter", "_name"],
                    )?;
                    if !body.contains_key("field") {
                        return Err(EsError::illegal("field is required"));
                    }
                    Kind::Random {
                        seed: body.contains_key("seed").then(|| int("seed", 0)).transpose()?,
                    }
                }
            }
        }
    };
    if matches!(parsed, Kind::Linear { .. } | Kind::Rescorer { .. }) {
        min_score = body.get("min_score").map(float).transpose()?;
        if let Some(m) = min_score.filter(|m| *m < 0.0 && kind == "linear") {
            return Err(EsError::illegal(format!(
                "[min_score] must be greater than or equal to 0, was: [{m:?}]"
            )));
        }
    }
    let size = match request.get("size") {
        Some(s) if s.is_null() => None,
        // (as the search itself reads it)
        Some(_) => u64::try_from(crate::query::int_option(
            "search",
            &J::Object(request.clone()),
            "size",
            0,
        )?)
        .ok(),
        None => params
            .iter()
            .rev()
            .find(|(k, _)| k == "size")
            .and_then(|(_, v)| v.parse().ok()),
    };
    let (who, what) = match parsed {
        Kind::Random { .. } => ("rank", "rank_window_size"),
        Kind::Rescorer { .. } => ("rescorer", "window_size"),
        _ => (kind, "rank_window_size"),
    };
    // (of the page a search has without a size only this one is held against the window, if that has no room at all)
    let size = size.or_else(|| (window < 1 && who == "rank").then_some(10));
    let mut wrong = Vec::new();
    if let Some(size) = size.filter(|s| i64::try_from(*s).is_ok_and(|s| s > window)) {
        wrong.push(format!(
            "[{who}] requires [{what}: {window}] be greater than or equal to [size: {size}]"
        ));
    }
    if window < 0 && who != "rank" {
        wrong.push(format!("[{what}] parameter cannot be negative, found [{window}]"));
    }
    if !wrong.is_empty() {
        return Err(not_valid(&wrong));
    }
    let window = window.max(0) as usize;
    if window > MAX_WINDOW {
        return Err(EsError::illegal(format!(
            "Result window is too large, from + size must be less than or equal to: [{MAX_WINDOW}] but was [{window}]"
        )));
    }
    let mut inner = Vec::with_capacity(retrievers.len());
    let mut names = Vec::with_capacity(retrievers.len());
    for mut r in retrievers {
        names.extend(only_retriever(&r).map(|r| r.0.to_string()));
        // (it is copied again when its request is read, at every level)
        let copied: usize = filters.iter().chain([&r]).map(crate::util::json_heap).sum();
        crate::memgov::take(copied, "retriever");
        narrow(&mut r, &filters);
        let mut b = json!({"size": window, "_source": false, "track_total_hits": false, "retriever": r});
        if let (Some(rescore), Kind::Rescorer { over }) = (&rescore, &mut parsed) {
            match expand(b.as_object().unwrap_or(&Map::new()))? {
                Some(plain) => {
                    b = J::Object(plain);
                    b["rescore"] = rescore.clone();
                }
                None => {
                    let mut o = b.clone();
                    if let Some(o) = o.as_object_mut() {
                        o.shift_remove("retriever");
                        o.insert("rescore".into(), rescore.clone());
                    }
                    let mut req = SearchReq::parse(&o, &[])?;
                    req.page_only = true;
                    *over = Some(Box::new(req));
                }
            }
        }
        // (runtime fields of the request)
        if let Some(cols) = request.get("__runtime_cols") {
            b["__runtime_cols"] = cols.clone();
        }
        let mut req = SearchReq::parse(&b, &[])?;
        req.page_only = true;
        // (a list with a sort has scores, too)
        req.track_scores |= matches!(parsed, Kind::Linear { .. });
        inner.push(req);
    }
    Ok(Some(Arc::new(Compound {
        kind: parsed,
        inner,
        names: (called, names),
        window,
        min_score,
        name: body.get("_name").and_then(|n| n.as_str()).map(String::from),
    })))
}

// ------------------------------------------------------------------ `query` and `fields`

/// Puts the retrievers that a `query` with `fields` of an `rrf` or a `linear` retriever stands for in its place: one for
/// the words of the query in all fields but the semantic ones, and one for these, which ranks those of each field.
pub(crate) fn simplify(srv: &Server, body: &mut J, expr: Option<&str>) -> EsResult<()> {
    match body.get_mut("retriever") {
        Some(r) if mentions(r, 0) => simple(srv, r, expr.unwrap_or("_all"), 0),
        _ => Ok(()),
    }
}

/// Deeper ones are refused where they are read.
const DEEPEST: usize = 100;

fn inner_ones(body: &J) -> impl Iterator<Item = &J> {
    let list = body.get("retrievers").and_then(J::as_array).into_iter().flatten();
    list.map(|r| r.get("retriever").unwrap_or(r))
        .chain(body.get("retriever"))
}

fn mentions(r: &J, depth: usize) -> bool {
    let mut it = r.as_object().into_iter().flatten();
    depth < DEEPEST
        && it.any(|(k, b)| {
            matches!(k.as_str(), "rrf" | "linear") && (b.get("query").is_some() || b.get("fields").is_some())
                || inner_ones(b).any(|r| mentions(r, depth + 1))
        })
}

fn simple(srv: &Server, r: &mut J, expr: &str, depth: usize) -> EsResult<()> {
    if depth == DEEPEST {
        return Ok(());
    }
    for (kind, body) in r.as_object_mut().into_iter().flatten() {
        let Some(o) = body.as_object_mut() else { continue };
        if matches!(kind.as_str(), "rrf" | "linear") && (o.contains_key("query") || o.contains_key("fields")) {
            made_of_fields(srv, kind, o, expr)?;
            continue;
        }
        if let Some(r) = o.get_mut("retriever") {
            simple(srv, r, expr, depth + 1)?;
        }
        for one in o.get_mut("retrievers").and_then(J::as_array_mut).into_iter().flatten() {
            let inner = match one.get("retriever") {
                Some(_) => &mut one["retriever"],
                None => one,
            };
            simple(srv, inner, expr, depth + 1)?;
        }
    }
    Ok(())
}

/// `field^2`, in its parts.
fn weighted(kind: &str, f: &str) -> EsResult<(String, f32)> {
    let Some((name, w)) = f.split_once('^') else {
        return Ok((f.to_string(), 1.0));
    };
    let n: f32 = w.trim().parse().map_err(|_| no_number(&J::from(w)))?;
    match n < 0.0 {
        true => Err(EsError::illegal(format!(
            "[{kind}] per-field weights must be non-negative"
        ))),
        false => Ok((name.to_string(), n)),
    }
}

fn made_of_fields(srv: &Server, kind: &str, o: &mut Map<String, J>, expr: &str) -> EsResult<()> {
    let query = text(kind, o, "query")?.map(String::from);
    let listed = |v: &J| -> Vec<String> {
        match v {
            J::Array(a) => a.iter().map(value_text).collect(),
            v => vec![value_text(v)],
        }
    };
    let fields = o.get("fields").filter(|f| !f.is_null()).map(listed);
    if let Some(n) = o.get("normalizer").filter(|n| !n.is_null()) {
        normalizer(n).map_err(|e| unbuilt(kind, e))?;
    }
    let mut wrong = Vec::new();
    if query.is_some() && o.get("retrievers").and_then(J::as_array).is_some_and(|l| !l.is_empty()) {
        wrong.push(format!("[{kind}] cannot combine [retrievers] and [query]"));
    }
    match &query {
        None => wrong.push(format!("[{kind}] [query] must be provided when [fields] is specified")),
        Some(q) if q.is_empty() => wrong.push(format!("[{kind}] [query] cannot be empty")),
        _ => {}
    }
    if fields.as_ref().is_some_and(Vec::is_empty) {
        wrong.push(format!("[{kind}] [fields] cannot be empty"));
    }
    if query.is_some() && kind == "linear" && o.get("normalizer").is_none_or(J::is_null) {
        wrong.push(format!(
            "[{kind}] [normalizer] must be provided when [query] is specified"
        ));
    }
    if !wrong.is_empty() {
        return Err(not_valid(&wrong));
    }
    let query = query.unwrap_or_default();
    let weights = |l: &[String]| l.iter().map(|f| weighted(kind, f)).collect::<EsResult<Vec<_>>>();
    let given = fields.as_deref().map(weights).transpose()?;
    // (an index that is not there is told of where it is searched)
    let indices = crate::join::indices_of(srv, expr).unwrap_or_default();
    // the fields with words, each list with the indices that have it, and the semantic ones with their weight
    let mut lexical: Vec<(Vec<String>, Vec<&str>)> = Vec::new();
    let mut semantic: crate::btree::BTreeMap<String, (f32, Vec<&str>)> = Default::default();
    for i in &indices {
        let all = match &given {
            Some(g) => g.clone(),
            None => i
                .default_field_names()
                .iter()
                .map(|f| weighted(kind, f))
                .collect::<EsResult<_>>()?,
        };
        let m = i.mapping();
        for f in &m.semantic {
            let fits = all
                .iter()
                .filter(|(p, _)| p == f || p.contains('*') && crate::util::stars(p, f));
            if let Some(w) = fits.map(|(_, w)| *w).reduce(|a, b| a * b) {
                semantic.entry(f.clone()).or_insert((w, Vec::new())).1.push(&i.name);
            }
        }
        // (a field that is named twice has both weights)
        let mut once: Vec<(&String, f32)> = Vec::new();
        for (p, w) in all.iter().filter(|(p, _)| !m.semantic.contains(p)) {
            match once.iter_mut().find(|(q, _)| *q == p) {
                Some((_, of)) => *of *= w,
                None => once.push((p, *w)),
            }
        }
        let words: Vec<String> = once
            .into_iter()
            .map(|(p, w)| if w == 1.0 { p.clone() } else { format!("{p}^{w}") })
            .collect();
        match lexical.iter_mut().find(|(l, _)| *l == words) {
            _ if words.is_empty() => {}
            Some((_, of)) => of.push(&i.name),
            None => lexical.push((words, vec![&i.name])),
        }
    }
    if indices.is_empty() {
        let all = given.iter().flatten().map(|(p, _)| p.clone()).collect();
        lexical.push((all, Vec::new()));
    }
    // a query of some of the indices only
    let within = |q: J, of: &[&str]| match of.len() == indices.len() {
        true => q,
        false => json!({"bool": {"must": [q], "filter": [{"terms": {"_index": of}}]}}),
    };
    let mut parts = Vec::new();
    let mut queries: Vec<J> = lexical
        .iter()
        .map(|(fields, of)| {
            let mut q = json!({"query": query, "type": "most_fields"});
            if !fields.is_empty() {
                q["fields"] = json!(fields);
            }
            if fields.iter().any(|f| f == "*") {
                q["lenient"] = J::Bool(true);
            }
            within(json!({ "multi_match": q }), of)
        })
        .collect();
    match queries.len() {
        0 => {}
        1 => parts.extend(queries.pop()),
        _ => parts.push(json!({"bool": {"should": queries}})),
    }
    let mut parts: Vec<J> = parts
        .into_iter()
        .map(|q| json!({"retriever": {"standard": {"query": q}}}))
        .collect();
    let near: Vec<J> = semantic
        .iter()
        .map(|(f, (w, of))| {
            let q = within(json!({"semantic": {"field": f, "query": query}}), of);
            json!({"retriever": {"standard": {"query": q}}, "weight": w})
        })
        .collect();
    if !near.is_empty() {
        let mut inner = Map::from_iter([("retrievers".to_string(), J::Array(near))]);
        for k in ["rank_constant", "rank_window_size", "normalizer"] {
            inner.extend(o.get(k).map(|v| (k.to_string(), v.clone())));
        }
        parts.push(json!({"retriever": {kind: inner}}));
    }
    for k in ["query", "fields", "min_score"] {
        o.shift_remove(k);
    }
    o.insert("retrievers".into(), J::Array(parts));
    Ok(())
}

// ------------------------------------------------------------------ running them

/// `new java.util.Random(seed).nextFloat()`.
fn random_float(seed: i64) -> f32 {
    const MASK: u64 = (1 << 48) - 1;
    let s = (seed as u64 ^ 0x5_DEEC_E66D) & MASK;
    let s = s.wrapping_mul(0x5_DEEC_E66D).wrapping_add(0xB) & MASK;
    (s >> 24) as f32 / (1u32 << 24) as f32
}

fn any_of(mut list: Vec<Q>) -> Q {
    if list.len() == 1 {
        return list.pop().unwrap_or(Q::MatchNone);
    }
    Q::Bool {
        must: vec![],
        filter: vec![],
        should: list,
        must_not: vec![],
        msm: None,
        boost: 1.0,
    }
}

impl Compound {
    /// Looks for the endpoints that the retrievers name, for which the server is asked: a request that was only read has
    /// none of them.
    pub(crate) fn resolve(&mut self, find: &dyn Fn(&str) -> EsResult<Endpoint>) {
        if let Kind::Similarity(s) = &mut self.kind {
            s.endpoint = Some(find(&s.inference_id));
        }
        for r in self.inner.iter_mut().filter_map(|r| r.rank.as_mut()) {
            Arc::make_mut(r).resolve(find);
        }
    }

    /// An error of an inner search, if it is one of its shards; any other ends the request as it is.
    fn of_shards(&self, exec: &dyn ShardExec, e: EsError) -> EsResult<EsError> {
        let (index, _, _) = exec.describe(0);
        let e = crate::api::shard_error_in(e, Some((&index, &exec.index_uuid(0))));
        let ranks = !matches!(self.kind, Kind::Random { .. });
        match ranks && !e.at_request && e.typ == "search_phase_execution_exception" {
            true => Ok(e),
            false => Err(e),
        }
    }

    /// The error of the retriever for those of the inner ones.
    fn failed(&self, all: Vec<(&str, EsError)>) -> EsError {
        let names: Vec<&str> = all.iter().map(|x| x.0).collect();
        let why = format!(
            "[{}] search failed - retrievers '[{}]' returned errors. All failures are attached as suppressed exceptions.",
            self.names.0,
            names.join(", ")
        );
        let status = all.iter().map(|x| x.1.status).max().unwrap_or(500);
        let mut out = EsError::new(status, "status_exception", why);
        let all = all.iter().map(|x| J::Object(x.1.cause())).collect();
        out.extra.push(("suppressed".into(), J::Array(all)));
        out.at_request = true;
        out
    }

    /// The documents of the retriever, best first, at most its window.
    fn run(
        &self,
        exec: &dyn ShardExec,
        outer: &SearchReq,
        pool: &rayon::ThreadPool,
        allow_partial: bool,
    ) -> EsResult<Found> {
        let mut found = Vec::with_capacity(self.inner.len());
        let mut wrong = Vec::new();
        for (r, name) in self.inner.iter().zip(&self.names.1) {
            let one = || match &r.rank {
                Some(c) => {
                    let mut f = c.run(exec, outer, pool, allow_partial)?;
                    // (of equal scores the order of the documents is what is left of it)
                    f.page.sort_by(by_score);
                    Ok(f)
                }
                None => {
                    let mut r = r.clone();
                    r.deadline = outer.deadline;
                    r.until = outer.until;
                    // (each list is a search of its own, which a failure of another one does not change)
                    let own = Arc::new(crate::search::Passes::default());
                    r.passes = Some(own.clone());
                    r.indices_boost = outer.indices_boost.clone();
                    let (_, page) = crate::search::search_with(exec, &r, pool, allow_partial)?;
                    if let Some(p) = &outer.passes {
                        p.join(&own);
                    }
                    let all = if r.knn.is_some() || r.min_score.is_some() {
                        Q::KnnDocs(Arc::new(crate::vectors::docs_of(exec, &page)?))
                    } else {
                        r.query.clone()
                    };
                    Ok(Found { page, all })
                }
            };
            match one() {
                Ok(f) => found.push(f),
                Err(e) => wrong.push((name.as_str(), self.of_shards(exec, e)?)),
            }
        }
        if !wrong.is_empty() {
            return Err(self.failed(wrong));
        }
        let (pages, all): (Vec<_>, Vec<_>) = found.into_iter().map(|f| (f.page, f.all)).unzip();
        let mut page = match &self.kind {
            Kind::Rescorer { over: None } => pages.into_iter().next().unwrap_or_default(),
            Kind::Rescorer { over: Some(r) } => {
                let page = pages.into_iter().next().unwrap_or_default();
                let mut r = (**r).clone();
                r.query = Q::KnnDocs(Arc::new(crate::vectors::docs_of(exec, &page)?));
                r.deadline = outer.deadline;
                r.until = outer.until;
                match crate::search::search_with(exec, &r, pool, allow_partial) {
                    Ok(found) => found.1,
                    Err(e) => return Err(self.failed(vec![("rank_docs_retriever", self.of_shards(exec, e)?)])),
                }
            }
            Kind::Linear { parts } => combine(pages, parts),
            Kind::Similarity(s) => {
                let page = pages.into_iter().next().unwrap_or_default();
                let page = s.ranked(exec, page, self.window).map_err(|e| {
                    let mut out = EsError::new(
                        e.status,
                        "search_phase_execution_exception",
                        "Computing updated ranks for results failed",
                    );
                    out.extra = vec![
                        ("phase".into(), json!("rank-feature")),
                        ("grouped".into(), json!(true)),
                        ("failed_shards".into(), json!([])),
                        ("caused_by".into(), J::Object(e.cause())),
                    ];
                    self.failed(vec![(&self.names.1[0], out)])
                })?;
                if s.min_score.is_some() {
                    let all = Q::KnnDocs(Arc::new(crate::vectors::docs_of(exec, &page)?));
                    return Ok(Found { page, all });
                }
                page
            }
            Kind::Random { seed } => {
                let seed = seed.unwrap_or_else(|| crate::util::now_ms() as i64);
                let mut page = pages.into_iter().next().unwrap_or_default();
                for c in &mut page {
                    c.score = random_float(seed.wrapping_add(c.doc & 0xffff_ffff));
                }
                page.sort_by(|a, b| b.score.total_cmp(&a.score));
                page
            }
            Kind::Rrf { constant, weights } => fuse(pages, *constant, weights),
        };
        page.truncate(self.window);
        if let Some(m) = self.min_score {
            page.retain(|c| c.score >= m);
            // (what does not score enough is not counted either)
            let all = Q::KnnDocs(Arc::new(crate::vectors::docs_of(exec, &page)?));
            return Ok(Found { page, all });
        }
        Ok(Found { page, all: any_of(all) })
    }
}

/// A value as Java prints one of the lists and maps that `fields` of a hit has.
fn printed(v: &J) -> String {
    match v {
        J::Array(a) => format!("[{}]", a.iter().map(printed).collect::<Vec<_>>().join(", ")),
        J::Object(o) => {
            let mut all: Vec<_> = o.iter().collect();
            all.sort_by_key(|(k, _)| *k);
            let all: Vec<String> = all.into_iter().map(|(k, v)| format!("{k}={}", printed(v))).collect();
            format!("{{{}}}", all.join(", "))
        }
        v => value_text(v),
    }
}

impl Similarity {
    /// The documents in the order of the model, with its scores.
    fn ranked(&self, exec: &dyn ShardExec, page: Vec<Cand>, window: usize) -> EsResult<Vec<Cand>> {
        match self.scores(exec, &page, window) {
            Ok(scores) => {
                let mut out: Vec<Cand> = page
                    .into_iter()
                    .zip(scores)
                    .filter_map(|(mut c, s)| {
                        let s = s.filter(|s| self.min_score.is_none_or(|m| *s >= m))?;
                        // (never negative, and in the same order)
                        c.score = if s >= 0.0 { s + 1.0 } else { s.exp() };
                        Some(c)
                    })
                    .collect();
                out.sort_by(by_score);
                Ok(out)
            }
            Err(e) if self.lenient && !crate::api::short_of_memory(&e) => Ok(page
                .into_iter()
                .enumerate()
                .map(|(i, mut c)| {
                    c.score = 1.0 / (i + 1) as f32;
                    c
                })
                .collect()),
            Err(e) => Err(e),
        }
    }

    /// What the model says of each document; `None`: it has no text.
    fn scores(&self, exec: &dyn ShardExec, page: &[Cand], window: usize) -> EsResult<Vec<Option<f32>>> {
        let e = match &self.endpoint {
            Some(Ok(e)) => e,
            Some(Err(e)) => return Err(e.clone()),
            None => {
                return Err(EsError::unsupported(
                    "a [text_similarity_reranker] retriever in this place",
                ))
            }
        };
        if e.task() != inference::RERANK {
            let why = format!(
                "Requested task type [rerank] does not match the inference endpoint's task type [{}]",
                e.task()
            );
            return Err(EsError::new(400, "status_exception", why));
        }
        if let Some(n) = e.top_n().filter(|n| *n < window as u64) {
            return Err(EsError::illegal(format!(
                "Inference endpoint [{}] is configured to return the top [{n}] results, but rank_window_size is [{window}]. Reduce rank_window_size to be less than or equal to the configured top N value.",
                e.id
            )));
        }
        let texts = self.texts(exec, page)?;
        // the texts that are sent, and the documents they are of
        let mut of = Vec::new();
        let mut sent: Vec<&str> = Vec::new();
        for (i, t) in texts.iter().enumerate() {
            let Some(t) = t else { continue };
            match &self.chunks {
                None => {
                    of.push(i);
                    sent.push(t);
                }
                Some((most, cut)) => {
                    for (a, b) in best_chunks(t, cut, &self.text, *most)? {
                        of.push(i);
                        sent.push(&t[a..b]);
                    }
                }
            }
        }
        let mut out = vec![None; page.len()];
        if sent.is_empty() {
            return Ok(out);
        }
        if self.text.is_empty() {
            return Err(not_valid(&["Field [query] cannot be empty".into()]));
        }
        let ranks = inference::rerank(e, &self.text, &sent, None, None, None)?;
        if ranks.len() != sent.len() {
            let why = format!(
                "Expected ranked doc size to be {}, got {}. Is the reranker service using an unreported top N task setting?",
                sent.len(),
                ranks.len()
            );
            return Err(EsError::new(500, "illegal_state_exception", why));
        }
        for r in ranks {
            let best: &mut Option<f32> = &mut out[of[r.index]];
            *best = Some(best.map_or(r.score, |b| b.max(r.score)));
        }
        Ok(out)
    }

    /// The first value the field has in each document.
    fn texts(&self, exec: &dyn ShardExec, page: &[Cand]) -> EsResult<Vec<Option<String>>> {
        if self.field.is_empty() || self.field.contains('*') {
            return Ok(vec![None; page.len()]);
        }
        let fields = json!({"_source": false, "fields": [self.field]});
        let req = SearchReq::parse(&fields, &[])?;
        let mut out = Vec::with_capacity(page.len());
        let mut held = 0;
        for part in page.chunks(100) {
            crate::search::check_time("the texts were still to be read")?;
            for hit in exec.fetch(part, &req, &[crate::search::SortSpec::score()])? {
                let v = hit["fields"].get(&self.field).and_then(|v| v.get(0));
                let t = v.filter(|v| !v.is_null()).map(printed);
                held += t.as_ref().map_or(0, String::len);
                out.push(t);
            }
            crate::memgov::check_room(held, "<inference>")?;
        }
        out.resize(page.len(), None);
        Ok(out)
    }
}

/// The best `most` pieces of a text for a question, by the words they share; the first ones, if none shares any.
fn best_chunks(t: &str, cut: &Chunking, question: &str, most: usize) -> EsResult<Vec<(usize, usize)>> {
    crate::memgov::check_room(4 * t.len(), "<inference>")?;
    let pieces = cut.cut(t)?;
    if pieces.len() <= 1 {
        // (also a text of nothing)
        return Ok(if pieces.is_empty() { vec![(0, t.len())] } else { pieces });
    }
    let words = |t: &str| crate::analysis::standard_words(t);
    // how often the question has each of its words
    let mut asked: crate::btree::BTreeMap<String, u32> = Default::default();
    for w in words(question) {
        *asked.entry(w).or_default() += 1;
    }
    // how many words each piece has, and how often those of the question
    let mut counts: Vec<(u32, HashMap<String, u32>)> = Vec::with_capacity(pieces.len());
    for (a, b) in &pieces {
        crate::util::in_time();
        let all = words(&t[*a..*b]);
        let n = all.len() as u32;
        let mut of = HashMap::new();
        for w in all.into_iter().filter(|w| asked.contains_key(w)) {
            *of.entry(w).or_default() += 1;
        }
        counts.push((n, of));
    }
    let docs = counts.iter().filter(|c| c.0 > 0).count() as u64;
    let total: u64 = counts.iter().map(|c| c.0 as u64).sum();
    let mut scores = vec![0f32; pieces.len()];
    for (w, times) in &asked {
        crate::util::in_time();
        let with = counts.iter().filter(|c| c.1.contains_key(w)).count() as u64;
        if with == 0 {
            continue;
        }
        let sim = crate::text::Bm25::new(1.0, crate::text::idf(with, docs), docs, total);
        for (s, (len, of)) in scores.iter_mut().zip(&counts) {
            if let Some(n) = of.get(w) {
                *s += *times as f32 * sim.score(*n as f32, crate::text::int_to_byte4(*len));
            }
        }
    }
    let mut order: Vec<usize> = (0..pieces.len()).filter(|i| scores[*i] > 0.0).collect();
    if order.is_empty() {
        order = (0..pieces.len()).collect();
    }
    order.sort_by(|a, b| scores[*b].total_cmp(&scores[*a]).then(a.cmp(b)));
    Ok(order.into_iter().take(most).map(|i| pieces[i]).collect())
}

/// The best score first; of equal ones the lower shard and document.
fn by_score(a: &Cand, b: &Cand) -> std::cmp::Ordering {
    let place = |c: &Cand| (c.shard_idx, c.seg, c.row);
    b.score.total_cmp(&a.score).then_with(|| place(a).cmp(&place(b)))
}

impl Normalizer {
    fn apply(self, page: &mut [Cand]) {
        const NONE: f32 = 1e-6;
        match self {
            Normalizer::None => {}
            Normalizer::MinMax => {
                let min = page.iter().map(|c| c.score).fold(f32::INFINITY, f32::min);
                let max = page.iter().map(|c| c.score).fold(f32::NEG_INFINITY, f32::max);
                for c in page {
                    c.score = match max - min < NONE {
                        true => 1.0,
                        false => (c.score - min) / (max - min),
                    };
                }
            }
            Normalizer::L2 => {
                let sum: f64 = page.iter().map(|c| (c.score * c.score) as f64).sum();
                let norm = sum.sqrt() as f32;
                if norm >= NONE {
                    page.iter_mut().for_each(|c| c.score /= norm);
                }
            }
        }
    }
}

/// The documents of all lists, each with the sum of its scores in them.
fn combine(pages: Vec<Vec<Cand>>, parts: &[(f32, Normalizer)]) -> Vec<Cand> {
    let mut at: HashMap<(usize, usize, u32), usize> = HashMap::new();
    let mut out: Vec<Cand> = Vec::new();
    for (mut page, (weight, normalizer)) in pages.into_iter().zip(parts) {
        normalizer.apply(&mut page);
        for mut c in page {
            c.score *= weight;
            match at.entry((c.shard_idx, c.seg, c.row)) {
                std::collections::hash_map::Entry::Occupied(i) => out[*i.get()].score += c.score,
                std::collections::hash_map::Entry::Vacant(v) => {
                    v.insert(out.len());
                    out.push(c);
                }
            }
        }
    }
    out.sort_by(by_score);
    out
}

/// Reciprocal rank fusion. Of equal scores the document that scores higher in the first list both are in comes
/// first, then the one a list has and the other has not, then the lower shard and document.
fn fuse(pages: Vec<Vec<Cand>>, constant: u32, weights: &[f32]) -> Vec<Cand> {
    use std::cmp::Ordering::{self, Equal};
    let mut at: HashMap<(usize, usize, u32), usize> = HashMap::new();
    // the document, its score, and its scores in the lists it is in, by the number of the list
    let mut docs: Vec<(Cand, f32, Vec<(usize, f32)>)> = Vec::new();
    for (list, page) in pages.into_iter().enumerate() {
        crate::util::paced(page.len());
        for (i, c) in page.into_iter().enumerate() {
            let add = weights[list] * (1.0 / (constant as f32 + (i + 1) as f32));
            let own = c.score;
            let n = *at.entry((c.shard_idx, c.seg, c.row)).or_insert_with(|| {
                docs.push((c, 0.0, Vec::new()));
                docs.len() - 1
            });
            docs[n].1 += add;
            docs[n].2.push((list, own));
        }
    }
    docs.sort_by(|(a, x, xs), (b, y, ys)| {
        y.total_cmp(x)
            .then_with(|| {
                crate::util::paced(1);
                // (the first list that has one of them only, or has them apart)
                let pairs = xs.iter().zip(ys).map(|(x, y)| x.0.cmp(&y.0).then(y.1.total_cmp(&x.1)));
                pairs.fold(Equal, Ordering::then).then(ys.len().cmp(&xs.len()))
            })
            .then_with(|| (a.shard_idx, a.seg, a.row).cmp(&(b.shard_idx, b.seg, b.row)))
    });
    docs.into_iter()
        .map(|(mut c, score, _)| {
            c.score = score;
            c
        })
        .collect()
}

/// A search with a retriever over others.
#[cold]
#[inline(never)]
pub fn search(
    exec: &dyn ShardExec,
    req: &SearchReq,
    rank: &Compound,
    pool: &rayon::ThreadPool,
    allow_partial: bool,
) -> EsResult<(J, Vec<Cand>)> {
    if !exec.pins_segments() {
        return Err(EsError::unsupported(
            "a retriever over other retrievers in cluster mode",
        ));
    }
    let mut second = req.clone();
    second.passes.get_or_insert_default();
    let Found { mut page, all } = rank.run(exec, &second, pool, allow_partial)?;
    // (a document that was found has a score)
    page.iter_mut().for_each(|c| c.score = c.score.max(f32::from_bits(1)));
    second.rank = None;
    let mut docs = Q::KnnDocs(Arc::new(crate::vectors::docs_of(exec, &page)?));
    if let Some(name) = &rank.name {
        docs = Q::Named {
            name: name.clone(),
            query: Box::new(docs),
        };
    }
    // the documents out of the window count (with a score of 0) but are not returned
    let counted = req.track_total.is_some() || req.aggs.is_some() || req.highlight.is_some() || req.explain;
    second.query = if counted {
        any_of(vec![
            docs,
            Q::ConstantScore {
                filter: Box::new(all),
                boost: 0.0,
            },
        ])
    } else {
        docs
    };
    if req.from >= page.len() {
        (second.from, second.size) = (0, 0);
    } else {
        second.size = req.size.min(page.len() - req.from);
    }
    let (mut out, cands) = crate::search::search_with(exec, &second, pool, allow_partial)?;
    if matches!(rank.kind, Kind::Random { .. }) {
        let hits = out.pointer_mut("/hits/hits").and_then(|h| h.as_array_mut());
        for (i, (hit, c)) in hits.into_iter().flatten().zip(&cands).enumerate() {
            let Some(o) = hit.as_object_mut() else { continue };
            let mut ranked = Map::new();
            for (k, v) in std::mem::take(o) {
                let score = k == "_score";
                ranked.insert(k, v);
                if score {
                    ranked.insert("_rank".into(), json!(req.from + i + 1));
                }
            }
            let score = ranked.get("_score").cloned().unwrap_or(J::Null);
            ranked.insert(
                "sort".into(),
                json!([score, ((c.shard_idx as i64) << 32) | (c.doc & 0xffff_ffff)]),
            );
            *o = ranked;
        }
    }
    Ok((out, cands))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(row: u32, score: f32) -> Cand {
        Cand {
            keys: vec![],
            shard_idx: 0,
            seg: 0,
            row,
            score,
            doc: row as i64,
        }
    }

    #[test]
    fn ranks_are_fused() {
        // the example of the Elasticsearch documentation: constant 1, lists [1, 2, 3, 4] and [3, 2, 5]
        let lists = vec![
            [1, 2, 3, 4].iter().map(|r| cand(*r, 1.0 / *r as f32)).collect(),
            [3, 2, 5].iter().map(|r| cand(*r, 1.0)).collect(),
        ];
        let got: Vec<(u32, f32)> = fuse(lists.clone(), 1, &[1.0, 1.0])
            .iter()
            .map(|c| (c.row, c.score))
            .collect();
        assert_eq!(
            got,
            [
                (3, 0.25 + 0.5),
                (2, 1.0 / 3.0 + 1.0 / 3.0),
                (1, 0.5),
                (5, 0.25),
                (4, 0.2)
            ]
        );
        let weighted = fuse(lists, 1, &[3.0, 1.0]);
        assert_eq!(weighted[0].row, 1);
        assert_eq!(weighted[0].score, 1.5);
    }

    #[test]
    fn random_scores_are_those_of_java() {
        // `random_reranker` with the seed 7 in Elasticsearch 9.5.7: documents 11 and 0 of a shard
        assert_eq!(random_float(18), 0.73258024);
        assert_eq!(random_float(7), 0.730699);
    }
}
