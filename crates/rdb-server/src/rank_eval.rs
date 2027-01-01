//! `_rank_eval`: how good the order of the hits of searches is, by documents that were rated for them.
use crate::api::{guarded_reading, object_body, ok, Server};
use crate::bodyin::{last, refused, token, At, Body, Cause, Fault};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;

const NAME: &str = "rank_eval";
/// What the parameters of the URL are for: where the searches look.
const PARAMS: [&str; 5] = [
    "ignore_unavailable",
    "allow_no_indices",
    "expand_wildcards",
    "search_type",
    "ignore_throttled",
];

/// One of the searches, with the ratings of its documents by index and id.
struct Rated<'a> {
    id: String,
    search: Option<&'a str>,
    template: Option<String>,
    params: Option<J>,
    ratings: Vec<((String, String), i32)>,
    summary: Vec<String>,
    /// The end of the request in the body.
    end: &'a str,
}

enum Kind {
    Precision { ignore_unlabeled: bool },
    Recall,
    ReciprocalRank,
    Dcg { normalize: bool },
    ExpectedRank { most: i32 },
}

struct Metric {
    kind: Kind,
    /// How many hits are looked at.
    k: i32,
    /// The least rating of a relevant document.
    threshold: i32,
    /// The rating of documents without one.
    unknown: Option<i32>,
}

enum Template<'a> {
    Stored(String),
    Source(&'a str),
}

struct Spec<'a> {
    searches: Vec<Rated<'a>>,
    metric: Metric,
    templates: HashMap<String, Template<'a>>,
}

// ------------------------------------------------------------------ the body

fn inside<'a>(at: &'a str, e: EsError) -> Fault<'a> {
    Fault::Inside((at, e.cause()))
}

/// An object that is whole but says what does not fit together.
fn not_built(name: &str, why: impl Into<String>) -> Cause {
    let why = EsError::illegal(why);
    let what = format!("Failed to build [{name}] after last required field arrived");
    EsError::because(400, "x_content_parse_exception", what, why).cause()
}

fn strings<'a>(b: &Body<'a>, v: &'a str) -> Result<Vec<String>, Fault<'a>> {
    let one = |x: &J| match x {
        J::String(_) | J::Number(_) | J::Bool(_) => Ok(crate::mapping::json_word(x)),
        _ => Err(Fault::Type),
    };
    match b.read::<J>(v).map_err(|e| Fault::Inside((v, e)))? {
        J::Array(a) => a.iter().map(one).collect(),
        x => Ok(vec![one(&x)?]),
    }
}

fn rated<'a>(b: &Body<'a>, text: &'a str) -> Result<Rated<'a>, At<'a>> {
    const NAME: &str = "request";
    let (mut id, mut ratings) = (None, None);
    let (mut search, mut params, mut template, mut summary) = (None, None, None, Vec::new());
    b.each(NAME, text, |k, v| {
        match k {
            "id" => id = Some(b.text(v)?),
            "template_id" => template = Some(b.text(v)?),
            "summary_fields" => summary = strings(b, v)?,
            "request" | "params" if token(v) != "START_OBJECT" => return Err(Fault::Type),
            "request" => search = Some(v),
            "params" => params = Some(b.read::<J>(v).map_err(|e| Fault::Inside((v, e)))?),
            "ratings" => {
                let all = ratings.insert(Vec::new());
                b.objects("rated_document", v, |one| {
                    all.push(rating(b, one)?);
                    Ok(())
                })?;
            }
            _ => return Err(Fault::Unknown),
        }
        Ok(())
    })?;
    b.required(text, &[("id", id.is_some()), ("ratings", ratings.is_some())])?;
    let (id, ratings) = (id.unwrap_or_default(), ratings.unwrap_or_default());
    let wrong = |why: String| (last(text), not_built(NAME, why));
    let with_params = params
        .as_ref()
        .and_then(J::as_object)
        .is_some_and(|p: &Map<String, J>| !p.is_empty());
    if search.is_some() && (with_params || template.is_some()) {
        let why = "Ambiguous rated request: Set both, verbatim test request and test request template parameters.";
        return Err(wrong(why.into()));
    }
    if search.is_none() && !with_params {
        let why = "Need to set at least test request or test request template parameters.";
        return Err(wrong(why.into()));
    }
    if with_params && template.is_none() {
        let why = "If template parameters are supplied need to set id of template to apply them to too.";
        return Err(wrong(why.into()));
    }
    crate::memgov::made(ratings.len() * 96, "<rank_eval>");
    let mut seen = std::collections::HashSet::new();
    for (of, _) in &ratings {
        if !seen.insert(of) {
            let key = json!({"_index": of.0, "_id": of.1});
            return Err(wrong(format!(
                "Found duplicate rated document key [{key}] in evaluation request [{id}]"
            )));
        }
    }
    Ok(Rated {
        id,
        search,
        template,
        params,
        ratings,
        summary,
        end: last(text),
    })
}

fn rating<'a>(b: &Body<'a>, text: &'a str) -> Result<((String, String), i32), At<'a>> {
    let (mut index, mut id, mut n) = (None, None, None);
    b.each("rated_document", text, |k, v| {
        match k {
            "_index" => index = Some(b.text(v)?),
            "_id" => id = Some(b.text(v)?),
            "rating" => n = Some(b.int(v)?),
            _ => return Err(Fault::Unknown),
        }
        Ok(())
    })?;
    let there = [
        ("_index", index.is_some()),
        ("_id", id.is_some()),
        ("rating", n.is_some()),
    ];
    b.required(text, &there)?;
    Ok((
        (index.unwrap_or_default(), id.unwrap_or_default()),
        n.unwrap_or_default(),
    ))
}

fn metric<'a>(b: &Body<'a>, text: &'a str) -> Result<Metric, At<'a>> {
    let pairs: crate::bodyin::Pairs = b.read(text).map_err(|e| (text, e))?;
    let at_pos = |at: &'a str, why: &str| {
        let (line, col) = b.line_col(at);
        let mut e = EsError::parsing(why);
        e.extra = vec![("line".into(), json!(line)), ("col".into(), json!(col))];
        (at, e.cause())
    };
    let mut all = pairs.0.into_iter();
    let Some((name, v)) = all.next() else {
        let why = "Failed to parse object: expecting token of type [FIELD_NAME] but found [END_OBJECT]";
        return Err(at_pos(last(text), why));
    };
    let v = v.get();
    // (the name of its parser)
    let parser = match name.as_str() {
        "mean_reciprocal_rank" => "reciprocal_rank",
        "precision" | "recall" | "dcg" | "expected_reciprocal_rank" => name.as_str(),
        _ => {
            let key = crate::bodyin::key_of(text, v);
            let why = format!("[{}] unknown field [{name}]", b.place(key));
            return Err((key, EsError::new(400, "named_object_not_found_exception", why).cause()));
        }
    };
    let (mut k, mut threshold, mut unknown, mut flag, mut most) = (10, 1, None, false, None);
    b.each(parser, v, |key, x| {
        match (key, parser) {
            ("k", _) => k = b.int(x)?,
            ("relevant_rating_threshold", "precision" | "recall" | "reciprocal_rank") => threshold = b.int(x)?,
            ("ignore_unlabeled", "precision") | ("normalize", "dcg") => flag = b.flag(x)?,
            ("unknown_doc_rating", "dcg" | "expected_reciprocal_rank") => unknown = Some(b.int(x)?),
            ("maximum_relevance", "expected_reciprocal_rank") => most = Some(b.int(x)?),
            _ => return Err(Fault::Unknown),
        }
        Ok(())
    })?;
    let kind = match parser {
        "precision" => Kind::Precision { ignore_unlabeled: flag },
        "recall" => Kind::Recall,
        "dcg" => Kind::Dcg { normalize: flag },
        "expected_reciprocal_rank" => {
            b.required(v, &[("maximum_relevance", most.is_some())])?;
            Kind::ExpectedRank {
                most: most.unwrap_or_default(),
            }
        }
        _ => Kind::ReciprocalRank,
    };
    let counted = matches!(kind, Kind::Precision { .. } | Kind::Recall | Kind::ReciprocalRank);
    if counted && threshold < 0 {
        let why = "Relevant rating threshold for precision must be positive integer.";
        return Err((last(v), not_built(parser, why)));
    }
    if counted && k <= 0 {
        return Err((last(v), not_built(parser, "Window size k must be positive.")));
    }
    if let Some((_, next)) = all.next() {
        let why = "Failed to parse object: expecting token of type [END_OBJECT] but found [FIELD_NAME]";
        return Err(at_pos(crate::bodyin::key_of(text, next.get()), why));
    }
    Ok(Metric {
        kind,
        k,
        threshold,
        unknown,
    })
}

fn template<'a>(b: &Body<'a>, text: &'a str) -> Result<(String, Template<'a>), At<'a>> {
    const NAME: &str = "script_with_id";
    let (mut id, mut of) = (None, None);
    b.each(NAME, text, |k, v| {
        match k {
            "id" => id = Some(b.text(v)?),
            "template" if token(v) != "START_OBJECT" => return Err(Fault::Type),
            "template" => of = Some(script(b, v).map_err(Fault::Inside)?),
            _ => return Err(Fault::Unknown),
        }
        Ok(())
    })?;
    b.required(text, &[("id", id.is_some())])?;
    b.required(text, &[("template", of.is_some())])?;
    of.map(|t| (id.unwrap_or_default(), t))
        .ok_or_else(|| (text, EsError::illegal("Required [template]").cause()))
}

fn script<'a>(b: &Body<'a>, text: &'a str) -> Result<Template<'a>, At<'a>> {
    let mut of = None;
    b.each("script", text, |k, v| {
        match k {
            "id" => of = Some(Template::Stored(b.text(v)?)),
            "source" | "inline" => match token(v) {
                "VALUE_STRING" | "START_OBJECT" => of = Some(Template::Source(v)),
                _ => return Err(Fault::Type),
            },
            "lang" => {
                let lang = b.text(v)?;
                if lang != "mustache" {
                    let why = format!("templates of _rank_eval in [{lang}]");
                    return Err(inside(v, EsError::unsupported(why)));
                }
            }
            // (the parameters are those of the searches)
            "params" | "options" if token(v) == "START_OBJECT" => {}
            "params" | "options" => return Err(Fault::Type),
            _ => return Err(Fault::Unknown),
        }
        Ok(())
    })?;
    of.ok_or_else(|| {
        let why = "must specify either [source] for an inline script or [id] for a stored script";
        (last(text), EsError::illegal(why).cause())
    })
}

fn spec<'a>(b: &Body<'a>) -> Result<Spec<'a>, Cause> {
    let text = b.0.trim_matches(|c: char| c.is_ascii_whitespace());
    let mut searches: Option<Vec<Rated>> = None;
    let (mut by, mut templates, mut few) = (None, HashMap::new(), None);
    b.each(NAME, text, |k, v| {
        match k {
            "requests" => {
                let all = searches.insert(Vec::new());
                b.objects("request", v, |one| {
                    all.push(rated(b, one)?);
                    Ok(())
                })?;
            }
            "metric" if token(v) != "START_OBJECT" => return Err(Fault::Type),
            "metric" => by = Some(metric(b, v).map_err(Fault::Inside)?),
            "templates" => b.objects("script_with_id", v, |one| {
                let (id, t) = template(b, one)?;
                templates.insert(id, t);
                Ok(())
            })?,
            "max_concurrent_searches" => {
                if b.int(v)? < 1 {
                    let why = "maxConcurrentSearchRequests must be positive";
                    few = Some(why);
                }
            }
            _ => return Err(Fault::Unknown),
        }
        Ok(())
    })
    .map_err(|e| e.1)?;
    if let Some(why) = few {
        return Err(EsError::illegal(why).cause());
    }
    let there = [("requests", searches.is_some()), ("metric", by.is_some())];
    b.required(text, &there).map_err(|e| e.1)?;
    let missing = || EsError::illegal("Required [metric]").cause();
    let searches = searches.unwrap_or_default();
    if searches.is_empty() {
        let why = "Cannot evaluate ranking if no search requests with rated results are provided. Seen: []";
        return Err(not_built(NAME, why));
    }
    if let Some(r) = searches.iter().find(|r| r.search.is_none() && templates.is_empty()) {
        let why = format!(
            "Cannot evaluate ranking if neither template nor evaluation request is provided. Seen for request id: {}",
            r.id
        );
        let why = EsError::new(400, "illegal_state_exception", why);
        let what = format!("Failed to build [{NAME}] after last required field arrived");
        return Err(EsError::because(400, "x_content_parse_exception", what, why).cause());
    }
    Ok(Spec {
        searches,
        metric: by.ok_or_else(missing)?,
        templates,
    })
}

// ------------------------------------------------------------------ the searches

/// Refuses what a rated search may not ask for, and has it give the hits that are looked at.
fn prepared(mut search: J, metric: &Metric, summary: &[String]) -> EsResult<J> {
    if search.is_null() {
        search = json!({});
    }
    let Some(o) = search.as_object_mut() else {
        return Err(EsError::parsing(format!(
            "Expected [START_OBJECT] but found [{}]",
            crate::vectors::token_name(&search)
        )));
    };
    let on = |k: &str| o.get(k) == Some(&J::Bool(true)) || o.get(k).is_some_and(|v| v == "true");
    let refused = [
        (o.contains_key("suggest"), "not contain a suggest section."),
        (
            o.contains_key("aggs") || o.contains_key("aggregations"),
            "not contain aggregations.",
        ),
        (o.contains_key("highlight"), "not contain a highlighter section."),
        (on("explain"), "not use explain."),
        (on("profile"), "not use profile."),
    ];
    if let Some((_, why)) = refused.iter().find(|r| r.0) {
        return Err(EsError::illegal(format!("Query in rated requests should {why}")));
    }
    if let Some(size) = o.get("size").and_then(J::as_i64).filter(|n| *n < 0) {
        return Err(EsError::illegal(format!(
            "[size] parameter cannot be negative, found [{size}]"
        )));
    }
    o.insert("size".into(), metric.k.into());
    let source = match summary {
        [] => J::Bool(false),
        some => json!({ "includes": some }),
    };
    o.insert("_source".into(), source);
    Ok(search)
}

/// Whether the error `e` of a search is about its text: then it is one of the whole request.
fn of_text(e: &EsError) -> bool {
    matches!(
        e.typ.as_str(),
        "parsing_exception"
            | "x_content_parse_exception"
            | "parse_exception"
            | "illegal_argument_exception"
            | "named_object_not_found_exception"
            | "action_request_validation_exception"
    ) || EsError::unsupported("").typ == e.typ
}

fn number(n: f64) -> J {
    match (n.is_nan(), n.is_infinite()) {
        (true, _) => "NaN".into(),
        (_, true) if n > 0.0 => "Infinity".into(),
        (_, true) => "-Infinity".into(),
        _ => n.into(),
    }
}

/// The discounted gain of ratings in this order; an unrated document takes a place.
fn gain(ratings: impl Iterator<Item = Option<i32>>) -> f64 {
    let mut sum = 0.0;
    for (at, rating) in ratings.enumerate() {
        if let Some(r) = rating {
            sum += (2f64.powf(r as f64) - 1.0) / (at as f64 + 2.0).log2();
        }
    }
    sum
}

impl Metric {
    /// The score of the ratings of the hits, `rated` being all that there are for the search, and the details of it.
    fn score(&self, hits: &[Option<i32>], rated: &[((String, String), i32)]) -> (f64, J) {
        let relevant = |r: &i32| *r >= self.threshold;
        let found = hits.iter().flatten().filter(|r| relevant(r)).count();
        let unrated = hits.iter().filter(|r| r.is_none()).count();
        let share = |of: usize| if of == 0 { 0.0 } else { found as f64 / of as f64 };
        match self.kind {
            Kind::Precision { ignore_unlabeled } => {
                let of = hits.len() - if ignore_unlabeled { unrated } else { 0 };
                let details = json!({"relevant_docs_retrieved": found, "docs_retrieved": of});
                (share(of), json!({ "precision": details }))
            }
            Kind::Recall => {
                let of = rated.iter().filter(|r| relevant(&r.1)).count();
                let details = json!({"relevant_docs_retrieved": found, "relevant_docs": of});
                (share(of), json!({ "recall": details }))
            }
            Kind::ReciprocalRank => {
                let first = hits.iter().position(|r| r.as_ref().is_some_and(relevant));
                let at = first.map_or(-1, |n| n as i64 + 1);
                let score = if at > 0 { 1.0 / at as f64 } else { 0.0 };
                (score, json!({"mean_reciprocal_rank": {"first_relevant": at}}))
            }
            Kind::Dcg { normalize } => {
                let dcg = gain(hits.iter().map(|r| r.or(self.unknown)));
                let mut details = Map::new();
                details.insert("dcg".into(), number(dcg));
                let mut score = dcg;
                if normalize {
                    let mut best: Vec<i32> = rated.iter().map(|r| r.1).collect();
                    best.sort_unstable_by(|a, b| b.cmp(a));
                    let ideal = gain(best.into_iter().take(hits.len()).map(Some));
                    score = if ideal == 0.0 { 0.0 } else { dcg / ideal };
                    if ideal != 0.0 {
                        details.insert("ideal_dcg".into(), number(ideal));
                        details.insert("normalized_dcg".into(), number(score));
                    }
                }
                details.insert("unrated_docs".into(), unrated.into());
                (score, json!({ "dcg": details }))
            }
            Kind::ExpectedRank { most } => {
                let (mut left, mut score) = (1.0, 0.0);
                for (at, rating) in hits.iter().enumerate() {
                    if let Some(r) = rating.or(self.unknown) {
                        let stops = (2f64.powf(r as f64) - 1.0) / 2f64.powf(most as f64);
                        score += stops * left / (at as f64 + 1.0);
                        left *= 1.0 - stops;
                    }
                }
                let details = json!({ "unrated_docs": unrated });
                (score, json!({ "expected_reciprocal_rank": details }))
            }
        }
    }
}

/// The body of a rated search, which errors of it are about, and the search to run.
fn search_of(srv: &Server, s: &Spec, r: &Rated) -> EsResult<(Vec<u8>, J)> {
    let sub = |body: Vec<u8>| Request {
        method: "POST".into(),
        path: String::new(),
        query: vec![],
        headers: vec![],
        body,
    };
    let text = match (r.search, &r.template) {
        (Some(text), _) => text.as_bytes().to_vec(),
        (None, id) => {
            let t = id.as_ref().and_then(|id| s.templates.get(id)).ok_or_else(|| {
                EsError::illegal(format!(
                    "there is no template [{}] in the request",
                    id.as_deref().unwrap_or("")
                ))
            })?;
            let source: J = match t {
                Template::Stored(id) => crate::mustache::stored(srv, id)?,
                Template::Source(text) => {
                    crate::jsonin::from_str(text).map_err(|e| EsError::x_content(e.to_string()))?
                }
            };
            let none = J::Object(Map::new());
            let params = r.params.as_ref().unwrap_or(&none);
            let text = crate::mustache::text_of_source(&source);
            let text = crate::mustache::render(&text, params)?;
            if text.trim().is_empty() {
                // (told as of a body of spaces)
                object_body(&sub(b" ".to_vec()))?;
            }
            text.into_bytes()
        }
    };
    let sub = sub(text);
    let search = object_body(&sub)?;
    let text = sub.body;
    match prepared(search, &s.metric, &r.summary) {
        Ok(search) => Ok((text, search)),
        Err(mut e) => {
            e.place(&text);
            Err(e)
        }
    }
}

/// The error `e` of the search `text`, which is a part of the body `b`, as one of the whole request.
fn of_request(b: &Body, text: &str, mut e: EsError) -> EsError {
    // (the places are those in the whole body)
    let at = (text.as_ptr() as usize - b.0.as_ptr() as usize).min(b.0.len());
    let blank = |c: &u8| if *c == b'\n' { b'\n' } else { b' ' };
    let mut whole: Vec<u8> = b.0.as_bytes()[..at].iter().map(blank).collect();
    whole.extend_from_slice(text.as_bytes());
    e.place(&whole);
    let pos = e.pos().unwrap_or_else(|| b.place(last(text)));
    let mut cause = e.cause();
    for (parser, field) in [("request", "request"), (NAME, "requests")] {
        let mut outer = EsError::x_content(format!("[{pos}] [{parser}] failed to parse field [{field}]"));
        outer.extra.push(("caused_by".into(), cause.into()));
        cause = outer.cause();
    }
    let status = e.status;
    let mut out = refused(cause);
    out.status = status;
    out
}

fn evaluate(srv: &Server, req: &Request, index: Option<&str>, b: &Body, s: &Spec) -> EsResult<J> {
    for t in s.templates.values() {
        match t {
            Template::Stored(id) => drop(crate::mustache::stored(srv, id)?),
            Template::Source(text) => {
                let source: J = crate::jsonin::from_str(text).map_err(|e| EsError::x_content(e.to_string()))?;
                crate::mustache::check_inline(&crate::mustache::text_of_source(&source))?;
            }
        }
    }
    let mut query: Vec<(String, String)> = Vec::new();
    for k in PARAMS {
        if let Some(v) = req.param(k) {
            query.push((k.to_string(), v.to_string()));
        }
    }
    if s.metric.k < 0 {
        let why = format!("[size] parameter cannot be negative, found [{}]", s.metric.k);
        return Err(EsError::illegal(why));
    }
    // (what is wrong with the text of a later search is told before the first one runs)
    let in_body = |r: &Rated, e: EsError| match r.search {
        Some(text) => of_request(b, text, e),
        None => e,
    };
    for r in &s.searches {
        search_of(srv, s, r).map_err(|e| {
            // (these are found after the body was read)
            if r.search.is_some() && e.reason.starts_with("Query in rated requests") {
                let cause = b.within(NAME, "requests", r.end, not_built("request", e.reason));
                return refused(cause);
            }
            in_body(r, e)
        })?;
    }
    // (of two with one id the later one is told)
    let mut all: crate::btree::BTreeMap<String, Result<(f64, J), J>> = Default::default();
    for r in &s.searches {
        crate::memgov::check_search("<rank_eval>")?;
        let (text, search) = search_of(srv, s, r)?;
        let sub = Request {
            method: "POST".into(),
            path: String::new(),
            query: query.clone(),
            headers: vec![],
            body: crate::util_fmt::to_vec(&search),
        };
        drop(search);
        let out = match srv.search_within(&sub, index) {
            Ok(out) => out,
            Err(mut e) if of_text(&e) => {
                if r.search.is_none() {
                    e.place(&text);
                }
                return Err(in_body(r, e));
            }
            Err(mut e) => {
                e.place(&sub.body);
                let mut v = e.to_json();
                if let Some(o) = v.as_object_mut() {
                    o.remove("status");
                }
                crate::memgov::made(crate::util::json_heap(&v), "<rank_eval>");
                all.insert(r.id.clone(), Err(v));
                continue;
            }
        };
        let mut out: J = crate::jsonin::from_slice(&out.body).map_err(|e| EsError::x_content(e.to_string()))?;
        let hits = match out["hits"]["hits"].take() {
            J::Array(a) => a,
            _ => Vec::new(),
        };
        let ratings: HashMap<(&str, &str), i32> = r
            .ratings
            .iter()
            .map(|((index, id), n)| ((index.as_str(), id.as_str()), *n))
            .collect();
        let of = |h: &J| {
            let key = (h["_index"].as_str().unwrap_or(""), h["_id"].as_str().unwrap_or(""));
            ratings.get(&key).copied()
        };
        let rated: Vec<Option<i32>> = hits.iter().map(of).collect();
        let (score, details) = s.metric.score(&rated, &r.ratings);
        let unrated = hits.iter().zip(&rated).filter(|(_, r)| r.is_none());
        let unrated: Vec<J> = unrated
            .map(|(h, _)| json!({"_index": h["_index"], "_id": h["_id"]}))
            .collect();
        let hits: Vec<J> = hits
            .into_iter()
            .zip(rated)
            .map(|(h, r)| crate::util::object([("hit", h), ("rating", json!(r))]))
            .collect();
        let told = crate::util::object([
            ("metric_score", number(score)),
            ("unrated_docs", unrated.into()),
            ("hits", hits.into()),
            ("metric_details", details),
        ]);
        // (the answers are kept until the last one)
        crate::memgov::made(crate::util::json_heap(&told), "<rank_eval>");
        all.insert(r.id.clone(), Ok((score, told)));
    }
    let (mut details, mut failures, mut scores) = (Map::new(), Map::new(), Vec::new());
    for (id, r) in all {
        match r {
            Ok((score, told)) => {
                scores.push(score);
                details.insert(id, told);
            }
            Err(e) => {
                failures.insert(id, e);
            }
        }
    }
    let score = scores.iter().sum::<f64>() / scores.len() as f64;
    Ok(crate::util::object([
        ("metric_score", number(score)),
        ("details", details.into()),
        ("failures", failures.into()),
    ]))
}

/// `GET|POST [/{index}]/_rank_eval`.
pub(crate) fn route(srv: &Server, req: &Request, index: Option<&str>) -> EsResult<Response> {
    crate::synsets::known_params(req, &PARAMS)?;
    if let Some(t) = req.param("search_type") {
        if !matches!(t, "query_then_fetch" | "dfs_query_then_fetch") {
            return Err(EsError::illegal(format!("No search type for [{t}]")));
        }
    }
    if req.body.is_empty() {
        let why = "request body or source parameter is required";
        return Err(EsError::new(400, "parse_exception", why));
    }
    let r = guarded_reading(|| {
        let text = String::from_utf8_lossy(&req.body);
        let b = Body(&text);
        let s = spec(&b).map_err(refused)?;
        evaluate(srv, req, index, &b, &s)
    })?;
    ok(r)
}
