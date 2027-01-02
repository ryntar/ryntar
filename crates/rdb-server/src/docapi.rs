//! Document and query utility APIs built on the core ones: `_mget`, `_explain`, `_validate/query`,
//! `_field_caps`, `_terms_enum`, `_termvectors`. Everything that reads data goes through the server's own
//! routing (`Server::call`), so in a cluster a request reaches the nodes that hold the shards.
use crate::api::{body_json, ok, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::mapping::FType;
use serde_json::{json, Map, Value as J};

fn bad_method(req: &Request) -> EsError {
    EsError::new(
        405,
        "illegal_argument_exception",
        format!(
            "Incorrect HTTP method for uri [{}] and method [{}], allowed: [GET, POST]",
            req.path, req.method
        ),
    )
}

/// The `_source` of an entry of `_mget`, as a search would have it: it has a reader of its own in Elasticsearch, which
/// takes `"true"` as true.
fn source_of_mget(s: &J) -> EsResult<J> {
    Ok(match s {
        J::String(t) if t == "true" || t == "false" => J::Bool(t == "true"),
        J::Object(m) => {
            let mut out = serde_json::Map::new();
            for (k, v) in m {
                let list: Vec<&J> = match (k.as_str(), v) {
                    ("exclude_vectors", _) => {
                        out.insert(k.clone(), v.clone());
                        continue;
                    }
                    ("includes" | "include" | "excludes" | "exclude", J::String(_)) => vec![v],
                    ("includes" | "include" | "excludes" | "exclude", J::Array(a)) => {
                        // (what is no text is passed over, and the list still leaves the rest out)
                        static NOTHING: J = J::String(String::new());
                        let texts: Vec<&J> = a.iter().filter(|x| x.is_string()).collect();
                        match texts.is_empty() && !a.is_empty() {
                            true => vec![&NOTHING],
                            false => texts,
                        }
                    }
                    ("includes" | "include" | "excludes" | "exclude", _) => {
                        return Err(EsError::new(
                            400,
                            "parse_exception",
                            "unexpected token while parsing source settings",
                        ))
                    }
                    _ => return Err(EsError::illegal("Expected text but found FIELD_NAME")),
                };
                out.insert(k.clone(), json!(list));
            }
            J::Object(out)
        }
        _ => {
            crate::search::parse_source(Some(s))?;
            s.clone()
        }
    })
}

/// `_source` selection of one `_mget` entry as URL parameters of a document GET.
fn source_params(spec: Option<&J>, req: &Request) -> EsResult<Vec<(String, String)>> {
    let mut out = Vec::new();
    let spec = spec.filter(|s| !s.is_null());
    match spec {
        None => {
            for k in [
                "_source",
                "_source_includes",
                "_source_excludes",
                "_source_exclude_vectors",
            ] {
                if let Some(v) = req.param(k) {
                    out.push((k.to_string(), v.to_string()));
                }
            }
        }
        Some(s) => out.push((crate::api::SOURCE_GIVEN.into(), source_of_mget(s)?.to_string())),
    }
    if spec.is_none() {
        if let Some(v) = req.param("stored_fields") {
            out.push(("stored_fields".into(), v.to_string()));
        }
    }
    for k in ["realtime", "routing", "preference"] {
        if let Some(v) = req.param(k) {
            out.push((k.to_string(), v.to_string()));
        }
    }
    Ok(out)
}

/// A document `_mget` asks for: its index, its id, and the entry when it is an object.
struct MgetEntry<'a> {
    index: std::borrow::Cow<'a, str>,
    id: std::borrow::Cow<'a, str>,
    given: Option<&'a Map<String, J>>,
}

/// A text, a number or a list of them as a parameter of the URL.
fn listed(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Array(a) => a.iter().map(listed).collect::<Vec<_>>().join(","),
        v => v.to_string(),
    }
}

/// What the JSON parser of Elasticsearch calls the beginning of a value.
pub(crate) fn token_name(v: &J) -> &'static str {
    match v {
        J::Object(_) => "START_OBJECT",
        J::String(_) => "VALUE_STRING",
        J::Number(_) => "VALUE_NUMBER",
        J::Bool(_) => "VALUE_BOOLEAN",
        J::Null => "VALUE_NULL",
        J::Array(_) => "START_ARRAY",
    }
}

/// The documents of a body of `_mget`, checked as Elasticsearch checks them.
fn mget_entries<'a>(body: &'a J, default_index: Option<&'a str>) -> EsResult<Vec<MgetEntry<'a>>> {
    use std::borrow::Cow;
    let scalar = |v: &'a J| match v {
        J::String(s) => Some(Cow::Borrowed(s.as_str())),
        J::Number(_) | J::Bool(_) => Some(Cow::Owned(v.to_string())),
        _ => None,
    };
    let kind = token_name;
    let mut entries = Vec::new();
    let mut problems = Vec::new();
    let mut place = 0;
    for (key, list) in body.as_object().into_iter().flatten() {
        let J::Array(list) = list else {
            let found = kind(list);
            return Err(EsError::parsing(format!(
                "unexpected token [{found}], expected [FIELD_NAME] or [START_ARRAY]"
            )));
        };
        if !matches!(key.as_str(), "docs" | "ids") {
            return Err(EsError::parsing(format!(
                "unknown key [{key}] for a START_ARRAY, expected [docs] or [ids]"
            )));
        }
        for d in list {
            crate::util::in_time();
            crate::memgov::made(std::mem::size_of::<MgetEntry<'_>>(), "<mget>");
            let (index, id, given) = if key == "ids" {
                let id = scalar(d);
                if id.is_none() {
                    return Err(EsError::illegal("ids array element should only contain ids"));
                }
                (None, id, None)
            } else {
                let J::Object(o) = d else {
                    return Err(EsError::illegal("docs array element should include an object"));
                };
                for (k, v) in o {
                    match k.as_str() {
                        "_index" | "_id" | "routing" | "stored_fields" | "version" | "version_type" => {}
                        "_source" if matches!(v, J::Number(_)) => {
                            let found = kind(v);
                            let why = format!("illegal type for _source: [{found}]");
                            return Err(EsError::new(400, "parse_exception", why));
                        }
                        "_source" => {}
                        "fields" => {
                            return Err(EsError::parsing(
                                "Unsupported field [fields] used, expected [stored_fields] instead",
                            ))
                        }
                        _ => {
                            let why = format!("failed to parse multi get request. unknown field [{k}]");
                            return Err(EsError::new(400, "parse_exception", why));
                        }
                    }
                }
                (o.get("_index").and_then(scalar), o.get("_id").and_then(scalar), Some(o))
            };
            let at = place;
            place += 1;
            match (index.or(default_index.map(Cow::Borrowed)), id) {
                (Some(index), Some(id)) => entries.push(MgetEntry { index, id, given }),
                (index, id) => {
                    for (what, missing) in [("index", index.is_none()), ("id", id.is_none())] {
                        if missing && problems.len() < 100 {
                            problems.push(format!("{what} is missing for doc {at}"));
                        }
                    }
                }
            }
        }
    }
    if entries.is_empty() && problems.is_empty() {
        problems.push("no documents to get".to_string());
    }
    if !problems.is_empty() {
        let mut why = String::from("Validation Failed: ");
        for (i, p) in problems.iter().enumerate() {
            why.push_str(&format!("{}: {p};", i + 1));
        }
        return Err(EsError::new(400, "action_request_validation_exception", why));
    }
    Ok(entries)
}

/// `GET|POST /_mget`, `/{index}/_mget`.
pub fn mget(srv: &Server, req: &Request, default_index: Option<&str>) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    if req.body.is_empty() {
        return Err(EsError::new(
            400,
            "parse_exception",
            "request body or source parameter is required",
        ));
    }
    let body = body_json(req)?;
    let entries = mget_entries(&body, default_index)?;
    let mut docs = Vec::with_capacity(entries.len());
    // the bytes of the documents so far, and of the largest: all of them are written once more as the answer, and one
    // is there as an answer of its own, as a value and as its text while it is read
    let (mut held, mut largest) = (0usize, 0usize);
    let params_of = |given: Option<&Map<String, J>>| -> EsResult<Vec<(String, String)>> {
        let mut params = source_params(given.and_then(|g| g.get("_source")), req)?;
        for (key, param) in [
            ("routing", "routing"),
            ("stored_fields", "stored_fields"),
            ("version", "version"),
            ("version_type", "version_type"),
        ] {
            if let Some(v) = given.and_then(|g| g.get(key)).filter(|v| !v.is_null()) {
                params.retain(|(k, _)| k != param);
                params.push((param.to_string(), listed(v)));
            }
        }
        Ok(params)
    };
    let what = |i: usize| {
        let e: &MgetEntry = entries.get(i)?;
        let params = params_of(e.given).ok()?;
        let routing = params.into_iter().find(|(k, _)| k == "routing").map(|x| x.1);
        Some((e.index.to_string(), e.id.to_string(), routing))
    };
    let node = srv.node.get().filter(|_| req.param("realtime") != Some("false"));
    let mut together = node.map(|n| crate::cluster::Together::new(n, entries.len()));
    for (i, MgetEntry { index, id, given }) in entries.iter().enumerate() {
        crate::util::in_time();
        crate::memgov::check_room(held.saturating_add(largest.saturating_mul(3)), "<mget>")?;
        if let Some(t) = &mut together {
            t.reach(i, &what);
        }
        let path = format!(
            "/{}/_doc/{}",
            crate::util::url_encode(index),
            crate::util::url_encode(id)
        );
        let params = params_of(*given)?;
        let whole = !params.iter().any(|(k, _)| k.starts_with("_source"));
        let (status, body, v) = srv.call_text("GET", &path, params, &J::Null);
        held = held.saturating_add(body.len());
        largest = largest.max(body.len());
        docs.push(match (status, v) {
            (200 | 404, mut v) if v.get("found").is_some() => {
                // (a whole `_source` goes out as the stored text, not as a response string)
                if let Some(s) = v.get_mut("_source").filter(|_| whole) {
                    if let Some(text) = crate::error::value_text(&body, "_source") {
                        *s = crate::util::raw_json(text);
                    }
                }
                v
            }
            _ if id.is_empty() => {
                let e = json!({"type": "illegal_argument_exception", "reason": "Ids can't be empty"});
                let mut whole = e.clone();
                whole["root_cause"] = json!([e]);
                json!({"_index": index, "_id": id, "error": whole})
            }
            (_, v) => {
                let mut e = v.get("error").cloned().unwrap_or(v);
                if status == 403 {
                    // (the action is that of the whole request)
                    let texts = [e.pointer("/reason"), e.pointer("/root_cause/0/reason")].map(|t| t.cloned());
                    for (at, t) in ["/reason", "/root_cause/0/reason"].iter().zip(texts) {
                        if let (Some(to), Some(t)) = (e.pointer_mut(at), t.as_ref().and_then(|t| t.as_str())) {
                            *to = json!(t.replacen("[indices:data/read/get]", "[indices:data/read/mget[shard]]", 1));
                        }
                    }
                }
                json!({"_index": index, "_id": id, "error": e})
            }
        });
    }
    ok(crate::util::object([("docs", docs.into())]))
}

/// Refuses a body with something beside `query`, as `_explain` and `_validate/query` do.
fn only_a_query(body: &J) -> EsResult<()> {
    match body.as_object().and_then(|o| o.keys().find(|k| *k != "query")) {
        Some(k) => Err(EsError::parsing(format!("request does not support [{k}]"))),
        None => Ok(()),
    }
}

/// `GET|POST /{index}/_explain/{id}`: how (and whether) one document matches a query.
pub fn explain(srv: &Server, req: &Request, index: &str, id: &str) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let body = srv.search_body(req)?;
    only_a_query(&body_json(req)?)?;
    srv.cat().resolve(index, false)?;
    // (the shard of the document is found by its routing)
    let place: Vec<(String, String)> = ["routing", "preference", "realtime"]
        .iter()
        .filter_map(|k| Some((k.to_string(), req.param(k)?.to_string())))
        .collect();
    let query = body.get("query").cloned().ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: query is missing;",
        )
    })?;
    let _usage = crate::usage::search();
    let (status, doc) = srv.call(
        "GET",
        &format!(
            "/{}/_doc/{}",
            crate::util::url_encode(index),
            crate::util::url_encode(id)
        ),
        // (a write that no search sees yet is not there for this one; only its index is asked for)
        [("realtime", "false"), ("_source", "false")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .chain(place.iter().filter(|(k, _)| k != "realtime").cloned())
            .collect(),
        &J::Null,
    );
    if status == 404 && doc.get("found").is_some() {
        return Ok(Response::json(
            404,
            crate::util_fmt::to_vec(&json!({"_index": doc["_index"], "_id": id, "matched": false})),
        ));
    }
    if status >= 400 {
        return Err(error_of(status, &doc));
    }
    // the query runs as given (its scores are the explained ones); the document is singled out afterwards
    // (another index of the alias, or another shard, may have a document with the same id)
    let mut place = place;
    if doc["_index"] == index && !place.iter().any(|(k, _)| k == "routing") {
        place.push(("routing".into(), id.into()));
    }
    let only = json!({"bool": {"filter": [{"ids": {"values": [id]}}, {"term": {"_index": doc["_index"]}}]}});
    let search = json!({
        "query": query, "post_filter": only, "size": 1, "explain": true, "_source": false
    });
    let (status, r) = srv.call(
        "POST",
        &format!("/{}/_search", crate::util::url_encode(index)),
        place.into_iter().filter(|(k, _)| k != "realtime").collect(),
        &search,
    );
    if status >= 400 {
        return Err(error_of(status, &r));
    }
    let r = crate::join::whole(r)?;
    let hit = r["hits"]["hits"].get(0);
    let explanation = match hit {
        Some(h) => h["_explanation"].clone(),
        None => json!({"value": 0.0, "description": "no matching term", "details": []}),
    };
    ok(json!({"_index": doc["_index"], "_id": id, "matched": hit.is_some(), "explanation": explanation}))
}

/// An error response of an internal call as an error value.
pub fn error_of(status: u16, v: &J) -> EsError {
    let e = &v["error"];
    let cause = e["root_cause"].get(0).unwrap_or(e);
    let mut out = EsError::new(
        status,
        cause["type"].as_str().or(e["type"].as_str()).unwrap_or("exception"),
        cause["reason"]
            .as_str()
            .or(e["reason"].as_str())
            .unwrap_or("request failed")
            .to_string(),
    );
    if out.typ == "routing_missing_exception" {
        out.extra.push(("index".into(), cause["index"].clone()));
    }
    out
}

/// `GET|POST /_validate/query`, `/{index}/_validate/query`.
pub fn validate(srv: &Server, req: &Request, index: Option<&str>) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    // (nothing is searched)
    let _usage = crate::usage::apart();
    let explain = req.flag("explain") || req.flag("rewrite");
    let names: Vec<String> = srv
        .cat()
        .resolve(index.unwrap_or("_all"), true)?
        .iter()
        .map(|i| i.name.clone())
        .collect();
    // (a query that cannot be read is answered without shards)
    let unread = |e: EsError| -> EsResult<Response> {
        let mut out = json!({"valid": false});
        if explain {
            out["error"] = J::String(format!("{}: {}", e.typ, e.reason));
        }
        ok(out)
    };
    let body = match srv.search_body(req) {
        Ok(b) => b,
        Err(e) => return unread(e),
    };
    if let Err(e) = body_json(req).and_then(|b| only_a_query(&b)) {
        return unread(e);
    }
    let query = match body.get("query") {
        None => json!({"match_all": {}}),
        Some(q) if !q.is_object() => return unread(EsError::parsing("query malformed, must start with start_object")),
        Some(q) => q.clone(),
    };
    // (parsed as a search parses it: with what other documents give it)
    let mut whole = json!({"query": query.clone()});
    let within = index.unwrap_or("_all");
    match crate::join::with_inner(|| crate::rewrite::rewrite(srv, &mut whole, Some(within))).0 {
        Err(e) if e.status == 400 => return unread(e),
        done => done.map(drop)?,
    }
    let parsed = match crate::query::parse(&whole["query"]) {
        Ok(q) => q,
        Err(e) => return unread(e),
    };
    // values are checked against the mappings by running the query for no hits
    let path = match index {
        Some(i) => format!("/{}/_search", crate::util::url_encode(i)),
        None => "/_search".to_string(),
    };
    let of_indices = |k: &str| matches!(k, "ignore_unavailable" | "allow_no_indices" | "expand_wildcards");
    let options = req.query.iter().filter(|q| of_indices(&q.0)).cloned().collect();
    let (status, r) = srv.call(
        "POST",
        &path,
        options,
        &json!({"query": query, "size": 0, "track_total_hits": false}),
    );
    // what is wrong with the query, by index: one of several may map its field as another type
    let mut wrong: Vec<(Option<String>, String)> = Vec::new();
    if status == 400 {
        let e = error_of(status, &r);
        wrong.push((None, format!("{}: {}", e.typ, e.reason)));
    } else if status >= 400 {
        return Err(error_of(status, &r));
    }
    for f in r["_shards"]["failures"].as_array().into_iter().flatten() {
        let (e, index) = (&f["reason"], f["index"].as_str().map(String::from));
        let why = format!(
            "{}: {}",
            e["type"].as_str().unwrap_or(""),
            e["reason"].as_str().unwrap_or("")
        );
        wrong.push((index, why));
    }
    let shards = names.len().max(1);
    let mut out = json!({
        "_shards": {"total": shards, "successful": shards, "failed": 0}, "valid": wrong.is_empty(),
    });
    if explain {
        let text = crate::hitfields::describe(&parsed);
        // (without an index an error is reported once)
        let all = ["_all".to_string()];
        let names = if names.is_empty() && !wrong.is_empty() {
            &all[..]
        } else {
            &names[..]
        };
        let each = |n: &String| {
            let mine = wrong.iter().find(|(i, _)| i.as_ref().is_none_or(|i| i == n));
            match mine {
                Some((_, why)) => json!({"index": n, "valid": false, "error": why}),
                None => json!({"index": n, "valid": true, "explanation": text}),
            }
        };
        out["explanations"] = J::Array(names.iter().map(each).collect());
    }
    ok(out)
}

/// The type a field reports in field capabilities, and whether it can be searched and aggregated.
fn caps_of(f: &crate::mapping::FieldDef) -> (&'static str, bool, bool) {
    // declared names are a closed set, so they can be reported as static strings
    let declared = match f.declared.as_deref() {
        Some("scaled_float") => Some("scaled_float"),
        Some("date_nanos") => Some("date_nanos"),
        // (told by the family of types they are of)
        Some("wildcard" | "constant_keyword") => Some("keyword"),
        Some("unsigned_long") => Some("unsigned_long"),
        Some("flattened") => Some("flattened"),
        Some("token_count") => Some("integer"),
        Some("match_only_text") => Some("text"),
        Some("shape") => Some("shape"),
        _ => None,
    };
    let searchable = !crate::fielddata::unsearchable(f);
    match f.declared.as_deref() {
        Some("histogram") => return ("histogram", false, true),
        Some(crate::aggmetric::TYPE) => return (crate::aggmetric::TYPE, true, true),
        Some("rank_feature") => return ("rank_feature", true, false),
        Some("rank_features") => return ("rank_features", true, false),
        Some("completion") => return ("completion", true, false),
        Some(crate::semantic::TYPE) => return ("text", true, false),
        Some(crate::sparse::TYPE) => return (crate::sparse::TYPE, true, false),
        _ => {}
    }
    match &f.ty {
        _ if f.shingle != 0 => match f.path.ends_with("._index_prefix") {
            true => ("prefix", searchable, false),
            false => ("search_as_you_type", searchable, false),
        },
        FType::Text { .. } => ("text", searchable, crate::fielddata::enabled(f)),
        FType::SearchAsYouType { .. } => ("search_as_you_type", searchable, false),
        FType::DenseVector(_) => ("dense_vector", searchable, false),
        other => (
            declared.unwrap_or(other.name()),
            searchable,
            !crate::ip::disabled(f, "doc_values"),
        ),
    }
}

/// Line and column (from 1) of the first `"key"` in a JSON body, as the parser of Elasticsearch reports an
/// unknown key: the place of its opening quote.
fn key_position(body: &[u8], key: &str) -> (usize, usize) {
    let quoted = format!("\"{key}\"");
    let Some(at) = memchr::memmem::find(body, quoted.as_bytes()) else {
        return (1, 1);
    };
    let before = &body[..at];
    let line = 1 + before.iter().filter(|b| **b == b'\n').count();
    let col = 1 + at - before.iter().rposition(|b| *b == b'\n').map_or(0, |p| p + 1);
    (line, col)
}

/// The most wildcards of one `_field_caps`.
const MAX_PATTERNS: usize = 4_096;

/// The fields a request names, wildcards among them.
struct Patterns<'a> {
    exact: std::collections::HashSet<&'a str>,
    wild: Vec<&'a str>,
    /// (every index has much the same names, and an object asks for all below it)
    asked: std::cell::RefCell<std::collections::HashMap<String, bool>>,
}

impl<'a> Patterns<'a> {
    fn new(of: &'a [impl AsRef<str>]) -> EsResult<Patterns<'a>> {
        let (mut wild, exact): (Vec<&str>, Vec<&str>) =
            of.iter().map(|p| p.as_ref()).partition(|p: &&str| p.contains('*'));
        wild.sort_unstable();
        wild.dedup();
        if wild.len() > MAX_PATTERNS {
            return Err(EsError::illegal(format!(
                "[fields] has [{}] patterns, the most is [{MAX_PATTERNS}]",
                wild.len()
            )));
        }
        Ok(Patterns {
            exact: exact.into_iter().collect(),
            wild,
            asked: Default::default(),
        })
    }

    fn has(&self, name: &str) -> bool {
        if self.exact.contains(name) {
            return true;
        }
        if self.wild.is_empty() {
            return false;
        }
        if let Some(w) = self.asked.borrow().get(name) {
            return *w;
        }
        crate::util::in_time();
        let w = self.wild.iter().any(|p| crate::util::named(p, name));
        self.asked.borrow_mut().insert(name.to_string(), w);
        w
    }
}

/// `GET|POST /_field_caps`, `/{index}/_field_caps`.
pub fn field_caps(srv: &Server, req: &Request, index: Option<&str>) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let body = body_json(req)?;
    if body
        .get("runtime_mappings")
        .and_then(J::as_object)
        .is_some_and(|m| !m.is_empty())
    {
        return Err(EsError::unsupported("[runtime_mappings] of a _field_caps request"));
    }
    let patterns: Vec<String> = match (req.param("fields"), body.get("fields")) {
        (Some(f), _) if !f.is_empty() => f.split(',').map(String::from).collect(),
        (None, Some(J::Array(a))) if !a.is_empty() => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        (None, Some(J::String(s))) => s.split(',').map(String::from).collect(),
        _ => {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: specify at least one field;",
            ))
        }
    };
    let patterns = Patterns::new(&patterns)?;
    let wanted = |name: &str| patterns.has(name);
    // `filters`: `+metadata` keeps only metadata fields; `-metadata`, `-nested`, `-multifield`, `-parent`
    // leave out metadata fields, fields inside nested objects, multi-fields, objects
    if let Some(k) = body.as_object().and_then(|o| {
        o.keys()
            .find(|k| !matches!(k.as_str(), "fields" | "index_filter" | "runtime_mappings"))
    }) {
        let (line, col) = key_position(&req.body, k);
        return Err(EsError::x_content(format!(
            "[{line}:{col}] [field_caps_request] unknown field [{k}]"
        )));
    }
    let filters: Vec<String> = req
        .param("filters")
        .filter(|f| !f.is_empty())
        .map(|f| f.split(',').map(String::from).collect())
        .unwrap_or_default();
    for f in &filters {
        if !matches!(
            f.as_str(),
            "+metadata" | "-metadata" | "-nested" | "-multifield" | "-parent"
        ) {
            return Err(EsError::illegal(format!("Unknown field caps filter [{f}]")));
        }
    }
    let filter = |name: &str| filters.iter().any(|f| f == name);
    let (only_meta, no_meta) = (filter("+metadata"), filter("-metadata"));
    let (no_nested, no_multi, no_parent) = (filter("-nested"), filter("-multifield"), filter("-parent"));
    let types: Option<Vec<&str>> = req
        .param("types")
        .filter(|t| !t.is_empty())
        .map(|t| t.split(',').collect());
    let include_unmapped = req.flag("include_unmapped");
    let with_empty = req.param("include_empty_fields") != Some("false");
    let mut indices = srv.cat().resolve(index.unwrap_or("_all"), true)?;
    if let Some(filter) = body.get("index_filter").filter(|f| !f.is_null()) {
        indices = filtered(srv, index.unwrap_or("_all"), indices, filter)?;
    }
    let names: Vec<String> = indices.iter().map(|i| i.name.clone()).collect();
    // field → type → (searchable, aggregatable, metadata, indices that map it so)
    type Caps = (bool, bool, bool, Vec<(String, bool, bool)>);
    // (field, type) → the `meta` of its mappings: every value a key has
    let mut told: crate::btree::BTreeMap<
        (String, &str),
        crate::btree::BTreeMap<String, crate::btree::BTreeSet<String>>,
    > = Default::default();
    let mut fields: crate::btree::BTreeMap<String, crate::btree::BTreeMap<&'static str, Caps>> = Default::default();
    let mut add = |field: &str, ty: &'static str, searchable: bool, aggregatable: bool, meta: bool, index: &str| {
        let e = fields.entry(field.to_string()).or_default().entry(ty).or_insert((
            searchable,
            aggregatable,
            meta,
            Vec::new(),
        ));
        e.0 &= searchable;
        e.1 &= aggregatable;
        e.3.push((index.to_string(), searchable, aggregatable));
    };
    // the metadata fields of Elasticsearch 9.5.7: (name, type, searchable, aggregatable)
    const META: [(&str, &str, bool, bool); 16] = [
        ("_data_stream_timestamp", "_data_stream_timestamp", false, false),
        ("_doc_count", "integer", false, false),
        ("_feature", "_feature", false, false),
        ("_field_names", "_field_names", true, false),
        ("_id", "_id", true, false),
        ("_ignored", "_ignored", true, true),
        ("_ignored_source", "_ignored_source", false, false),
        ("_index", "_index", true, true),
        ("_index_mode", "_index_mode", true, true),
        ("_inference_fields", "_inference_fields", false, false),
        ("_nested_path", "_nested_path", true, false),
        ("_routing", "_routing", true, false),
        ("_seq_no", "_seq_no", true, true),
        ("_source", "_source", false, false),
        ("_tier", "keyword", true, true),
        ("_version", "_version", false, true),
    ];
    let mut inference = crate::btree::BTreeSet::<String>::new();
    for i in &indices {
        let m = i.mapping();
        // (looked up once a field: an object may ask for it again)
        let full = match with_empty {
            true => None,
            false => Some(full_fields(srv, i, index.unwrap_or("_all"), &m, &wanted)?),
        };
        let is_full = |name: &str| full.as_ref().is_none_or(|f| f.contains(name));
        if !only_meta {
            for f in m.fields.values() {
                if !is_full(&f.path) {
                    continue;
                }
                // (the keys of flattened objects are no fields)
                if f.hidden || f.path.ends_with(crate::mapping::PAIRS) || !wanted(&f.path) {
                    continue;
                }
                if (no_nested && f.nested.is_some()) || (no_multi && f.source_path != f.path && f.alias_of.is_none()) {
                    continue;
                }
                let (ty, searchable, aggregatable) = caps_of(f);
                add(&f.path, ty, searchable, aggregatable, false, &i.name);
                if crate::semantic::is_semantic(f) {
                    inference.insert(f.path.clone());
                }
                if let Some(J::Object(meta)) = f.extra.get("meta").filter(|_| f.shingle == 0) {
                    let of = told.entry((f.path.clone(), ty)).or_default();
                    for (k, v) in meta {
                        of.entry(k.clone()).or_default().insert(crate::mapping::json_word(v));
                    }
                }
            }
            // (a `binary` field has no column: it is only in the definitions)
            for (path, def) in m
                .declared
                .iter()
                .filter(|(p, _)| with_empty && wanted(p) && m.is_binary(p))
            {
                let in_nested = m.nested.keys().any(|n| path.starts_with(&format!("{n}.")));
                if no_nested && in_nested {
                    continue;
                }
                add(path, "binary", false, false, false, &i.name);
                if let Some(J::Object(meta)) = def.get("meta") {
                    let of = told.entry((path.clone(), "binary")).or_default();
                    for (k, v) in meta {
                        of.entry(k.clone()).or_default().insert(crate::mapping::json_word(v));
                    }
                }
            }
            if !no_parent {
                // an object is listed when it matches, or when a field below it does
                let mut above = std::collections::HashSet::new();
                for f in m.fields.values() {
                    if f.shingle == 0 && !f.hidden && f.path.contains('.') && wanted(&f.path) && is_full(&f.path) {
                        above.extend(f.path.match_indices('.').map(|(i, _)| &f.path[..i]));
                    }
                }
                let parents: crate::btree::BTreeSet<&String> = m.objects.iter().chain(m.nested.keys()).collect();
                let parents = parents.into_iter().filter(|p| !crate::semantic::is_chunks(&m, p));
                for o in parents {
                    let in_nested = m.nested.keys().any(|n| o == n || o.starts_with(&format!("{n}.")));
                    // (without the empty ones only what holds a field that is told of)
                    let told = above.contains(o.as_str()) || with_empty && wanted(o);
                    if told && !(no_nested && in_nested) {
                        let ty = if m.nested.contains_key(o) { "nested" } else { "object" };
                        add(o, ty, false, false, false, &i.name);
                    }
                }
            }
        }
        if !no_meta {
            for (name, ty, searchable, aggregatable) in META {
                if wanted(name) && is_full(name) {
                    add(name, ty, searchable, aggregatable, true, &i.name);
                }
            }
        }
    }
    let mut out = Map::new();
    for (field, by_type) in fields {
        crate::util::in_time();
        let mapped: usize = by_type.values().map(|v| v.3.len()).sum();
        let unmapped = include_unmapped && mapped < names.len();
        // the indices are listed when the field is not the same everywhere
        let all = by_type
            .values()
            .filter(|_| unmapped)
            .flat_map(|v| v.3.iter().map(|i| i.0.clone()));
        let seen: std::collections::HashSet<String> = all.collect();
        let by_type: Vec<_> = by_type
            .into_iter()
            .filter(|(ty, _)| types.as_ref().is_none_or(|t| t.contains(ty)))
            .collect();
        let listed = by_type.len() > 1 || unmapped;
        let mut entry = Map::new();
        for (ty, (searchable, aggregatable, meta, mut in_indices)) in by_type {
            let mut c = json!({
                "type": ty, "metadata_field": meta,
                "searchable": searchable, "aggregatable": aggregatable,
                "inference": ty == "text" && inference.contains(&field),
            });
            in_indices.sort();
            if listed {
                c["indices"] = in_indices.iter().map(|i| i.0.as_str()).collect();
            }
            // (where some indices differ from the others it is said which)
            let differ = |k: &str, can: &dyn Fn(&(String, bool, bool)) -> bool, c: &mut J| {
                let not: Vec<&str> = in_indices.iter().filter(|i| !can(i)).map(|i| i.0.as_str()).collect();
                if !not.is_empty() && not.len() < in_indices.len() {
                    c[k] = json!(not);
                }
            };
            differ("non_searchable_indices", &|i| i.1, &mut c);
            differ("non_aggregatable_indices", &|i| i.2, &mut c);
            if let Some(meta) = told.get(&(field.clone(), ty)).filter(|m| !m.is_empty()) {
                c["meta"] = json!(meta);
            }
            entry.insert(ty.to_string(), c);
        }
        if unmapped && !entry.is_empty() {
            let mut rest: Vec<&String> = names.iter().filter(|n| !seen.contains(n.as_str())).collect();
            rest.sort();
            entry.insert(
                "unmapped".into(),
                json!({"type": "unmapped", "metadata_field": false, "searchable": false, "aggregatable": false,
                       "inference": false, "indices": rest}),
            );
        }
        if !entry.is_empty() {
            out.insert(field, J::Object(entry));
        }
    }
    ok(json!({"indices": names, "fields": out}))
}

/// Searches `i` for a request that names it by `named`. (The index may be permitted only through an alias: it is then searched
/// by the names of the request, with the filter of the alias.)
fn search_one(srv: &Server, i: &crate::index::Index, named: &str, mut search: J) -> (u16, J) {
    let mut target = i.name.as_str();
    if crate::scope::is_limited() {
        let query = search["query"].take();
        search["query"] = json!({"bool": {"filter": [query, {"term": {"_index": i.name}}]}});
        target = named;
    }
    let all = vec![("expand_wildcards".to_string(), "all".to_string())];
    srv.call(
        "POST",
        &format!("/{}/_search", crate::util::url_encode(target)),
        all,
        &search,
    )
}

/// Those of the indices in which the filter of the request finds something.
fn filtered(
    srv: &Server,
    named: &str,
    indices: Vec<std::sync::Arc<crate::index::Index>>,
    filter: &J,
) -> EsResult<Vec<std::sync::Arc<crate::index::Index>>> {
    let mut kept = Vec::new();
    for i in indices {
        crate::util::in_time();
        let search = json!({"query": filter, "size": 0, "terminate_after": 1, "track_total_hits": 1});
        let (status, r) = search_one(srv, &i, named, search);
        // (a value the fields of this index cannot hold does not leave it out, as in Elasticsearch)
        if status == 400 && error_of(status, &r).typ == "query_shard_exception" {
            kept.push(i);
            continue;
        }
        if status >= 400 {
            return Err(error_of(status, &r));
        }
        let r = crate::join::whole(r)?;
        if r["hits"]["total"]["value"].as_u64().unwrap_or(0) > 0 {
            kept.push(i);
        }
    }
    Ok(kept)
}

/// The fields of `i` among the `wanted` ones that some document has a value of, the metadata fields with them.
fn full_fields(
    srv: &Server,
    i: &crate::index::Index,
    named: &str,
    m: &crate::mapping::Mapping,
    wanted: &dyn Fn(&str) -> bool,
) -> EsResult<crate::btree::BTreeSet<String>> {
    let mut full = crate::btree::BTreeSet::new();
    for name in [
        "_id",
        "_index",
        "_index_mode",
        "_seq_no",
        "_source",
        "_tier",
        "_version",
    ] {
        full.insert(name.to_string());
    }
    let mut asked: Vec<(&str, Option<&str>)> = Vec::new();
    asked.extend(
        ["_ignored", "_routing"]
            .into_iter()
            .filter(|n| wanted(n))
            .map(|n| (n, None)),
    );
    for f in m.fields.values() {
        if f.shingle != 0 || f.hidden || !wanted(&f.path) {
            continue;
        }
        match f.constant {
            Some(_) => drop(full.insert(f.path.clone())),
            None => asked.push((&f.path, f.nested.as_deref())),
        }
    }
    // most are found in the segments that are here; the others are empty, or in the shards of other nodes
    let snaps: Vec<_> = i.shards.iter().map(|s| s.snapshot()).collect();
    let ctxs: Vec<_> = snaps
        .iter()
        .map(|snap| crate::query::ShardCtx::new(i, snap, m, false))
        .collect();
    let here = |field: &str, level: Option<&str>| -> bool {
        let Ok(q) = crate::query::parse(&exists(field, level)) else {
            return false;
        };
        ctxs.iter().zip(&snaps).any(|(ctx, snap)| {
            snap.segs.iter().any(|st| {
                crate::util::in_time();
                let found = ctx.eval(&q, st, false);
                found.is_ok_and(|r| match &st.deletes {
                    Some(d) => !r.docs.is_subset(d),
                    None => !r.docs.is_empty(),
                })
            })
        })
    };
    let (mut found, left): (Vec<_>, Vec<_>) = asked.into_iter().partition(|(f, level)| here(f, *level));
    for some in left.chunks(FIELDS_AT_ONCE) {
        with_values(srv, i, named, some, &mut found)?;
    }
    if found.iter().any(|(_, level)| level.is_some()) {
        full.insert("_nested_path".to_string());
    }
    full.extend(found.into_iter().map(|(f, _)| f.to_string()));
    Ok(full)
}

/// The fields one search is asked about by [`with_values`].
const FIELDS_AT_ONCE: usize = 200;

/// The query for the documents that have a value of a field, which is in the objects of `level`.
fn exists(field: &str, level: Option<&str>) -> J {
    let q = json!({"exists": {"field": field}});
    match level {
        Some(path) => json!({"nested": {"path": path, "query": q}}),
        None => q,
    }
}

/// Adds those of the fields that a document of the index has a value of: asked for with one search.
fn with_values<'a>(
    srv: &Server,
    i: &crate::index::Index,
    named: &str,
    fields: &[(&'a str, Option<&'a str>)],
    found: &mut Vec<(&'a str, Option<&'a str>)>,
) -> EsResult<()> {
    crate::util::in_time();
    let filters: Map<String, J> = fields
        .iter()
        .enumerate()
        .map(|(at, (f, level))| (at.to_string(), exists(f, *level)))
        .collect();
    let q = json!({"query": {"match_all": {}}, "size": 0, "track_total_hits": false, "aggs": {"f": {"filters": {"filters": filters}}}});
    let (status, r) = search_one(srv, i, named, q);
    match status {
        400 => match fields {
            // (a type that has no such query: it is not said to be empty)
            [one] => found.push(*one),
            _ => {
                let (a, b) = fields.split_at(fields.len() / 2);
                with_values(srv, i, named, a, found)?;
                with_values(srv, i, named, b, found)?;
            }
        },
        s if s >= 400 => return Err(error_of(s, &r)),
        _ => {
            let r = crate::join::whole(r)?;
            let counts = &r["aggregations"]["f"]["buckets"];
            let some = fields.iter().enumerate();
            let some = some.filter(|(at, _)| counts[at.to_string()]["doc_count"].as_u64() > Some(0));
            found.extend(some.map(|(_, f)| *f));
        }
    }
    Ok(())
}

/// `GET /{index}/_mapping/field/{fields}`: the definition of each field that matches, by its full path. A
/// multi-field is found by `parent.sub`, an object field by its dotted path; an index without a match is
/// listed with no mappings.
pub fn field_mapping(srv: &Server, req: &Request, expr: &str, fields: &str) -> EsResult<Response> {
    if req.flag("include_defaults") {
        return Err(EsError::illegal(
            "request [_mapping/field] contains unrecognized parameter: [include_defaults] is not supported by this server",
        ));
    }
    let patterns: Vec<&str> = fields.split(',').collect();
    let patterns = Patterns::new(&patterns)?;
    let wanted = |name: &str| patterns.has(name);
    // (full path, last name, definition) in the order of the mapping
    fn walk(prefix: &str, props: &Map<String, J>, out: &mut Vec<(String, String, J)>) {
        for (name, def) in props {
            let full = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}.{name}")
            };
            out.push((full.clone(), name.clone(), def.clone()));
            if let Some(J::Object(sub)) = def.get("fields") {
                for (s, d) in sub {
                    out.push((format!("{full}.{s}"), s.clone(), d.clone()));
                }
            }
            if let Some(J::Object(p)) = def.get("properties") {
                walk(&full, p, out);
            }
        }
    }
    let mut out = Map::new();
    for i in srv.cat().resolve(expr, true)? {
        let m = i.mapping().to_json();
        let mut all = Vec::new();
        if let Some(J::Object(p)) = m.get("properties") {
            walk("", p, &mut all);
        }
        let mut found = Map::new();
        for name in ["_routing", "_source"] {
            if let Some(def) = m.get(name).filter(|_| wanted(name)) {
                found.insert(name.into(), json!({"full_name": name, "mapping": {name: def}}));
            }
        }
        for (full, name, def) in all {
            // objects are not fields: only their leaves are reported
            if wanted(&full)
                && def.get("properties").is_none()
                && !matches!(def.get("type").and_then(|t| t.as_str()), Some("object" | "nested"))
            {
                found.insert(full.clone(), json!({"full_name": full, "mapping": {name: def}}));
            }
        }
        out.insert(i.name.clone(), json!({"mappings": found}));
    }
    if out.is_empty() {
        return Ok(Response::json(404, b"{}".to_vec()));
    }
    ok(J::Object(out))
}

/// `GET|POST /{index}/_terms_enum`: terms of a keyword field that start with a string.
pub fn terms_enum(srv: &Server, req: &Request, index: &str) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let body = body_json(req)?;
    const KEYS: [&str; 7] = [
        "field",
        "string",
        "size",
        "case_insensitive",
        "timeout",
        "index_filter",
        "search_after",
    ];
    if let Some(k) = body
        .as_object()
        .and_then(|o| o.keys().find(|k| !KEYS.contains(&k.as_str())))
    {
        let (line, col) = key_position(&req.body, k);
        return Err(EsError::x_content(format!(
            "[{line}:{col}] [terms_enum_request] unknown field [{k}]"
        )));
    }
    for (k, v) in body.as_object().into_iter().flatten().filter(|(_, v)| !v.is_null()) {
        let kind = match v {
            J::Bool(_) => "VALUE_BOOLEAN",
            J::Number(_) => "VALUE_NUMBER",
            J::String(_) | J::Null => "VALUE_STRING",
            J::Array(_) => "START_ARRAY",
            J::Object(_) => "START_OBJECT",
        };
        let fits = match k.as_str() {
            "field" | "string" | "search_after" | "timeout" => v.is_string(),
            "case_insensitive" => v.is_string() || v.is_boolean(),
            _ => true,
        };
        if !fits {
            let why = format!("[{{pos}}] [terms_enum_request] {k} doesn't support values of type: {kind}");
            return Err(EsError::x_content(why).at_value(k));
        }
        let wrong = match (k.as_str(), v.as_str()) {
            ("case_insensitive", Some(t)) if !matches!(t, "true" | "false") => Some(EsError::illegal(format!(
                "Failed to parse value [{t}] as only [true] or [false] are allowed."
            ))),
            ("timeout", Some(t)) => crate::util::time_value("timeout", t).err(),
            _ => None,
        };
        if let Some(why) = wrong {
            let mut e = EsError::x_content(format!("[{{pos}}] [terms_enum_request] failed to parse field [{k}]"));
            e.extra.push(("caused_by".into(), J::Object(why.cause())));
            return Err(e.at_value(k));
        }
    }
    let timeout = body["timeout"]
        .as_str()
        .and_then(|t| crate::util::time_value("timeout", t).ok()?);
    if timeout.is_some_and(|t| t > std::time::Duration::from_secs(60)) {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: Timeout cannot be > 1 minute;",
        ));
    }
    let field = body.get("field").and_then(|x| x.as_str()).ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: field cannot be null;",
        )
    })?;
    let prefix = body.get("string").and_then(|x| x.as_str()).unwrap_or("");
    let size = match body.get("size").filter(|x| !x.is_null()) {
        None => 10,
        Some(x) => x
            .as_u64()
            .filter(|n| *n <= i32::MAX as u64)
            .ok_or_else(|| EsError::parsing("[terms_enum] failed to parse field [size]").at_value("size"))?,
    };
    let size = size.max(1);
    let case_insensitive = body.get("case_insensitive").and_then(crate::sparse::boolean) == Some(true);
    let after = body.get("search_after").and_then(|x| x.as_str());
    // the prefix as a regular expression over whole terms
    let mut pattern = String::new();
    for c in prefix.chars() {
        // (only ASCII letters have two cases, as in Elasticsearch)
        if case_insensitive && c.is_ascii_alphabetic() {
            pattern.extend(['[', c.to_ascii_lowercase(), c.to_ascii_uppercase(), ']']);
        } else {
            if !c.is_alphanumeric() {
                pattern.push('\\');
            }
            pattern.push(c);
        }
    }
    pattern.push_str(".*");
    if !case_insensitive && body.get("index_filter").is_none_or(|f| f.is_null()) {
        if let Some((terms, shards)) = terms_enum_dict(srv, req, index, field, prefix, size, after)? {
            return ok(json!({
                "_shards": {"total": shards, "successful": shards, "failed": 0},
                "terms": terms,
                "complete": true
            }));
        }
    }
    // (a field without terms of its own, a number or a text, enumerates none)
    let has_terms = |t: &FType| !(t.is_numeric() || t.is_text() || matches!(t, FType::GeoPoint | FType::GeoShape));
    let mut mapped = srv.cat().resolve(index, true)?;
    let all = mapped.len();
    // (the filter leaves out whole indices, not documents, and they are not counted)
    if let Some(f) = body.get("index_filter").filter(|f| !f.is_null()) {
        mapped = filtered(srv, index, mapped, f)?;
    }
    let shards: usize = mapped.iter().map(|i| i.shards.len()).sum();
    let mut with = mapped.clone();
    with.retain(|i| i.mapping().get(field).is_some_and(|f| has_terms(&f.ty)));
    if with.is_empty() {
        return ok(json!({
            "_shards": {"total": shards, "successful": shards, "failed": 0}, "terms": [], "complete": true,
        }));
    }
    let refused = |index: &str, shard: usize, a: &str| {
        json!({
            "shard": shard, "index": index, "status": "INTERNAL_SERVER_ERROR",
            "reason": {
                "type": "broadcast_shard_operation_failed_exception",
                "reason": format!("java.net.UnknownHostException: {a}: Name or service not known"),
            },
        })
    };
    let from = after.and_then(crate::ip::of_host).map(|a| crate::ip::format(&a));
    // (an address and a version have an order of their own, and no patterns)
    let place = mapped
        .iter()
        .find_map(|i| match i.mapping().get(field).map(|f| f.ty.clone())? {
            FType::Ip => Some(Ordered::new(true, prefix, false, from.as_deref())),
            FType::Version => Some(Ordered::new(false, prefix, case_insensitive, after)),
            _ => None,
        });
    let mut query = json!({"match_all": {}});
    if let Some(a) = after {
        // (an address is read as the system of Java reads one: a few numbers are one, too)
        let a = match &place {
            Some(p) if p.ip => match &from {
                Some(from) => from,
                None => {
                    let of = |i: &std::sync::Arc<crate::index::Index>| {
                        (0..i.shards.len()).map(|n| refused(&i.name, n, a)).collect()
                    };
                    let failures: Vec<J> = mapped.iter().flat_map(|i| -> Vec<J> { of(i) }).collect();
                    return ok(json!({
                        "_shards": {
                            "total": failures.len(), "successful": 0, "failed": failures.len(), "failures": failures,
                        },
                        "terms": [],
                        "complete": false,
                    }));
                }
            },
            _ => a,
        };
        query = json!({"range": {field: {"gt": a}}});
    }
    // (the others have no such terms, or refuse to look for them. Who may see them only through an alias asks by that name)
    let some = with.len() < all;
    let names: Vec<&str> = with.iter().map(|i| i.name.as_str()).collect();
    let target = match some && !crate::scope::is_limited() {
        true => names.join(","),
        false => index.to_string(),
    };
    if some {
        query = json!({"bool": {"filter": [query, {"terms": {"_index": names}}]}});
    }
    // with search_after the range admits documents that also hold earlier terms, and a prefix may be that of few: more are
    // asked for until enough are among them
    let mut earlier = if after.is_some() || place.as_ref().is_some_and(|p| !p.prefix.is_empty()) {
        1000
    } else {
        0
    };
    let (r, mut terms) = loop {
        let asked = (size + 1 + earlier).min(i32::MAX as u64);
        let mut terms = json!({"field": field, "size": asked, "order": {"_key": "asc"}});
        if place.is_none() {
            terms["include"] = json!(pattern);
        }
        let search = json!({
            "size": 0, "track_total_hits": false, "query": query, "aggs": {"t": {"terms": terms}}
        });
        let (status, r) = srv.call(
            "POST",
            &format!("/{}/_search", crate::util::url_encode(&target)),
            vec![],
            &search,
        );
        if status >= 400 {
            return Err(error_of(status, &r));
        }
        let r = crate::join::whole(r)?;
        let buckets = r["aggregations"]["t"]["buckets"].as_array().map_or(&[][..], |b| b);
        let terms: Vec<String> = buckets
            .iter()
            .filter_map(|b| match &b["key"] {
                J::String(s) => Some(s.clone()),
                J::Null => None,
                other => Some(
                    b["key_as_string"]
                        .as_str()
                        .map_or_else(|| other.to_string(), String::from),
                ),
            })
            .filter(|t| match &place {
                Some(place) => place.has(t),
                None => after.is_none_or(|a| t.as_str() > a),
            })
            .collect();
        let all = (buckets.len() as u64) < asked || asked == i32::MAX as u64;
        if all || terms.len() as u64 > size {
            break (r, terms);
        }
        earlier = (earlier * 16).min(i32::MAX as u64);
    };
    terms.truncate(size as usize);
    let mut shards = r["_shards"].clone();
    if let Some(s) = shards.as_object_mut() {
        s.remove("skipped");
    }
    // (that there are more terms is no lack: only shards that did not answer in time make the list incomplete)
    ok(json!({"_shards": shards, "terms": terms, "complete": true}))
}

/// Which terms of an `ip` or a `version` field are asked for.
struct Ordered {
    ip: bool,
    prefix: String,
    any_case: bool,
    after: Option<String>,
}

impl Ordered {
    fn new(ip: bool, prefix: &str, any_case: bool, after: Option<&str>) -> Ordered {
        let mut o = Ordered {
            ip,
            prefix: prefix.to_string(),
            any_case,
            after: None,
        };
        o.after = after.map(|a| o.key(a));
        o
    }

    fn key(&self, t: &str) -> String {
        match self.ip {
            true => crate::ip::parse(t).map_or_else(String::new, |a| crate::ip::key(&a)),
            false => crate::version::key(t),
        }
    }

    fn has(&self, t: &str) -> bool {
        let starts = |t: &str| match t.as_bytes().get(..self.prefix.len()) {
            Some(head) if self.any_case => head.eq_ignore_ascii_case(self.prefix.as_bytes()),
            Some(head) => head == self.prefix.as_bytes(),
            None => false,
        };
        let long = || self.ip && crate::ip::begins(t, &self.prefix);
        (starts(t) || long()) && self.after.as_ref().is_none_or(|a| self.key(t) > *a)
    }
}

#[cfg(test)]
thread_local! {
    static NO_DICT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `f` with the dictionary path of `_terms_enum` on or off on this thread (tests compare the two).
#[cfg(test)]
pub(crate) fn with_terms_enum_dict<R>(on: bool, f: impl FnOnce() -> R) -> R {
    let old = NO_DICT.with(|c| c.replace(!on));
    let r = f();
    NO_DICT.with(|c| c.set(old));
    r
}

/// `_terms_enum` from the sorted dictionaries of the keyword column, segment by segment: the first terms with
/// the prefix (after `after`) of every segment, merged. The answer is the one of the terms aggregation the
/// request otherwise becomes, so the path is taken only where the dictionary of a segment is exactly the set
/// of terms of its live documents: a plain `keyword` field outside nested objects, no deleted rows in any
/// segment, no alias filter, a prefix that is not empty. `None`: not taken. Gives the terms and the
/// number of shards.
fn terms_enum_dict(
    srv: &Server,
    req: &Request,
    index: &str,
    field: &str,
    prefix: &str,
    size: u64,
    after: Option<&str>,
) -> EsResult<Option<(Vec<String>, usize)>> {
    #[cfg(test)]
    if NO_DICT.with(|c| c.get()) {
        return Ok(None);
    }
    // (in a cluster this node may have none of the shards, and only searches go to the others)
    if prefix.is_empty() || size >= 10_000 || srv.node.get().is_some() {
        return Ok(None);
    }
    if srv.cat().alias_filters(index).values().any(Option::is_some) {
        return Ok(None);
    }
    let Ok(targets) = srv.targets(index, req) else {
        return Ok(None);
    };
    if targets.is_empty() {
        return Ok(None);
    }
    let want = size as usize + 1;
    let mut terms: crate::btree::BTreeSet<Vec<u8>> = Default::default();
    for t in &targets {
        let mapping = t.index.mapping();
        if !mapping.nested_chain(field).is_empty() {
            return Ok(None);
        }
        let Some(f) = mapping.get(field) else {
            // (some index of the request must map the field for the aggregation to answer as this path does)
            continue;
        };
        if !matches!(f.ty, FType::Keyword { .. })
            || f.declared.is_some()
            || f.constant.is_some()
            || f.alias_of.is_some()
            || f.extra.get("doc_values") == Some(&J::Bool(false))
        {
            return Ok(None);
        }
        for st in &t.snap.segs {
            if st.deletes.as_ref().is_some_and(|d| !d.is_empty()) {
                return Ok(None);
            }
            let Some(col) = crate::col::Col::open(&st.seg, f.col)? else {
                continue;
            };
            let dict = col.dict();
            let mut code = dict.rank(prefix.as_bytes(), false)?;
            if let Some(a) = after {
                code = code.max(dict.rank(a.as_bytes(), true)?);
            }
            // the segment's first `want` terms with the prefix; one that is past the largest of a full list
            // ends the segment (the dictionary is sorted)
            for code in code..dict.len().min(code.saturating_add(want as u32)) {
                let go_on = dict.with(code, |b| {
                    if !b.starts_with(prefix.as_bytes()) {
                        return false;
                    }
                    if terms.contains(b) {
                        return true;
                    }
                    if terms.len() >= want {
                        match terms.last() {
                            Some(last) if b >= last.as_slice() => return false,
                            _ => {
                                terms.pop_last();
                            }
                        }
                    }
                    terms.insert(b.to_vec());
                    true
                })?;
                if !go_on {
                    break;
                }
            }
        }
    }
    if !targets.iter().any(|t| t.index.mapping().get(field).is_some()) {
        return Ok(None);
    }
    let out = terms
        .into_iter()
        .take(size as usize)
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .collect();
    Ok(Some((out, targets.len())))
}

/// `GET|POST [/{index}]/_mtermvectors`: [`termvectors`] of several documents.
pub fn mtermvectors(srv: &Server, req: &Request, default_index: Option<&str>) -> EsResult<Response> {
    const OWN: [&str; 7] = [
        "fields",
        "offsets",
        "positions",
        "payloads",
        "term_statistics",
        "field_statistics",
        "routing",
    ];
    // (of the request that is made for a document)
    const URL: [&str; 2] = ["realtime", "preference"];
    for k in ["version", "version_type"] {
        if req.param(k).is_some() {
            return Err(EsError::unsupported(format!("[{k}] of _mtermvectors")));
        }
    }
    let known: Vec<&str> = OWN.iter().chain(&URL).chain(&["ids"]).copied().collect();
    crate::synsets::known_params(req, &known)?;
    let parse = |why: String| EsError::new(400, "parse_exception", why);
    let body = body_json(req)?;
    if !body.is_null() && !body.is_object() {
        return Err(parse(format!(
            "Expected [START_OBJECT] but found [{}]",
            token_name(&body)
        )));
    }
    // what is not said of a document is as the URL says, and then `parameters`
    let mut rest = Map::new();
    for k in OWN {
        if let Some(v) = req.param(k) {
            let v = match k {
                "fields" => v.split(',').map(J::from).collect::<Vec<_>>().into(),
                "routing" => v.into(),
                _ => J::Bool(v != "false"),
            };
            rest.insert(k.into(), v);
        }
    }
    let with = |rest: &Map<String, J>, own: &Map<String, J>| {
        let mut all = rest.clone();
        all.extend(own.iter().map(|(k, v)| (k.clone(), v.clone())));
        crate::memgov::made(
            all.iter().map(|(k, v)| 64 + k.len() + crate::util::json_heap(v)).sum(),
            "<mtermvectors>",
        );
        all
    };
    let mut entries: Vec<Map<String, J>> = Vec::new();
    let mut ids: Vec<J> = Vec::new();
    for (k, v) in body.as_object().into_iter().flatten() {
        match (k.as_str(), v) {
            ("docs", J::Array(list)) => {
                for d in list {
                    crate::util::in_time();
                    let J::Object(own) = d else {
                        return Err(EsError::illegal("docs array element should include an object"));
                    };
                    check_termvectors(d)?;
                    entries.push(with(&rest, own));
                }
            }
            ("ids", J::Array(list)) => {
                for id in list {
                    match id {
                        J::String(_) | J::Number(_) | J::Bool(_) => ids.push(crate::mapping::json_word(id).into()),
                        _ => return Err(EsError::illegal("ids array element should only contain ids")),
                    }
                }
            }
            ("parameters", J::Object(own)) => {
                check_termvectors(v)?;
                rest = with(&rest, own);
            }
            (_, J::Object(_)) => return Err(parse(format!("no parameter named [{k}] and type OBJECT"))),
            _ => return Err(parse(format!("_mtermvectors: Parameter [{k}] not supported"))),
        }
    }
    drop(body);
    ids.extend(
        req.param("ids")
            .into_iter()
            .flat_map(|l| l.split(','))
            .filter(|i| !i.is_empty())
            .map(J::from),
    );
    for id in ids {
        crate::util::in_time();
        let mut one = with(&rest, &Map::new());
        one.insert("_id".into(), id);
        entries.push(one);
    }
    let mut problems = Vec::new();
    for (i, e) in entries.iter().enumerate().take_while(|(i, _)| *i < 10_000) {
        let none = |k: &str| e.get(k).is_none_or(J::is_null);
        let said = problems.len();
        if none("_index") && default_index.is_none() {
            problems.push("index is missing".to_string());
        }
        if none("_id") && none("doc") {
            problems.push("id or doc is missing".to_string());
        }
        if problems.len() > said {
            problems.push(format!("at multi term vectors for doc {i}"));
        }
        if problems.len() > 100 {
            break;
        }
    }
    if entries.is_empty() {
        problems.push("multi term vectors: no documents requested".into());
    }
    if !problems.is_empty() {
        let why: String = (problems.iter().enumerate())
            .map(|(i, p)| format!("{}: {p};", i + 1))
            .collect();
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            format!("Validation Failed: {why}"),
        ));
    }
    let params: Vec<(String, String)> = URL
        .iter()
        .filter_map(|k| Some((k.to_string(), req.param(k)?.to_string())))
        .collect();
    let word = |v: Option<J>| v.filter(|v| !v.is_null()).map(|v| listed(&v));
    let mut docs: Vec<J> = Vec::new();
    // (as in `_mget`)
    let (mut held, mut largest) = (0usize, 0usize);
    for mut e in entries {
        crate::util::in_time();
        crate::memgov::check_room(held.saturating_add(largest.saturating_mul(3)), "<mtermvectors>")?;
        let index = word(e.remove("_index"))
            .or(default_index.map(String::from))
            .unwrap_or_default();
        let id = word(e.remove("_id"));
        let mut path = format!("/{}/_termvectors", crate::util::url_encode(&index));
        if let Some(id) = &id {
            path = format!("{path}/{}", crate::util::url_encode(id));
        }
        let (status, text, v) = srv.call_text("POST", &path, params.clone(), &J::Object(e));
        held = held.saturating_add(text.len());
        largest = largest.max(text.len());
        docs.push(match status {
            200 => crate::util::raw_json(std::str::from_utf8(&text).unwrap_or("null").trim_end()),
            _ => {
                let mut e = v.get("error").cloned().unwrap_or(v);
                for at in ["/reason", "/root_cause/0/reason"] {
                    // (the action is that of the whole request)
                    if let Some(J::String(t)) = e.pointer_mut(at).filter(|_| status == 403) {
                        *t = t.replacen("[indices:data/read/tv]", "[indices:data/read/mtv[shard]]", 1);
                    }
                }
                let mut one = Map::new();
                one.insert("_index".into(), index.into());
                if let Some(id) = id {
                    one.insert("_id".into(), id.into());
                }
                one.insert("error".into(), e);
                one.into()
            }
        });
    }
    ok(crate::util::object([("docs", docs.into())]))
}

/// Refuses what the body of a request for term vectors does not have.
fn check_termvectors(body: &J) -> EsResult<()> {
    for (k, v) in body.as_object().into_iter().flatten() {
        let bad = |why: String| {
            let why = format!("failed to parse term vectors request. {why}");
            Err(EsError::new(400, "parse_exception", why))
        };
        match k.as_str() {
            "fields" if !v.is_array() => return bad("field [fields] must be an array".into()),
            "fields" | "doc" | "routing" | "offsets" | "positions" | "payloads" | "term_statistics"
            | "field_statistics" | "_index" | "_id" => {}
            "filter" | "dfs" | "per_field_analyzer" | "version" | "version_type" => {
                return Err(EsError::unsupported(format!("[{k}] of _termvectors")))
            }
            _ => return bad(format!("unknown field [{k}]")),
        }
    }
    Ok(())
}

/// `GET|POST /{index}/_termvectors/{id}`: terms of the text fields of one document, with positions and
/// offsets, as the field's analyzer produces them.
pub fn termvectors(srv: &Server, req: &Request, index: &str, id: Option<&str>) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let t0 = std::time::Instant::now();
    let body = body_json(req)?;
    let id = id.or_else(|| body.get("_id").and_then(J::as_str));
    check_termvectors(&body)?;
    let flag = |name: &str, default: bool| -> bool {
        match (req.param(name), body.get(name).and_then(|x| x.as_bool())) {
            (Some(v), _) => v != "false",
            (None, Some(b)) => b,
            _ => default,
        }
    };
    let (positions, offsets) = (flag("positions", true), flag("offsets", true));
    let (term_stats, field_stats) = (flag("term_statistics", false), flag("field_statistics", true));
    let wanted: Option<Vec<String>> = match (req.param("fields"), body.get("fields")) {
        (Some(f), _) => Some(f.split(',').map(String::from).collect()),
        (None, Some(J::Array(a))) => Some(a.iter().filter_map(|x| x.as_str().map(String::from)).collect()),
        _ => None,
    };
    let wanted = wanted.as_deref().map(Patterns::new).transpose()?;
    // (what the documents an alias hides have is not told in numbers, either)
    let hidden = srv.cat().alias_filters(index).values().any(Option::is_some);
    let (term_stats, field_stats) = (term_stats && !hidden, field_stats && !hidden);
    let all = srv.cat().resolve(index, false)?;
    // (of several indices it is the one that has the document)
    let has = match id.filter(|_| all.len() > 1 && body.get("doc").is_none()) {
        None if all.len() > 1 => {
            let names: Vec<&str> = all.iter().map(|i| i.name.as_str()).collect();
            return Err(EsError::illegal(format!(
                "Alias [{index}] has more than one index associated with it [[{}]], can't execute a single index op",
                names.join(", ")
            )));
        }
        None => None,
        Some(id) => {
            let (at, id) = (crate::util::url_encode(index), crate::util::url_encode(id));
            let mut params: Vec<(String, String)> = ["routing", "preference", "realtime"]
                .iter()
                .filter_map(|k| Some((k.to_string(), req.param(k)?.to_string())))
                .collect();
            params.push(("_source".into(), "false".into()));
            let (_, d) = srv.call("GET", &format!("/{at}/_doc/{id}"), params, &J::Null);
            d["_index"].as_str().map(String::from)
        }
    };
    let mine = |i: &rdb_common::sync::Arc<crate::index::Index>| has.as_ref().is_none_or(|h| i.name == *h);
    let idx = all
        .iter()
        .find(|i| mine(i))
        .or(all.first())
        .cloned()
        .ok_or_else(|| EsError::index_not_found(index))?;
    // the document: stored, or an artificial one given in the request
    let kept = idx.mapping();
    let mut apart: Vec<&str> = (kept.fields.values())
        .filter(|f| f.is_stored() && kept.source.hides(&f.source_path))
        .map(|f| f.path.as_str())
        .collect();
    if !apart.is_empty() {
        apart.push("_source");
    }
    let (source, version, found_id) = match (id, body.get("doc")) {
        (_, Some(doc)) => (doc.clone(), None, id.map(String::from)),
        (Some(id), None) => {
            let (status, d) = srv.call(
                "GET",
                &format!(
                    "/{}/_doc/{}",
                    crate::util::url_encode(index),
                    crate::util::url_encode(id)
                ),
                ["routing", "preference", "realtime"]
                    .iter()
                    .filter_map(|k| {
                        let of_body = || body.get(k).map(listed).filter(|_| *k == "routing");
                        Some((k.to_string(), req.param(k).map(String::from).or_else(of_body)?))
                    })
                    .chain((!apart.is_empty()).then(|| ("stored_fields".to_string(), apart.join(","))))
                    .collect(),
                &J::Null,
            );
            if status == 404 && d.get("found").is_some() {
                return ok(
                    json!({"_index": idx.name, "_id": id, "_version": 0, "found": false, "took": t0.elapsed().as_millis() as u64}),
                );
            }
            if status >= 400 {
                return Err(error_of(status, &d));
            }
            // (what the mapping leaves out of the source is still there of fields with `store: true`)
            let mut source = d["_source"].clone();
            for (path, values) in d["fields"].as_object().into_iter().flatten() {
                if !source.is_object() {
                    source = json!({});
                }
                source[path] = values.clone();
            }
            (source, d["_version"].as_u64(), Some(id.to_string()))
        }
        (None, None) => {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: id or doc is missing;",
            ))
        }
    };
    let mapping = idx.mapping().clone();
    let mut vectors = Map::new();
    for f in mapping.fields.values() {
        if !f.ty.is_text() || f.shingle != 0 {
            continue;
        }
        match &wanted {
            Some(w) if !w.has(&f.path) => continue,
            _ => {}
        }
        let analyzer = match &f.ty {
            FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => idx.analyzers.get(analyzer)?,
            _ => continue,
        };
        let mut values = Vec::new();
        let path = if f.source_path.is_empty() {
            &f.path
        } else {
            &f.source_path
        };
        crate::hitfields::source_values(&source, path, &mut values);
        // term → (position, start, end) of every occurrence; arrays leave a position gap between values
        let mut terms: crate::btree::BTreeMap<String, Vec<(u32, usize, usize)>> = Default::default();
        let (mut pos_base, mut off_base) = (0u32, 0usize);
        for v in values {
            let text = match v {
                J::String(s) => s.clone(),
                J::Number(_) | J::Bool(_) => v.to_string(),
                _ => continue,
            };
            let mut last = 0;
            crate::memgov::check_room(text.len().saturating_mul(40), "_termvectors")?;
            // byte offset → UTF-16 offset, built once per value (offsets are reported in UTF-16 units)
            let mut prefix = vec![0usize; text.len() + 1];
            let mut units = 0usize;
            for (b, c) in text.char_indices() {
                prefix[b] = units;
                units += c.len_utf16();
            }
            prefix[text.len()] = units;
            for tok in analyzer.analyze(&text) {
                crate::memgov::check_search("_termvectors")?;
                let utf16 = |byte: usize| prefix.get(byte).copied().unwrap_or(units);
                let at = pos_base.checked_add(tok.pos);
                terms.entry(tok.term.clone()).or_default().push((
                    at.ok_or_else(|| EsError::illegal("position overflowed Integer.MAX_VALUE"))?,
                    off_base + utf16(tok.start as usize),
                    off_base + utf16(tok.end as usize),
                ));
                last = last.max(tok.pos + 1);
            }
            pos_base = pos_base.saturating_add(last + idx.analyzers.gap(f));
            off_base += units + 1;
        }
        if terms.is_empty() {
            continue;
        }
        let mut field_out = Map::new();
        let stats = if field_stats || term_stats {
            let names: Vec<String> = terms.keys().cloned().collect();
            let ((doc_count, sum_ttf, sum_df), per_term) = match srv.node.get() {
                // (in a cluster the shards are on the nodes of their primaries)
                Some(n) => n.text_stats(&idx, &f.path, &names, field_stats, term_stats)?,
                None => text_stats(&idx, idx.shards.iter(), f, &names, field_stats, term_stats)?,
            };
            if field_stats {
                field_out.insert(
                    "field_statistics".into(),
                    json!({"sum_doc_freq": sum_df, "doc_count": doc_count, "sum_ttf": sum_ttf}),
                );
            }
            per_term
        } else {
            Default::default()
        };
        let mut terms_out = Map::new();
        for (term, occ) in &terms {
            let mut t = Map::new();
            if let Some((df, ttf)) = stats.get(term) {
                t.insert("doc_freq".into(), json!(df));
                t.insert("ttf".into(), json!(ttf));
            }
            t.insert("term_freq".into(), json!(occ.len()));
            if positions || offsets {
                let tokens: Vec<J> = occ
                    .iter()
                    .map(|(p, s, e)| {
                        let mut o = Map::new();
                        if positions {
                            o.insert("position".into(), json!(p));
                        }
                        if offsets {
                            o.insert("start_offset".into(), json!(s));
                            o.insert("end_offset".into(), json!(e));
                        }
                        J::Object(o)
                    })
                    .collect();
                t.insert("tokens".into(), J::Array(tokens));
            }
            terms_out.insert(term.clone(), J::Object(t));
        }
        field_out.insert("terms".into(), J::Object(terms_out));
        vectors.insert(f.path.clone(), J::Object(field_out));
    }
    let mut out = Map::new();
    out.insert("_index".into(), J::String(idx.name.clone()));
    if let Some(id) = found_id {
        out.insert("_id".into(), J::String(id));
    }
    if let Some(v) = version {
        out.insert("_version".into(), json!(v));
    } else {
        out.insert("_version".into(), json!(0));
    }
    out.insert("found".into(), J::Bool(true));
    out.insert("took".into(), json!(t0.elapsed().as_millis() as u64));
    out.insert("term_vectors".into(), J::Object(vectors));
    ok(J::Object(out))
}

/// Field and term statistics of a text field over `shards`: ((documents with the field, sum of term
/// frequencies, sum of document frequencies), term → (document frequency, total term frequency)).
pub(crate) type TextStats = ((u64, u64, u64), std::collections::HashMap<String, (u64, u64)>);

pub(crate) fn text_stats<'a>(
    idx: &crate::index::Index,
    shards: impl Iterator<Item = &'a crate::index::Shard>,
    f: &crate::mapping::FieldDef,
    terms: &[String],
    field_stats: bool,
    term_stats: bool,
) -> EsResult<TextStats> {
    let (mut doc_count, mut sum_ttf, mut sum_df) = (0u64, 0u64, 0u64);
    let mut per_term: std::collections::HashMap<String, (u64, u64)> = Default::default();
    for sh in shards {
        let snap = sh.snapshot();
        for st in &snap.segs {
            let tf = st.seg.text_field(f, &idx.analyzers)?;
            doc_count += tf.doc_count;
            sum_ttf += tf.sum_ttf;
            if field_stats {
                sum_df += tf.sum_df()?;
            }
            if term_stats {
                for t in terms {
                    crate::util::paced(64);
                    if let Some(i) = tf.term_info(t)? {
                        let e = per_term.entry(t.clone()).or_default();
                        e.0 += i.df as u64;
                        e.1 += i.ttf;
                    }
                }
            }
        }
    }
    Ok(((doc_count, sum_ttf, sum_df), per_term))
}
