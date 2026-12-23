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

/// `_source` selection of one `_mget` entry as URL parameters of a document GET.
fn source_params(spec: Option<&J>, req: &Request) -> EsResult<Vec<(String, String)>> {
    let list = |v: &J| -> String {
        match v {
            J::String(s) => s.clone(),
            J::Array(a) => a.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(","),
            _ => String::new(),
        }
    };
    let mut out = Vec::new();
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
        Some(J::Bool(b)) => out.push(("_source".into(), b.to_string())),
        Some(v @ (J::String(_) | J::Array(_))) => out.push(("_source_includes".into(), list(v))),
        Some(J::Object(o)) => {
            for (key, param) in [
                ("includes", "_source_includes"),
                ("include", "_source_includes"),
                ("excludes", "_source_excludes"),
                ("exclude", "_source_excludes"),
            ] {
                if let Some(v) = o.get(key) {
                    out.push((param.to_string(), list(v)));
                }
            }
        }
        Some(_) => return Err(EsError::parsing("[_source] malformed")),
    }
    for k in ["realtime", "routing", "preference"] {
        if let Some(v) = req.param(k) {
            out.push((k.to_string(), v.to_string()));
        }
    }
    Ok(out)
}

/// `GET|POST /_mget`, `/{index}/_mget`.
pub fn mget(srv: &Server, req: &Request, default_index: Option<&str>) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let body = body_json(req)?;
    let mut entries: Vec<(Option<String>, String, Option<J>)> = Vec::new();
    match (body.get("docs"), body.get("ids")) {
        (Some(J::Array(docs)), _) => {
            for d in docs {
                let id = match d.get("_id") {
                    Some(J::String(s)) => s.clone(),
                    Some(J::Number(n)) => n.to_string(),
                    _ => {
                        return Err(EsError::new(
                            400,
                            "action_request_validation_exception",
                            "Validation Failed: 1: id is missing;",
                        ))
                    }
                };
                let index = d
                    .get("_index")
                    .and_then(|x| x.as_str())
                    .map(String::from)
                    .or_else(|| default_index.map(String::from));
                entries.push((index, id, d.get("_source").cloned()));
            }
        }
        (None, Some(J::Array(ids))) => {
            for id in ids {
                let id = match id {
                    J::String(s) => s.clone(),
                    other => other.to_string(),
                };
                entries.push((default_index.map(String::from), id, None));
            }
        }
        _ => {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: no documents to get;",
            ))
        }
    }
    if entries.is_empty() {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: no documents to get;",
        ));
    }
    let mut docs = Vec::with_capacity(entries.len());
    // the bytes of the documents so far, and of the largest: all of them are written once more as the answer, and one
    // is there as an answer of its own, as a value and as its text while it is read
    let (mut held, mut largest) = (0usize, 0usize);
    for (index, id, source) in entries {
        crate::memgov::check_room(held.saturating_add(largest.saturating_mul(3)), "<mget>")?;
        let Some(index) = index else {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: index is missing;",
            ));
        };
        let path = format!(
            "/{}/_doc/{}",
            crate::util::url_encode(&index),
            crate::util::url_encode(&id)
        );
        let params = source_params(source.as_ref(), req)?;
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

/// `GET|POST /{index}/_explain/{id}`: how (and whether) one document matches a query.
pub fn explain(srv: &Server, req: &Request, index: &str, id: &str) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let body = srv.search_body(req)?;
    let query = body.get("query").cloned().ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: query is missing;",
        )
    })?;
    let (status, doc) = srv.call(
        "GET",
        &format!(
            "/{}/_doc/{}",
            crate::util::url_encode(index),
            crate::util::url_encode(id)
        ),
        vec![],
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
    let search = json!({
        "query": query, "post_filter": {"ids": {"values": [id]}}, "size": 1, "explain": true, "_source": false
    });
    let (status, r) = srv.call(
        "POST",
        &format!("/{}/_search", crate::util::url_encode(index)),
        vec![],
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
    EsError::new(
        status,
        cause["type"].as_str().or(e["type"].as_str()).unwrap_or("exception"),
        cause["reason"]
            .as_str()
            .or(e["reason"].as_str())
            .unwrap_or("request failed")
            .to_string(),
    )
}

/// `GET|POST /_validate/query`, `/{index}/_validate/query`.
pub fn validate(srv: &Server, req: &Request, index: Option<&str>) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let explain = req.flag("explain");
    let names: Vec<String> = srv
        .cat()
        .resolve(index.unwrap_or("_all"), true)?
        .iter()
        .map(|i| i.name.clone())
        .collect();
    let failed = |reason: String| -> EsResult<Response> {
        let mut out = json!({"_shards": {"total": 1, "successful": 1, "failed": 0}, "valid": false});
        if explain {
            // without an index the error is reported once, as Elasticsearch does
            let target: Vec<&str> = if names.is_empty() {
                vec!["_all"]
            } else {
                names.iter().map(String::as_str).collect()
            };
            out["explanations"] = J::Array(
                target
                    .iter()
                    .map(|n| json!({"index": n, "valid": false, "error": reason}))
                    .collect(),
            );
        } else {
            out["error"] = J::String(reason);
        }
        ok(out)
    };
    // (a body or a query of the wrong shape is answered without shards, as Elasticsearch answers it; the
    // recordings show these cases only)
    let unread = |e: EsError| -> EsResult<Response> {
        let shape = e.reason.contains("malformed") || e.reason.starts_with("Expected [START_OBJECT]");
        if e.typ != "parsing_exception" || !shape {
            return failed(format!("{}: {}", e.typ, e.reason));
        }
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
    let query = match body.get("query") {
        None => json!({"match_all": {}}),
        Some(q) if !q.is_object() => return unread(EsError::parsing("query malformed, must start with start_object")),
        Some(q) => q.clone(),
    };
    let parsed = match crate::query::parse(&query) {
        Ok(q) => q,
        Err(e) => return unread(e),
    };
    // values are checked against the mappings by running the query for no hits
    let path = match index {
        Some(i) => format!("/{}/_search", crate::util::url_encode(i)),
        None => "/_search".to_string(),
    };
    let (status, r) = srv.call(
        "POST",
        &path,
        vec![],
        &json!({"query": query, "size": 0, "track_total_hits": false}),
    );
    if status == 400 {
        let e = error_of(status, &r);
        return failed(format!("{}: {}", e.typ, e.reason));
    }
    if status >= 400 {
        return Err(error_of(status, &r));
    }
    let mut out = json!({"_shards": {"total": 1, "successful": 1, "failed": 0}, "valid": true});
    if explain {
        let text = crate::hitfields::describe(&parsed);
        out["explanations"] = J::Array(
            names
                .iter()
                .map(|n| json!({"index": n, "valid": true, "explanation": text}))
                .collect(),
        );
    }
    ok(out)
}

/// The type a field reports in field capabilities, and whether it can be searched and aggregated.
fn caps_of(f: &crate::mapping::FieldDef) -> (&'static str, bool, bool) {
    // declared names are a closed set, so they can be reported as static strings
    let declared = match f.declared.as_deref() {
        Some("scaled_float") => Some("scaled_float"),
        Some("date_nanos") => Some("date_nanos"),
        Some("wildcard") => Some("wildcard"),
        Some("constant_keyword") => Some("constant_keyword"),
        Some("unsigned_long") => Some("unsigned_long"),
        Some("flattened") => Some("flattened"),
        Some("token_count") => Some("integer"),
        Some("match_only_text") => Some("text"),
        _ => None,
    };
    match &f.ty {
        FType::Text { .. } | FType::SearchAsYouType { .. } => ("text", true, false),
        other => (declared.unwrap_or(other.name()), true, true),
    }
}

/// Line and column (from 1) of the first `"key"` in a JSON body, as the parser of Elasticsearch reports an
/// unknown key: the place of its opening quote.
fn key_position(body: &[u8], key: &str) -> (usize, usize) {
    let quoted = format!("\"{key}\"");
    let Some(at) = body.windows(quoted.len()).position(|w| w == quoted.as_bytes()) else {
        return (1, 1);
    };
    let before = &body[..at];
    let line = 1 + before.iter().filter(|b| **b == b'\n').count();
    let col = 1 + at - before.iter().rposition(|b| *b == b'\n').map_or(0, |p| p + 1);
    (line, col)
}

/// The most wildcards of one `_field_caps`.
const MAX_PATTERNS: usize = 4_096;

/// `GET|POST /_field_caps`, `/{index}/_field_caps`.
pub fn field_caps(srv: &Server, req: &Request, index: Option<&str>) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let body = body_json(req)?;
    let patterns: Vec<String> = match (req.param("fields"), body.get("fields")) {
        (Some(f), _) => f.split(',').map(String::from).collect(),
        (None, Some(J::Array(a))) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        (None, Some(J::String(s))) => s.split(',').map(String::from).collect(),
        _ => {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: specify at least one field;",
            ))
        }
    };
    let (wild, exact): (std::collections::HashSet<&str>, std::collections::HashSet<&str>) = patterns
        .iter()
        .map(String::as_str)
        .partition(|p| p.contains(['*', '?']));
    if wild.len() > MAX_PATTERNS {
        return Err(EsError::illegal(format!(
            "[fields] has [{}] patterns, the most is [{MAX_PATTERNS}]",
            wild.len()
        )));
    }
    // (every index has much the same names, and an object asks for all below it)
    let asked: std::cell::RefCell<std::collections::HashMap<String, bool>> = Default::default();
    let steps = crate::util::Steps::default();
    let too_much: std::cell::RefCell<Option<EsError>> = Default::default();
    let wanted = |name: &str| {
        if exact.contains(name) {
            return true;
        }
        if let Some(w) = asked.borrow().get(name) {
            return *w;
        }
        let mut w = false;
        for p in &wild {
            match steps.wildcard(p, name) {
                Ok(false) => {}
                Ok(true) => {
                    w = true;
                    break;
                }
                Err(e) => {
                    too_much.borrow_mut().get_or_insert(e);
                    break;
                }
            }
        }
        asked.borrow_mut().insert(name.to_string(), w);
        w
    };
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
    let types: Option<Vec<&str>> = req.param("types").map(|t| t.split(',').collect());
    let include_unmapped = req.flag("include_unmapped");
    let allow_none = req.param("allow_no_indices") != Some("false");
    let mut indices = srv.cat().resolve(index.unwrap_or("_all"), allow_none)?;
    // index_filter: only indices where the query matches something
    if let Some(filter) = body.get("index_filter").filter(|f| !f.is_null()) {
        let mut kept = Vec::new();
        for i in indices {
            let mut search = json!({"query": filter, "size": 0, "terminate_after": 1, "track_total_hits": 1});
            let mut target = i.name.clone();
            // (the index may be permitted only through an alias: it is searched by the names of the request)
            if let (true, Some(named)) = (crate::scope::is_limited(), index) {
                search["query"] = json!({"bool": {"filter": [filter, {"term": {"_index": i.name}}]}});
                target = named.to_string();
            }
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
            if r["hits"]["total"]["value"].as_u64().unwrap_or(0) > 0 {
                kept.push(i);
            }
        }
        indices = kept;
    }
    let names: Vec<String> = indices.iter().map(|i| i.name.clone()).collect();
    // field → type → (searchable, aggregatable, metadata, indices that map it so)
    type Caps = (bool, bool, bool, Vec<String>);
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
        e.3.push(index.to_string());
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
    for i in &indices {
        let m = i.mapping();
        if !only_meta {
            for f in m.fields.values() {
                // internal subfields (search_as_you_type, keys of flattened objects) are not reported
                if f.shingle != 0 || f.hidden || !wanted(&f.path) {
                    continue;
                }
                if (no_nested && f.nested.is_some()) || (no_multi && f.source_path != f.path && f.alias_of.is_none()) {
                    continue;
                }
                let (ty, searchable, aggregatable) = caps_of(f);
                add(&f.path, ty, searchable, aggregatable, false, &i.name);
            }
            if !no_parent {
                // an object is listed when it matches, or when a field below it does
                let below = |o: &str| {
                    m.fields.values().any(|f| {
                        f.shingle == 0
                            && !f.hidden
                            && f.path.starts_with(o)
                            && f.path[o.len()..].starts_with('.')
                            && wanted(&f.path)
                    })
                };
                let parents: crate::btree::BTreeSet<&String> = m.objects.iter().chain(m.nested.keys()).collect();
                for o in parents {
                    let in_nested = m.nested.keys().any(|n| o == n || o.starts_with(&format!("{n}.")));
                    if (wanted(o) || below(o)) && !(no_nested && in_nested) {
                        let ty = if m.nested.contains_key(o) { "nested" } else { "object" };
                        add(o, ty, false, false, false, &i.name);
                    }
                }
            }
        }
        if !no_meta {
            for (name, ty, searchable, aggregatable) in META {
                if wanted(name) {
                    add(name, ty, searchable, aggregatable, true, &i.name);
                }
            }
        }
    }
    if let Some(e) = too_much.take() {
        return Err(e);
    }
    let mut out = Map::new();
    for (field, by_type) in fields {
        let mapped: usize = by_type.values().map(|v| v.3.len()).sum();
        let unmapped = include_unmapped && mapped < names.len();
        // the indices are listed when the field is not the same everywhere
        let seen: Vec<String> = by_type.values().flat_map(|v| v.3.iter().cloned()).collect();
        let by_type: Vec<_> = by_type
            .into_iter()
            .filter(|(ty, _)| types.as_ref().is_none_or(|t| t.contains(ty)))
            .collect();
        let listed = by_type.len() > 1 || unmapped;
        let mut entry = Map::new();
        for (ty, (searchable, aggregatable, meta, mut in_indices)) in by_type {
            let mut c = json!({
                "type": ty, "metadata_field": meta,
                "searchable": searchable, "aggregatable": aggregatable, "inference": false
            });
            if listed {
                in_indices.sort();
                c["indices"] = json!(in_indices);
            }
            entry.insert(ty.to_string(), c);
        }
        if unmapped && !entry.is_empty() {
            let mut rest: Vec<&String> = names.iter().filter(|n| !seen.contains(n)).collect();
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
    let wanted = |name: &str| patterns.iter().any(|p| *p == name || crate::util::wildcard(p, name));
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
    ok(J::Object(out))
}

/// `GET|POST /{index}/_terms_enum`: terms of a keyword field that start with a string.
pub fn terms_enum(srv: &Server, req: &Request, index: &str) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let body = body_json(req)?;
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
    let case_insensitive = body.get("case_insensitive").and_then(|x| x.as_bool()).unwrap_or(false);
    let after = body.get("search_after").and_then(|x| x.as_str());
    // the prefix as a regular expression over whole terms
    let mut pattern = String::new();
    for c in prefix.chars() {
        if case_insensitive && c.is_alphabetic() {
            pattern.push('[');
            pattern.extend(c.to_lowercase());
            pattern.extend(c.to_uppercase());
            pattern.push(']');
        } else {
            if !c.is_alphanumeric() {
                pattern.push('\\');
            }
            pattern.push(c);
        }
    }
    pattern.push_str(".*");
    if !case_insensitive && body.get("index_filter").is_none_or(|f| f.is_null()) {
        if let Some((terms, complete, shards)) = terms_enum_dict(srv, req, index, field, prefix, size, after)? {
            return ok(json!({
                "_shards": {"total": shards, "successful": shards, "skipped": 0, "failed": 0},
                "terms": terms,
                "complete": complete
            }));
        }
    }
    let mut query = json!({"match_all": {}});
    if let Some(a) = after {
        query = json!({"range": {field: {"gt": a}}});
    }
    if let Some(f) = body.get("index_filter").filter(|f| !f.is_null()) {
        query = json!({"bool": {"filter": [query, f]}});
    }
    // one more than asked tells whether the list is complete; with search_after the range admits documents
    // that also hold earlier terms: more are asked for until enough later ones are among them
    let mut earlier = if after.is_some() { 1000 } else { 0 };
    let (r, mut terms) = loop {
        let asked = (size + 1 + earlier).min(i32::MAX as u64);
        let search = json!({
            "size": 0, "track_total_hits": false, "query": query,
            "aggs": {"t": {"terms": {"field": field, "include": pattern, "size": asked, "order": {"_key": "asc"}}}}
        });
        let (status, r) = srv.call(
            "POST",
            &format!("/{}/_search", crate::util::url_encode(index)),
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
            .filter(|t| after.is_none_or(|a| t.as_str() > a))
            .collect();
        let all = (buckets.len() as u64) < asked || asked == i32::MAX as u64;
        if all || terms.len() as u64 > size {
            break (r, terms);
        }
        earlier = (earlier * 16).min(i32::MAX as u64);
    };
    let complete = terms.len() as u64 <= size;
    terms.truncate(size as usize);
    ok(json!({"_shards": r["_shards"], "terms": terms, "complete": complete}))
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
/// segment, no alias filter, a prefix that is not empty. `None`: not taken. Gives the terms, whether the list
/// is complete, and the number of shards.
fn terms_enum_dict(
    srv: &Server,
    req: &Request,
    index: &str,
    field: &str,
    prefix: &str,
    size: u64,
    after: Option<&str>,
) -> EsResult<Option<(Vec<String>, bool, usize)>> {
    #[cfg(test)]
    if NO_DICT.with(|c| c.get()) {
        return Ok(None);
    }
    if prefix.is_empty() || size >= 10_000 {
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
    let complete = terms.len() as u64 <= size;
    let out = terms
        .into_iter()
        .take(size as usize)
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .collect();
    Ok(Some((out, complete, targets.len())))
}

/// `GET|POST /{index}/_termvectors/{id}`: terms of the text fields of one document, with positions and
/// offsets, as the field's analyzer produces them.
pub fn termvectors(srv: &Server, req: &Request, index: &str, id: Option<&str>) -> EsResult<Response> {
    if !matches!(req.method.as_str(), "GET" | "POST") {
        return Err(bad_method(req));
    }
    let t0 = std::time::Instant::now();
    let body = body_json(req)?;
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
    let idx = srv
        .cat()
        .resolve(index, false)?
        .into_iter()
        .next()
        .ok_or_else(|| EsError::index_not_found(index))?;
    // the document: stored, or an artificial one given in the request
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
                vec![],
                &J::Null,
            );
            if status == 404 && d.get("found").is_some() {
                return ok(
                    json!({"_index": idx.name, "_id": id, "found": false, "took": t0.elapsed().as_millis() as u64}),
                );
            }
            if status >= 400 {
                return Err(error_of(status, &d));
            }
            (d["_source"].clone(), d["_version"].as_u64(), Some(id.to_string()))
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
            Some(w) if !w.iter().any(|p| *p == f.path || crate::util::wildcard(p, &f.path)) => continue,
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
                terms.entry(tok.term.clone()).or_default().push((
                    pos_base + tok.pos,
                    off_base + utf16(tok.start as usize),
                    off_base + utf16(tok.end as usize),
                ));
                last = last.max(tok.pos + 1);
            }
            pos_base += last + 100;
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
                    if let Some(p) = tf.term(t) {
                        let e = per_term.entry(t.clone()).or_default();
                        e.0 += p.docs.len() as u64;
                        e.1 += p.freqs.iter().map(|x| *x as u64).sum::<u64>();
                    }
                }
            }
        }
    }
    Ok(((doc_count, sum_ttf, sum_df), per_term))
}
