//! Search applications (`_application/search_application`): a name for a set of indices and a search template.
use crate::api::{body_json, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use serde_json::{json, Map, Value as J};

const SECTION: &str = "search_applications";

/// The template of an application created without one.
fn default_template() -> J {
    json!({
        "script": {
            "source": {
                "query": {"query_string": {"query": "{{query_string}}", "default_field": "{{default_field}}"}}
            },
            "lang": "mustache",
            "options": {"content_type": "application/json;charset=utf-8"},
            "params": {"query_string": "*", "default_field": "*"}
        }
    })
}

fn not_found(name: &str) -> EsError {
    EsError::new(404, "resource_not_found_exception", name.to_string())
}

pub fn route(srv: &Server, req: &Request, rest: &[&str]) -> EsResult<Response> {
    let get = |name: &str| srv.meta_doc(SECTION, name).ok_or_else(|| not_found(name));
    let out = match (req.method.as_str(), rest) {
        ("GET", []) => list(srv, req)?,
        ("GET", [name]) => (*get(name)?).clone(),
        ("PUT", [name]) => put(srv, req, name)?,
        ("DELETE", [name]) => {
            if !srv.meta_delete(SECTION, name)? {
                return Err(not_found(name));
            }
            json!({"acknowledged": true})
        }
        ("GET" | "POST", [name, "_search"]) => return search(srv, req, &*get(name)?),
        ("POST", [name, "_render_query"]) => render(&*get(name)?, &body_json(req)?)?,
        _ => return Ok(crate::methods::no_handler(req)),
    };
    Ok(Response::json(200, crate::util_fmt::to_vec(&out)))
}

fn list(srv: &Server, req: &Request) -> EsResult<J> {
    let num = |k: &str, d: usize| match req.param(k) {
        None => Ok(d),
        Some(v) => match v.parse::<i32>() {
            Ok(n) => usize::try_from(n).map_err(|_| EsError::illegal(format!("Parameter [{k}] cannot be < 0"))),
            Err(_) => Err(EsError::illegal(format!(
                "Failed to parse int parameter [{k}] with value [{v}]"
            ))),
        },
    };
    let (from, size) = (num("from", 0)?, num("size", 10)?);
    let pattern = req.param("q").unwrap_or("*").to_string();
    let all = srv.meta(SECTION);
    let found: Vec<J> = all
        .values()
        .filter(|a| crate::util::named(&pattern, a["name"].as_str().unwrap_or("")))
        .map(|a| json!({"name": a["name"], "updated_at_millis": a["updated_at_millis"]}))
        .collect();
    let page: Vec<&J> = found.iter().skip(from).take(size).collect();
    Ok(json!({"count": found.len(), "results": page}))
}

fn put(srv: &Server, req: &Request, name: &str) -> EsResult<J> {
    let body = body_json(req)?;
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("a request body is required"))?;
    if let Some(k) = o.keys().find(|k| {
        !matches!(
            k.as_str(),
            "indices" | "template" | "name" | "analytics_collection_name"
        )
    }) {
        return Err(EsError::x_content(format!("[{{pos}}] [search_application] unknown field [{k}]")).at_value(k));
    }
    let indices: Vec<&str> = match o.get("indices") {
        Some(J::Array(a)) => a.iter().map(|x| x.as_str().unwrap_or_default()).collect(),
        Some(J::String(s)) => vec![s],
        _ => vec![],
    };
    if indices.is_empty() || indices.iter().any(|i| i.is_empty() || i.contains(['/', '?', ','])) {
        return Err(EsError::illegal("[indices] must be a list of index names"));
    }
    let mut template = o.get("template").cloned().unwrap_or_else(default_template);
    let script = template
        .get_mut("script")
        .and_then(|s| s.as_object_mut())
        .filter(|s| s.contains_key("source"))
        .ok_or_else(|| EsError::unsupported("a search application template without [script.source]"))?;
    script.entry("lang").or_insert_with(|| "mustache".into());
    if template.get("dictionary").is_some() {
        return Err(EsError::unsupported("[dictionary] of a search application template"));
    }
    let doc = json!({
        "name": name, "indices": indices, "updated_at_millis": crate::util::now_ms() as u64, "template": template,
    });
    // (told by the write itself: of two that come at once one is the first)
    let taken = loop {
        let old = srv.meta_doc(SECTION, name);
        if old.is_some() && req.flag("create") {
            break None;
        }
        if srv.meta_replace(SECTION, name, old.as_deref(), Some(doc.clone()))? {
            break Some(old.is_some());
        }
    };
    let Some(known) = taken else {
        return Err(EsError::new(
            409,
            "version_conflict_engine_exception",
            format!("[{name}]: version conflict, document already exists (current version [1])"),
        ));
    };
    Ok(json!({"result": if known { "updated" } else { "created" }}))
}

/// The search body of an application: its template with its parameters, those of the request over them.
fn render(app: &J, body: &J) -> EsResult<J> {
    let script = &app["template"]["script"];
    let mut params: Map<String, J> = script["params"].as_object().cloned().unwrap_or_default();
    const WHAT: &str = "search_application_search_request";
    for (k, v) in body.as_object().into_iter().flatten() {
        let why = match (k.as_str(), v) {
            ("params", J::Object(given)) => {
                params.extend(given.clone());
                continue;
            }
            ("params", v) => format!(
                "[{{pos}}] [{WHAT}] params doesn't support values of type: {}",
                crate::query::token_name(v)
            ),
            _ => format!("[{{pos}}] [{WHAT}] unknown field [{k}]"),
        };
        return Err(EsError::x_content(why).at_key(k));
    }
    crate::mustache::render_body(&script["source"], &J::Object(params))
}

fn search(srv: &Server, req: &Request, app: &J) -> EsResult<Response> {
    let body = render(app, &body_json(req)?)?;
    let names: Vec<&str> = app["indices"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| x.as_str())
        .collect();
    let mut r = req.clone();
    r.method = "POST".into();
    r.path = format!("/{}/_search", crate::util::url_encode(&names.join(",")));
    r.body = body.to_string().into_bytes();
    // (a request of its own: the caller's rights on the indices are checked there)
    srv.route(&r)
}
