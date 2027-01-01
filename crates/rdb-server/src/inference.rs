//! Inference endpoints (`_inference`): services outside this server that make vectors of texts.
//!
//! An endpoint is a document of the cluster state; its key to the service is in it, is never part of an answer and
//! goes into no snapshot. One service is known, `openai`, for the task `text_embedding`: many programs speak its
//! protocol, also ones run at home (Ollama, vLLM, llama.cpp, LocalAI), which are named by `url`.
//!
//! Who may make an endpoint could otherwise let this server call any address it reaches: only hosts the operator allows
//! are called (`--inference-hosts`), a redirect is not followed, and what comes is limited in size and checked.
use crate::api::Server;
use crate::chunking::Chunking;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::remote::Failed;
use base64::Engine;
use rdb_common::sync::{Arc, Mutex, RwLock};
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Where the endpoints are among the documents of the cluster state.
const SECTION: &str = "inference_endpoints";
/// The service that may be called unless the operator says otherwise.
pub(crate) const OPENAI: &str = "api.openai.com:443";
const OPENAI_URL: &str = "https://api.openai.com/v1/embeddings";
pub(crate) const DENSE: &str = "text_embedding";
const TASKS: [&str; 6] = [
    "text_embedding",
    "sparse_embedding",
    "rerank",
    "completion",
    "chat_completion",
    "embedding",
];

/// Texts in a request to the service, and their bytes together.
const TEXTS: usize = 256;
/// Texts in the first request to a service whose speed is not known, and how long a request should take ([`Portion`]).
const FIRST: usize = 16;
const AIM: Duration = Duration::from_millis(TIMEOUT.as_millis() as u64 / 6);
const BYTES: usize = 400 << 10;
/// The largest number of dimensions of a vector, as for `dense_vector`.
const MOST_DIMS: usize = 4096;
/// How long a service may take for a request with all that is tried again.
const TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 4 } else { 30 });
const CONNECT: Duration = Duration::from_secs(10);

// ------------------------------------------------------------------ what the operator allows

static HOSTS: RwLock<Vec<String>> = RwLock::new(Vec::new());
/// Requests that may wait for a service at a time, and those that do: the others of the server go on.
static MOST: AtomicUsize = AtomicUsize::new(32);
static WAITING: AtomicUsize = AtomicUsize::new(0);

/// Sets what services may be called; called once at the start.
pub(crate) fn configure(hosts: &[String], max_inflight: usize) -> Result<(), String> {
    *HOSTS.write().unwrap_or_else(|p| p.into_inner()) = crate::remote::hosts_of("--inference-hosts", hosts)?;
    MOST.store((max_inflight / 2).max(1), Ordering::Relaxed);
    crate::remote::limit_to(max_inflight);
    Ok(())
}

struct Place;

impl Place {
    fn take() -> EsResult<Place> {
        let place = Place;
        if WAITING.fetch_add(1, Ordering::SeqCst) >= MOST.load(Ordering::Relaxed) {
            return Err(EsError::new(
                429,
                "es_rejected_execution_exception",
                "too many requests wait for inference services",
            ));
        }
        Ok(place)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        WAITING.fetch_sub(1, Ordering::SeqCst);
    }
}

// ------------------------------------------------------------------ endpoints

fn bad(why: impl Into<String>) -> EsError {
    EsError::new(400, "status_exception", why)
}

fn invalid(why: impl std::fmt::Display) -> EsError {
    EsError::new(400, "validation_exception", format!("Validation Failed: 1: {why};"))
}

fn not_valid(why: &str) -> EsError {
    let typ = "action_request_validation_exception";
    EsError::new(400, typ, format!("Validation Failed: 1: {why};"))
}

fn missing(id: &str) -> EsError {
    EsError::new(
        404,
        "resource_not_found_exception",
        format!("Inference endpoint not found [{id}]"),
    )
}

/// An endpoint as it is kept (see [`SECTION`]).
#[derive(Clone)]
pub(crate) struct Endpoint {
    pub(crate) id: String,
    def: Arc<J>,
}

impl Endpoint {
    pub(crate) fn find(srv: &Server, id: &str) -> Option<Endpoint> {
        srv.meta_doc(SECTION, id).map(|def| Endpoint {
            id: id.to_string(),
            def,
        })
    }

    pub(crate) fn get(srv: &Server, id: &str) -> EsResult<Endpoint> {
        Endpoint::find(srv, id).ok_or_else(|| missing(id))
    }

    fn settings(&self) -> &J {
        &self.def["service_settings"]
    }

    pub(crate) fn chunking(&self) -> EsResult<Chunking> {
        Chunking::kept(&self.def["chunking_settings"])
    }

    /// What a `semantic_text` field keeps of its endpoint in the mapping.
    pub(crate) fn model_settings(&self) -> J {
        json!({
            "service": self.def["service"],
            "task_type": self.def["task_type"],
            "dimensions": self.settings()["dimensions"],
            "similarity": self.settings()["similarity"],
            "element_type": "float",
        })
    }

    /// As it is shown: without its key.
    fn shown(&self) -> J {
        let mut out = Map::new();
        out.insert("inference_id".into(), json!(self.id));
        for k in [
            "task_type",
            "service",
            "service_settings",
            "task_settings",
            "chunking_settings",
        ] {
            match self.def.get(k) {
                Some(J::Object(o)) if o.is_empty() => {}
                Some(v) => drop(out.insert(k.into(), v.clone())),
                None => {}
            }
        }
        J::Object(out)
    }
}

/// `{b=1, a=2}`, as Java prints a map.
fn printed(o: &Map<String, J>) -> String {
    let one = |(k, v): (&String, &J)| match v {
        J::Object(o) => format!("{k}={}", printed(o)),
        v => format!("{k}={}", crate::query::value_text(v)),
    };
    format!("{{{}}}", o.iter().map(one).collect::<Vec<_>>().join(", "))
}

fn unknown(left: &Map<String, J>, service: &str) -> EsResult<()> {
    match left.is_empty() {
        true => Ok(()),
        false => Err(bad(format!(
            "Configuration contains settings [{}] unknown to the [{service}] service",
            printed(left)
        ))),
    }
}

/// Takes a text out of `o`; `scope` names `o` in an error.
fn text(o: &mut Map<String, J>, k: &str, scope: &str) -> EsResult<Option<String>> {
    match o.remove(k) {
        None | Some(J::Null) => Ok(None),
        Some(J::String(s)) if s.is_empty() => Err(invalid(format!(
            "[{scope}] Invalid value empty string. [{k}] must be a non-empty string"
        ))),
        Some(J::String(s)) => Ok(Some(s)),
        // (the value may be a key in the wrong place)
        Some(_) => Err(invalid(format!(
            "[{scope}] field [{k}] is not of the expected type. The value cannot be converted to a [String]"
        ))),
    }
}

fn positive(o: &mut Map<String, J>, k: &str, scope: &str, what: &str, most: u64) -> EsResult<Option<u64>> {
    let v = match o.remove(k) {
        None | Some(J::Null) => return Ok(None),
        Some(v) => v,
    };
    match v.as_u64().filter(|n| *n > 0) {
        Some(n) if n <= most => Ok(Some(n)),
        Some(_) => Err(invalid(format!(
            "[{scope}] Invalid value [{v}]. [{k}] must be less than or equal to [{most}]"
        ))),
        None => {
            let v = crate::query::value_text(&v);
            Err(invalid(format!(
                "[{scope}] Invalid value [{v}]. [{k}] must be a positive {what}"
            )))
        }
    }
}

fn object(v: Option<J>, k: &str) -> EsResult<Map<String, J>> {
    match v {
        None | Some(J::Null) => Ok(Map::new()),
        Some(J::Object(o)) => Ok(o),
        Some(_) => Err(bad(format!("Invalid value for field [{k}]: an object is expected"))),
    }
}

fn rate_limit(settings: &mut Map<String, J>) -> EsResult<Option<u64>> {
    let mut r = object(settings.remove("rate_limit"), "rate_limit")?;
    let n = positive(&mut r, "requests_per_minute", "rate_limit", "long", 1_000_000_000)?;
    unknown(&r, "openai")?;
    Ok(n)
}

fn api_key(settings: &mut Map<String, J>) -> EsResult<Option<String>> {
    let key = text(settings, "api_key", "secret_settings")?;
    match key.as_ref().is_some_and(|k| !k.bytes().all(|b| b.is_ascii_graphic())) {
        true => Err(invalid("[secret_settings] [api_key] has signs that no key has")),
        false => Ok(key),
    }
}

fn task_settings(v: Option<J>) -> EsResult<Map<String, J>> {
    let mut o = object(v, "task_settings")?;
    let mut out = Map::new();
    if let Some(user) = text(&mut o, "user", "task_settings")? {
        out.insert("user".into(), J::String(user));
    }
    unknown(&o, "openai")?;
    Ok(out)
}

/// `url` with the port of its scheme, if it names none.
fn whole(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    let port = match scheme.as_str() {
        "https" => 443,
        "http" => 80,
        _ => return None,
    };
    let (at, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let has_port = at.rsplit_once(':').is_some_and(|(_, p)| !p.contains(']'));
    let url = match has_port {
        true => format!("{scheme}://{at}{path}"),
        false => format!("{scheme}://{at}:{port}{path}"),
    };
    crate::remote::address(&url)?;
    Some(url)
}

fn check_id(id: &str) -> EsResult<()> {
    let good = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let bytes = id.as_bytes();
    let is_id = bytes.iter().all(|b| good(*b) || matches!(b, b'-' | b'_'))
        && bytes.first().is_some_and(|b| good(*b))
        && bytes.last().is_some_and(|b| good(*b));
    match is_id {
        true => Ok(()),
        false => Err(not_valid(&format!(
            "Invalid inference_id; '{id}' can contain lowercase alphanumeric (a-z and 0-9), hyphens or underscores; must start and end with alphanumeric"
        ))),
    }
}

fn check_task(task: &str) -> EsResult<()> {
    match TASKS.contains(&task) || task == "any" {
        true => Ok(()),
        false => Err(bad(format!("Unknown task_type [{task}]"))),
    }
}

fn body_of(req: &Request) -> EsResult<Map<String, J>> {
    match crate::api::body_json(req)? {
        J::Object(o) => Ok(o),
        J::Null => Err(EsError::new(400, "parse_exception", "request body is required")),
        _ => Err(EsError::parsing(
            "Failed to parse object: expecting token of type [START_OBJECT]",
        )),
    }
}

/// The endpoint a request describes; the number of dimensions is still to be learned, unless it is said.
fn described(task: &str, id: &str, mut body: Map<String, J>) -> EsResult<Endpoint> {
    let service = match body.remove("service") {
        Some(J::String(s)) => s,
        _ => return Err(bad("Inference endpoint configuration is missing the [service] setting")),
    };
    if service != "openai" {
        const OTHERS: &str = "ai21 alibabacloud-ai-search amazon_sagemaker amazonbedrock anthropic azureaistudio azureopenai cohere contextualai custom deepseek elastic elasticsearch elser googleaistudio googlevertexai groq hugging_face hugging_face_elser jinaai llama mistral nvidia openshift_ai voyageai watsonxai";
        return Err(match OTHERS.split(' ').any(|s| s == service) {
            true => EsError::unsupported(format!(
                "the inference service [{service}] (a service that speaks the protocol of OpenAI can be named by [url] of the service [openai])"
            )),
            false => bad(format!("Unknown service [{service}]")),
        });
    }
    if matches!(task, "completion" | "chat_completion") {
        return Err(EsError::unsupported(format!(
            "the task type [{task}] of the inference service [openai]"
        )));
    }
    if task != DENSE {
        return Err(bad(format!("The [openai] service does not support task type [{task}]")));
    }
    let mut s = match body.remove("service_settings") {
        Some(J::Object(o)) => o,
        _ => return Err(bad("Missing required field [service_settings]")),
    };
    const SCOPE: &str = "service_settings";
    let key = api_key(&mut s)?;
    let model = text(&mut s, "model_id", SCOPE)?
        .ok_or_else(|| invalid("[service_settings] does not contain the required setting [model_id]"))?;
    let key = key.ok_or_else(|| invalid("[secret_settings] does not contain the required setting [api_key]"))?;
    let mut out = Map::from_iter([("model_id".to_string(), J::String(model))]);
    if let Some(url) = text(&mut s, "url", SCOPE)? {
        if whole(&url).is_none() {
            let why = match url.contains("://") {
                true => "Expected http or https, a host and a path",
                false => "Expected scheme name",
            };
            // (without the name and the password that may stand in it)
            let shown = url.rsplit('@').next().unwrap_or_default();
            return Err(invalid(format!(
                "[service_settings] Invalid url [{shown}] received for field [url]. Error: unable to parse url [{shown}]. Reason: {why}"
            )));
        }
        out.insert("url".into(), J::String(url));
    }
    if let Some(org) = text(&mut s, "organization_id", SCOPE)? {
        if !org.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(invalid("[service_settings] [organization_id] has signs that none has"));
        }
        out.insert("organization_id".into(), J::String(org));
    }
    let similarity = text(&mut s, "similarity", SCOPE)?.unwrap_or_else(|| "dot_product".into());
    if !["cosine", "dot_product", "l2_norm"].contains(&similarity.as_str()) {
        return Err(invalid(format!(
            "[service_settings] Invalid value [{similarity}] received. [similarity] must be one of [cosine, dot_product, l2_norm]"
        )));
    }
    out.insert("similarity".into(), J::String(similarity));
    let dims = positive(&mut s, "dimensions", SCOPE, "integer", MOST_DIMS as u64)?;
    out.insert("dimensions".into(), json!(dims));
    if let Some(n) = positive(&mut s, "max_input_tokens", SCOPE, "integer", i32::MAX as u64)? {
        out.insert("max_input_tokens".into(), json!(n));
    }
    let rate = rate_limit(&mut s)?.unwrap_or(3000);
    out.insert("rate_limit".into(), json!({"requests_per_minute": rate}));
    unknown(&s, "openai")?;
    let chunking = Chunking::parse(&body.remove("chunking_settings").unwrap_or(J::Null))?;
    let task_settings = task_settings(body.remove("task_settings"))?;
    unknown(&body, "openai")?;
    Ok(Endpoint {
        id: id.to_string(),
        def: Arc::new(json!({
            "task_type": task,
            "service": service,
            "service_settings": out,
            "task_settings": task_settings,
            "chunking_settings": chunking.json(),
            // (the service is asked for that many only when the number was given)
            "dimensions_given": dims.is_some(),
            "secret": {"api_key": key},
        })),
    })
}

fn create(srv: &Server, req: &Request, task: &str, id: &str) -> EsResult<Response> {
    check_id(id)?;
    check_task(task)?;
    let mut e = described(task, id, body_of(req)?)?;
    let exists = || {
        let why = format!("Inference endpoint [{id}] already exists");
        EsError::new(400, "resource_already_exists_exception", why)
    };
    if Endpoint::find(srv, id).is_some() {
        return Err(exists());
    }
    let got = try_out(&e)?;
    match e.settings()["dimensions"].as_u64() {
        Some(want) if want != got as u64 => {
            return Err(bad(format!(
                "The retrieved embeddings size [{got}] does not match the size specified in the settings [{want}]. Please recreate the [{id}] configuration with the correct dimensions"
            )))
        }
        _ => Arc::make_mut(&mut e.def)["service_settings"]["dimensions"] = json!(got),
    }
    // (another may have made it meanwhile)
    if !srv.meta_replace(SECTION, id, None, Some((*e.def).clone()))? {
        return Err(exists());
    }
    answer(&e.shown())
}

fn update(srv: &Server, req: &Request, task: Option<&str>, id: &str) -> EsResult<Response> {
    let mut body = match crate::api::body_json(req)? {
        J::Object(o) if !o.is_empty() => o,
        _ => return Err(bad("Request body is empty")),
    };
    let Some(task) = task else {
        return Err(bad("model is missing required setting [task_type]"));
    };
    let mut settings = object(body.remove("service_settings"), "service_settings")?;
    let key = api_key(&mut settings)?;
    let rate = rate_limit(&mut settings)?;
    unknown(&settings, "openai")?;
    let given = body
        .remove("task_settings")
        .map(|t| task_settings(Some(t)))
        .transpose()?;
    unknown(&body, "openai")?;
    for _ in 0..50 {
        let old = Endpoint::get(srv, id)?;
        of_task(&old, task)?;
        let mut new = old.clone();
        let def = Arc::make_mut(&mut new.def);
        if let Some(key) = &key {
            def["secret"]["api_key"] = json!(key);
        }
        if let Some(rate) = rate {
            def["service_settings"]["rate_limit"]["requests_per_minute"] = json!(rate);
        }
        if let (Some(given), Some(t)) = (&given, def["task_settings"].as_object_mut()) {
            t.extend(given.clone());
        }
        try_out(&new)?;
        if srv.meta_replace(SECTION, id, Some(&old.def), Some((*new.def).clone()))? {
            return answer(&new.shown());
        }
    }
    Err(EsError::new(
        503,
        "process_cluster_event_timeout_exception",
        format!("the inference endpoint [{id}] is being changed by others all the time"),
    ))
}

fn of_task(e: &Endpoint, task: &str) -> EsResult<()> {
    check_task(task)?;
    let has = e.def["task_type"].as_str().unwrap_or("");
    match task == "any" || task == has {
        true => Ok(()),
        false => Err(bad(format!(
            "Requested task type [{task}] does not match the inference endpoint's task type [{has}]"
        ))),
    }
}

fn delete(srv: &Server, req: &Request, task: Option<&str>, id: &str) -> EsResult<Response> {
    let e = Endpoint::get(srv, id)?;
    task.map_or(Ok(()), |t| of_task(&e, t))?;
    let flag = |k: &str| matches!(req.param(k), Some("" | "true"));
    let (dry, force) = (flag("dry_run"), flag("force"));
    let used: Vec<String> = match force && !dry {
        true => Vec::new(),
        false => {
            let cat = srv.cat().clone();
            let uses = |i: &Arc<crate::index::Index>| crate::semantic::uses(&i.mapping(), id);
            cat.indices
                .values()
                .filter(|i| uses(i))
                .map(|i| i.name.clone())
                .collect()
        }
    };
    let why = format!(
        "Inference endpoint {id} is being used in the mapping for indexes: [{}]. Ensure that no index mappings are using this inference endpoint, or use force to ignore this warning and delete the inference endpoint.",
        used.join(", ")
    );
    if dry {
        let mut out = json!({"acknowledged": false, "pipelines": [], "indexes": used});
        if !used.is_empty() {
            out["error_message"] = json!(why);
        }
        return answer(&out);
    }
    if !used.is_empty() {
        return Err(EsError::new(409, "status_exception", why));
    }
    srv.meta_delete(SECTION, id)?;
    answer(&json!({"acknowledged": true, "pipelines": [], "indexes": []}))
}

fn list(srv: &Server, task: Option<&str>) -> EsResult<Response> {
    task.map_or(Ok(()), check_task)?;
    let of_task = |e: &Endpoint| task.is_none_or(|t| t == "any" || e.def["task_type"] == t);
    let all = srv.meta(SECTION).into_iter().map(|(id, def)| Endpoint { id, def });
    let shown: Vec<J> = all.filter(of_task).map(|e| e.shown()).collect();
    answer(&json!({"endpoints": shown}))
}

/// Whether there is an endpoint at all.
pub(crate) fn any(srv: &Server) -> bool {
    srv.with_meta(SECTION, |m| m.is_some_and(|m| !m.is_empty()))
}

fn answer(v: &J) -> EsResult<Response> {
    Ok(Response::json(200, crate::util_fmt::to_vec(v)))
}

fn wrong_field(k: &str, why: impl std::fmt::Display) -> EsError {
    EsError::x_content(format!("[{{pos}}] [cluster:internal/xpack/inference] {why}")).at_key(k)
}

fn infer(srv: &Server, req: &Request, task: Option<&str>, id: &str) -> EsResult<Response> {
    let mut body = body_of(req)?;
    const KNOWN: [&str; 3] = ["input", "input_type", "task_settings"];
    if let Some(k) = body.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        return Err(wrong_field(k, format!("unknown field [{k}]")));
    }
    let input: Vec<String> = match body.remove("input") {
        None => return Err(not_valid("Field [input] cannot be null")),
        Some(J::String(s)) => vec![s],
        Some(J::Array(a)) if a.is_empty() => return Err(not_valid("Field [input] cannot be an empty array")),
        Some(J::Array(a)) => {
            let text = |v: J| match v {
                J::String(s) => Ok(s),
                _ => Err(wrong_field("input", "failed to parse field [input]").at_value("input")),
            };
            a.into_iter().map(text).collect::<EsResult<_>>()?
        }
        Some(v) => {
            let token = crate::vectors::token_name(&v);
            return Err(
                wrong_field("input", format!("input doesn't support values of type: {token}")).at_value("input"),
            );
        }
    };
    let e = Endpoint::get(srv, id)?;
    if let Some(task) = task {
        check_task(task)?;
        let has = e.def["task_type"].as_str().unwrap_or("");
        if task != "any" && task != has {
            return Err(bad(format!(
                "Incompatible task_type, the requested type [{task}] does not match the model type [{has}]"
            )));
        }
    }
    match body.get("input_type").map(crate::query::value_text).as_deref() {
        None | Some("null" | "unspecified") => {}
        Some(t @ ("ingest" | "search" | "classification" | "clustering" | "internal_search" | "internal_ingest")) => {
            return Err(invalid(format!(
                "Invalid input_type [{t}]. The input_type option is not supported by this service"
            )))
        }
        Some(_) => return Err(wrong_field("input_type", "failed to parse field [input_type]").at_value("input_type")),
    }
    let given = task_settings(body.remove("task_settings"))?;
    let user = given.get("user").and_then(J::as_str);
    let time = req.param("timeout").and_then(crate::util::parse_duration);
    let texts: Vec<&str> = input.iter().map(String::as_str).collect();
    // (no time at all: the answer of the service is waited for all the same, as there)
    let made = embed(&e, &texts, user, time.filter(|t| !t.is_zero()))?;
    let made: Vec<J> = made.into_iter().map(|v| json!({ "embedding": v })).collect();
    answer(&json!({ DENSE: made }))
}

fn services(task: Option<&str>) -> EsResult<Response> {
    task.map_or(Ok(()), check_task)?;
    let texts = |label: &str, required: bool, sensitive: bool, updatable: bool| {
        json!({
            "label": label, "required": required, "sensitive": sensitive, "updatable": updatable,
            "type": "str", "supported_task_types": [DENSE],
        })
    };
    let ours = json!({
        "service": "openai",
        "name": "OpenAI",
        "task_types": [DENSE],
        "configurations": {
            "api_key": texts("API Key", true, true, true),
            "model_id": texts("Model ID", true, false, false),
            "url": texts("URL", false, false, false),
            "organization_id": texts("Organization ID", false, false, false),
        }
    });
    let given = task.is_none_or(|t| t == DENSE || t == "any");
    answer(&J::Array(given.then_some(ours).into_iter().collect()))
}

pub(crate) fn route(srv: &Server, req: &Request, parts: &[&str]) -> EsResult<Response> {
    let stream = |task: &str| {
        Err(EsError::new(
            405,
            "status_exception",
            format!("Streaming is not allowed for service [openai] and task [{task}]. Supported tasks: [completion,chat_completion]"),
        ))
    };
    match (req.method.as_str(), parts) {
        ("GET", [] | ["_all"]) => list(srv, None),
        ("GET", ["_services"]) => services(None),
        ("GET", ["_services", task]) => services(Some(task)),
        ("GET", [task, "_all"]) => list(srv, Some(task)),
        ("GET", [id]) => answer(&json!({"endpoints": [Endpoint::get(srv, id)?.shown()]})),
        ("GET", [task, id]) => {
            check_task(task)?;
            let e = Endpoint::get(srv, id)?;
            of_task(&e, task)?;
            answer(&json!({"endpoints": [e.shown()]}))
        }
        ("PUT", [id, "_update"]) => update(srv, req, None, id),
        ("PUT", [task, id, "_update"]) => update(srv, req, Some(task), id),
        ("PUT", [id]) => {
            check_id(id)?;
            Err(bad("model is missing required setting [task_type]"))
        }
        ("PUT", [task, id]) => create(srv, req, task, id),
        ("POST", [_, "_stream"]) => stream("any"),
        ("POST", [task, _, "_stream"]) => stream(task),
        ("POST", [id]) => infer(srv, req, None, id),
        ("POST", [task, id]) => infer(srv, req, Some(task), id),
        ("DELETE", [id]) if *id != "_all" => delete(srv, req, None, id),
        ("DELETE", [task, id]) => delete(srv, req, Some(task), id),
        (m, _) => Err(EsError::new(
            405,
            "method_not_allowed_exception",
            format!("Incorrect HTTP method for uri [{}] and method [{m}]", req.path),
        )),
    }
}

// ------------------------------------------------------------------ the service

#[derive(serde::Deserialize)]
struct Made {
    data: Vec<Vector>,
}

#[derive(serde::Deserialize)]
struct Vector {
    index: Option<usize>,
    embedding: Numbers,
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum Numbers {
    List(Vec<f32>),
    /// base64 of little-endian floats
    Text(String),
}

impl Numbers {
    fn floats(self) -> Option<Vec<f32>> {
        let v = match self {
            Numbers::List(v) => v,
            Numbers::Text(t) => {
                let bytes = base64::engine::general_purpose::STANDARD.decode(t).ok()?;
                let (floats, rest) = bytes.as_chunks::<4>();
                if !rest.is_empty() {
                    return None;
                }
                floats.iter().map(|b| f32::from_le_bytes(*b)).collect()
            }
        };
        (!v.is_empty() && v.len() <= MOST_DIMS && v.iter().all(|x| x.is_finite())).then_some(v)
    }
}

/// When the next request to each endpoint may go out ([`paced`]).
static NEXT: Mutex<Option<HashMap<String, Instant>>> = Mutex::new(None);

/// Waits until the rate limit of the endpoint lets a request go; a second of them may go at once.
fn paced(e: &Endpoint, end: Instant) -> EsResult<()> {
    let rate = e.settings()["rate_limit"]["requests_per_minute"]
        .as_u64()
        .unwrap_or(3000);
    let each = Duration::from_secs(60) / u32::try_from(rate.max(1)).unwrap_or(u32::MAX);
    let now = Instant::now();
    let wait = {
        let mut all = NEXT.lock().unwrap_or_else(|p| p.into_inner());
        let all = all.get_or_insert_with(HashMap::new);
        // (those of endpoints that are gone, or stand still)
        all.retain(|_, at| *at > now);
        let next = all.get(&e.id).copied().unwrap_or(now);
        let wait = next.saturating_duration_since(now + Duration::from_secs(1));
        if now + wait >= end {
            return Err(EsError::new(
                429,
                "status_exception",
                format!("the rate limit of the inference endpoint [{}] is reached", e.id),
            ));
        }
        all.insert(e.id.clone(), next + each);
        wait
    };
    pause(wait)
}

fn pause(time: Duration) -> EsResult<()> {
    let until = Instant::now() + time;
    loop {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(());
        }
        std::thread::sleep(left.min(Duration::from_millis(100)));
        crate::search::check_time("the inference service was still to be asked")?;
    }
}

/// The part of a text the service is sent: `max_input_tokens` of the endpoint, a token taken for three letters.
fn shortened<'t>(e: &Endpoint, text: &'t str) -> &'t str {
    let most = e.settings()["max_input_tokens"].as_u64().map(|n| 3 * n as usize);
    let end = most.and_then(|n| text.char_indices().nth(n));
    end.map_or(text, |(end, _)| &text[..end])
}

/// A vector for each text, of the size the endpoint has.
pub(crate) fn embed(
    e: &Endpoint,
    texts: &[&str],
    user: Option<&str>,
    time: Option<Duration>,
) -> EsResult<Vec<Vec<f32>>> {
    let made = vectors(e, texts, user, time)?;
    let dims = e.settings()["dimensions"].as_u64().unwrap_or(0);
    match made.iter().find(|v| v.len() as u64 != dims) {
        Some(v) => Err(stranger(
            e,
            &format!("a vector of [{}] dimensions, not [{dims}]", v.len()),
        )),
        None => Ok(made),
    }
}

/// How many texts the services take in a request, by endpoint, as their speed has shown: a service that is rented makes
/// hundreds of vectors in a second, a model on a processor at home perhaps one.
static PORTIONS: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

struct Portion<'e>(&'e str);

impl Portion<'_> {
    fn get(&self) -> usize {
        let all = PORTIONS.lock().unwrap_or_else(|p| p.into_inner());
        all.as_ref().and_then(|a| a.get(self.0)).copied().unwrap_or(FIRST)
    }

    fn set(&self, n: usize) {
        let mut all = PORTIONS.lock().unwrap_or_else(|p| p.into_inner());
        let all = all.get_or_insert_with(HashMap::new);
        // (those of endpoints that are gone are not worth a list of their own)
        if all.len() >= 10_000 {
            all.clear();
        }
        all.insert(self.0.to_string(), n.clamp(1, TEXTS));
    }

    /// `n` texts took `time`: as many as fit into [`AIM`] come next, but not many times more at once.
    fn took(&self, n: usize, time: Duration) {
        let fit = AIM.as_secs_f64() / time.as_secs_f64().max(1e-3) * n as f64;
        let now = self.get();
        // (a quick request of few texts says little of how many more would do: most of its time is the way there)
        if time > AIM || n >= now {
            self.set((fit as usize).min(n * 4));
        }
    }
}

/// `time`: for all of them together; without it each request has [`TIMEOUT`].
fn vectors(e: &Endpoint, texts: &[&str], user: Option<&str>, time: Option<Duration>) -> EsResult<Vec<Vec<f32>>> {
    let _place = Place::take()?;
    let end = time.map(|t| Instant::now() + t.min(Duration::from_secs(600)));
    let portion = Portion(&e.id);
    let mut out: Vec<Vec<f32>> = Vec::with_capacity(texts.len());
    let mut rest = texts;
    while !rest.is_empty() {
        crate::search::check_time("the inference service was still to be asked")?;
        let mut bytes = 0;
        let fits = rest.iter().take(portion.get()).take_while(|t| {
            bytes += t.len();
            bytes <= BYTES
        });
        let (now, later) = rest.split_at(fits.count().max(1));
        let part: Vec<&str> = now.iter().map(|t| shortened(e, t)).collect();
        let begun = Instant::now();
        let left = end.map_or(TIMEOUT, |end| end.saturating_duration_since(begun));
        match ask(e, &part, user, left) {
            Ok(made) => {
                portion.took(now.len(), begun.elapsed());
                out.extend(made);
                rest = later;
            }
            // (too much for the time: less of it may do)
            Err(Unmade::Late(_)) if now.len() > 1 && end.is_none() => portion.set(now.len() / 4),
            Err(Unmade::Late(why) | Unmade::Failed(why)) => return Err(why),
        }
    }
    Ok(out)
}

/// Why there are no vectors.
enum Unmade {
    /// The service had not answered when the time was over.
    Late(EsError),
    Failed(EsError),
}

impl From<EsError> for Unmade {
    fn from(e: EsError) -> Unmade {
        Unmade::Failed(e)
    }
}

/// The size of the vectors the service makes: whether it can be reached, and takes the key, is told by that, too.
fn try_out(e: &Endpoint) -> EsResult<usize> {
    let made = vectors(e, &["how big"], None, None)?;
    Ok(made.first().map_or(0, Vec::len))
}

fn stranger(e: &Endpoint, what: &str) -> EsError {
    let why = format!("The service of the inference endpoint [{}] answered with {what}", e.id);
    EsError::new(502, "status_exception", why)
}

/// One request to the service, sent again where it may have more luck.
fn ask(e: &Endpoint, texts: &[&str], user: Option<&str>, time: Duration) -> Result<Vec<Vec<f32>>, Unmade> {
    let url = e.settings()["url"].as_str().unwrap_or(OPENAI_URL);
    let url = whole(url).ok_or_else(|| bad(format!("Invalid url [{url}]")))?;
    let at = crate::remote::address(&url).map_or("", |a| a.1).to_ascii_lowercase();
    let allowed = HOSTS.read().unwrap_or_else(|p| p.into_inner());
    if !allowed.iter().any(|h| crate::util::stars(h, &at)) {
        return Err(EsError::illegal(format!(
            "[{at}] is not a service this server may call: it has to be started with it in --inference-hosts"
        ))
        .into());
    }
    drop(allowed);
    let mut body = json!({"input": texts, "model": e.settings()["model_id"], "encoding_format": "base64"});
    if e.def["dimensions_given"] == true {
        body["dimensions"] = e.settings()["dimensions"].clone();
    }
    if let Some(user) = user.or(e.def["task_settings"]["user"].as_str()) {
        body["user"] = json!(user);
    }
    let key = e.def["secret"]["api_key"].as_str().unwrap_or("");
    let mut headers = vec![("Authorization".to_string(), format!("Bearer {key}"))];
    if let Some(org) = e.settings()["organization_id"].as_str() {
        headers.push(("OpenAI-Organization".into(), org.to_string()));
    }
    // (numbers as text take some 20 bytes each)
    let limit = (1 << 20) + texts.len() * MOST_DIMS * 24;
    let end = Instant::now() + time;
    let mut wait = Duration::from_millis(500);
    let bytes = loop {
        paced(e, end)?;
        let left = end
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(100));
        let agent = crate::remote::agent(CONNECT.min(left), left, None);
        let sent = Instant::now();
        let failed = match crate::remote::exchange(&agent, "POST", &url, &headers, Some(&body), limit, "<inference>") {
            Ok(b) => break b,
            Err(f) => f,
        };
        // (to make the vectors twice harms nobody)
        let again = failed.may_pass(true) || matches!(failed, Failed::Status(500, _));
        // (it was given the whole time, not what was left after others had failed)
        let late = matches!(failed, Failed::Lost { sent: true, .. }) && sent.elapsed() * 10 >= time * 9;
        if late {
            return Err(Unmade::Late(refused(e, failed)));
        }
        if !again || Instant::now() + wait >= end {
            return Err(refused(e, failed).into());
        }
        pause(wait)?;
        wait *= 2;
    };
    let made: Made = crate::api::guarded_reading(|| {
        crate::memgov::check_room(bytes.len(), "<inference>")?;
        crate::jsonin::from_slice(&bytes).map_err(|_| stranger(e, "no list of vectors"))
    })?;
    if made.data.len() != texts.len() {
        let what = format!("[{}] vectors for [{}] texts", made.data.len(), texts.len());
        return Err(stranger(e, &what).into());
    }
    let mut out: Vec<Option<Vec<f32>>> = vec![None; texts.len()];
    for (i, v) in made.data.into_iter().enumerate() {
        let place = out.get_mut(v.index.unwrap_or(i)).filter(|p| p.is_none());
        let place = place.ok_or_else(|| stranger(e, "vectors out of order"))?;
        let floats = v.embedding.floats();
        *place = Some(floats.ok_or_else(|| stranger(e, "something that is no vector"))?);
    }
    Ok(out.into_iter().flatten().collect())
}

/// What the service said, for the one who asked us. (Its text may tell about the key: it is cut short.)
fn refused(e: &Endpoint, f: Failed) -> EsError {
    let (status, said) = match f {
        Failed::Here(e) => return e,
        Failed::TooLarge => return stranger(e, "more than a list of vectors can be"),
        Failed::Lost { why, .. } => {
            let why = format!(
                "Failed to send a request to the service of the inference endpoint [{}]: {why}",
                e.id
            );
            return EsError::new(500, "status_exception", why);
        }
        Failed::Status(status, body) => (status, body),
    };
    let what = match status {
        401 => "an authentication error",
        429 => "a rate limit",
        300..=399 => "an unhandled redirection",
        500.. => "a server error",
        _ => "an unsuccessful",
    };
    let error: J = crate::jsonin::from_slice(said.as_bytes()).unwrap_or(J::Null);
    let error = error["error"]["message"]
        .as_str()
        .or(error["error"].as_str())
        .unwrap_or("");
    let mut why = format!(
        "Received {what} status code for request from inference entity id [{}] status [{status}]",
        e.id
    );
    if !error.is_empty() {
        let key = e.def["secret"]["api_key"].as_str().unwrap_or("\0");
        let short: String = error.replace(key, "***").chars().take(500).collect();
        why.push_str(&format!(". Error message: [{short}]"));
    }
    EsError::new(if status < 400 { 502 } else { status }, "status_exception", why)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portions_follow_the_speed_of_a_service() {
        let p = Portion("portions-of-a-test");
        assert_eq!(p.get(), FIRST);
        // (fast: more each time, up to the most)
        let mut seen = vec![p.get()];
        for _ in 0..3 {
            p.took(p.get(), AIM / 50);
            seen.push(p.get());
        }
        assert_eq!(seen, [16, 64, 256, 256]);
        // (a single text that was quick says nothing, one that was slow does)
        p.took(1, AIM / 25);
        assert_eq!(p.get(), 256);
        p.took(256, AIM * 4);
        assert_eq!(p.get(), 64);
        p.took(1, AIM * 2);
        assert_eq!(p.get(), 1);
        p.took(1, AIM / 5);
        assert_eq!(p.get(), 4);
    }
}
