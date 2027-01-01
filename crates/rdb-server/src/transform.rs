//! Transforms: the API `_transform`. A transform searches some indices and keeps in another one either a document for
//! each group of theirs, with aggregations over it (`pivot`: see [`shape`]), or the newest document of each group
//! (`latest`). It does this once, or goes on for ever and brings up to date the groups that new documents belong to
//! (see [`run`]).
//!
//! The definitions are documents of the cluster state (section [`SECTION`]), and so is how far each has come
//! ([`STATE`]): whichever node leads the cluster goes on with the work. A definition keeps the rights of who made or
//! changed it last, and its searches and writes are done with these.
use crate::api::{body_json, ok, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};
use std::time::{Duration, Instant};

mod run;
mod shape;
#[cfg(test)]
mod tests;

pub(crate) use run::{runner, Runs};

pub(crate) const SECTION: &str = "transforms";
/// How far a transform has come: a document for each that was started.
pub(crate) const STATE: &str = "transform_state";
/// Whether all of them pause (`set_upgrade_mode`): a document [`UPGRADE`] that says so.
const MODE: &str = "transform_mode";
const UPGRADE: &str = "upgrade";

/// The version Elasticsearch writes into definitions: that of their format.
const FORMAT: &str = "10.0.0";
const CONFIG: &str = "data_frame_transform_config";
const PIVOT: &str = "data_frame_transform_pivot";

const FREQUENCY: Duration = Duration::from_secs(60);
const PAGE: usize = 500;

fn not_found(id: &str) -> EsError {
    EsError::new(
        404,
        "resource_not_found_exception",
        format!("Transform with id [{id}] could not be found"),
    )
}

fn conflict(why: String) -> EsError {
    EsError::new(409, "status_exception", why)
}

/// What a request asks for that cannot be, as a list.
fn invalid(typ: &str, all: Vec<String>) -> EsResult<()> {
    if all.is_empty() {
        return Ok(());
    }
    let list: String = all
        .iter()
        .enumerate()
        .map(|(i, why)| format!("{}: {why};", i + 1))
        .collect();
    Err(EsError::new(400, typ, format!("Validation Failed: {list}")))
}

const REQUEST: &str = "action_request_validation_exception";
const VALIDATION: &str = "validation_exception";

/// `/_transform/..`
pub fn route(srv: &Server, req: &Request, parts: &[&str]) -> EsResult<Response> {
    let done = || ok(json!({"acknowledged": true}));
    match (req.method.as_str(), parts) {
        ("GET", []) => ok(listed(srv, req, "_all")?),
        ("GET", ["_stats"]) => ok(stats(srv, req, "_all")?),
        ("GET", ["_node_stats"]) => ok(node_stats(srv)),
        ("GET" | "POST", ["_preview"]) => {
            let body = body_json(req)?;
            if body.is_null() {
                return Err(no_preview());
            }
            let doc = shape::read("transform-preview", &body, true)?;
            ok(shape::preview(srv, &J::Object(doc))?)
        }
        ("GET" | "POST", [id, "_preview"]) => {
            let doc = srv.meta_doc(SECTION, id).ok_or_else(|| not_found(id))?;
            ok(shape::preview(srv, &doc)?)
        }
        ("POST", ["_upgrade"]) => {
            let n = srv.with_meta(SECTION, |m| m.map_or(0, |m| m.len()));
            ok(json!({"updated": 0, "no_action": n, "needs_update": 0}))
        }
        ("POST", ["set_upgrade_mode"]) => {
            let on = req.flag("enabled");
            let time = crate::params::timeout(req, WAIT, MOST_WAIT)?;
            crate::memgov::apart(|| srv.meta_put(MODE, UPGRADE, J::Bool(on)))?;
            // (what is written at this moment is written before the answer)
            let quiet = || srv.with_meta(STATE, |m| m.is_none_or(|m| !m.values().any(|s| s["busy"] == true)));
            if on && !until(time, quiet) {
                return Err(EsError::new(
                    408,
                    "status_exception",
                    "the upgrade mode is on, but some transforms are still writing: ask again until this is acknowledged",
                ));
            }
            done()
        }
        ("GET", [ids]) => ok(listed(srv, req, ids)?),
        ("GET", [ids, "_stats"]) => ok(stats(srv, req, ids)?),
        ("PUT", [id]) => {
            put(srv, req, id)?;
            done()
        }
        ("DELETE", [id]) => {
            delete(srv, req, id)?;
            done()
        }
        ("POST", [id, "_start"]) => {
            start(srv, req, id)?;
            done()
        }
        ("POST", [ids, "_stop"]) => {
            stop(srv, req, ids)?;
            done()
        }
        ("POST", [id, "_update"]) => ok(update(srv, req, id)?),
        ("POST", [id, "_reset"]) => {
            reset(srv, req, id)?;
            done()
        }
        ("POST", [id, "_schedule_now"]) => {
            if srv.meta_doc(SECTION, id).is_none() {
                return Err(not_found(id));
            }
            not_upgrading(srv, "schedule any")?;
            if srv.meta_doc(STATE, id).is_some_and(|s| s["started"] == true) {
                change(srv, id, |s| {
                    s.insert("asked".into(), crate::util::uuid().into());
                    Ok(())
                })?;
            }
            done()
        }
        _ => Ok(crate::methods::no_handler(req)),
    }
}

fn no_preview() -> EsError {
    EsError::new(
        400,
        "status_exception",
        "Please provide a transform [id] or the config object",
    )
}

/// Waits until it is so; `false`: it was not, for so long.
fn until(time: Duration, so: impl Fn() -> bool) -> bool {
    let end = Instant::now() + time;
    loop {
        if so() {
            return true;
        }
        // (nor for a client that has gone)
        if Instant::now() >= end || rdb_common::holders::is_over() {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

// ---------------------------------------------------------------------------------------------------------
// definitions

fn paused(srv: &Server) -> bool {
    srv.meta_doc(MODE, UPGRADE).is_some_and(|m| *m == true)
}

/// Refuses to do `what` while all are paused: nothing of them is to change then.
fn not_upgrading(srv: &Server, what: &str) -> EsResult<()> {
    match paused(srv) {
        true => Err(conflict(format!(
            "Cannot {what} Transform while the Transform feature is upgrading."
        ))),
        false => Ok(()),
    }
}

/// How long a request waits for what runs, if it does not say, and at most.
const WAIT: Duration = Duration::from_secs(30);
const MOST_WAIT: Duration = Duration::from_secs(86_400);

/// The names `expr` stands for, sorted; one that is not there is an error, a pattern only if the request says so.
fn named(srv: &Server, req: &Request, expr: &str) -> EsResult<Vec<String>> {
    let all: Vec<String> = srv.with_meta(SECTION, |m| m.map_or_else(Vec::new, |m| m.keys().cloned().collect()));
    let strict = req.param("allow_no_match") == Some("false");
    let mut missing = Vec::new();
    let mut out = crate::btree::BTreeSet::new();
    for one in expr.split(',').map(str::trim).filter(|o| !o.is_empty()) {
        let pattern = one == "_all" || one.contains('*');
        let fits = |n: &&String| match one {
            "_all" => true,
            p => crate::util::named(p, n),
        };
        let mut found = false;
        for n in all.iter().filter(fits) {
            found = true;
            out.insert(n.clone());
        }
        if !found && (!pattern || strict) {
            missing.push(one);
        }
    }
    match missing.is_empty() {
        true => Ok(out.into_iter().collect()),
        false => Err(not_found(&missing.join(","))),
    }
}

/// The part of the names a request asks for: `from` and `size`.
fn window(req: &Request) -> EsResult<(usize, usize)> {
    let number = |k: &str, default: i64| -> EsResult<i64> {
        let Some(t) = req.param(k) else { return Ok(default) };
        let n: i64 = t
            .parse()
            .map_err(|_| EsError::illegal(format!("Failed to parse int parameter [{k}] with value [{t}]")))?;
        match n < 0 {
            true => Err(EsError::illegal(format!("Parameter [{k}] cannot be < 0"))),
            false => Ok(n),
        }
    };
    let (from, size) = (number("from", 0)?, number("size", 100)?);
    if size > 1000 {
        invalid(
            REQUEST,
            vec!["Param [size] has a max acceptable value of [1000]".into()],
        )?;
    }
    Ok((from as usize, size as usize))
}

/// A definition as `GET` shows it.
fn shown(doc: &J, bare: bool) -> J {
    let mut out = Map::new();
    for (k, v) in doc.as_object().into_iter().flatten() {
        match k.as_str() {
            "stamp" => continue,
            "as" => {
                if let Some(a) = crate::apikeys::kept_shown(v).filter(|_| !bare) {
                    out.insert("authorization".into(), a);
                }
                continue;
            }
            "version" | "create_time" if bare => continue,
            _ => {}
        }
        crate::memgov::made(crate::util::json_heap(v), "<transform>");
        out.insert(k.clone(), v.clone());
    }
    let all = json!({"match_all": {}});
    if let Some(source) = out.get_mut("source").and_then(J::as_object_mut) {
        if bare && source.get("query") == Some(&all) {
            source.remove("query");
        }
    }
    J::Object(out)
}

fn listed(srv: &Server, req: &Request, ids: &str) -> EsResult<J> {
    let (from, size) = window(req)?;
    let names = named(srv, req, ids)?;
    let count = names.len();
    let bare = req.flag("exclude_generated");
    let docs = names
        .iter()
        .skip(from)
        .take(size)
        .filter_map(|n| srv.meta_doc(SECTION, n));
    let docs: Vec<J> = docs.map(|d| shown(&d, bare)).collect();
    Ok(json!({"count": count, "transforms": docs}))
}

fn check_id(id: &str) -> Option<String> {
    let edge = |c: Option<char>| c.is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    let inner = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_' | '.');
    if !(edge(id.chars().next()) && edge(id.chars().last()) && id.chars().all(inner)) {
        return Some(format!(
            "Invalid id; '{id}' can contain lowercase alphanumeric (a-z and 0-9), hyphens or underscores; must start and \
             end with alphanumeric"
        ));
    }
    (id.len() > 64).then(|| "The id cannot contain more than 64 characters.".into())
}

fn put(srv: &Server, req: &Request, id: &str) -> EsResult<()> {
    not_upgrading(srv, "create new")?;
    let body = body_json(req)?;
    let mut doc = shape::read(id, &body, false)?;
    let exists = || {
        let why = format!("Transform with id [{id}] already exists");
        EsError::new(400, "resource_already_exists_exception", why)
    };
    // (of one of this name that was deleted while it could not be written)
    let left = srv.meta_doc(STATE, id);
    if srv.meta_doc(SECTION, id).is_some() {
        return Err(exists());
    }
    doc.insert("as".into(), crate::apikeys::keep_caller(srv));
    let doc = J::Object(doc);
    shape::check(srv, &doc, !req.flag("defer_validation"))?;
    meanwhile("put", srv);
    crate::memgov::apart(|| {
        if !srv.meta_replace(SECTION, id, None, Some(doc))? {
            return Err(exists());
        }
        // (only what was seen: another request may have started the new one already)
        if let Some(left) = left {
            srv.meta_replace(STATE, id, Some(&left), None)?;
        }
        Ok(())
    })
}

/// The fields a definition may be changed in.
const UPDATED: [&str; 8] = [
    "source",
    "dest",
    "frequency",
    "sync",
    "description",
    "settings",
    "retention_policy",
    "_meta",
];

fn update(srv: &Server, req: &Request, id: &str) -> EsResult<J> {
    not_upgrading(srv, "update any")?;
    let body = body_json(req)?;
    let asked = shape::object(&body)?;
    if let Some(k) = asked.keys().find(|k| !UPDATED.contains(&k.as_str())) {
        let why = format!("[{{pos}}] [data_frame_transform_config_update] unknown field [{k}]");
        return Err(EsError::x_content(why).at_key(k));
    }
    let seen = srv.meta_doc(SECTION, id).ok_or_else(|| not_found(id))?;
    // the whole definition as a request would give it, read as such
    let mut whole = Map::new();
    for (k, v) in seen.as_object().into_iter().flatten() {
        if !matches!(k.as_str(), "id" | "version" | "create_time" | "stamp" | "as") {
            whole.insert(k.clone(), v.clone());
        }
    }
    for (k, v) in asked {
        match (k.as_str(), v) {
            ("retention_policy", J::Null) => {
                whole.remove(k);
            }
            (_, J::Null) => {}
            ("settings", J::Object(new)) => {
                let mut all = whole.get(k).and_then(J::as_object).cloned().unwrap_or_default();
                for (k, v) in new {
                    all.insert(k.clone(), v.clone());
                }
                whole.insert(k.clone(), J::Object(all));
            }
            _ => {
                whole.insert(k.clone(), v.clone());
            }
        }
    }
    if whole.contains_key("sync") != seen.get("sync").is_some() {
        let of = |there: bool| if there { "time" } else { "null" };
        return Err(EsError::new(
            400,
            "status_exception",
            format!(
                "Cannot change the current sync configuration of transform [{id}] from [{}] to [{}]",
                of(seen.get("sync").is_some()),
                of(whole.contains_key("sync"))
            ),
        ));
    }
    let mut doc = shape::read(id, &J::Object(whole), false)?;
    doc["create_time"] = seen["create_time"].clone();
    doc.insert("as".into(), crate::apikeys::keep_caller(srv));
    let same = |a: &J, b: &J| shown(a, true) == shown(b, true);
    let doc = J::Object(doc);
    if asked.is_empty() || (same(&doc, &seen) && doc["as"] == seen["as"]) {
        return Ok(shown(&seen, false));
    }
    shape::check(srv, &doc, !req.flag("defer_validation"))?;
    let out = shown(&doc, false);
    match crate::memgov::apart(|| srv.meta_replace(SECTION, id, Some(&seen), Some(doc)))? {
        true => Ok(out),
        false => Err(conflict(format!(
            "Transform [{id}] was changed by another request at the same time"
        ))),
    }
}

/// Stops the transform if it runs and the request forces it, else refuses to do `what` with it.
fn still(srv: &Server, req: &Request, id: &str, what: &str) -> EsResult<()> {
    let runs = |s: &J| s["started"] == true || s["busy"] == true;
    if !srv.meta_doc(STATE, id).is_some_and(|s| runs(&s)) {
        return Ok(());
    }
    if !req.flag("force") {
        return Err(conflict(format!(
            "Cannot {what} transform [{id}] as the task is running. Stop the task first"
        )));
    }
    halt(srv, id, false)?;
    // (one whose node has gone is not waited for: it finds that its state is not there any more)
    until(WAIT, || !is_busy(srv, id));
    Ok(())
}

fn is_busy(srv: &Server, id: &str) -> bool {
    srv.meta_doc(STATE, id).is_some_and(|s| s["busy"] == true)
}

fn delete(srv: &Server, req: &Request, id: &str) -> EsResult<()> {
    let doc = srv.meta_doc(SECTION, id).ok_or_else(|| not_found(id))?;
    not_upgrading(srv, "delete any")?;
    still(srv, req, id, "delete")?;
    if req.flag("delete_dest_index") {
        delete_dest(srv, &doc, false)?;
    }
    crate::memgov::apart(|| {
        srv.meta_delete(SECTION, id)?;
        srv.meta_delete(STATE, id)?;
        Ok(())
    })
}

/// Deletes the index the transform writes, also behind an alias; `own`: only one it has made.
fn delete_dest(srv: &Server, doc: &J, own: bool) -> EsResult<()> {
    let dest = doc["dest"]["index"].as_str().unwrap_or_default();
    let index = match own {
        true => srv.cat().indices.get(dest).cloned(),
        false => srv.cat().write_index(dest)?,
    };
    let Some(index) = index else {
        if !own && srv.meta_doc("data_streams", dest).is_some() {
            return Err(EsError::illegal(format!(
                "the destination [{dest}] is a data stream, and [delete_dest_index] deletes an index only"
            )));
        }
        return Ok(());
    };
    if own && !shape::is_own(&index, doc["id"].as_str().unwrap_or_default()) {
        return Ok(());
    }
    let path = format!("/{}", crate::util::url_encode(&index.name));
    match crate::memgov::apart(|| srv.dispatch("DELETE", &path, vec![], &J::Null)) {
        Err(e) if e.status != 404 => Err(e),
        _ => Ok(()),
    }
}

fn reset(srv: &Server, req: &Request, id: &str) -> EsResult<()> {
    let doc = srv.meta_doc(SECTION, id).ok_or_else(|| not_found(id))?;
    not_upgrading(srv, "reset any")?;
    still(srv, req, id, "reset")?;
    delete_dest(srv, &doc, true)?;
    crate::memgov::apart(|| srv.meta_delete(STATE, id))?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------------------
// starting and stopping

/// Changes the state of a transform, if it has one: it may have been deleted at this moment.
fn change(srv: &Server, id: &str, how: impl Fn(&mut Map<String, J>) -> EsResult<()>) -> EsResult<()> {
    change_or_make(srv, id, false, how)
}

fn change_or_make(
    srv: &Server,
    id: &str,
    make: bool,
    how: impl Fn(&mut Map<String, J>) -> EsResult<()>,
) -> EsResult<()> {
    let gone = std::cell::Cell::new(false);
    let r = crate::memgov::apart(|| {
        srv.meta_change(STATE, id, |s| {
            gone.set(s.is_none() && !make);
            if gone.get() {
                return Err(not_found(id));
            }
            let mut s = s.and_then(J::as_object).cloned().unwrap_or_default();
            how(&mut s)?;
            Ok(J::Object(s))
        })
    });
    match r {
        Err(_) if gone.get() => Ok(()),
        r => r,
    }
}

/// What a test does in the middle of something: others at the same time, or a failure.
#[cfg(test)]
type Meanwhile = std::cell::RefCell<Option<(&'static str, Box<dyn FnOnce(&Server)>)>>;
#[cfg(test)]
thread_local! {
    static MEANWHILE: Meanwhile = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn meanwhile(at: &str, srv: &Server) {
    let does = MEANWHILE.with(|m| m.borrow_mut().take_if(|(of, _)| *of == at));
    if let Some((_, does)) = does {
        does(srv);
    }
}

#[cfg(not(test))]
fn meanwhile(_: &str, _: &Server) {}

fn now() -> i64 {
    crate::util::now_ms() as i64
}

fn start(srv: &Server, req: &Request, id: &str) -> EsResult<()> {
    let from = match req.param("from") {
        None => None,
        Some(t) => {
            let opts = crate::datemath::DateOpts::new(None, None).map_err(EsError::illegal)?;
            let at = crate::datemath::resolve(&J::from(t), false, &opts);
            let wrong = |_| {
                invalid(REQUEST, vec![format!("Failed to parse date for [from] [{t}]")])
                    .err()
                    .unwrap_or_else(|| EsError::illegal("from"))
            };
            Some(at.map_err(wrong)?)
        }
    };
    let doc = srv.meta_doc(SECTION, id).ok_or_else(|| not_found(id))?;
    not_upgrading(srv, "start any")?;
    let refused = |s: &Map<String, J>| -> EsResult<()> {
        if let Some(why) = s.get("reason").and_then(J::as_str) {
            return Err(conflict(format!(
                "Unable to start transform [{id}] as it is in a failed state. Use force stop and then restart the \
                 transform once error is resolved. More details: [{why}]"
            )));
        }
        if s.get("started") == Some(&J::Bool(true)) {
            return Err(conflict(format!(
                "Cannot start transform [{id}] as it is already started."
            )));
        }
        Ok(())
    };
    if let Some(s) = srv.meta_doc(STATE, id).as_ref().and_then(|s| s.as_object()) {
        refused(s)?;
    }
    if from.is_some() && doc.get("sync").is_none() {
        return Err(EsError::new(
            400,
            "status_exception",
            "[from] parameter is currently not supported for batch (non-continuous) transforms",
        ));
    }
    shape::check(srv, &doc, true)?;
    // (with the rights of who made it: this is what it will write with)
    let caller = crate::apikeys::kept_caller(srv, &doc["as"])?;
    {
        let _as = crate::scope::enter(caller);
        shape::make_dest(srv, &doc)?;
    }
    meanwhile("start", srv);
    change_or_make(srv, id, true, |s| {
        refused(s)?;
        s.insert("started".into(), true.into());
        s.insert("run".into(), crate::util::uuid().into());
        s.remove("to_checkpoint");
        for k in ["failures", "error", "error_at"] {
            s.remove(k);
        }
        // (one that has ended does all of it once more)
        if doc.get("sync").is_none() && !s.contains_key("next") {
            s.insert("again".into(), true.into());
        }
        if let Some(from) = from {
            s.insert("bound".into(), from.into());
            s.remove("next");
        }
        Ok(())
    })?;
    // (it was deleted meanwhile: nobody would ever remove a state without a definition)
    if srv.meta_doc(SECTION, id).is_none() {
        crate::memgov::apart(|| srv.meta_delete(STATE, id))?;
        return Err(not_found(id));
    }
    Ok(())
}

/// The transform is to stop: now, or at the next checkpoint.
fn halt(srv: &Server, id: &str, at_checkpoint: bool) -> EsResult<()> {
    if srv.meta_doc(STATE, id).is_none() {
        return Ok(());
    }
    change(srv, id, |s| {
        if at_checkpoint && s.get("busy") == Some(&J::Bool(true)) && !s.contains_key("reason") {
            s.insert("to_checkpoint".into(), true.into());
            return Ok(());
        }
        s.insert("started".into(), false.into());
        for k in ["reason", "failed_at", "failures", "error", "error_at", "to_checkpoint"] {
            s.remove(k);
        }
        Ok(())
    })
}

fn stop(srv: &Server, req: &Request, ids: &str) -> EsResult<()> {
    // (before any of them is stopped)
    let time = crate::params::timeout(req, WAIT, MOST_WAIT)?;
    not_upgrading(srv, "stop any")?;
    let names = named(srv, req, ids)?;
    let force = req.flag("force");
    let at_checkpoint = req.flag("wait_for_checkpoint");
    if force && at_checkpoint {
        let why = "cannot set both [force] and [wait_for_checkpoint] to true";
        invalid(REQUEST, vec![why.into()])?;
    }
    for n in &names {
        let state = srv.meta_doc(STATE, n);
        let why = state.as_ref().and_then(|s| s["reason"].as_str());
        if let Some(why) = why.filter(|_| !force) {
            return Err(conflict(format!(
                "Unable to stop transform [{n}] as it is in a failed state. Use force stop to stop the transform. More \
                 details: [{why}]"
            )));
        }
    }
    for n in &names {
        halt(srv, n, at_checkpoint)?;
    }
    if !req.flag("wait_for_completion") {
        return Ok(());
    }

    let runs = |s: Arc<J>| s["busy"] == true || s["started"] == true;
    match until(time, || !names.iter().any(|n| srv.meta_doc(STATE, n).is_some_and(runs))) {
        true => Ok(()),
        false => Err(EsError::new(
            408,
            "status_exception",
            format!(
                "Could not stop the transforms [{}] as they timed out [{}].",
                names.join(","),
                req.param("timeout").unwrap_or("30s")
            ),
        )),
    }
}

// ---------------------------------------------------------------------------------------------------------
// statistics

/// The counters of a transform, in the order they are shown in.
const COUNTERS: [&str; 14] = [
    "pages_processed",
    "documents_processed",
    "documents_indexed",
    "documents_deleted",
    "trigger_count",
    "index_time_in_ms",
    "index_total",
    "index_failures",
    "search_time_in_ms",
    "search_total",
    "search_failures",
    "processing_time_in_ms",
    "processing_total",
    "delete_time_in_ms",
];
const AVERAGES: [&str; 3] = [
    "exponential_avg_checkpoint_duration_ms",
    "exponential_avg_documents_indexed",
    "exponential_avg_documents_processed",
];

fn state_name(srv: &Server, s: &J) -> &'static str {
    let is = |k: &str| s[k] == true;
    match () {
        _ if s["reason"].is_string() => "failed",
        _ if paused(srv) => "stopped",
        _ if is("busy") && (!is("started") || is("to_checkpoint")) => "stopping",
        _ if !is("started") => "stopped",
        _ if is("busy") => "indexing",
        _ => "started",
    }
}

/// The operations of each source that one request has asked for: many transforms may read the same.
type Sources = std::collections::HashMap<String, Option<crate::btree::BTreeMap<String, u64>>>;

/// How many operations the source had that the last checkpoint has not seen.
fn behind(srv: &Server, doc: &J, s: &J, sources: &mut Sources) -> Option<u64> {
    let none = Map::new();
    let seen = s["source"].as_object().unwrap_or(&none);
    let of = sources.entry(doc["source"]["index"].to_string());
    let now = of.or_insert_with(|| shape::operations(srv, doc)).as_ref()?;
    let mut n = 0;
    for (shard, all) in now {
        n += all.saturating_sub(seen.get(shard).and_then(J::as_u64).unwrap_or(0));
    }
    (n > 0).then_some(n)
}

/// `sources`: `None`, if it is not asked how far the transform is behind.
fn one_stats(srv: &Server, id: &str, doc: &J, node: &mut Option<J>, sources: Option<&mut Sources>) -> J {
    let state = srv.meta_doc(STATE, id);
    let null = J::Null;
    let s = state.as_deref().unwrap_or(&null);
    let live = run::live(srv, id);
    let name = state_name(srv, s);
    let mut out = Map::new();
    out.insert("id".into(), id.into());
    out.insert("state".into(), name.into());
    if let Some(why) = s["reason"].as_str() {
        out.insert("reason".into(), why.into());
    }
    if name != "stopped" {
        let node = node.get_or_insert_with(|| worker_node(srv));
        out.insert("node".into(), node.clone());
    }
    let mut counts = Map::new();
    for k in COUNTERS {
        let mut n = s["stats"][k].as_u64().unwrap_or(0);
        if k == "trigger_count" {
            n += live.as_ref().map_or(0, |l| l.triggers);
        }
        counts.insert(k.into(), n.into());
    }
    for k in AVERAGES {
        counts.insert(k.into(), s["stats"][k].as_f64().unwrap_or(0.0).into());
    }
    out.insert("stats".into(), J::Object(counts));
    let checkpoint = s["checkpoint"].as_u64().unwrap_or(0);
    let continuous = doc.get("sync").is_some();
    let mut last = json!({"checkpoint": checkpoint});
    if checkpoint > 0 {
        last["timestamp_millis"] = s["time"].clone();
        if continuous {
            last["time_upper_bound_millis"] = s["bound"].clone();
        }
    }
    let mut checkpointing = json!({"last": last});
    if let Some(next) = s.get("next").filter(|n| n.is_object()) {
        let mut shown = json!({"checkpoint": checkpoint + 1});
        if next["after"].is_object() {
            shown["position"] = json!({"indexer_position": next["after"]});
        }
        let processed = next["processed"].as_u64().unwrap_or(0);
        let mut progress = Map::new();
        if let Some(total) = next["total"].as_u64() {
            let done = processed.min(total);
            progress.insert("docs_remaining".into(), (total - done).into());
            progress.insert("total_docs".into(), total.into());
            let part = match total {
                0 => 100.0,
                _ => done as f64 * 100.0 / total as f64,
            };
            progress.insert("percent_complete".into(), part.into());
        }
        progress.insert("docs_indexed".into(), next["indexed"].as_u64().unwrap_or(0).into());
        progress.insert("docs_processed".into(), processed.into());
        shown["checkpoint_progress"] = J::Object(progress);
        shown["timestamp_millis"] = next["time"].clone();
        if continuous {
            shown["time_upper_bound_millis"] = next["bound"].clone();
        }
        checkpointing["next"] = shown;
    }
    if let Some(sources) = sources.filter(|_| checkpoint > 0 || s.get("next").is_some()) {
        if let Some(n) = behind(srv, doc, s, sources) {
            checkpointing["operations_behind"] = n.into();
        }
    }
    if s["changes_at"].is_i64() {
        checkpointing["changes_last_detected_at"] = s["changes_at"].clone();
    }
    let searched = live
        .and_then(|l| l.searched)
        .map(J::from)
        .or(s.get("searched_at").cloned());
    if let Some(at) = searched.filter(|_| continuous || name == "failed") {
        checkpointing["last_search_time"] = at;
    }
    out.insert("checkpointing".into(), checkpointing);
    out.insert("health".into(), health(s));
    J::Object(out)
}

fn health(s: &J) -> J {
    let issue = |typ: &str, what: &str, why: &J, n: u64, at: &J| json!([{"type": typ, "issue": what, "details": why, "count": n, "first_occurrence": at}]);
    if s["reason"].is_string() {
        let what = "Transform task state is [failed]";
        let issues = issue("transform_task_failed", what, &s["reason"], 1, &s["failed_at"]);
        return json!({"status": "red", "issues": issues});
    }
    match s["failures"].as_u64() {
        Some(n) if n > 0 => {
            let what = "Transform indexer failed";
            let issues = issue("transform_indexer_failed", what, &s["error"], n, &s["error_at"]);
            json!({"status": "yellow", "issues": issues})
        }
        _ => json!({"status": "green"}),
    }
}

/// The node that runs the transforms.
fn worker_node(srv: &Server) -> J {
    let shown = |id: &str, name: &str, addr: &str| json!({"id": id, "name": name, "ephemeral_id": id, "transport_address": addr, "attributes": {}});
    match srv.node.get() {
        None => shown(srv.node_name_of_ids(), &srv.conf.node_name, "127.0.0.1:9300"),
        Some(n) => {
            let id = crate::cluster::leader_of(n).unwrap_or_default();
            let addr = n.node_addr(&id).unwrap_or_default();
            shown(&id, &id, &addr)
        }
    }
}

fn stats(srv: &Server, req: &Request, ids: &str) -> EsResult<J> {
    let (from, size) = window(req)?;
    let names = match named(srv, req, ids) {
        Err(e) if e.status == 404 && req.param("allow_no_match") != Some("false") => Vec::new(),
        r => r?,
    };
    let count = names.len();
    let (mut node, mut sources) = (None, Sources::new());
    let mut out = Vec::new();
    for n in names.into_iter().skip(from).take(size) {
        if let Some(doc) = srv.meta_doc(SECTION, &n) {
            out.push(one_stats(srv, &n, &doc, &mut node, Some(&mut sources)));
        }
    }
    Ok(json!({"count": count, "transforms": out}))
}

fn node_stats(srv: &Server) -> J {
    let n = srv.with_meta(STATE, |m| {
        m.map_or(0, |m| m.values().filter(|s| s["started"] == true).count())
    });
    let node = worker_node(srv);
    let id = node["id"].as_str().unwrap_or_default().to_string();
    json!({
        id: {"scheduler": {"registered_transform_count": n, "peek_transform": null}},
        "total": {"scheduler": {"registered_transform_count": n}}
    })
}

/// A time as Elasticsearch writes it in a table: in the largest unit that fits, with one digit after the point.
fn time_text(ms: u64) -> String {
    for (of, unit) in [(86_400_000, "d"), (3_600_000, "h"), (60_000, "m"), (1000, "s")] {
        if ms >= of {
            let tenths = ms * 10 / of;
            return match tenths % 10 {
                0 => format!("{}{unit}", tenths / 10),
                t => format!("{}.{t}{unit}", tenths / 10),
            };
        }
    }
    // (zero is written in seconds)
    let unit = if ms == 0 { "s" } else { "ms" };
    format!("{ms}{unit}")
}

/// The columns of `_cat/transforms`; the first [`SHOWN`] are those shown when none are asked for.
const COLUMNS: [&str; 34] = [
    "id",
    "state",
    "checkpoint",
    "documents_processed",
    "checkpoint_progress",
    "last_search_time",
    "changes_last_detection_time",
    "create_time",
    "version",
    "source_index",
    "project_routing",
    "dest_index",
    "pipeline",
    "description",
    "transform_type",
    "frequency",
    "max_page_search_size",
    "docs_per_second",
    "reason",
    "search_total",
    "search_failure",
    "search_time",
    "index_total",
    "index_failure",
    "index_time",
    "documents_indexed",
    "delete_time",
    "documents_deleted",
    "trigger_count",
    "pages_processed",
    "processing_time",
    "checkpoint_duration_time_exp_avg",
    "indexed_documents_exp_avg",
    "processed_documents_exp_avg",
];
const SHOWN: usize = 7;

/// `GET /_cat/transforms`.
pub(crate) fn cat(srv: &Server, req: &Request, ids: Option<&str>) -> EsResult<Response> {
    let cols = COLUMNS;
    let (from, size) = window(req)?;
    let names = named(srv, req, ids.unwrap_or("_all"))?;
    let mut node = None;
    let day = |ms: &J| {
        ms.as_i64().map(|ms| {
            let zone = crate::tz::Zone::UTC;
            crate::datemath::format_date(Some("EEE MMM dd HH:mm:ss 'GMT' uuuu"), ms, &zone)
        })
    };
    let text = |v: &J| match v {
        J::Null => None,
        J::String(s) => Some(s.clone()),
        v => Some(v.to_string()),
    };
    let mut rows = Vec::new();
    for n in names.into_iter().skip(from).take(size) {
        let Some(doc) = srv.meta_doc(SECTION, &n) else { continue };
        let s = one_stats(srv, &n, &doc, &mut node, None);
        let (c, k) = (&s["checkpointing"], &s["stats"]);
        let time = |key: &str| k[key].as_u64().map(|ms| crate::cat::took(ms, time_text(ms)));
        let part = c["next"]["checkpoint_progress"]["percent_complete"].as_f64();
        let source: Vec<&str> = shape::texts(&doc["source"]["index"]);
        let average = |key: &str| k[key].as_f64().map(|f| format!("{f:.2}"));
        let plain = |col: &str| -> Option<String> {
            match col {
                "id" | "state" | "reason" => text(&s[col]),
                "checkpoint" => text(&c["last"]["checkpoint"]),
                "documents_processed"
                | "search_total"
                | "index_total"
                | "documents_indexed"
                | "documents_deleted"
                | "trigger_count"
                | "pages_processed" => text(&k[col]),
                "checkpoint_progress" => part.map(|p| format!("{p:.2}")),
                "last_search_time" => day(&c["last_search_time"]),
                "changes_last_detection_time" => day(&c["changes_last_detected_at"]),
                "create_time" => doc["create_time"].as_i64().map(crate::util_fmt::date_string),
                "version" | "description" => text(&doc[col]),
                "source_index" => Some(source.join(",")),
                "dest_index" => text(&doc["dest"]["index"]),
                "pipeline" => text(&doc["dest"]["pipeline"]),
                "transform_type" => Some(
                    if doc.get("sync").is_some() {
                        "continuous"
                    } else {
                        "batch"
                    }
                    .into(),
                ),
                "frequency" => text(&doc["frequency"]).or(Some("1m".into())),
                "max_page_search_size" => text(&doc["settings"][col]).or(Some(PAGE.to_string())),
                "docs_per_second" => text(&doc["settings"][col]).or(Some("-".into())),
                "search_failure" => text(&k["search_failures"]),
                "index_failure" => text(&k["index_failures"]),
                "checkpoint_duration_time_exp_avg" => average("exponential_avg_checkpoint_duration_ms"),
                "indexed_documents_exp_avg" => average("exponential_avg_documents_indexed"),
                "processed_documents_exp_avg" => average("exponential_avg_documents_processed"),
                _ => None,
            }
        };
        let row: Vec<Option<crate::cat::Cell>> = cols
            .iter()
            .map(|col| match *col {
                "search_time" => time("search_time_in_ms"),
                "index_time" => time("index_time_in_ms"),
                "delete_time" => time("delete_time_in_ms"),
                "processing_time" => time("processing_time_in_ms"),
                col => plain(col).map(Into::into),
            })
            .collect();
        rows.push(row);
    }
    let cells = |r: Vec<Option<crate::cat::Cell>>| r.into_iter().map(Into::into).collect();
    let rows: Vec<Vec<crate::cat::Cell>> = rows.into_iter().map(cells).collect();
    crate::cat::table_of(req, &cols, SHOWN, cols.len(), rows)
}
