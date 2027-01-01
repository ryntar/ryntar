//! Synonym sets (`_synonyms`): named lists of rules that the filters `synonym` and `synonym_graph` of search analyzers
//! take by `synonyms_set`. The sets are documents of the cluster. An index keeps the rules its analyzers were made of
//! beside the files of them ([`crate::analysis_files`]): a change of a set makes the analyzers anew on every node.
use crate::analysis_files::{analyzers_with, Files};
use crate::api::{guarded_reading, Server};
use crate::bodyin::{token, Body, Cause};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::Index;
use rdb_common::sync::Arc;
use serde_json::{json, value::RawValue, Map, Value as J};

pub(crate) const SECTION: &str = "synonyms";
const MAX_RULES: usize = 100_000;
const MAX_WINDOW: i64 = 10_000;
/// The rules of a set in bytes: an index keeps no more than that of all its files and sets.
const MAX_TEXT: usize = crate::analysis_files::MAX_TOTAL;

fn no_set(name: &str) -> EsError {
    EsError::new(
        404,
        "resource_not_found_exception",
        format!("synonyms set [{name}] not found"),
    )
}

fn invalid(why: &[String]) -> EsError {
    let all: String = why
        .iter()
        .enumerate()
        .map(|(i, w)| format!("{}: {w};", i + 1))
        .collect();
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: {all}"),
    )
}

/// The rules of a set by their ids, in the order of these.
fn rules_of(set: &J) -> Option<&Map<String, J>> {
    set["rules"].as_object()
}

/// The rules of the set `name`, one on a line.
pub(crate) fn text(srv: &Server, name: &str) -> Option<String> {
    let set = srv.meta_doc(SECTION, name)?;
    let rules = rules_of(&set)?;
    let mut out = String::new();
    for r in rules.values().filter_map(J::as_str) {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(r);
    }
    Some(out)
}

// ------------------------------------------------------------------ the bodies

impl<'a> Body<'a> {
    /// The rules of the body of a set: the id, if one is given, and the text of each.
    fn set(&self) -> Result<Vec<(Option<String>, String)>, Cause> {
        const NAME: &str = "synonyms_set";
        let [given] = self.fields(NAME, self.object(NAME)?, [NAME]).map_err(|e| e.1)?;
        let given = given.ok_or_else(|| EsError::illegal(format!("Required [{NAME}]")).cause())?;
        // (the field as a whole, for a reason inside of it)
        let within = |(at, cause): (&str, Cause)| {
            let mut all = self.cause(at, format!("[{NAME}] failed to parse field [{NAME}]"));
            all.insert("caused_by".into(), cause.into());
            all
        };
        let rule = |text: &'a str| {
            let [id, words] = self.fields("synonym_rule", text, ["id", "synonyms"])?;
            let id = id.filter(|v| *v != "null");
            let id = id.map(|v| self.string("synonym_rule", "id", v)).transpose()?;
            let words = words.map(|v| self.string("synonym_rule", "synonyms", v)).transpose()?;
            // (known at the closing brace)
            let missing = || (&text[text.len() - 1..], EsError::illegal("Required [synonyms]").cause());
            Ok((id, words.ok_or_else(missing)?))
        };
        match token(given) {
            "START_OBJECT" => Ok(vec![rule(given).map_err(within)?]),
            "START_ARRAY" => {
                let list: Vec<&RawValue> = self.read(given)?;
                crate::memgov::made(list.len().min(MAX_RULES) * 128, "<synonyms>");
                if list.len() > MAX_RULES {
                    // (each is counted only: too many are refused whatever they say)
                    return Ok(vec![(None, String::new()); MAX_RULES + 1]);
                }
                let mut out = Vec::with_capacity(list.len());
                let mut left = list.iter().map(|v| v.get());
                while let Some(v) = left.next() {
                    let v = match token(v) {
                        "START_OBJECT" => v,
                        "START_ARRAY" => {
                            let e =
                                EsError::new(400, "illegal_state_exception", "expected value but got [START_ARRAY]");
                            return Err(within((v, e.cause())));
                        }
                        // (a single value is passed over if an object follows)
                        _ => match left.next().unwrap_or(&given[given.len() - 1..]) {
                            next if token(next) == "START_OBJECT" => next,
                            next => {
                                let why = format!("[synonym_rule] Expected START_OBJECT but was: {}", token(next));
                                return Err(within((next, self.cause(next, why))));
                            }
                        },
                    };
                    out.push(rule(v).map_err(within)?);
                }
                Ok(out)
            }
            other => Err(self.cause(
                given,
                format!("[{NAME}] {NAME} doesn't support values of type: {other}"),
            )),
        }
    }

    /// The text of the body of one rule.
    fn rule(&self) -> Result<String, Cause> {
        const NAME: &str = "synonyms";
        let [words] = self.fields(NAME, self.object(NAME)?, [NAME]).map_err(|e| e.1)?;
        let words = words.ok_or_else(|| EsError::illegal(format!("Required [{NAME}]")).cause())?;
        self.string(NAME, NAME, words).map_err(|e| e.1)
    }
}

fn read<T>(req: &Request, f: impl Fn(&Body) -> Result<T, Cause>) -> EsResult<T> {
    guarded_reading(|| {
        let text = String::from_utf8_lossy(&req.body);
        f(&Body(&text)).map_err(|cause| {
            let mut e = EsError::illegal(format!("Failed to parse: {text}"));
            e.extra.push(("caused_by".into(), cause.into()));
            e
        })
    })
}

/// What is wrong with the text of a rule.
fn wrong(rule: &str) -> Option<String> {
    if rule.is_empty() {
        return Some("[synonyms] field can't be empty".into());
    }
    let sides = crate::synonyms::split(rule, "=>");
    if sides.len() > 2 {
        return Some(format!(
            "More than one explicit mapping specified in the same synonyms rule: [{rule}]"
        ));
    }
    let blank = |side: &String| {
        let words = crate::synonyms::split(side, ",");
        words.iter().any(|w| crate::synonyms::trim(w).is_empty())
    };
    sides
        .iter()
        .any(blank)
        .then(|| format!("Incorrect syntax for [synonyms]: [{rule}]"))
}

/// The document of a set; of two rules with one id the later one stays.
fn document(rules: impl IntoIterator<Item = (String, String)>) -> EsResult<J> {
    let all: crate::btree::BTreeMap<String, String> = rules.into_iter().collect();
    if all.len() > MAX_RULES {
        return Err(too_many());
    }
    if all.iter().map(|(k, v)| k.len() + v.len() + 1).sum::<usize>() > MAX_TEXT {
        return Err(EsError::illegal(format!(
            "the rules of a synonym set are larger than {} MB together",
            MAX_TEXT >> 20
        )));
    }
    let all: Map<String, J> = all.into_iter().map(|(k, v)| (k, v.into())).collect();
    Ok(json!({ "rules": all }))
}

fn too_many() -> EsError {
    EsError::illegal(format!(
        "The number of synonym rules in a synonym set cannot exceed {MAX_RULES}"
    ))
}

// ------------------------------------------------------------------ the requests

/// Refuses a parameter that is not one of `own`.
pub(crate) fn known_params(req: &Request, own: &[&str]) -> EsResult<()> {
    const ALL: [&str; 5] = ["pretty", "human", "error_trace", "filter_path", "format"];
    let known = |k: &str| own.contains(&k) || ALL.contains(&k);
    match req.query.iter().find(|(k, _)| !known(k)) {
        None => Ok(()),
        Some((bad, _)) => Err(EsError::illegal(format!(
            "request [{}] contains unrecognized parameter: [{bad}]",
            req.path
        ))),
    }
}

/// A whole number of 32 bits among the parameters.
pub(crate) fn int_param(req: &Request, name: &str, default: i32) -> EsResult<i32> {
    let Some(text) = req.param(name) else {
        return Ok(default);
    };
    text.parse().map_err(|_| {
        let mut e = EsError::illegal(format!("Failed to parse int parameter [{name}] with value [{text}]"));
        let shown = crate::util::shortened(text);
        let cause = json!({"type": "number_format_exception", "reason": format!("For input string: \"{shown}\"")});
        e.extra.push(("caused_by".into(), cause));
        e
    })
}

/// `from` and `size`.
fn window(req: &Request) -> EsResult<(usize, usize)> {
    let (from, size) = (int_param(req, "from", 0)? as i64, int_param(req, "size", 10)? as i64);
    let mut why = Vec::new();
    if from < 0 {
        why.push("[from] must be a positive integer".to_string());
    }
    if size < 0 {
        why.push("[size] must be a positive integer".into());
    }
    if size > MAX_WINDOW {
        why.push(format!("[size] must be less than or equal to {MAX_WINDOW}"));
    }
    if from + size > MAX_WINDOW {
        why.push(format!(
            "Too many results to retrieve. [from] + [size] must be less than or equal to {MAX_WINDOW}"
        ));
    }
    match why.is_empty() {
        true => Ok((from as usize, size as usize)),
        false => Err(invalid(&why)),
    }
}

pub fn route(srv: &Server, req: &Request, rest: &[&str]) -> EsResult<Response> {
    match (req.method.as_str(), rest) {
        ("GET", [] | [_]) => known_params(req, &["from", "size"])?,
        ("DELETE", [_]) | ("GET", [_, _]) => known_params(req, &[])?,
        ("PUT", [_]) | ("PUT" | "DELETE", [_, _]) => known_params(req, &["refresh"])?,
        _ => {}
    }
    let (status, out) = match (req.method.as_str(), rest) {
        ("GET", []) => {
            let (from, size) = window(req)?;
            let out = srv.with_meta(SECTION, |all| {
                let count = all.map_or(0, |a| a.len());
                let sets = all.into_iter().flat_map(|a| a.iter()).skip(from).take(size);
                let sets: Vec<J> = sets
                    .map(|(n, s)| json!({"synonyms_set": n, "count": rules_of(s).map_or(0, Map::len)}))
                    .collect();
                json!({"count": count, "results": sets})
            });
            (200, out)
        }
        ("GET", [name]) => {
            let (from, size) = window(req)?;
            let set = srv.meta_doc(SECTION, name).ok_or_else(|| no_set(name))?;
            let rules = rules_of(&set);
            let some = rules.into_iter().flat_map(|r| r.iter()).skip(from).take(size);
            let some: Vec<J> = some.map(|(id, r)| json!({"id": id, "synonyms": r})).collect();
            (200, json!({"count": rules.map_or(0, Map::len), "synonyms_set": some}))
        }
        ("PUT", [name]) => {
            let rules = read(req, |b| b.set())?;
            if rules.len() > MAX_RULES {
                return Err(too_many());
            }
            let why: Vec<String> = rules.iter().filter_map(|r| wrong(&r.1)).collect();
            if !why.is_empty() {
                return Err(invalid(&why));
            }
            let with_ids = rules
                .into_iter()
                .map(|(id, r)| (id.unwrap_or_else(crate::util::new_id), r));
            let new = guarded_reading(|| document(with_ids))?;
            srv.masters_know(6, "synonym sets")?;
            let known = srv.meta_doc(SECTION, name).is_some();
            srv.meta_put(SECTION, name, new)?;
            changed(srv, req, name, if known { "updated" } else { "created" })?
        }
        ("DELETE", [name]) => {
            let users = users(srv, name);
            if !users.is_empty() {
                let users: Vec<&str> = users.iter().map(|i| i.name.as_str()).collect();
                return Err(EsError::illegal(format!(
                    "synonyms set [{name}] cannot be deleted as it is used in the following indices: {}",
                    users.join(", ")
                )));
            }
            srv.meta_doc(SECTION, name).ok_or_else(|| no_set(name))?;
            if !srv.meta_delete(SECTION, name)? {
                return Err(no_set(name));
            }
            (200, json!({"acknowledged": true}))
        }
        ("GET", [name, id]) => {
            let set = srv.meta_doc(SECTION, name).ok_or_else(|| no_set(name))?;
            let rule = rules_of(&set).and_then(|r| r.get(*id)).ok_or_else(|| {
                EsError::new(
                    404,
                    "resource_not_found_exception",
                    format!("synonym rule [{id}] not found"),
                )
            })?;
            (200, json!({"id": id, "synonyms": rule}))
        }
        ("PUT", [name, id]) => {
            let rule = read(req, |b| b.rule())?;
            if let Some(why) = wrong(&rule) {
                return Err(invalid(&[why]));
            }
            srv.masters_know(6, "synonym sets")?;
            let known = change(srv, name, |rules| {
                Ok(rules.insert(id.to_string(), rule.clone()).is_some())
            })?;
            changed(srv, req, name, if known { "updated" } else { "created" })?
        }
        ("DELETE", [name, id]) => {
            srv.masters_know(6, "synonym sets")?;
            change(srv, name, |rules| match rules.remove(*id) {
                Some(_) => Ok(()),
                None => Err(EsError::new(
                    404,
                    "resource_not_found_exception",
                    format!("synonym rule [{id}] not found on synonyms set [{name}]"),
                )),
            })?;
            changed(srv, req, name, "deleted")?
        }
        _ => return Ok(crate::methods::no_handler(req)),
    };
    Ok(Response::json(status, crate::util_fmt::to_vec(&out)))
}

/// Changes the rules of a set that is there, again when another request changed it meanwhile.
fn change<T>(
    srv: &Server,
    name: &str,
    f: impl Fn(&mut crate::btree::BTreeMap<String, String>) -> EsResult<T>,
) -> EsResult<T> {
    for _ in 0..50 {
        let old = srv.meta_doc(SECTION, name).ok_or_else(|| no_set(name))?;
        let (out, new) = guarded_reading(|| {
            let rules = rules_of(&old).into_iter().flat_map(|r| r.iter());
            let mut rules = rules
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                .collect();
            let out = f(&mut rules)?;
            Ok((out, document(rules)?))
        })?;
        if srv.meta_replace(SECTION, name, Some(&old), Some(new))? {
            return Ok(out);
        }
    }
    Err(EsError::new(
        409,
        "version_conflict_engine_exception",
        format!("the synonyms set [{name}] is being changed by other requests"),
    ))
}

/// The answer to a change of the set `name`, which the analyzers have before it unless `refresh` says no.
fn changed(srv: &Server, req: &Request, name: &str, result: &str) -> EsResult<(u16, J)> {
    let mut out = json!({ "result": result });
    if req.param("refresh") != Some("false") {
        let open: Vec<Arc<Index>> = open_indices(srv);
        let mut shards = crate::admin::shards_header(&open);
        let done = reload(srv, &users(srv, name), Some(name))?;
        if !done.failures.is_empty() {
            let failed = done.failures.len() as u64;
            shards["successful"] = shards["successful"].as_u64().unwrap_or(0).saturating_sub(failed).into();
            shards["failed"] = failed.into();
            shards["failures"] = done.failures.into();
        }
        out["reload_analyzers_details"] = json!({"_shards": shards, "reload_details": shown(done.details)});
    }
    Ok((if result == "created" { 201 } else { 200 }, out))
}

// ------------------------------------------------------------------ the analyzers

fn open_indices(srv: &Server) -> Vec<Arc<Index>> {
    let cat = srv.cat();
    cat.indices.values().filter(|i| !i.is_closed()).cloned().collect()
}

/// The open indices with an analyzer that takes the set `name`.
fn users(srv: &Server, name: &str) -> Vec<Arc<Index>> {
    let uses = |i: &Arc<Index>| {
        let s = i.settings.read().unwrap_or_else(|e| e.into_inner());
        !analyzers_with(&s.analysis, name).is_empty()
    };
    open_indices(srv).into_iter().filter(uses).collect()
}

fn status_name(status: u16) -> &'static str {
    match status {
        400 => "BAD_REQUEST",
        404 => "NOT_FOUND",
        429 => "TOO_MANY_REQUESTS",
        503 => "SERVICE_UNAVAILABLE",
        _ => "INTERNAL_SERVER_ERROR",
    }
}

/// What a reload did: index, analyzers, nodes; and the shards it failed on.
#[derive(Default)]
struct Reloaded {
    details: Vec<(String, Vec<String>, Vec<String>)>,
    failures: Vec<J>,
}

fn shown(details: Vec<(String, Vec<String>, Vec<String>)>) -> Vec<J> {
    let one = |(index, names, nodes)| json!({"index": index, "reloaded_analyzers": names, "reloaded_node_ids": nodes});
    details.into_iter().map(one).collect()
}

/// Makes the search analyzers of these indices of the files and sets there are now; `resource`: only where an analyzer
/// uses that file or set. An index whose sets do not go is told among the failures, and keeps the analyzers it has.
fn reload(srv: &Server, list: &[Arc<Index>], resource: Option<&str>) -> EsResult<Reloaded> {
    let mut out = Reloaded::default();
    for i in list {
        let (names, of_sets) = {
            let s = i.settings.read().unwrap_or_else(|e| e.into_inner());
            let names = match resource {
                Some(r) => analyzers_with(&s.analysis, r),
                None => i.analyzers.reloadable(),
            };
            (names, !crate::analysis_files::sets_of(&s.analysis).is_empty())
        };
        if names.is_empty() {
            if resource.is_none() {
                out.details.push((i.name.clone(), names, holders(srv, i)));
            }
            continue;
        }
        match reload_one(srv, i) {
            Ok(()) => out.details.push((i.name.clone(), names, holders(srv, i))),
            Err(e) if of_sets => out.failures.push(json!({
                "shard": 0, "index": i.name, "status": status_name(e.status), "reason": e.cause(),
            })),
            Err(e) => return Err(e),
        }
    }
    Ok(out)
}

fn reload_one(srv: &Server, i: &Arc<Index>) -> EsResult<()> {
    let sets = |name: &str| text(srv, name);
    for _ in 0..20 {
        let files = guarded_reading(|| i.reread_analysis_files(&sets))?;
        match srv.node.get() {
            Some(n) => crate::cluster::put_analysis_files(n, i, files)?,
            None => i.set_analysis_files(files)?,
        }
        // (a set that was changed meanwhile: the request that did may have come before this one put the old rules)
        if guarded_reading(|| Ok(is_current(srv, i)))? {
            break;
        }
    }
    Ok(())
}

/// Whether the analyzers of the index have the rules of the sets as they are now.
fn is_current(srv: &Server, i: &Index) -> bool {
    let (names, files): (Vec<String>, Files) = {
        let s = i.settings.read().unwrap_or_else(|e| e.into_inner());
        (crate::analysis_files::sets_of(&s.analysis), s.analysis_files.clone())
    };
    names.iter().all(|n| files.set(n) == text(srv, n).as_deref())
}

/// The analyzers of an index that was just made or opened get the rules of its sets that were changed meanwhile.
/// Rules that do not go leave it with those it has.
pub(crate) fn settle(srv: &Server, i: &Arc<Index>) {
    let current = guarded_reading(|| Ok(is_current(srv, i)));
    if matches!(current, Ok(true)) {
        return;
    }
    if let Err(e) = reload_one(srv, i) {
        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "the synonym sets of an index were not read";
            index = i.name.as_str(), error = e.reason.as_str());
    }
}

/// The nodes that have a copy of the index.
fn holders(srv: &Server, i: &Index) -> Vec<String> {
    match srv.node.get() {
        Some(n) => crate::cluster::holders(n, &i.name),
        None => vec![crate::obs::node_id().to_string()],
    }
}

/// `_reload_search_analyzers`. (Every node that holds a copy of an index reloads its analyzers once: those are the
/// "shards".)
pub(crate) fn reload_request(srv: &Server, req: &Request, expr: &str) -> EsResult<Response> {
    known_params(
        req,
        &["resource", "ignore_unavailable", "allow_no_indices", "expand_wildcards"],
    )?;
    let list = srv.cat().resolve(expr, false)?;
    let done = reload(srv, &list, req.param("resource"))?;
    let all: usize = list.iter().map(|i| holders(srv, i).len()).sum();
    let failed = done.failures.len();
    let mut shards = json!({"total": all, "successful": all.saturating_sub(failed), "failed": failed});
    if failed > 0 {
        shards["failures"] = done.failures.into();
    }
    let out = json!({"_shards": shards, "reload_details": shown(done.details)});
    Ok(Response::json(200, crate::util_fmt::to_vec(&out)))
}
