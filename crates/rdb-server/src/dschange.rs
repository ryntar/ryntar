//! What is changed of a data stream that is there: its own settings, mappings and options, which lie over its template,
//! the list of its backing indices (`_modify`), and an alias that becomes a stream (`_migrate`).
//!
//! They are kept in the document of the stream: `settings` (by their whole names, as texts), `mappings` (as they were
//! given) and `options`. The next backing index is made with them ([`crate::templates::Templates::of_next_index`]).

use rdb_common::sync::Arc;

use serde_json::{json, Map, Value as J};

use crate::api::{Aliases, Server};
use crate::datastream::{self, indices_of, SECTION};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::index::{AliasMeta, Catalog, Index, MetaDocs};
use crate::templates::{token, Templates};
use crate::util::json_heap;

const SETTINGS: &str = "settings";
const MAPPINGS: &str = "mappings";
pub(crate) const OPTIONS: &str = "options";

/// What a stream lays over its template.
pub(crate) fn own_layer(ds: &J) -> J {
    let of = |k: &str| ds.get(k).cloned().unwrap_or_else(|| json!({}));
    json!({ SETTINGS: of(SETTINGS), MAPPINGS: of(MAPPINGS) })
}

/// The settings a stream has itself, as they are shown.
pub(crate) fn own_settings(ds: &J) -> J {
    let none = Map::new();
    let all = ds[SETTINGS].as_object().unwrap_or(&none);
    crate::jmap::settings(&crate::mapping::nest_settings(all))
}

pub(crate) fn own_mappings(ds: &J) -> J {
    ds.get(MAPPINGS).cloned().unwrap_or_else(|| json!({}))
}

/// The settings that a stream can have, and the indices that get them besides the next one.
const OF_ALL: [&str; 3] = [
    "index.lifecycle.name",
    "index.lifecycle.prefer_ilm",
    "index.refresh_interval",
];
const OF_WRITE_INDEX: &str = "index.number_of_replicas";
const OF_NEXT: &str = "index.number_of_shards";

fn no_body() -> EsError {
    EsError::new(400, "parse_exception", "request body is required")
}

fn body_of(req: &Request) -> EsResult<J> {
    match crate::api::body_json(req)? {
        J::Null if req.body.iter().all(u8::is_ascii_whitespace) => Err(no_body()),
        b => Ok(b),
    }
}

/// The settings of a request by their whole names; numbers and words as texts.
fn given_settings(prefix: &str, v: &J, out: &mut Map<String, J>) {
    match v {
        J::Object(o) => {
            for (k, x) in o {
                let name = match prefix {
                    "" => k.clone(),
                    p => format!("{p}.{k}"),
                };
                given_settings(&name, x, out);
            }
        }
        J::Null => drop(out.insert(prefix.into(), J::Null)),
        J::Array(l) => {
            let l: Vec<String> = l.iter().map(crate::mapping::json_word).collect();
            out.insert(prefix.into(), format!("[{}]", l.join(", ")).into());
        }
        v => drop(out.insert(prefix.into(), crate::mapping::json_word(v).into())),
    }
}

/// `PUT _data_stream/<expr>/_settings`.
pub(crate) fn put_settings(srv: &Server, expr: &str, req: &Request) -> EsResult<J> {
    let body = body_of(req)?;
    if !body.is_object() {
        let mut e = EsError::parsing(format!(
            "Failed to parse object: expecting token of type [START_OBJECT] but found [{}]",
            token(&body)
        ));
        e.extra = vec![("line".into(), 1.into()), ("col".into(), 1.into())];
        return Err(e);
    }
    let mut given = Map::new();
    given_settings("", &body, &mut given);
    let dry_run = crate::snapshot::param_bool(req, "dry_run", false)?;
    srv.all_know_overrides("settings")?;
    let streams = datastream::found(srv, expr, false)?;
    let templates = srv.templates();
    let mut all = Vec::new();
    for (name, _) in streams {
        crate::util::in_time();
        let new = changed_settings(srv, &templates, &name, &given);
        all.push((name, new));
    }
    if !dry_run {
        let sizes = all.iter().filter_map(|(_, r)| r.as_ref().ok());
        // (each is laid out anew for the indices of the stream, too)
        room_to_tell(sizes.map(|(ds, shown)| 2 * (json_heap(ds) + json_heap(shown))).sum());
        // (at once: of many streams that are changed one after the other the last would find no room any more)
        let fit = all.iter().filter(|(_, r)| r.is_ok());
        let names: Vec<&str> = fit.map(|(n, _)| n.as_str()).collect();
        srv.meta_change_all(SECTION, &names, |at, now| with_settings(names[at], now, &given))?;
    }
    let told = |(name, new): (String, _)| told(srv, &name, &given, new, dry_run);
    let out: Vec<J> = all.into_iter().map(told).collect();
    Ok(json!({ "data_streams": out }))
}

/// Before the first change, after which nothing is refused any more: `bytes` are changed, and told in the answer.
fn room_to_tell(bytes: usize) {
    crate::memgov::reserve(6 * bytes);
}

/// The entry of a stream in the answer to a change of its settings.
fn told(srv: &Server, name: &str, given: &Map<String, J>, done: EsResult<(J, J)>, dry_run: bool) -> J {
    let results = |next: &[&str], write: &[&str], all: &[&str], errors: Vec<J>| {
        let mut o = json!({
            "applied_to_data_stream_only": next, "applied_to_data_stream_and_write_indices": write,
            "applied_to_data_stream_and_backing_indices": all
        });
        if !errors.is_empty() {
            o["errors"] = errors.into();
        }
        o
    };
    let (ds, effective) = match done {
        Ok(d) => d,
        Err(e) => {
            return json!({
                "name": name, "applied_to_data_stream": false, "error": e.reason, "settings": {},
                "effective_settings": {}, "index_settings_results": results(&[], &[], &[], vec![])
            })
        }
    };
    // (in the order of a Java set)
    let names: Vec<String> = given.keys().collect::<crate::jmap::JavaMap>().keys().collect();
    let of = |which: &dyn Fn(&str) -> bool| -> Vec<&str> {
        let all = names.iter().map(String::as_str);
        all.filter(|n| which(n)).collect()
    };
    let (next, write) = (of(&|n| n == OF_NEXT), of(&|n| n == OF_WRITE_INDEX));
    let all = of(&|n| OF_ALL.contains(&n));
    let errors = match dry_run {
        true => vec![],
        false => tell_indices(srv, &ds, &effective, &all, &write),
    };
    json!({
        "name": name, "applied_to_data_stream": true, "settings": own_settings(&ds), "effective_settings": effective,
        "index_settings_results": results(&next, &write, &all, errors)
    })
}

/// The document of the stream with the settings laid over those it has.
fn with_settings(name: &str, now: Option<&J>, given: &Map<String, J>) -> EsResult<J> {
    let mut ds = now.cloned().ok_or_else(|| EsError::index_not_found(name))?;
    let mut all = ds[SETTINGS].as_object().cloned().unwrap_or_default();
    for (k, v) in given {
        match v.is_null() {
            true => drop(all.shift_remove(k)),
            false => drop(all.insert(k.clone(), v.clone())),
        }
    }
    keep(&mut ds, SETTINGS, J::Object(all));
    Ok(ds)
}

/// Checks the settings; the document of the stream with them, and the settings of its next index.
fn changed_settings(srv: &Server, templates: &Templates, name: &str, given: &Map<String, J>) -> EsResult<(J, J)> {
    let known = |n: &str| OF_ALL.contains(&n) || n == OF_WRITE_INDEX || n == OF_NEXT;
    let other: crate::jmap::JavaMap = given.keys().filter(|n| !known(n)).collect();
    let other: Vec<String> = other.keys().collect();
    if !other.is_empty() {
        return Err(EsError::illegal(format!(
            "Cannot set the following settings on a data stream: [{}]",
            other.join(",")
        )));
    }
    let set = given.iter().filter(|(_, v)| !v.is_null());
    let mut own = J::Object(set.map(|(k, v)| (k.clone(), v.clone())).collect());
    crate::ixsettings::new(&mut own).map_err(|mut e| {
        // (a stream reads them in another way than an index does)
        for name in [OF_NEXT, OF_WRITE_INDEX] {
            let text = given.get(name).and_then(J::as_str).unwrap_or_default();
            if e.reason == format!("Failed to parse value [{text}] for setting [{name}]") {
                e.reason = format!("Failed to parse int setting [{name}] with value [{text}]");
            }
        }
        e
    })?;
    let ds = with_settings(name, datastream::get(srv, name).as_deref(), given)?;
    let of = templates.of_stream(name, &ds, Some(&json!({ SETTINGS: own, MAPPINGS: {} })));
    let mut of = of.map_err(|(_, e)| *e)?;
    let shown = match of["settings"].take() {
        J::Null => json!({}),
        s => s,
    };
    Ok((ds, shown))
}

/// Puts a part into the document of a stream; an empty one is none.
fn keep(ds: &mut J, key: &str, part: J) {
    if let J::Object(ds) = ds {
        match part.as_object().is_some_and(Map::is_empty) {
            true => drop(ds.shift_remove(key)),
            false => drop(ds.insert(key.into(), part)),
        }
    }
}

/// Gives the indices of the stream the settings `all`, and the one that is written to `write`, too, as the next index
/// would get them. What could not be changed, by index.
fn tell_indices(srv: &Server, ds: &J, effective: &J, all: &[&str], write: &[&str]) -> Vec<J> {
    let mut list: Vec<Arc<Index>> = {
        let cat = srv.cat();
        let names = indices_of(ds);
        names.iter().filter_map(|i| cat.indices.get(i).cloned()).collect()
    };
    let newest = list.pop();
    let change = |list: &[Arc<Index>], s: &J| -> EsResult<()> {
        if list.is_empty() || s.as_object().is_none_or(Map::is_empty) {
            return Ok(());
        }
        crate::api::check_settings_change(list, s)?;
        srv.update_all_settings_shared(list, s)?;
        crate::expandrep::adjust(srv, list)
    };
    let mut errors = Vec::new();
    let mut note = |i: &Index, r: EsResult<()>| {
        if let Err(e) = r {
            errors.push(json!({"index": i.name, "error": e.reason}));
        }
    };
    // (the stream is changed already: where there is no memory for the rest the indices keep what they have, and it is told)
    let made = crate::api::guarded_reading(|| {
        let mut flat = crate::btree::BTreeMap::new();
        crate::mapping::flatten_settings("", effective, &mut flat);
        // (what neither the stream nor its template says any more is taken away)
        let of = |names: &mut dyn Iterator<Item = &&str>| -> J {
            let one = |n: &&str| (n.to_string(), flat.get(*n).cloned().unwrap_or(J::Null));
            J::Object(names.map(one).collect())
        };
        Ok((of(&mut all.iter()), of(&mut all.iter().chain(write))))
    });
    let (of_all, of_newest) = match made {
        Ok(m) => m,
        Err(e) => {
            list.iter().chain(&newest).for_each(|i| note(i, Err(e.clone())));
            return errors;
        }
    };
    // (at once; where one of them refuses, each by itself)
    if change(&list, &of_all).is_err() {
        for i in &list {
            note(i, change(std::slice::from_ref(i), &of_all));
        }
    }
    if let Some(i) = newest {
        note(&i, change(std::slice::from_ref(&i), &of_newest));
    }
    errors
}

/// `PUT _data_stream/<expr>/_mappings`: those of the stream are replaced; its indices keep theirs.
pub(crate) fn put_mappings(srv: &Server, expr: &str, req: &Request) -> EsResult<J> {
    let given = body_of(req)?;
    if !given.is_object() {
        return Err(EsError::illegal(format!("Unexpected token: {}", token(&given))));
    }
    let dry_run = crate::snapshot::param_bool(req, "dry_run", false)?;
    srv.all_know_overrides("mappings")?;
    let streams = datastream::found(srv, expr, false)?;
    crate::api::check_copies(&given, streams.len())?;
    let templates = srv.templates();
    let none = given.as_object().is_none_or(Map::is_empty);
    let entry = |name: &str, done: EsResult<J>| match done {
        Ok(effective) => {
            let mut o = json!({"name": name, "applied_to_data_stream": true});
            if !none {
                o[MAPPINGS] = given.clone();
            }
            o["effective_mappings"] = effective;
            o
        }
        Err(e) => json!({
            "name": name, "applied_to_data_stream": false, "error": e.reason, "mappings": {"_doc": {}},
            "effective_mappings": {"_doc": {}}
        }),
    };
    let mut out = Vec::new();
    for (name, _) in &streams {
        crate::util::in_time();
        out.push(entry(name, changed_mappings(srv, &templates, name, &given)));
    }
    if !dry_run {
        room_to_tell(out.iter().map(json_heap).sum());
        let all = streams.iter().zip(&out);
        let fit = all.filter(|(_, told)| told["applied_to_data_stream"] == true);
        let names: Vec<&str> = fit.map(|((n, _), _)| n.as_str()).collect();
        srv.meta_change_all(SECTION, &names, |at, now| with_mappings(names[at], now, &given))?;
    }
    Ok(json!({ "data_streams": out }))
}

fn with_mappings(name: &str, now: Option<&J>, given: &J) -> EsResult<J> {
    let mut ds = now.cloned().ok_or_else(|| EsError::index_not_found(name))?;
    keep(&mut ds, MAPPINGS, given.clone());
    Ok(ds)
}

/// The mappings of the next index of the stream from then on.
fn changed_mappings(srv: &Server, templates: &Templates, name: &str, given: &J) -> EsResult<J> {
    if given.get("_doc").is_some() {
        return Err(EsError::illegal(
            "cannot merge a map with multiple roots, one of which is [_doc]",
        ));
    }
    const FAILED: &str = "Failed to parse mapping: ";
    let ds = with_mappings(name, datastream::get(srv, name).as_deref(), given)?;
    let own = json!({ SETTINGS: {}, MAPPINGS: given });
    let mut shown = templates
        .of_stream(name, &ds, Some(&own))
        .map_err(|(of_mapping, mut e)| {
            if of_mapping && !e.reason.starts_with(FAILED) {
                e.reason.insert_str(0, FAILED);
            }
            *e
        })?;
    crate::semantic::check_endpoints(srv, &given["properties"])?;
    Ok(shown[MAPPINGS].take())
}

/// `GET _data_stream/<expr>/_settings|_mappings|_options`.
pub(crate) fn parts_of(srv: &Server, expr: &str, what: &str) -> EsResult<J> {
    let mut out = Vec::new();
    let templates = srv.templates();
    for (name, ds) in datastream::found(srv, expr, what == "_options")? {
        crate::util::in_time();
        let mut o = json!({"name": name});
        if what == "_options" {
            if let Some(own) = ds.get(OPTIONS) {
                o[OPTIONS] = own.clone();
            }
        } else {
            let key = what.trim_start_matches('_');
            let mut all = templates.of_stream(&name, &ds, None).unwrap_or_default();
            o[key] = match key {
                SETTINGS => own_settings(&ds),
                _ => own_mappings(&ds),
            };
            o[format!("effective_{key}")] = match all.get_mut(key) {
                Some(of) => of.take(),
                None => json!({}),
            };
        }
        crate::memgov::made(crate::util::json_heap(&o), "<data_streams>");
        out.push(o);
    }
    Ok(json!({ "data_streams": out }))
}

const IN_OPTIONS: &str = "put_data_stream_options_request";

/// The options of a stream that a request gives. There are no failure stores: one that is off is all there can be.
fn read_options(body: &J) -> EsResult<J> {
    const STORE: &str = "failure_store";
    let Some(o) = body.as_object() else {
        return Err(EsError::x_content(format!(
            "[1:1] [{IN_OPTIONS}] Expected START_OBJECT but was: {}",
            token(body)
        )));
    };
    if let Some(k) = o.keys().find(|k| *k != STORE) {
        return Err(EsError::x_content(format!("[{{pos}}] [{IN_OPTIONS}] unknown field [{k}]")).at_key(k));
    }
    let failed = format!("[{IN_OPTIONS}] failed to parse field [{STORE}]");
    let store = match o.get(STORE) {
        None | Some(J::Null) => {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: At least one option needs to be provided;",
            ))
        }
        Some(J::Object(s)) => s,
        Some(v) => {
            return Err(EsError::x_content(format!(
                "[{{pos}}] [{IN_OPTIONS}] {STORE} doesn't support values of type: {}",
                token(v)
            ))
            .at_value(STORE))
        }
    };
    let mut enabled = None;
    for (k, v) in store {
        match k.as_str() {
            "enabled" => match (v, crate::sparse::boolean(v)) {
                (J::Bool(_) | J::String(_), Some(on)) => enabled = Some(on),
                (J::String(s), None) => {
                    let why = format!("Failed to parse value [{s}] as only [true] or [false] are allowed.");
                    let mut e = EsError::x_content(format!("[{{pos}}] [{STORE}] failed to parse field [{k}]"));
                    e.extra
                        .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
                    return Err(EsError::wrapped(e.at_value(k), &failed));
                }
                _ => {
                    let why = format!("[{{pos}}] [{STORE}] {k} doesn't support values of type: {}", token(v));
                    return Err(EsError::wrapped(EsError::x_content(why).at_value(k), &failed));
                }
            },
            "lifecycle" if v.is_null() => {}
            "lifecycle" => return Err(no_store("the lifecycle of the failure store of a data stream")),
            _ => {
                let e = EsError::x_content(format!("[{{pos}}] [{STORE}] unknown field [{k}]")).at_key(k);
                return Err(EsError::wrapped(e, &failed));
            }
        }
    }
    match enabled {
        Some(true) => Err(no_store("a failure store of a data stream")),
        Some(false) => Ok(json!({ STORE: {"enabled": false} })),
        None => {
            let why = "Failure store configuration should have at least one non-null configuration value.";
            let mut inner = Map::new();
            inner.insert("type".into(), "x_content_parse_exception".into());
            inner.insert(
                "reason".into(),
                format!("Failed to build [{STORE}] after last required field arrived").into(),
            );
            inner.insert("caused_by".into(), J::Object(EsError::illegal(why).cause()));
            let mut e = EsError::x_content(format!("[{{pos}}] {failed}")).at_end(&[STORE]);
            e.extra.push(("caused_by".into(), J::Object(inner)));
            Err(e)
        }
    }
}

fn no_store(what: &str) -> EsError {
    EsError::unsupported(what)
}

/// `PUT` and `DELETE _data_stream/<expr>/_options`.
pub(crate) fn put_options(srv: &Server, expr: &str, req: &Request) -> EsResult<J> {
    let options = read_options(&body_of(req)?)?;
    set_options(srv, expr, &options)
}

pub(crate) fn delete_options(srv: &Server, expr: &str) -> EsResult<J> {
    set_options(srv, expr, &json!({}))
}

fn set_options(srv: &Server, expr: &str, options: &J) -> EsResult<J> {
    let streams = datastream::found(srv, expr, true)?;
    let names: Vec<&str> = streams.iter().map(|(n, _)| n.as_str()).collect();
    srv.meta_change_all(SECTION, &names, |at, now| {
        let mut ds = now.cloned().ok_or_else(|| EsError::index_not_found(names[at]))?;
        keep(&mut ds, OPTIONS, options.clone());
        Ok(ds)
    })?;
    Ok(json!({"acknowledged": true}))
}

/// `POST _data_stream/_promote/<name>`: a stream that another cluster leads becomes one of this cluster. Here every
/// stream is one already, as Elasticsearch takes it, too.
pub(crate) fn promote(srv: &Server, name: &str) -> EsResult<J> {
    match datastream::get(srv, name) {
        Some(_) => Ok(json!({"acknowledged": true})),
        None => Err(EsError::new(
            404,
            "resource_not_found_exception",
            format!("data stream [{name}] does not exist"),
        )),
    }
}

/// One of the `actions` of `_modify`.
#[derive(Debug, PartialEq)]
struct Action {
    adds: bool,
    stream: String,
    index: String,
}

const OF_ACTIONS: &str = "data_stream_actions";
const OF_ACTION: &str = "data_stream_action";
const ADD: &str = "add_backing_index";
const REMOVE: &str = "remove_backing_index";

fn read_actions(body: &J) -> EsResult<Vec<Action>> {
    let Some(o) = body.as_object() else {
        return Err(EsError::x_content(format!(
            "[1:1] [{OF_ACTIONS}] Expected START_OBJECT but was: {}",
            token(body)
        )));
    };
    if let Some(k) = o.keys().find(|k| *k != "actions") {
        let hint = crate::query::did_you_mean(k, &["actions"]);
        return Err(EsError::x_content(format!("[{{pos}}] [{OF_ACTIONS}] unknown field [{k}]{hint}")).at_key(k));
    }
    let list = match o.get("actions") {
        None => return Err(EsError::illegal("Required [actions]")),
        Some(J::Array(l)) => l.iter().collect(),
        Some(v) => vec![v],
    };
    let failed = format!("[{OF_ACTIONS}] failed to parse field [actions]");
    let out: EsResult<Vec<Action>> = list
        .into_iter()
        .map(|a| {
            read_action(a).map_err(|e| match e.reason.starts_with("Failed to build") {
                // (it is found at the end, and has no place of its own)
                true => {
                    let mut x = EsError::x_content(format!("[{{pos}}] {failed}")).at_end(&["actions"]);
                    x.extra.push(("caused_by".into(), J::Object(e.cause())));
                    x
                }
                false => EsError::wrapped(e, &failed),
            })
        })
        .collect();
    let out = out?;
    match out.is_empty() {
        true => Err(EsError::illegal(
            "no data stream actions specified, at least one must be specified",
        )),
        false => Ok(out),
    }
}

fn read_action(a: &J) -> EsResult<Action> {
    let Some(o) = a.as_object() else {
        return Err(EsError::x_content(format!(
            "[{{pos}}] [{OF_ACTION}] Expected START_OBJECT but was: {}",
            token(a)
        ))
        .at_value("actions"));
    };
    let mut out = None;
    for (kind, v) in o {
        if ![ADD, REMOVE].contains(&kind.as_str()) {
            let hint = crate::query::did_you_mean(kind, &[ADD, REMOVE]);
            return Err(
                EsError::x_content(format!("[{{pos}}] [{OF_ACTION}] unknown field [{kind}]{hint}")).at_key(kind),
            );
        }
        let failed = format!("[{OF_ACTION}] failed to parse field [{kind}]");
        let Some(of) = v.as_object() else {
            let why = format!(
                "[{{pos}}] [{OF_ACTION}] {kind} doesn't support values of type: {}",
                token(v)
            );
            return Err(EsError::x_content(why).at_value(kind));
        };
        let (mut stream, mut index) = (None, None);
        for (k, v) in of {
            let wrong = || {
                let why = format!("[{{pos}}] [{kind}] {k} doesn't support values of type: {}", token(v));
                EsError::wrapped(EsError::x_content(why).at_value(k), &failed)
            };
            match (k.as_str(), v) {
                ("data_stream", J::String(s)) => stream = Some(s.clone()),
                ("index", J::String(s)) => index = Some(s.clone()),
                ("failure_store", v) => match (v, crate::sparse::boolean(v)) {
                    (J::Bool(_) | J::String(_), Some(false)) => {}
                    (J::Bool(_) | J::String(_), Some(true)) => {
                        return Err(no_store("the indices of the failure store of a data stream"))
                    }
                    (J::String(s), None) => {
                        let why = format!("Failed to parse value [{s}] as only [true] or [false] are allowed.");
                        let mut e = EsError::x_content(format!("[{{pos}}] [{kind}] failed to parse field [{k}]"));
                        e.extra
                            .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
                        return Err(EsError::wrapped(e.at_value(k), &failed));
                    }
                    _ => return Err(wrong()),
                },
                ("data_stream" | "index", _) => return Err(wrong()),
                _ => {
                    let hint = crate::query::did_you_mean(k, &["data_stream", "index", "failure_store"]);
                    let e = EsError::x_content(format!("[{{pos}}] [{kind}] unknown field [{k}]{hint}")).at_key(k);
                    return Err(EsError::wrapped(e, &failed));
                }
            }
        }
        for name in [&index, &stream] {
            if name.as_deref() == Some("") {
                let why = "Invalid index name [], expression cannot be empty";
                let mut e = EsError::new(400, "invalid_index_name_exception", why);
                e.extra = vec![("index_uuid".into(), "_na_".into()), ("index".into(), "".into())];
                return Err(e);
            }
        }
        let none = || "null".to_string();
        let action = Action {
            adds: kind == ADD,
            stream: stream.unwrap_or_else(none),
            index: index.unwrap_or_else(none),
        };
        if out.replace(action).is_some() {
            let why = "too many data stream operations declared on operation entry";
            let mut e = EsError::x_content(format!(
                "Failed to build [{OF_ACTION}] after last required field arrived"
            ));
            e.extra
                .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
            return Err(e);
        }
    }
    out.ok_or_else(|| EsError::illegal("no data stream operation declared on operation entry"))
}

/// The streams and indices that the body of `_modify` names, for who checks the rights on them.
pub(crate) fn named_in(body: &J) -> Vec<String> {
    let list = match body.get("actions") {
        Some(J::Array(l)) => l.iter().collect(),
        Some(v) => vec![v],
        None => vec![],
    };
    let of = list.into_iter().filter_map(J::as_object).flat_map(|o| o.values());
    let names = of.flat_map(|a| [&a["data_stream"], &a["index"]]);
    names.filter_map(|n| n.as_str().map(String::from)).collect()
}

/// A change of streams and of the indices they have, which is made as a whole.
#[derive(Default)]
struct Plan {
    /// the documents: the one that was seen, and the new one
    docs: crate::btree::BTreeMap<String, (Option<Arc<J>>, J)>,
    /// the indices that are hidden from now on, or not any more
    hidden: crate::btree::BTreeMap<String, (Arc<Index>, bool)>,
    set: Vec<(String, String, AliasMeta)>,
    remove: Vec<(String, String)>,
    /// the indices whose aliases and stream it was made from
    seen: Vec<Arc<Index>>,
    /// the alias that becomes a stream, as it was seen
    alias: Option<String>,
}

/// The aliases and streams that have each of the indices.
fn names_of<'a>(aliases: &Aliases, meta: &MetaDocs, of: impl Iterator<Item = &'a str>) -> Vec<Vec<String>> {
    let at: std::collections::HashMap<&str, usize> = of.enumerate().map(|(at, i)| (i, at)).collect();
    let mut out = vec![Vec::new(); at.len()];
    for (alias, members) in aliases {
        for at in members.keys().filter_map(|i| at.get(i.as_str())) {
            out[*at].push(alias.clone());
        }
    }
    for (name, ds) in meta.get(SECTION).into_iter().flatten() {
        let list = ds["indices"].as_array().into_iter().flatten();
        for at in list.filter_map(|i| at.get(i.as_str()?)) {
            out[*at].push(name.clone());
        }
    }
    out
}

/// Whether the state is still the one a change was made from, as [`Plan::command`] tells of it (`seen`): applied by every
/// master, so it may look at nothing but the state.
pub(crate) fn as_seen(uuid: impl Fn(&str) -> Option<String>, aliases: &Aliases, meta: &MetaDocs, seen: &J) -> bool {
    let list = seen["indices"].as_array().map_or(&[][..], |l| l);
    let names = names_of(aliases, meta, list.iter().filter_map(|i| i[0].as_str()));
    let same = |(i, names): (&J, Vec<String>)| {
        let there = i[0].as_str().and_then(&uuid);
        there.as_deref() == i[1].as_str() && there.is_some() && json!(names) == i[2]
    };
    let alias = |a: &J| a[0].as_str().is_some_and(|n| json!(aliases.get(n)) == a[1]);
    let free = |n: &J| {
        n.as_str()
            .is_some_and(|n| uuid(n).is_none() && !crate::esql::view::is_in(meta, n))
    };
    list.len() == names.len()
        && list.iter().zip(names).all(same)
        && seen.get("alias").is_none_or(|a| alias(a) && free(&a[0]))
}

impl Plan {
    /// The change in the state of a cluster.
    fn command(&self, cat: &Catalog) -> J {
        let names = names_of(&cat.aliases, &cat.meta, self.seen.iter().map(|i| i.name.as_str()));
        let indices = self.seen.iter().zip(names);
        let indices: Vec<J> = indices.map(|(i, names)| json!([i.name, i.uuid, names])).collect();
        let mut seen = json!({ "indices": indices });
        if let Some(a) = &self.alias {
            seen["alias"] = json!([a, cat.aliases.get(a)]);
        }
        let mut cmds = Vec::new();
        for hidden in [true, false] {
            let of = || self.hidden.values().filter(|(_, h)| *h == hidden).map(|(i, _)| i);
            if of().next().is_some() {
                let names: Vec<&str> = of().map(|i| i.name.as_str()).collect();
                let uuids: Vec<&str> = of().map(|i| i.uuid.as_str()).collect();
                cmds.push(json!({
                    "op": "settings_update", "names": names, "uuids": uuids, "update": {"index.hidden": hidden}
                }));
            }
        }
        // (before the documents: a stream gets the name of an alias that goes)
        if !self.set.is_empty() || !self.remove.is_empty() {
            cmds.push(json!({"op": "alias_changes", "set": self.set, "remove": self.remove}));
        }
        for (name, (seen, new)) in &self.docs {
            cmds.push(
                json!({"op": "meta_put", "section": SECTION, "name": name, "body": new, "expect": seen.as_deref()}),
            );
        }
        json!({"op": "many", "whole": true, "seen": seen, "cmds": cmds})
    }

    /// The change in the catalog of a single node.
    fn carry_out(self, mut cat: crate::index::CatalogWrite<'_>) -> EsResult<()> {
        for hidden in [true, false] {
            let of = self.hidden.values().filter(|(_, h)| *h == hidden);
            let of: Vec<Arc<Index>> = of.map(|(i, _)| i.clone()).collect();
            Index::change_settings(&of, &json!({"index.hidden": hidden}), None)?;
        }
        for (alias, index) in self.remove {
            if let Some(m) = cat.aliases.get_mut(&alias) {
                m.remove(&index);
            }
        }
        for (alias, index, meta) in self.set {
            cat.aliases.entry(alias).or_default().insert(index, meta);
        }
        cat.aliases.retain(|_, m| !m.is_empty());
        let docs = cat.meta.entry(SECTION.to_string()).or_default();
        for (name, (_, new)) in self.docs {
            docs.insert(name, Arc::new(new));
        }
        cat.put();
        Ok(())
    }
}

/// Makes the change that `plan` tells of, from the catalog as it is at that moment: all of it or nothing.
fn change(srv: &Server, plan: impl Fn(&Catalog) -> EsResult<Plan>) -> EsResult<()> {
    let Some(n) = srv.node.get() else {
        // (a rollover adds its index in two steps)
        let _one = srv.rollovers.wait();
        let cat = srv.cat_mut();
        let plan = plan(&cat)?;
        return match plan.docs.is_empty() {
            true => Ok(()),
            false => plan.carry_out(cat),
        };
    };
    srv.masters_know(6, "a change of the indices of a data stream")?;
    for _ in 0..50 {
        let cat = srv.catalog();
        let plan = plan(&cat)?;
        if plan.docs.is_empty() {
            return Ok(());
        }
        let r = n.propose_sync(plan.command(&cat))?;
        if let Some(e) = r["error"].as_str() {
            return Err(EsError::new(500, "exception", format!("the change was not made: {e}")));
        }
        // (or it was there already: its answer was lost, and it was sent again)
        let there =
            |(name, (_, new)): (&String, &(Option<Arc<J>>, J))| srv.meta_doc(SECTION, name).as_deref() == Some(new);
        if r == true || plan.docs.iter().all(there) {
            return Ok(());
        }
    }
    Err(EsError::new(
        503,
        "process_cluster_event_timeout_exception",
        "the data streams are being changed by others all the time",
    ))
}

/// Whether the index can be one of a data stream: it has a field for the time.
fn check_index(i: &Index) -> EsResult<()> {
    let mapping = i.mapping().to_json();
    if mapping.as_object().is_none_or(Map::is_empty) {
        return Err(EsError::illegal(format!(
            "backing index [{}] must have mappings for a timestamp field",
            i.name
        )));
    }
    let none = json!({});
    crate::templates::check_time(mapping["properties"].get("@timestamp").unwrap_or(&none))
}

fn not_found(what: &str, name: &str) -> EsError {
    EsError::illegal(format!("{what} [{name}] not found"))
}

/// `POST _data_stream/_modify`: backing indices are added and removed, all as the actions say or none.
pub(crate) fn modify(srv: &Server, req: &Request) -> EsResult<J> {
    let actions = read_actions(&body_of(req)?)?;
    change(srv, |cat| planned(cat, &actions))?;
    Ok(json!({"acknowledged": true}))
}

fn planned(cat: &Catalog, actions: &[Action]) -> EsResult<Plan> {
    for i in actions.iter().filter_map(|a| cat.indices.get(&a.index)) {
        i.check_blocks(&["read_only", "metadata"])?;
    }
    let mut plan = Plan::default();
    // (the stream of each index as it was, and as the actions before have left it)
    let was = datastream::streams_of(&cat.meta);
    let mut moved: std::collections::HashMap<&str, Option<&str>> = Default::default();
    for a in actions {
        crate::util::in_time();
        let doc = match plan.docs.get(&a.stream) {
            Some((_, now)) => Some(now.clone()),
            None => cat.meta.get(SECTION).and_then(|m| Some((**m.get(&a.stream)?).clone())),
        };
        let mut ds = doc.ok_or_else(|| not_found("data stream", &a.stream))?;
        let mut list = indices_of(&ds);
        let at = list.iter().position(|x| *x == a.index);
        if !a.adds && at.is_none() {
            return Err(EsError::illegal(format!(
                "index [{}] not found in data stream [{}]",
                a.index, a.stream
            )));
        }
        let i = cat.indices.get(&a.index).ok_or_else(|| not_found("index", &a.index))?;
        let name = i.name.as_str();
        let of = match moved.get(name) {
            Some(now) => *now,
            None => was.get(name).map(|(s, _)| s.as_str()),
        };
        if a.adds {
            check_index(i)?;
            match of {
                // (it has it already)
                Some(s) if s == a.stream => continue,
                Some(s) => {
                    return Err(EsError::illegal(format!(
                        "cannot add index [{name}] to data stream [{}] because it is already a backing index on data \
                         stream [{s}]",
                        a.stream
                    )))
                }
                None => {}
            }
            // (those of a stream it was taken out of a moment ago go with it)
            let aliases: Vec<&str> = match was.contains_key(name) {
                true => vec![],
                false => aliases_of(cat, name).map(|(a, _)| a.as_str()).collect(),
            };
            if !aliases.is_empty() {
                let what = match aliases.len() {
                    1 => format!("alias [{}] is", aliases[0]),
                    _ => format!("aliases [{}] are", aliases.join(",")),
                };
                return Err(EsError::illegal(format!(
                    "cannot add index [{name}] to data stream [{}] until its {what} removed",
                    a.stream
                )));
            }
            list.insert(0, name.to_string());
            moved.insert(name, Some(a.stream.as_str()));
        } else if let Some(at) = at {
            if at + 1 == list.len() {
                return Err(EsError::illegal(format!(
                    "cannot remove backing index [{name}] of data stream [{}] because it is the write index",
                    a.stream
                )));
            }
            list.remove(at);
            moved.insert(name, None);
        }
        ds["indices"] = json!(list);
        datastream::next_generation(&mut ds);
        plan.hidden.insert(name.to_string(), (i.clone(), a.adds));
        match plan.docs.get_mut(&a.stream) {
            Some((_, now)) => *now = ds,
            None => {
                let seen = cat.meta.get(SECTION).and_then(|m| m.get(&a.stream)).cloned();
                plan.docs.insert(a.stream.clone(), (seen, ds));
            }
        }
    }
    // the aliases of a stream are those of its indices: an index has them as long as it is one of them
    for (name, (i, _)) in &plan.hidden {
        plan.seen.push(i.clone());
        for (alias, _) in aliases_of(cat, name) {
            plan.remove.push((alias.clone(), name.clone()));
        }
        let stream = moved.get(name.as_str()).copied().flatten();
        let Some((_, ds)) = stream.and_then(|s| plan.docs.get(s)) else {
            continue;
        };
        let newest = indices_of(ds).pop().unwrap_or_default();
        for (alias, m) in aliases_of(cat, &newest) {
            // (which of them is written to is said once)
            let m = AliasMeta {
                is_write: None,
                ..m.clone()
            };
            plan.set.push((alias.clone(), name.clone(), m));
        }
    }
    for (_, ds) in plan.docs.values() {
        let newest = indices_of(ds).pop().and_then(|i| cat.indices.get(&i));
        plan.seen
            .extend(newest.filter(|i| !plan.hidden.contains_key(&i.name)).cloned());
    }
    Ok(plan)
}

fn aliases_of<'a>(cat: &'a Catalog, index: &'a str) -> impl Iterator<Item = (&'a String, &'a AliasMeta)> {
    cat.aliases.iter().filter_map(move |(a, m)| Some((a, m.get(index)?)))
}

/// `POST _data_stream/_migrate/<alias>`: the alias becomes a stream of its indices.
pub(crate) fn migrate(srv: &Server, alias: &str, req: &Request) -> EsResult<J> {
    if !req.body.is_empty() {
        return Err(EsError::illegal(format!(
            "request [{} {}] does not support having a body",
            req.method, req.path
        )));
    }
    let of_template = || {
        srv.with_templates(|t| {
            let template = t.data_stream_template(alias)?;
            let more = t.of_data_stream(&template);
            Some((template, more))
        })
    };
    change(srv, |cat| migrated(cat, alias, of_template()))?;
    Ok(json!({"acknowledged": true}))
}

fn migrated(cat: &Catalog, alias: &str, template: Option<(String, Map<String, J>)>) -> EsResult<Plan> {
    let wrong = |what: &str| EsError::illegal(format!("alias [{alias}] {what}"));
    let members = cat.aliases.get(alias).ok_or_else(|| wrong("does not exist"))?;
    // (an alias of a stream: its indices cannot be those of another one, too)
    let of = datastream::streams_of(&cat.meta);
    if let Some((i, (s, _))) = members.keys().find_map(|i| Some((i, of.get(i.as_str())?))) {
        return Err(wrong(&format!("has the index [{i}] of the data stream [{s}]")));
    }
    let (newest, _) = datastream::written_to(members).ok_or_else(|| wrong("must specify a write index"))?;
    let narrows = |m: &AliasMeta| m.filter.is_some() || m.index_routing.is_some() || m.search_routing.is_some();
    if members.values().any(narrows) {
        return Err(wrong("may not have custom filtering or routing"));
    }
    let names = names_of(&cat.aliases, &cat.meta, members.keys().map(String::as_str));
    let others = members.keys().zip(&names).filter(|(_, n)| n.len() > 1);
    let others: Vec<&str> = others.map(|(i, _)| i.as_str()).collect();
    if !others.is_empty() {
        return Err(EsError::illegal(format!(
            "other aliases referencing indices [{}] must be removed before migrating to a data stream",
            others.join(",")
        )));
    }
    // (by their names, and the one that is written to at the end)
    let mut list: Vec<&String> = members.keys().filter(|i| *i != newest).collect();
    list.push(newest);
    let mut plan = Plan::default();
    for name in &list {
        crate::util::in_time();
        let i = cat.indices.get(*name).ok_or_else(|| EsError::index_not_found(name))?;
        check_index(i)?;
        plan.hidden.insert(i.name.clone(), (i.clone(), true));
        plan.remove.push((alias.to_string(), i.name.clone()));
        plan.seen.push(i.clone());
    }
    datastream::valid_stream_name(alias)?;
    let Some((template, more)) = template else {
        return Err(EsError::illegal(format!(
            "no matching index template found for data stream [{alias}]"
        )));
    };
    let mut doc = Map::new();
    doc.insert("template".into(), template.into());
    doc.insert("generation".into(), 1.into());
    doc.insert("indices".into(), json!(list));
    doc.extend(more);
    plan.docs.insert(alias.to_string(), (None, J::Object(doc)));
    plan.alias = Some(alias.to_string());
    Ok(plan)
}

#[cfg(test)]
#[path = "dschange_tests.rs"]
mod tests;
