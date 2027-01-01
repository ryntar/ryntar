//! The lifecycle of data streams (`lifecycle` of a template or `PUT _data_stream/<name>/_lifecycle`): the write index
//! rolls over by itself, and backing indices are deleted when the time their data is kept for is over. It is kept in
//! the document of the stream; one server (in a cluster the leader) runs it.

use std::time::Duration;

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::btree::BTreeMap;
use crate::datastream::{self, indices_of, SECTION};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::index::Index;

const DAY: u64 = 86_400_000;

/// Checks a `lifecycle` and gives it its defaults. `what`: how the parser of Elasticsearch calls it.
pub(crate) fn read(what: &str, o: &Map<String, J>) -> EsResult<Map<String, J>> {
    let mut out = Map::new();
    out.insert("enabled".into(), true.into());
    for (k, v) in o {
        let wrong = || {
            let of = crate::templates::token(v);
            EsError::x_content(format!("[{{pos}}] [{what}] {k} doesn't support values of type: {of}")).at_value(k)
        };
        match k.as_str() {
            "enabled" => match crate::mapping::json_word(v).as_str() {
                "true" => out.insert(k.clone(), true.into()),
                "false" => out.insert(k.clone(), false.into()),
                _ => return Err(wrong()),
            },
            "data_retention" => match v {
                J::Null => out.insert(k.clone(), J::Null),
                J::String(t) => {
                    retention(t).map_err(|e| {
                        let why = format!("[{{pos}}] [{what}] failed to parse field [{k}]");
                        let mut x = EsError::x_content(why).at_value(k);
                        x.extra.push(("caused_by".into(), J::Object(e.cause())));
                        x
                    })?;
                    out.insert(k.clone(), v.clone())
                }
                _ => return Err(wrong()),
            },
            // (what is not done is not to be promised)
            "downsampling" | "downsampling_method" | "frozen_after" if v.is_null() => None,
            "downsampling" | "downsampling_method" | "frozen_after" => {
                return Err(EsError::unsupported(format!("[{k}] of the lifecycle of a data stream")))
            }
            _ => return Err(EsError::x_content(format!("[{{pos}}] [{what}] unknown field [{k}]")).at_key(k)),
        };
    }
    Ok(out)
}

/// `data_retention` in milliseconds.
fn retention(text: &str) -> EsResult<Option<u64>> {
    let t = crate::ixsettings::time("data_retention", text)?;
    Ok(t.map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)))
}

/// The lifecycle of a stream while it is enabled.
fn enabled(ds: &J) -> Option<&Map<String, J>> {
    ds["lifecycle"].as_object().filter(|l| l["enabled"] != false)
}

fn kept_for(l: &Map<String, J>) -> Option<u64> {
    l.get("data_retention")?.as_str().and_then(|t| retention(t).ok()?)
}

/// The age at which the write index rolls over, by the time the data is kept for.
fn max_age(kept: Option<u64>) -> (u64, &'static str) {
    match kept {
        Some(k) if k <= DAY => (DAY / 24, "1h"),
        Some(k) if k <= 14 * DAY => (DAY, "1d"),
        Some(k) if k <= 90 * DAY => (7 * DAY, "7d"),
        _ => (30 * DAY, "30d"),
    }
}

/// The lifecycle as it is shown.
pub(crate) fn shown(ds: &J, with_defaults: bool) -> Option<J> {
    let mut l = ds["lifecycle"].as_object()?.clone();
    l.retain(|_, v| !v.is_null());
    if l["enabled"] != false {
        if let Some(r) = l.get("data_retention").cloned() {
            l.insert("effective_retention".into(), r);
            l.insert("retention_determined_by".into(), "data_stream_configuration".into());
        }
        if with_defaults {
            let age = max_age(kept_for(&l)).1;
            l.insert(
                "rollover".into(),
                json!({
                    "max_age": format!("{age} [automatic]"), "max_primary_shard_docs": MOST_DOCS, "min_docs": 1,
                    "max_primary_shard_size": "50gb"
                }),
            );
        }
    }
    Some(J::Object(l))
}

const MOST_DOCS: u64 = 200_000_000;

/// Whether the index has a policy that goes before the lifecycle of its stream.
fn has_policy(i: &Index) -> bool {
    i.settings.read().is_ok_and(|s| {
        s.raw.get("index.lifecycle.name").is_some_and(|n| !n.is_null())
            && prefers_ilm(s.raw.get("index.lifecycle.prefer_ilm"))
    })
}

/// Whether the lifecycle of its data stream manages the index, whatever policy it has.
pub(crate) fn manages(srv: &Server, i: &Index) -> bool {
    let prefers = |s: &crate::mapping::Settings| prefers_ilm(s.raw.get("index.lifecycle.prefer_ilm"));
    if i.settings.read().is_ok_and(|s| prefers(&s)) {
        return false;
    }
    let streams = srv.meta(SECTION);
    let mut lively = streams.values().filter(|ds| enabled(ds).is_some());
    lively.any(|ds| indices_of(ds).contains(&i.name))
}

pub(crate) fn prefers_ilm(v: Option<&J>) -> bool {
    v.is_none_or(|v| crate::mapping::json_word(v) != "false")
}

/// Who manages an index of the stream: what Elasticsearch prints.
pub(crate) fn manager(ds: &J, policy: bool, prefer_ilm: bool) -> &'static str {
    match (policy, enabled(ds).is_some()) {
        (true, false) => "Index Lifecycle Management",
        (true, true) if prefer_ilm => "Index Lifecycle Management",
        (_, true) => "Data stream lifecycle",
        _ => "Unmanaged",
    }
}

/// When the index was made, and when it stopped to be the write index.
fn dates(srv: &Server, i: &Index, stream: &str) -> (u64, Option<u64>) {
    let made = i.settings.read().map_or(0, |s| s.creation.parse().unwrap_or(0));
    let rolled = srv.meta_doc(datastream::ROLLOVERS, &i.name);
    (made, rolled.and_then(|r| r[stream].as_u64()))
}

/// `PUT _data_stream/<expr>/_lifecycle`.
pub(crate) fn put(srv: &Server, expr: &str, body: &J) -> EsResult<J> {
    let empty = Map::new();
    let l = read("data_stream_lifecycle", body.as_object().unwrap_or(&empty))?;
    set(srv, expr, Some(l))
}

pub(crate) fn delete(srv: &Server, expr: &str) -> EsResult<J> {
    set(srv, expr, None)
}

fn set(srv: &Server, expr: &str, l: Option<Map<String, J>>) -> EsResult<J> {
    for (name, _) in datastream::named(srv, expr)? {
        srv.meta_change(SECTION, &name, |now| {
            let mut ds = now.cloned().ok_or_else(|| EsError::index_not_found(&name))?;
            match (&l, &mut ds) {
                (Some(l), J::Object(ds)) => drop(ds.insert("lifecycle".into(), J::Object(l.clone()))),
                (None, J::Object(ds)) => drop(ds.remove("lifecycle")),
                _ => {}
            }
            Ok(ds)
        })?;
    }
    Ok(json!({"acknowledged": true}))
}

/// `GET _data_stream/<expr>/_lifecycle`.
pub(crate) fn get(srv: &Server, expr: &str, req: &Request) -> EsResult<J> {
    let defaults = req.flag("include_defaults");
    let one = |(name, ds): (String, rdb_common::sync::Arc<J>)| {
        let mut o = json!({"name": name});
        if let Some(l) = shown(&ds, defaults) {
            o["lifecycle"] = l;
        }
        o
    };
    let all: Vec<J> = datastream::named(srv, expr)?.into_iter().map(one).collect();
    Ok(json!({"global_retention": {}, "data_streams": all}))
}

/// `GET <target>/_lifecycle/explain`.
pub(crate) fn explain(srv: &Server, target: &str, req: &Request) -> EsResult<J> {
    let list = srv.cat().resolve(target, true)?;
    let streams = datastream::all(srv);
    let now = crate::util::now_ms() as u64;
    let mut out = Map::new();
    for i in list {
        let of = streams
            .iter()
            .find(|(_, ds)| enabled(ds).is_some() && indices_of(ds).contains(&i.name))
            .filter(|_| !has_policy(&i));
        let mut o = json!({"index": i.name, "managed_by_lifecycle": of.is_some()});
        if let Some((stream, ds)) = of {
            let (made, rolled) = dates(srv, &i, stream);
            let human = |t: u64| crate::ilmrun::human(now.saturating_sub(t));
            o["index_creation_date_millis"] = made.into();
            o["time_since_index_creation"] = human(made).into();
            if let Some(r) = rolled {
                o["rollover_date_millis"] = r.into();
                o["time_since_rollover"] = human(r).into();
                o["generation_time"] = human(r).into();
            }
            o["lifecycle"] = shown(ds, req.flag("include_defaults")).unwrap_or(J::Null);
        }
        out.insert(i.name.clone(), o);
    }
    Ok(json!({ "indices": out }))
}

/// How often [`run`] is due.
pub(crate) fn every(srv: &Server) -> Duration {
    srv.cluster_setting("data_streams.lifecycle.poll_interval")
        .and_then(|v| v.as_str().and_then(crate::util::parse_duration))
        .unwrap_or(Duration::from_secs(300))
}

/// The write index of a stream whose last round failed, since when, and how often one after another.
pub(crate) type Failing = BTreeMap<String, (u64, u64)>;

fn note(srv: &Server, ds: &J, failed: bool) {
    let Some(index) = indices_of(ds).pop() else { return };
    let mut all = srv.streams_failing.lock().unwrap_or_else(|p| p.into_inner());
    match failed {
        true => all.entry(index).or_insert((crate::util::now_ms() as u64, 0)).1 += 1,
        false => drop(all.remove(&index)),
    }
}

/// What [`run`] could not do on this node, of the indices that are still there.
pub(crate) fn failing(srv: &Server) -> Vec<(String, u64, u64)> {
    let mut all = srv.streams_failing.lock().unwrap_or_else(|p| p.into_inner());
    // (another node does it now, and counts for itself)
    if !srv.runs_cluster_work() {
        all.clear();
    }
    let cat = srv.cat();
    all.retain(|name, _| cat.indices.contains_key(name));
    all.iter()
        .map(|(name, (since, n))| (name.clone(), *since, *n))
        .collect()
}

/// One round over all streams.
pub(crate) fn run(srv: &Server) {
    for (name, ds) in datastream::all(srv) {
        if enabled(&ds).is_none() {
            continue;
        }
        if !srv.runs_cluster_work() {
            return;
        }
        let done = step(srv, &name, &ds);
        note(srv, &ds, done.is_err());
        if let Err(e) = done {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "data stream lifecycle failed"; stream = name.as_str(), error = e.reason.as_str());
        }
    }
}

fn step(srv: &Server, name: &str, ds: &J) -> EsResult<()> {
    let Some(l) = enabled(ds) else { return Ok(()) };
    let kept = kept_for(l);
    let mut all = indices_of(ds);
    let now = crate::util::now_ms() as u64;
    let write = all.pop().and_then(|w| srv.cat().indices.get(&w).cloned());
    let mut done = Ok(());
    if write.is_some_and(|w| !has_policy(&w)) {
        let conditions = datastream::parse_conditions(&json!({"conditions": {
            "max_age": format!("{}ms", max_age(kept).0), "max_primary_shard_docs": MOST_DOCS,
            "max_primary_shard_size": "50gb", "min_docs": 1
        }}))?;
        // (what is too old goes also when there can be no new index, all the more then)
        done = datastream::rollover(srv, name, false, &conditions).map(drop);
    }
    let Some(kept) = kept else { return done };
    for index in all {
        let Some(i) = srv.cat().indices.get(&index).cloned() else {
            continue;
        };
        let (made, rolled) = dates(srv, &i, name);
        if !has_policy(&i) && now.saturating_sub(rolled.unwrap_or(made)) >= kept {
            // (the stream may have got another lifecycle meanwhile)
            let now = datastream::get(srv, name);
            if now.is_some_and(|d| d["lifecycle"] == ds["lifecycle"]) {
                // (one that cannot be deleted now does not keep the others)
                done = done.and(srv.delete_this_index(&i).map(drop));
            }
        }
    }
    done
}
