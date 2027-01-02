//! The lifecycle of data streams (`lifecycle` of a template or `PUT _data_stream/<name>/_lifecycle`): the write index
//! rolls over by itself, and backing indices are deleted when the time their data is kept for is over. It is kept in
//! the document of the stream; one server (in a cluster the leader) runs it.

use std::time::Duration;

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::btree::BTreeMap;
use crate::datastream::{self, indices_of, SECTION};
use crate::downsample::{Config, Method};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::index::Index;

const DAY: u64 = 86_400_000;

/// What the last rounds of [`run`] came to, in the memory of the server that runs them.
#[derive(Default)]
pub(crate) struct State(rdb_common::sync::Mutex<Rounds>);

#[derive(Default)]
struct Rounds {
    began: Option<std::time::Instant>,
    /// between the starts of the last two
    between_ms: Option<u64>,
    took_ms: Option<u64>,
    /// by the uuid of the index
    failed: std::collections::HashMap<String, Failure>,
}

struct Failure {
    first_ms: u64,
    last_ms: u64,
    retries: u64,
    why: String,
}

impl State {
    fn rounds<T>(&self, f: impl FnOnce(&mut Rounds) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(|p| p.into_inner()))
    }

    /// What was tried with the index came to this.
    fn note(&self, index: &Index, r: &EsResult<()>) {
        let now = crate::util::now_ms() as u64;
        self.rounds(|all| {
            let Err(e) = r else {
                all.failed.remove(&index.uuid);
                return;
            };
            let why = json!({"type": e.typ, "reason": e.reason}).to_string();
            let why = crate::util::shortened_to(&why, 1000).to_string();
            match all.failed.get_mut(&index.uuid) {
                Some(f) if f.why == why => {
                    f.last_ms = now;
                    f.retries += 1;
                }
                _ => {
                    let f = Failure {
                        first_ms: now,
                        last_ms: now,
                        retries: 0,
                        why,
                    };
                    all.failed.insert(index.uuid.clone(), f);
                }
            }
        })
    }
}

/// The rounds of this server, for the other nodes.
pub(crate) fn noted(srv: &Server) -> J {
    srv.lifecycle.rounds(|r| {
        let failed = r.failed.iter().map(|(uuid, f)| {
            let of = json!({"first": f.first_ms, "last": f.last_ms, "retries": f.retries, "why": f.why});
            (uuid.clone(), of)
        });
        json!({"took": r.took_ms, "between": r.between_ms, "failed": failed.collect::<Map<_, _>>()})
    })
}

/// The rounds of the server that runs the lifecycle: of the leader in a cluster.
fn rounds(srv: &Server) -> EsResult<J> {
    let Some(n) = srv.node.get().filter(|_| !srv.runs_cluster_work()) else {
        return Ok(noted(srv));
    };
    let away = || EsError::new(503, "master_not_discovered_exception", "no leader that could tell");
    let leader = crate::cluster::leader_of(n).ok_or_else(away)?;
    let addr = n.node_addr(&leader).ok_or_else(away)?;
    crate::cluster::ask_node(n, &addr, "/_internal/lifecycle")
}

/// `GET _lifecycle/stats`.
pub(crate) fn stats(srv: &Server, req: &Request) -> EsResult<J> {
    srv.masters_know(6, "the statistics of the lifecycle of data streams")?;
    let (now, human) = (rounds(srv)?, req.flag("human"));
    let mut out = json!({});
    for (key, of) in [
        ("last_run_duration", &now["took"]),
        ("time_between_starts", &now["between"]),
    ] {
        if let Some(ms) = of.as_u64() {
            if human {
                out[key] = if ms == 0 {
                    "0s".into()
                } else {
                    crate::ilmrun::human(ms).into()
                };
            }
            out[format!("{key}_in_millis")] = ms.into();
        }
    }
    let mut streams = Vec::new();
    let cat = srv.catalog();
    for (name, ds) in cat.meta.get(SECTION).into_iter().flatten() {
        if enabled(ds).is_none() {
            continue;
        }
        crate::util::in_time();
        let list = indices_of(ds);
        let mine = list
            .iter()
            .filter_map(|i| cat.indices.get(i))
            .filter(|i| !has_policy(i));
        let (mut total, mut wrong) = (0, 0);
        for i in mine {
            total += 1;
            wrong += u64::from(!now["failed"][&i.uuid].is_null());
        }
        streams.push(json!({"name": name, "backing_indices_in_total": total, "backing_indices_in_error": wrong}));
    }
    out["data_stream_count"] = streams.len().into();
    out["data_streams"] = streams.into();
    Ok(out)
}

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
            "downsampling" | "downsampling_method" | "frozen_after" if v.is_null() => None,
            "downsampling" => {
                let list = v.as_array().ok_or_else(wrong)?;
                rounds(list).map_err(|e| {
                    let why = format!("[{{pos}}] [{what}] failed to parse field [{k}]");
                    let mut x = EsError::x_content(why).at_value(k);
                    x.extra.push(("caused_by".into(), J::Object(e.cause())));
                    x
                })?;
                out.insert(k.clone(), v.clone())
            }
            "downsampling_method" => {
                let name = v.as_str().ok_or_else(wrong)?;
                Method::of(name).map_err(|e| {
                    let why = format!("[{{pos}}] [{what}] failed to parse field [{k}]");
                    let mut x = EsError::x_content(why).at_value(k);
                    x.extra.push(("caused_by".into(), J::Object(e.cause())));
                    x
                })?;
                out.insert(k.clone(), v.clone())
            }
            // (what is not done is not to be promised)
            "frozen_after" => return Err(EsError::unsupported(format!("[{k}] of the lifecycle of a data stream"))),
            _ => return Err(EsError::x_content(format!("[{{pos}}] [{what}] unknown field [{k}]")).at_key(k)),
        };
    }
    let built = match out.get("downsampling").and_then(J::as_array) {
        Some(list) => check_rounds(&rounds(list)?),
        None if out.contains_key("downsampling_method") => Err(EsError::illegal(
            "Downsampling method can only be set when there is at least one downsampling round.",
        )),
        None => Ok(()),
    };
    built.map_err(|e| {
        let mut x = EsError::x_content(format!("Failed to build [{what}] after last required field arrived"));
        x.extra.push(("caused_by".into(), J::Object(e.cause())));
        x
    })?;
    Ok(out)
}

/// When an index is downsampled: once it is so old (in milliseconds, and as it was written).
struct Round {
    after: u64,
    text: String,
    config: Config,
}

fn rounds(list: &[J]) -> EsResult<Vec<Round>> {
    const ROUND: &str = "downsampling_round";
    let one = |r: &J| {
        let o = r.as_object().ok_or_else(|| {
            let of = crate::templates::token(r);
            EsError::x_content(format!("[{{pos}}] [{ROUND}] Expected START_OBJECT but was: {of}"))
        })?;
        let (mut after, mut interval) = (None, None);
        for (k, v) in o {
            let text = || {
                let of = crate::templates::token(v);
                let why = format!("[{{pos}}] [{ROUND}] {k} doesn't support values of type: {of}");
                v.as_str().ok_or_else(|| EsError::x_content(why).at_value(k))
            };
            match k.as_str() {
                "after" => after = Some(text()?),
                "fixed_interval" => interval = Some(text()?),
                _ => return Err(EsError::x_content(format!("[{{pos}}] [{ROUND}] unknown field [{k}]")).at_key(k)),
            }
        }
        let interval = interval.ok_or_else(|| EsError::illegal("Required [fixed_interval]"))?;
        let text = after.ok_or_else(|| EsError::illegal("Required [after]"))?;
        let config = Config::new(interval, Method::Aggregate)?;
        if config.about() < 300_000 {
            return Err(EsError::illegal(format!(
                "A downsampling round must have a fixed interval of at least five minutes but found: {interval}"
            )));
        }
        let after = crate::ixsettings::time("after", text)?;
        Ok(Round {
            after: after.map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
            text: text.to_string(),
            config,
        })
    };
    list.iter().map(one).collect()
}

fn check_rounds(all: &[Round]) -> EsResult<()> {
    if all.is_empty() {
        return Err(EsError::illegal(
            "Downsampling configuration should have at least one round configured.",
        ));
    }
    if all.len() > 10 {
        return Err(EsError::illegal(format!(
            "Downsampling configuration supports maximum 10 configured rounds. Found: {}",
            all.len()
        )));
    }
    for w in all.windows(2) {
        if w[1].after < w[0].after {
            return Err(EsError::illegal(format!(
                "A downsampling round must have a later 'after' value than the proceeding, {} is not after {}.",
                w[1].text, w[0].text
            )));
        }
        crate::downsample::check_intervals(&w[0].config, &w[1].config)?;
    }
    Ok(())
}

/// Downsamples an index of the stream that is old enough; `false`: there was nothing to do.
fn downsample(srv: &Server, name: &str, i: &Index, age: u64, l: &Map<String, J>) -> EsResult<bool> {
    use crate::downsample::{begin, config_of, is_time_series, made_of, swap_in_stream, target_name};
    let s = i
        .settings
        .read()
        .map(|s| s.clone())
        .map_err(|_| EsError::illegal("settings"))?;
    let all = rounds(l.get("downsampling").and_then(J::as_array).map_or(&[], |a| a))?;
    let Some(round) = all.iter().rev().find(|r| age >= r.after).filter(|_| is_time_series(&s)) else {
        return Ok(false);
    };
    let target = target_name(&s, &i.name, &round.config.interval);
    // (it may have been downsampled more by another lifecycle)
    if target == i.name || config_of(&s).is_some_and(|c| c.about() >= round.config.about()) {
        return Ok(false);
    }
    if let Some(made) = made_of(srv, i, &target)? {
        return swap_in_stream(srv, name, i, &made).map(|()| true);
    }
    let blocked = s.raw.get("index.blocks.write").map(crate::mapping::json_word);
    if blocked.as_deref() != Some("true") {
        let Some(shared) = srv.cat().indices.get(&i.name).cloned() else {
            return Ok(false);
        };
        srv.update_settings_shared(&shared, &json!({"index.blocks.write": true}))?;
    }
    let method = l.get("downsampling_method").and_then(J::as_str).unwrap_or("aggregate");
    let cfg = Config::new(&round.config.interval, Method::of(method)?)?;
    match begin(srv, &i.name, &target, cfg) {
        // (it goes on, and a later round puts it in place)
        Ok(Some(told)) => match told.try_recv() {
            Ok(r) => r?,
            Err(_) => return Ok(true),
        },
        Ok(None) => {}
        // (one that is being made keeps the name)
        Err(e) if e.typ == "resource_already_exists_exception" && !srv.cat().indices.contains_key(&target) => {
            return Ok(true)
        }
        Err(e) => return Err(e),
    }
    match made_of(srv, i, &target)? {
        Some(made) => swap_in_stream(srv, name, i, &made).map(|()| true),
        None => Ok(true),
    }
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
    let human = req.flag("human");
    // (asked for once, for the first index that is looked after. A leader of an older version, or none, tells of no errors)
    let noted = std::cell::LazyCell::new(|| rounds(srv).unwrap_or(J::Null));
    let mut out = Map::new();
    for i in list {
        let of = streams
            .iter()
            .find(|(_, ds)| enabled(ds).is_some() && indices_of(ds).contains(&i.name))
            .filter(|_| !has_policy(&i));
        let mut o = json!({"index": i.name, "managed_by_lifecycle": of.is_some()});
        if let Some((stream, ds)) = of {
            let (made, rolled) = dates(srv, &i, stream);
            let since = |t: u64| crate::ilmrun::human(now.saturating_sub(t));
            if human {
                o["index_creation_date"] = crate::util_fmt::date_string(made as i64).into();
            }
            o["index_creation_date_millis"] = made.into();
            o["time_since_index_creation"] = since(made).into();
            if let Some(r) = rolled {
                o["rollover_date_millis"] = r.into();
                if human {
                    o["rollover_date"] = crate::util_fmt::date_string(r as i64).into();
                }
                o["time_since_rollover"] = since(r).into();
                o["generation_time"] = since(r).into();
            }
            o["lifecycle"] = shown(ds, req.flag("include_defaults")).unwrap_or(J::Null);
            if let f @ J::Object(_) = &noted["failed"][&i.uuid] {
                let mut e = json!({});
                for (key, at) in [("first_occurrence", &f["first"]), ("last_recorded", &f["last"])] {
                    if human {
                        // (Elasticsearch prints the time as if it was a length of time)
                        let days = at.as_u64().unwrap_or(0) * 10 / DAY;
                        e[key] = format!("{}.{}d", days / 10, days % 10).replace(".0d", "d").into();
                    }
                    e[format!("{key}_millis")] = at.clone();
                }
                e["message"] = f["why"].clone();
                e["retry_count"] = f["retries"].clone();
                o["error"] = e;
            }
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
    let began = std::time::Instant::now();
    srv.lifecycle.rounds(|r| {
        r.between_ms = r.began.map(|b| began.duration_since(b).as_millis() as u64);
        r.began = Some(began);
        // (those that are gone, or are not looked after any more)
        let cat = srv.catalog();
        let there = crate::datastream::streams_of(&cat.meta);
        let mut lively = std::collections::HashSet::new();
        for i in there.keys().filter_map(|i| cat.indices.get(*i)) {
            lively.insert(i.uuid.as_str());
        }
        r.failed.retain(|uuid, _| lively.contains(uuid.as_str()));
    });
    round(srv);
    let took = began.elapsed().as_millis() as u64;
    srv.lifecycle.rounds(|r| r.took_ms = Some(took));
}

fn round(srv: &Server) {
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
    if let Some(w) = write.filter(|w| !has_policy(w)) {
        let conditions = datastream::parse_conditions(&json!({"conditions": {
            "max_age": format!("{}ms", max_age(kept).0), "max_primary_shard_docs": MOST_DOCS,
            "max_primary_shard_size": "50gb", "min_docs": 1
        }}))?;
        // (what is too old goes also when there can be no new index, all the more then)
        done = datastream::rollover(srv, name, false, &conditions).map(drop);
        srv.lifecycle.note(&w, &done);
    }
    for index in all {
        let Some(i) = srv.cat().indices.get(&index).cloned() else {
            continue;
        };
        done = done.and(crate::downsample::finish_swap(srv, &i));
        // (documents may still come into it)
        let end = i.settings.read().ok().and_then(|s| crate::downsample::end_time(&s));
        if has_policy(&i) || end.is_some_and(|end| now as i64 <= end) {
            continue;
        }
        let (made, rolled) = dates(srv, &i, name);
        let age = now.saturating_sub(rolled.unwrap_or(made));
        // (the stream may have got another lifecycle meanwhile)
        let same = || datastream::get(srv, name).is_some_and(|d| d["lifecycle"] == ds["lifecycle"]);
        // (one that cannot be changed now does not keep the others)
        if kept.is_some_and(|kept| age >= kept) {
            if same() {
                let gone = srv.delete_this_index(&i).map(drop);
                srv.lifecycle.note(&i, &gone);
                done = done.and(gone);
            }
        } else if l.get("downsampling").is_some_and(|d| !d.is_null()) && same() {
            let made = downsample(srv, name, &i, age, l).map(drop);
            srv.lifecycle.note(&i, &made);
            done = done.and(made);
        }
    }
    done
}
