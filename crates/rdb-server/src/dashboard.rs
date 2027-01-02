//! `/_dashboard`: a page that shows how the server or the cluster is doing (ADR-0047). The page and what it needs are
//! compiled in. What it shows comes from two endpoints: `/_dashboard/nodes` asks every node for its state and for the
//! samples it has taken since the last question; `/_dashboard/indices` tells the indices and where their shards are.

use crate::api::{ok, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::layout::{Layout, ShardOf};
use rdb_common::metrics::METRICS;
use rdb_common::sync::{Arc, Mutex, Turn};
use serde_json::{json, Map, Value as J};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const PAGE: &str = include_str!("dashboard/index.html");
const STYLE: &str = include_str!("dashboard/app.css");
const SCRIPT: &str = include_str!("dashboard/app.js");
const DENIED: &str = include_str!("dashboard/denied.html");
const SIGN_IN: &str = "/_dashboard/sign-in";

/// How often a node writes down how it is doing, and how many samples it keeps: an hour of them.
const EVERY: Duration = Duration::from_secs(5);
const KEPT: usize = 720;
/// How long an answer about the indices serves everybody who asks.
const FRESH: Duration = Duration::from_secs(2);
/// A node that does not answer in this time is shown as one that does not.
const PATIENCE: Duration = Duration::from_secs(3);
/// The most indices and shards that are listed: those in trouble, then the largest.
const MOST_INDICES: usize = 1000;
const MOST_SHARDS: usize = 10_000;

/// The names of indices in trouble that are told with their number.
const NAMED: usize = 3;

/// How a node was doing for one interval.
#[derive(Clone, Copy)]
struct Sample {
    /// the end of it
    at: Instant,
    /// a second: searches, the seconds they took, documents written, requests refused and failed, commands of kv
    searches: f32,
    busy: f32,
    written: f32,
    refused: f32,
    failed: f32,
    kv: f32,
    /// milliseconds that 95% of the searches were done in; below 0: there was none
    p95: f32,
    /// of all processors, 0 to 100
    cpu: f32,
    memory: u64,
}

/// The counters the samples are made of.
struct Counters {
    taken: Instant,
    searches: ([u64; 28], f64, u64),
    written: u64,
    refused: u64,
    failed: u64,
    kv: u64,
    cpu: Duration,
}

#[derive(Default)]
pub(crate) struct State {
    history: Mutex<VecDeque<Sample>>,
    /// the last answer about the indices (and the name that was looked for), and who makes the next one
    indices: Mutex<Option<(Instant, String, Arc<[u8]>)>>,
    making: Turn,
    /// the last answer about the searches of the shards, and whether it leaves some out
    searches: Mutex<Option<(Instant, J, bool)>>,
    /// a moment and the time of the clock then
    clock: Mutex<Option<(Instant, u64)>>,
}

impl State {
    /// A moment and its time. Both are the same from one call to the next until the clock is set: samples are told again
    /// with the same times, and on the clock as it is now.
    fn clock(&self) -> (Instant, u64) {
        let now = (Instant::now(), crate::util::now_ms() as u64);
        let mut k = self.clock.lock().unwrap_or_else(|p| p.into_inner());
        let kept = k.filter(|(t, at)| now.1.abs_diff(at + (now.0 - *t).as_millis() as u64) < 1000);
        *k.insert(kept.unwrap_or(now))
    }
}

fn counters(srv: &Server) -> Counters {
    let status = |l: &[(&'static str, String)], of: fn(u16) -> bool| {
        let label = |name| l.iter().find(|x| x.0 == name).map_or("", |x| x.1.as_str());
        !label("endpoint").starts_with("internal") && label("status").parse().is_ok_and(of)
    };
    let answered = |of: fn(u16) -> bool| crate::obs::total("http_requests_total", |l| status(l, of));
    Counters {
        taken: Instant::now(),
        searches: METRICS.query_seconds.snapshot(),
        written: METRICS.documents_written_total.get(),
        refused: METRICS.http_rejected_total.get() + answered(|s| s == 429),
        failed: answered(|s| s >= 500),
        kv: srv.kv.get().map_or(0, |kv| kv.stats.commands.load(Ordering::Relaxed)),
        cpu: crate::obs::cpu_time(),
    }
}

fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

fn memory(srv: &Server) -> u64 {
    crate::obs::process_rss().unwrap_or(srv.budget.used() as u64)
}

/// The time that the part `q` of the observations between two snapshots of a histogram took at most, in seconds. The
/// buckets are powers of two of microseconds; within one the observations are taken to lie evenly.
fn quantile(before: &[u64], after: &[u64], q: f64) -> Option<f64> {
    let new = || after.iter().zip(before).map(|(a, b)| a.saturating_sub(*b));
    let all: u64 = new().sum();
    let wanted = q * all as f64;
    let mut seen = 0.0;
    for (i, n) in new().enumerate().filter(|x| x.1 > 0) {
        if seen + n as f64 >= wanted {
            let end = (1u64 << i) as f64;
            let begin = if i == 0 { 0.0 } else { end / 2.0 };
            return Some((begin + (end - begin) * (wanted - seen) / n as f64) / 1e6);
        }
        seen += n as f64;
    }
    None
}

fn sample(srv: &Server, a: &Counters, b: &Counters) -> Sample {
    let time = (b.taken - a.taken).as_secs_f64().max(0.001);
    let rate = |a: u64, b: u64| (b.saturating_sub(a) as f64 / time) as f32;
    let p95 = quantile(&a.searches.0, &b.searches.0, 0.95);
    let cpu = b.cpu.saturating_sub(a.cpu).as_secs_f64() / time / cores() as f64;
    Sample {
        at: b.taken,
        searches: rate(a.searches.2, b.searches.2),
        busy: ((b.searches.1 - a.searches.1).max(0.0) / time) as f32,
        written: rate(a.written, b.written),
        refused: rate(a.refused, b.refused),
        failed: rate(a.failed, b.failed),
        kv: rate(a.kv, b.kv),
        p95: p95.map_or(-1.0, |s| (s * 1000.0) as f32),
        cpu: (cpu * 100.0).min(100.0) as f32,
        memory: memory(srv),
    }
}

/// Takes the samples until the server stops.
pub(crate) fn watch(srv: &Server, stop: &AtomicBool) {
    if let Ok(mut h) = srv.dashboard.history.lock() {
        h.reserve_exact(KEPT);
    }
    let mut last = counters(srv);
    while !crate::embed::nap(EVERY, stop) {
        let now = counters(srv);
        let s = sample(srv, &last, &now);
        last = now;
        if let Ok(mut h) = srv.dashboard.history.lock() {
            if h.len() == KEPT {
                h.pop_front();
            }
            h.push_back(s);
        }
    }
}

/// The samples after `since`, a column for each number.
fn history(srv: &Server, since: u64) -> J {
    let (moment, time) = srv.dashboard.clock();
    let at = |s: &Sample| match s.at.checked_duration_since(moment) {
        Some(later) => time + later.as_millis() as u64,
        None => time.saturating_sub((moment - s.at).as_millis() as u64),
    };
    let taken: Vec<Sample> = match srv.dashboard.history.lock() {
        Ok(h) => h.iter().filter(|s| at(s) > since).copied().collect(),
        Err(_) => Vec::new(),
    };
    // (three digits after the point are plenty)
    let short = |x: f32| json!((x as f64 * 1000.0).round() / 1000.0);
    let column = |f: fn(&Sample) -> f32| taken.iter().map(|s| short(f(s))).collect::<Vec<J>>();
    json!({
        "at": taken.iter().map(at).collect::<Vec<_>>(),
        "searches": column(|s| s.searches),
        "busy": column(|s| s.busy),
        "p95": taken.iter().map(|s| if s.p95 < 0.0 { J::Null } else { short(s.p95) }).collect::<Vec<J>>(),
        "written": column(|s| s.written),
        "refused": column(|s| s.refused),
        "failed": column(|s| s.failed),
        "kv": column(|s| s.kv),
        "cpu": column(|s| s.cpu),
        "memory": taken.iter().map(|s| s.memory).collect::<Vec<_>>(),
    })
}

fn since(req: &Request) -> EsResult<u64> {
    let Some(s) = req.param("since") else { return Ok(0) };
    s.parse().map_err(|_| {
        EsError::illegal(format!(
            "[since] is a time in milliseconds, got [{}]",
            crate::util::shortened(s)
        ))
    })
}

/// The searches of the shards, of the most searched ones if there are very many, and whether some are left out. Found out
/// once for all who ask at about the same time: it is a walk over the counters of every shard.
fn searches(srv: &Server) -> (J, bool) {
    let mut kept = srv.dashboard.searches.lock().unwrap_or_else(|p| p.into_inner());
    if let Some((_, l, cut)) = kept.as_ref().filter(|(t, ..)| t.elapsed() < FRESH) {
        return (l.clone(), *cut);
    }
    let mut all = crate::obs::shard_searches();
    let cut = most_searched(&mut all);
    let row = |(index, shard, times, seconds): (String, String, u64, f64)| json!([index, shard, times, seconds]);
    let l = J::Array(all.into_iter().map(row).collect());
    *kept = Some((Instant::now(), l.clone(), cut));
    (l, cut)
}

/// Leaves the [`MOST_SHARDS`] that were searched most; whether there were more.
fn most_searched(all: &mut Vec<(String, String, u64, f64)>) -> bool {
    let cut = all.len() > MOST_SHARDS;
    if cut {
        all.select_nth_unstable_by(MOST_SHARDS, |a, b| b.2.cmp(&a.2));
        all.truncate(MOST_SHARDS);
    }
    cut
}

/// The answer of this node to another one, or to itself.
pub(crate) fn tell(srv: &Server, req: &Request) -> J {
    let kv = srv.kv.get().map(|kv| {
        json!({
            "memory": kv.used_memory(),
            "limit": kv.maxmemory(),
            "evicts": kv.policy() != rdb_kv::Policy::NoEviction,
            "clients": kv.clients.lock().map_or(0, |c| c.len()),
            "replica": kv.repl.replica.load(Ordering::Relaxed),
            "journal_failed": kv.aof.as_ref().is_some_and(|a| a.failed.load(Ordering::Relaxed)),
        })
    });
    let disk = crate::obs::disk_space().map(|(all, free)| json!({"all": all, "free": free}));
    let (searches, searches_cut) = searches(srv);
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "up": crate::admin::up().as_secs(),
        "now": crate::util::now_ms() as u64,
        "cores": cores(),
        "memory": {"used": memory(srv), "all": crate::memgov::total_memory()},
        "disk": disk,
        "data": crate::obs::disk_used(),
        // (without this one)
        "running": METRICS.http_running.get() - i64::from(req.path.starts_with("/_dashboard")),
        "waiting": METRICS.http_waiting.get(),
        "storage_ok": crate::objstore::STATS.healthy.load(Ordering::Relaxed),
        "kv": kv,
        "tasks": crate::tasks::running_now(),
        "journals_failed": srv.cat().indices.values().filter(|i| i.journal_failed()).count(),
        "searches": searches,
        "searches_cut": searches_cut,
        "history": history(srv, since(req).unwrap_or(0)),
    })
}

/// `GET /_dashboard/nodes?since=T`.
fn nodes(srv: &Server, req: &Request) -> EsResult<Response> {
    let since = since(req)?;
    let all = crate::layout::members(srv);
    let path = format!("/_internal/node/dashboard?since={since}");
    let ask = |m: &crate::layout::Member| match srv.node.get() {
        Some(n) if m.id != n.conf.id => crate::cluster::ask_node_for(n, &m.addr, &path, PATIENCE),
        _ => Ok(tell(srv, req)),
    };
    let told: Vec<EsResult<J>> = rdb_common::thread::scope(|sc| {
        let hs: Vec<_> = all.iter().map(|m| sc.spawn(crate::memgov::along(|| ask(m)))).collect();
        let lost = || EsError::new(503, "failed_node_exception", "the node was not asked");
        hs.into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|p| Err(crate::memgov::raised(p).unwrap_or_else(|_| lost())))
            })
            .collect()
    });
    let elected = crate::layout::elected(srv);
    let nodes = all.iter().zip(told).map(|(m, told)| {
        let mut o = match told {
            Ok(J::Object(o)) => o,
            // (it does not know the question)
            Err(e) if matches!(e.status, 400 | 404 | 405) => {
                Map::from_iter([("error".to_string(), json!("an older version, which tells no numbers"))])
            }
            Err(e) => Map::from_iter([("error".to_string(), json!(e.reason))]),
            Ok(_) => Map::new(),
        };
        for (k, v) in [
            ("id", json!(m.id)),
            ("name", json!(m.name)),
            ("address", json!(m.addr)),
            ("zone", json!(m.zone)),
            ("roles", json!(m.roles())),
            ("elected", json!(elected.as_ref() == Some(&m.id))),
            ("leaving", json!(m.draining)),
        ] {
            o.insert(k.into(), v);
        }
        J::Object(o)
    });
    let nodes: Vec<J> = nodes.collect();
    let (status, away) = match srv.node.get() {
        Some(n) => (n.sm.get().health(None).0, crate::cluster::away(n)),
        None => (crate::index::Index::health_of_all(&srv.indices()), Vec::new()),
    };
    ok(json!({
        "cluster": srv.conf.cluster_name,
        "clustered": srv.node.get().is_some(),
        "joined": srv.node.get().is_none_or(|n| n.has_joined()),
        "version": env!("CARGO_PKG_VERSION"),
        "every": EVERY.as_millis() as u64,
        "now": crate::util::now_ms() as u64,
        "status": status,
        "nodes": nodes,
        "away": away,
    }))
}

/// How an index is, from its shards.
fn health(shards: &[ShardOf]) -> &'static str {
    let whole = |s: &ShardOf| s.copies.iter().any(|c| c.primary && c.started);
    let copied = |s: &ShardOf| s.missing == 0 && s.copies.iter().all(|c| c.started);
    match () {
        _ if !shards.iter().all(whole) => "red",
        _ if !shards.iter().all(copied) => "yellow",
        _ => "green",
    }
}

/// `find`: a part of the names, in small letters, of those to be listed; the sums are of all.
fn make_indices(srv: &Server, find: &str) -> EsResult<J> {
    let l = Layout::of(srv, None, true)?;
    let nodes: Vec<&str> = l.nodes.iter().map(|n| n.id.as_str()).collect();
    let bytes = |i: &crate::layout::IndexOf| {
        i.shards
            .iter()
            .filter_map(|s| s.numbers.as_ref())
            .map(|n| n.bytes)
            .sum()
    };
    let mut list: Vec<(&crate::layout::IndexOf, &str, u64)> =
        l.indices.iter().map(|i| (i, health(&i.shards), bytes(i))).collect();
    let trouble = |h: &str| ["red", "yellow", "green"].iter().position(|x| *x == h);
    list.sort_by(|a, b| {
        trouble(a.1)
            .cmp(&trouble(b.1))
            .then(b.2.cmp(&a.2))
            .then(a.0.name.cmp(&b.0.name))
    });
    let numbers = || list.iter().flat_map(|i| &i.0.shards).filter_map(|s| s.numbers.as_ref());
    let (all, docs) = (
        list.iter().map(|i| i.2).sum::<u64>(),
        numbers().map(|n| n.docs).sum::<u64>(),
    );
    let at: HashMap<&str, usize> = nodes.iter().enumerate().map(|(i, n)| (*n, i)).collect();
    let mut copies = vec![0u64; nodes.len()];
    for c in list.iter().flat_map(|i| &i.0.shards).flat_map(|s| &s.copies) {
        if let Some(n) = at.get(c.node.as_str()) {
            copies[*n] += 1;
        }
    }
    let cat = srv.cat();
    let closed = |name: &str| cat.indices.get(name).is_some_and(|x| x.is_closed());
    // (a closed index has no numbers, and misses none)
    let silent = |i: &crate::layout::IndexOf| i.shards.iter().filter(|s| s.numbers.is_none()).count();
    let unknown: usize = list.iter().map(|i| i.0).filter(|i| !closed(&i.name)).map(silent).sum();
    let in_trouble = |h: &str| {
        let of: Vec<&str> = list.iter().filter(|i| i.1 == h).map(|i| i.0.name.as_str()).collect();
        // (a node alone knows why it cannot open one; in a cluster the nodes that had it are away)
        let broken = of.iter().find_map(|n| cat.indices.get(*n)?.broken().map(String::from));
        let why = broken.filter(|_| srv.node.get().is_none());
        json!({"count": of.len(), "names": of.iter().take(NAMED).collect::<Vec<_>>(), "why": why})
    };
    let trouble = json!({"red": in_trouble("red"), "yellow": in_trouble("yellow")});
    let count = list.len();
    if !find.is_empty() {
        list.retain(|i| i.0.name.to_lowercase().contains(find));
        // (the one that has just this name first)
        list.sort_by_key(|i| i.0.name.to_lowercase() != find);
    }
    let mut left = MOST_SHARDS;
    let mut shown = Vec::new();
    for (i, health, bytes) in list.iter().take(MOST_INDICES) {
        if i.shards.len() > left {
            continue;
        }
        left -= i.shards.len();
        let closed = closed(&i.name);
        let shards = i.shards.iter().map(|s| {
            let copies = s
                .copies
                .iter()
                .map(|c| json!([at.get(c.node.as_str()), c.primary, c.started]));
            let n = s.numbers.as_ref();
            json!({
                "docs": n.map(|n| n.docs), "bytes": n.map(|n| n.bytes),
                "segments": n.map(|n| n.segments), "written": n.map(|n| n.written),
                "copies": copies.collect::<Vec<_>>(), "missing": s.missing,
            })
        });
        shown.push(json!({
            "name": i.name, "health": health, "closed": closed, "bytes": bytes, "shards": shards.collect::<Vec<_>>(),
        }));
    }
    Ok(json!({
        "now": crate::util::now_ms() as u64, "nodes": nodes, "copies": copies, "count": count, "docs": docs,
        "bytes": all, "unknown": unknown, "trouble": trouble, "find": find, "found": list.len(), "indices": shown,
    }))
}

/// `GET /_dashboard/indices?find=NAME`: made once for all who ask at the same time.
fn indices(srv: &Server, req: &Request) -> EsResult<Response> {
    let find = req.param("find").unwrap_or_default().to_lowercase();
    let kept = || {
        let k = srv.dashboard.indices.lock().unwrap_or_else(|p| p.into_inner());
        let fresh = k.as_ref().filter(|(t, f, _)| t.elapsed() < FRESH && *f == find);
        fresh.map(|(_, _, b)| b.clone())
    };
    let made = match kept() {
        Some(b) => b,
        None => {
            let _turn = srv.dashboard.making.wait_while(|| {
                crate::util::in_time();
                Ok::<(), EsError>(())
            })?;
            match kept() {
                Some(b) => b,
                None => {
                    let b: Arc<[u8]> = crate::util::to_json_bytes(&make_indices(srv, &find)?).into();
                    let mut k = srv.dashboard.indices.lock().unwrap_or_else(|p| p.into_inner());
                    *k = Some((Instant::now(), find.clone(), b.clone()));
                    b
                }
            }
        }
    };
    Ok(Response::json(200, made.to_vec()))
}

fn file(content_type: &'static str, text: &'static str) -> Response {
    let mut r = Response::text(200, text);
    r.content_type = content_type;
    // Only what comes from this server runs, and no other page may show this one in a frame.
    let policy = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src data:; \
                  base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
    for (k, v) in [
        ("Content-Security-Policy", policy),
        ("X-Content-Type-Options", "nosniff"),
        ("Referrer-Policy", "no-referrer"),
        // (asked for again after an upgrade)
        ("Cache-Control", "no-cache"),
    ] {
        r.headers.push((k.into(), v.into()));
    }
    r
}

/// What a browser gets in place of the page when its user may not see it: words, and a way to give another name. (It keeps
/// the name and the password that were taken once, and sends them with every request.) Every other answer stays as it is.
pub(crate) fn denied(req: &Request, r: Response) -> Response {
    let page = matches!(req.path.as_str(), "/_dashboard" | SIGN_IN);
    let browser = req.header("accept").is_some_and(|a| a.contains("text/html"));
    if !page || !matches!(r.status, 401 | 403) {
        return r;
    }
    // (where one signs in, the answer that the user is a wrong one makes the browser ask again)
    let status = if req.path == SIGN_IN { 401 } else { r.status };
    let mut out = match browser {
        true => {
            let mut page = file("text/html; charset=UTF-8", DENIED);
            // (from where the page is: a proxy may have the server under a path of its own)
            let to = SIGN_IN.trim_start_matches(if req.path == SIGN_IN { "/_dashboard/" } else { "/" });
            page.body = DENIED.replace("SIGN_IN", to).into_bytes();
            page
        }
        false => Response::json(r.status, r.body),
    };
    out.headers.extend(r.headers);
    if status == 401 && !out.headers.iter().any(|h| h.0 == "WWW-Authenticate") {
        out.headers.push(crate::auth::ask_for_password());
    }
    out.status = status;
    out
}

/// Whether a node answers this before it has joined the cluster: the page, and what says that it has not.
pub(crate) fn is_early(path: &str) -> bool {
    let rest = path.strip_prefix("/_dashboard");
    rest.is_some_and(|r| matches!(r, "" | "/" | "/app.css" | "/app.js" | "/nodes" | "/sign-in"))
}

pub(crate) fn route(srv: &Server, req: &Request, parts: &[&str]) -> EsResult<Response> {
    match parts {
        // (the files are named relative to the page, so that it works behind a proxy that puts something in front)
        [] if req.path.ends_with('/') => {
            let mut r = Response::text(301, "");
            r.headers.push(("Location".into(), "../_dashboard".into()));
            Ok(r)
        }
        [] => Ok(file("text/html; charset=UTF-8", PAGE)),
        ["app.css"] => Ok(file("text/css; charset=UTF-8", STYLE)),
        ["app.js"] => Ok(file("text/javascript; charset=UTF-8", SCRIPT)),
        ["nodes"] => nodes(srv, req),
        ["indices"] => indices(srv, req),
        // (only who may see the page gets here)
        ["sign-in"] => {
            let mut r = Response::text(303, "");
            r.headers.push(("Location".into(), "../_dashboard".into()));
            Ok(r)
        }
        _ => Err(EsError::new(
            404,
            "resource_not_found_exception",
            "there is no such page of the dashboard",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quantile_is_found_within_its_bucket() {
        // buckets end at 1, 2, 4, 8 microseconds
        assert_eq!(quantile(&[0; 4], &[0; 4], 0.95), None);
        assert_eq!(quantile(&[5, 5, 5, 5], &[5, 5, 5, 5], 0.95), None);
        let us = |a: &[u64], q| quantile(&[0; 4], a, q).unwrap() * 1e6;
        assert!((us(&[0, 0, 0, 10], 0.5) - 6.0).abs() < 1e-9);
        assert!((us(&[10, 0, 0, 0], 0.5) - 0.5).abs() < 1e-9);
        assert!((us(&[90, 0, 0, 10], 0.95) - 6.0).abs() < 1e-9);
        // only what came between the two counts
        assert!((quantile(&[100, 0, 0, 0], &[100, 0, 4, 0], 1.0).unwrap() * 1e6 - 4.0).abs() < 1e-9);
    }

    /// The page runs in an interpreter with as much of a browser as it needs (`dashboard/page.js`): `dashboard/tests.js`.
    #[test]
    fn the_page_does_what_it_should() {
        use rquickjs::{CatchResultExt, Context, Promise, Runtime};
        let (script, _) = SCRIPT.rsplit_once('}').unwrap();
        let code = format!(
            "const PAGE = {};\n{}\n{script}\n{}\n}}",
            json!(PAGE),
            include_str!("dashboard/page.js"),
            include_str!("dashboard/tests.js")
        );
        let rt = Runtime::new().unwrap();
        rt.set_max_stack_size(1 << 20);
        Context::full(&rt).unwrap().with(|ctx| {
            ctx.eval::<(), _>(code).catch(&ctx).unwrap();
            let all: Promise = ctx.globals().get("results").unwrap();
            let wrong: String = all.finish().catch(&ctx).unwrap();
            assert!(wrong.is_empty(), "{wrong}");
        });
    }

    #[test]
    fn the_searches_of_the_most_searched_shards_are_told() {
        let row = |n: usize| ("i".to_string(), n.to_string(), n as u64, 1.0);
        let mut few: Vec<_> = (0..MOST_SHARDS).map(row).collect();
        assert!(!most_searched(&mut few) && few.len() == MOST_SHARDS);
        let mut many: Vec<_> = (0..2 * MOST_SHARDS).map(row).collect();
        assert!(most_searched(&mut many) && many.len() == MOST_SHARDS);
        assert!(many.iter().all(|r| r.2 >= MOST_SHARDS as u64));
    }

    /// The times of the samples stay the same while the clock goes on, and go with it when it is set.
    #[test]
    fn the_clock_of_the_samples() {
        let s = State::default();
        let a = s.clock();
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(s.clock(), a);
        *s.clock.lock().unwrap() = Some((a.0, a.1 + 600_000));
        assert!(s.clock().1 < a.1 + 5_000);
    }

    /// Text has a contrast of 4.5 to what is behind it, and a line or a sign one of 3.
    #[test]
    fn the_colours_can_be_told_apart() {
        let (light, rest) = STYLE.split_once("[data-theme=\"dark\"]").unwrap();
        let dark = rest.split_once('}').unwrap().0;
        let colour = |block: &str, name: &str| -> Option<f64> {
            let (_, v) = block.split_once(&format!("--{name}: #"))?;
            let part = |i: usize| {
                let c = f64::from(u8::from_str_radix(&v[i..i + 2], 16).unwrap()) / 255.0;
                match c <= 0.03928 {
                    true => c / 12.92,
                    false => ((c + 0.055) / 1.055).powf(2.4),
                }
            };
            Some(0.2126 * part(0) + 0.7152 * part(2) + 0.0722 * part(4))
        };
        for (theme, block) in [("light", light), ("dark", dark)] {
            let of = |n: &str| colour(block, n).or_else(|| colour(light, n)).unwrap();
            for (a, b, least) in [
                ("ink", "card", 4.5),
                ("soft", "card", 4.5),
                ("soft", "page", 4.5),
                ("soft", "sunk", 4.5),
                ("soft", "lift", 3.0),
                ("link", "page", 4.5),
                ("one", "card", 3.0),
                ("two", "card", 3.0),
                ("good", "card", 3.0),
                ("sign", "card", 3.0),
                ("bad", "card", 3.0),
                ("one", "track", 3.0),
                ("sign", "track", 3.0),
                ("bad", "track", 3.0),
            ] {
                let (x, y) = (of(a).max(of(b)), of(a).min(of(b)));
                let is = (x + 0.05) / (y + 0.05);
                assert!(is >= least, "{theme}: {a} on {b} is {is:.2}");
            }
        }
    }

    #[test]
    fn the_page_loads_only_its_own_files() {
        for (name, text) in [
            ("index.html", PAGE),
            ("denied.html", DENIED),
            ("app.css", STYLE),
            ("app.js", SCRIPT),
        ] {
            // (the name of the namespace of SVG is no address)
            let text = text.replace("http://www.w3.org/2000/svg", "");
            for what in [
                "http://",
                "https://",
                "//cdn",
                "@import",
                " style=\"",
                " onclick=",
                "innerHTML",
                "eval(",
            ] {
                assert!(!text.contains(what), "{name} has {what}");
            }
        }
        assert!(PAGE.contains("_dashboard/app.css") && PAGE.contains("_dashboard/app.js"));
        for early in ["/_dashboard", "/_dashboard/", "/_dashboard/app.js", "/_dashboard/nodes"] {
            assert!(is_early(early), "{early}");
        }
        assert!(!is_early("/_dashboard/indices") && !is_early("/_dashboards") && !is_early("/x/_dashboard"));
    }
}
