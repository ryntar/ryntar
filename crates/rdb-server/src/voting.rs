//! `/_cluster/voting_config_exclusions`: masters that do not vote any more, so that they can be switched off one after
//! another. Who is excluded is a document of the cluster state; the leader then takes the vote from them, one at a time
//! and only while most of those that stay answer ([`crate::raft::Raft::next_config`]).

use std::collections::HashSet;
use std::time::{Duration, Instant};

use serde_json::{json, Value as J};

use crate::api::Server;
use crate::cluster::CState;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::raft::Config;

const EXCLUSIONS: &str = "exclusions";
/// (the default of `cluster.max_voting_config_exclusions`)
const MOST: usize = 10;
/// What stands for the name or the identifier of a node that is not there.
const ABSENT: &str = "_absent_";

fn of(s: &CState, name: &str) -> Vec<J> {
    let doc = s.meta.get(Config::SECTION).and_then(|m| m.get(name));
    doc.and_then(|d| d.as_array().cloned()).unwrap_or_default()
}

/// Those of `masters` that are excluded. (One that was away is known by its name or its identifier alone.)
pub(crate) fn excluded<'a>(s: &CState, masters: &'a [(String, String)]) -> HashSet<&'a str> {
    let all = of(s, EXCLUSIONS);
    let is = |id: &str| all.iter().any(|x| x["node_id"] == id || x["node_name"] == id);
    masters.iter().map(|m| m.0.as_str()).filter(|id| is(id)).collect()
}

/// The masters that do not vote, as far as that is decided.
pub(crate) fn without(s: &CState) -> Vec<String> {
    let all = of(s, Config::NAME).into_iter();
    all.filter_map(|x| x.as_str().map(String::from)).collect()
}

/// The list as `_cluster/state` has it.
pub(crate) fn listed(srv: &Server) -> J {
    let doc = srv.meta_doc(Config::SECTION, EXCLUSIONS);
    doc.map_or_else(|| json!([]), |d| (*d).clone())
}

fn sentence(x: &J) -> String {
    let text = |k: &str| x[k].as_str().unwrap_or("").to_string();
    format!("{{{}}}{{{}}}", text("node_name"), text("node_id"))
}

fn sentences(all: &[J]) -> String {
    let all: Vec<String> = all.iter().map(sentence).collect();
    format!("[{}]", all.join(", "))
}

fn empty() -> EsResult<Response> {
    Ok(Response::text(200, String::new()))
}

fn time(req: &Request, name: &str) -> EsResult<Duration> {
    let most = Duration::from_secs(3600);
    let given = req.param(name).map(|t| crate::util::time_value(name, t)).transpose()?;
    Ok(given.map_or(Duration::from_secs(30), |t| t.unwrap_or(most).min(most)))
}

/// Waits until `is` says so, for so long.
fn wait(limit: Duration, is: impl Fn() -> bool) -> bool {
    let end = Instant::now() + limit;
    while !is() {
        if Instant::now() >= end || rdb_common::holders::is_over() {
            return false;
        }
        crate::util::in_time();
        std::thread::sleep(Duration::from_millis(50));
    }
    true
}

fn late(reason: String) -> EsError {
    EsError::new(503, "timeout_exception", reason)
}

/// `POST`: nodes are excluded, by their names or by their identifiers.
pub(crate) fn exclude(srv: &Server, req: &Request) -> EsResult<Response> {
    let list = |k: &str| -> Vec<String> {
        let parts = req.param(k).unwrap_or("").split(',');
        parts.filter(|x| !x.is_empty()).map(String::from).collect()
    };
    let (ids, names) = (list("node_ids"), list("node_names"));
    if ids.is_empty() == names.is_empty() {
        return Err(EsError::illegal("You must set [node_names] or [node_ids] but not both"));
    }
    let limit = time(req, "timeout")?;
    crate::params::only(req, |p| {
        ["node_ids", "node_names", "timeout", "master_timeout"].contains(&p) || crate::params::COMMON.contains(&p)
    })?;
    knows(srv)?;
    let (given, by_id) = if ids.is_empty() { (&names, false) } else { (&ids, true) };
    let mut tries = 0;
    let all = loop {
        let nodes = crate::layout::members(srv);
        let found = given.iter().filter_map(|x| {
            let node = nodes
                .iter()
                .find(|n| *x == if by_id { &n.id } else { &n.name }.as_str());
            match node {
                // (one that is no master votes for nothing)
                Some(n) => n.master.then(|| json!({"node_id": n.id, "node_name": n.name})),
                None if by_id => Some(json!({"node_id": x, "node_name": ABSENT})),
                None => Some(json!({"node_id": ABSENT, "node_name": x})),
            }
        });
        let old = srv.meta_doc(Config::SECTION, EXCLUSIONS);
        let mut all = old.as_ref().and_then(|d| d.as_array().cloned()).unwrap_or_default();
        let was = all.len();
        for x in found {
            if !all.contains(&x) {
                all.push(x);
            }
        }
        if all.len() == was {
            break all;
        }
        if all.len() > MOST {
            let what = if by_id { "with ids" } else { "named" };
            return Err(EsError::illegal(format!(
                "add voting config exclusions request for nodes {what} [{}] would add [{}] exclusions to the existing [{was}] which would exceed the maximum of [{MOST}] set by [cluster.max_voting_config_exclusions]",
                given.join(", "),
                all.len() - was,
            )));
        }
        if srv.meta_replace(Config::SECTION, EXCLUSIONS, old.as_deref(), Some(J::Array(all.clone())))? {
            break all;
        }
        tries += 1;
        if tries > 50 {
            return Err(late("the voting config exclusions change all the time".into()));
        }
    };
    let gone = || match srv.node.get() {
        Some(n) => {
            let s = n.sm.get();
            let without = without(&s);
            excluded(&s, &n.conf.masters)
                .iter()
                .all(|id| without.iter().any(|w| w == id))
        }
        // (the only master there is goes on)
        None => !all.iter().any(|x| x["node_id"] == crate::obs::node_id()),
    };
    // (a single node cannot do without itself: nothing would come of waiting)
    let limit = if srv.node.get().is_none() {
        Duration::ZERO
    } else {
        limit
    };
    match wait(limit, gone) {
        true => empty(),
        false => Err(late(format!(
            "timed out waiting for voting config exclusions {} to take effect",
            sentences(&all)
        ))),
    }
}

/// `DELETE`: nobody is excluded any more.
pub(crate) fn clear(srv: &Server, req: &Request) -> EsResult<Response> {
    let removal = crate::snapshot::param_bool(req, "wait_for_removal", true)?;
    crate::params::only(req, |p| {
        ["wait_for_removal", "master_timeout"].contains(&p) || crate::params::COMMON.contains(&p)
    })?;
    knows(srv)?;
    if removal {
        let there = || {
            let nodes = crate::layout::members(srv);
            let all = listed(srv);
            let all = all.as_array().into_iter().flatten().cloned();
            let is = |x: &J| nodes.iter().any(|n| x["node_id"] == n.id.as_str());
            all.filter(is).collect::<Vec<J>>()
        };
        let limit = match srv.node.get() {
            Some(_) => Duration::from_secs(30),
            None => Duration::ZERO,
        };
        if !wait(limit, || there().is_empty()) {
            return Err(late(format!(
                "timed out waiting for removal of nodes; if nodes should not be removed, set ?wait_for_removal=false. {}",
                sentences(&there())
            )));
        }
    }
    if srv.meta_doc(Config::SECTION, EXCLUSIONS).is_some() {
        srv.meta_delete(Config::SECTION, EXCLUSIONS)?;
    }
    empty()
}

fn knows(srv: &Server) -> EsResult<()> {
    match srv.node.get() {
        Some(n) if !n.masters_voted(&n.sm.get()) => srv.masters_know(6, "[_cluster/voting_config_exclusions]"),
        _ => Ok(()),
    }
}

/// `GET /_info/{target}`: what the nodes say of themselves, all of them together.
pub(crate) fn info(srv: &Server, req: &Request, targets: &str) -> EsResult<Response> {
    const TARGETS: [&str; 4] = ["http", "ingest", "thread_pool", "script"];
    let given: crate::btree::BTreeSet<&str> = targets.split(',').map(str::trim).filter(|t| !t.is_empty()).collect();
    if given.contains("_all") && given.len() > 1 {
        return Err(EsError::illegal(format!(
            "request [{}] contains _all and individual target [{targets}]",
            req.path
        )));
    }
    let all = given.contains("_all");
    let bad = given.iter().filter(|t| !all && !TARGETS.contains(t));
    let bad: Vec<String> = bad.map(|t| format!("[{t}]")).collect();
    if !bad.is_empty() {
        let s = if bad.len() > 1 { "s" } else { "" };
        return Err(EsError::illegal(format!(
            "request [{}] contains unrecognized target{s}: {}",
            req.path,
            bad.join(", ")
        )));
    }
    crate::params::only(req, |p| crate::params::COMMON.contains(&p))?;
    let mut out = json!({"cluster_name": srv.conf.cluster_name});
    let stats = crate::layout::stats_of_all(srv);
    for t in TARGETS.iter().filter(|t| all || given.contains(*t)) {
        let mut sum = J::Null;
        stats.iter().for_each(|s| add(&mut sum, &s[t]));
        if let (&"script", Some(o)) = (t, sum.as_object_mut()) {
            o.entry("compilations_history")
                .or_insert_with(|| json!({"5m": 0, "15m": 0, "24h": 0}));
            o.entry("contexts").or_insert_with(|| json!([]));
        }
        if let (&"http", Some(o)) = (t, sum.as_object_mut()) {
            o.entry("clients").or_insert_with(|| json!([]));
        }
        out[*t] = sum;
    }
    crate::api::ok(out)
}

/// Adds the numbers of `v` to those of `sum`.
fn add(sum: &mut J, v: &J) {
    match (sum, v) {
        (J::Object(a), J::Object(b)) => b
            .iter()
            .for_each(|(k, v)| add(a.entry(k.clone()).or_insert(J::Null), v)),
        (J::Array(a), J::Array(b)) => a.extend(b.iter().cloned()),
        (sum @ J::Null, v) => *sum = v.clone(),
        (sum, v) => {
            if let (Some(a), Some(b)) = (sum.as_u64(), v.as_u64()) {
                *sum = a.saturating_add(b).into();
            }
        }
    }
}
