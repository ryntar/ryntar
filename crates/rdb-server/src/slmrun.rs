//! Running snapshot lifecycle policies: a background loop makes the snapshots of a policy at its times and deletes those
//! its `retention` gives up, as Elasticsearch's SLM does. In a cluster the leader does both.
//!
//! What a policy did is a document of the section `slm_state` by its id. A time is claimed there before its snapshot is
//! begun, by a change that only one can make (`fired`), and the claim names the snapshot (`running`). So a time has one
//! snapshot, whoever leads before and after it: what became of a run whose server is gone is looked up in the
//! repository, and it is never made again.
//!
//! Retention deletes what the server itself has marked as made by this policy of this cluster, and nothing else. (In
//! Elasticsearch a snapshot that somebody made with `"metadata": {"policy": ...}` counts as well, and so do those of
//! another cluster with the same repository.)

use crate::btree::BTreeMap;
use rdb_common::sync::{Arc, LazyLock, Mutex};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::slm::{Schedule, POLICIES};
use crate::snapshot::{self, ByPolicy, Fate, Made};

pub(crate) const STATE: &str = "slm_state";
/// The documents `mode`, `owner` ([`owner`]) and `retention` (when it ran, and the numbers of `_slm/stats`).
pub(crate) const STATUS: &str = "slm_status";

/// A time that passed while no server ran the policies (none led, or a single one was started again) is made up for if
/// it is not longer ago. Elasticsearch leaves it out.
const GRACE_MS: i64 = 10 * 60 * 1000;
/// Snapshots a policy makes at once.
const MOST_RUNS: usize = 100;
/// The longest text of a failure that is kept in the state of the cluster.
const MOST_DETAILS: usize = 8 << 10;
/// Snapshots that one step of the retention deletes: between two it is looked whether they are still to go.
const AT_ONCE: usize = 20;

pub(crate) const MINIMUM_INTERVAL: &str = "slm.minimum_interval";
pub(crate) const RETENTION_SCHEDULE: &str = "slm.retention_schedule";
pub(crate) const RETENTION_DURATION: &str = "slm.retention_duration";
pub(crate) const HISTORY: &str = "slm.history_index_enabled";
pub(crate) const WARN_THRESHOLD: &str = "slm.health.failed_snapshot_warn_threshold";

/// The settings of the cluster this module reads, with their defaults.
pub(crate) const SETTINGS: [(&str, &str); 5] = [
    (MINIMUM_INTERVAL, "15m"),
    (RETENTION_SCHEDULE, "0 30 1 * * ?"),
    (RETENTION_DURATION, "1h"),
    (HISTORY, "false"),
    (WARN_THRESHOLD, "5"),
];

/// Checks the value of a setting `slm.*`; `None`: there is no such setting.
pub(crate) fn check_setting(key: &str, value: &str) -> Option<EsResult<()>> {
    let at_least = |least: u64| {
        let time = crate::util::time_value(key, value)?;
        match time.is_some_and(|t| t >= Duration::from_millis(least)) {
            true => Ok(()),
            false => Err(EsError::illegal(format!(
                "failed to parse value [{value}] for setting [{key}], must be >= [{}]",
                crate::ilmrun::human(least)
            ))),
        }
    };
    Some(match key {
        MINIMUM_INTERVAL => at_least(0),
        RETENTION_DURATION => at_least(500),
        RETENTION_SCHEDULE if value.is_empty() || crate::cron::Cron::parse(value).is_some() => Ok(()),
        RETENTION_SCHEDULE => Err(EsError::illegal(format!(
            "invalid cron expression [{value}] for SLM retention schedule [{key}]"
        ))),
        HISTORY => crate::snapshot::boolean(value).and_then(|on| match on {
            true => Err(EsError::illegal(format!(
                "setting [{key}] cannot be changed on this server: only the value [false] is supported"
            ))),
            false => Ok(()),
        }),
        WARN_THRESHOLD => match value.trim().parse::<i32>() {
            Ok(n) if n >= 1 => Ok(()),
            Ok(n) => Err(EsError::illegal(format!(
                "Failed to parse value [{n}] for setting [{key}] must be >= 1"
            ))),
            Err(_) => Err(EsError::illegal(format!(
                "Failed to parse value [{value}] for setting [{key}]"
            ))),
        },
        _ => return None,
    })
}

fn setting(srv: &Server, name: &str) -> String {
    let set = srv.cluster_setting(name).and_then(|v| v.as_str().map(String::from));
    let default = || SETTINGS.iter().find(|s| s.0 == name).map_or("", |s| s.1).to_string();
    set.unwrap_or_else(default)
}

pub(crate) fn setting_number(srv: &Server, name: &str) -> Option<u64> {
    setting(srv, name).trim().parse().ok()
}

pub(crate) fn setting_ms(srv: &Server, name: &str) -> i64 {
    millis(&setting(srv, name))
}

/// A time in milliseconds; -1 is less than any.
pub(crate) fn millis(text: &str) -> i64 {
    match crate::util::time_value("", text) {
        Ok(Some(t)) => i64::try_from(t.as_millis()).unwrap_or(i64::MAX),
        _ => -1,
    }
}

fn now() -> i64 {
    crate::util::now_ms() as i64
}

fn warn(what: &str, policy: &str, e: &EsError) {
    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, what; policy = policy, error = e.reason.as_str());
}

// ------------------------------------------------------------------ what is kept

/// `operation_mode`.
pub(crate) fn mode(srv: &Server) -> String {
    let mode = srv.meta_doc(STATUS, "mode");
    mode.and_then(|m| m["mode"].as_str().map(String::from))
        .unwrap_or_else(|| "RUNNING".into())
}

/// `POST _slm/start` and `_slm/stop`. The times that pass while it is stopped are not made up for.
pub(crate) fn set_mode(srv: &Server, run: bool) -> EsResult<J> {
    srv.meta_change(STATUS, "mode", |old| {
        let old = old.cloned().unwrap_or_else(|| json!({"mode": "RUNNING"}));
        let stopped = old["mode"] != "RUNNING";
        Ok(match run {
            true if stopped => json!({"mode": "RUNNING", "started": now()}),
            false if !stopped => json!({"mode": "STOPPING"}),
            _ => old,
        })
    })?;
    Ok(json!({"acknowledged": true}))
}

/// Who this cluster is: its `cluster_uuid`, also in the snapshots its policies make.
pub(crate) fn owner(srv: &Server) -> Option<String> {
    let id = srv.meta_doc(STATUS, "owner")?;
    id["id"].as_str().filter(|s| !s.is_empty()).map(String::from)
}

pub(crate) fn ensure_owner(srv: &Server) -> EsResult<()> {
    if owner(srv).is_none() {
        // (if another request is first, its id is as good)
        srv.meta_replace(STATUS, "owner", None, Some(json!({"id": crate::util::uuid()})))?;
    }
    Ok(())
}

/// Forgets what a policy did that is not there any more.
pub(crate) fn forget(srv: &Server, id: &str) -> EsResult<()> {
    if let Some(state) = srv.meta_doc(STATE, id) {
        srv.meta_replace(STATE, id, Some(&state), None)?;
    }
    Ok(())
}

/// Changes the state of a policy; `f` says `None` if there is nothing to change. `false`: nothing was changed.
fn change(srv: &Server, id: &str, f: impl Fn(&mut Map<String, J>) -> Option<()>) -> EsResult<bool> {
    for _ in 0..50 {
        let Some(seen) = srv.meta_doc(STATE, id) else {
            return Ok(false);
        };
        let mut st = seen.as_object().cloned().unwrap_or_default();
        if f(&mut st).is_none() {
            return Ok(false);
        }
        if srv.meta_replace(STATE, id, Some(&seen), Some(J::Object(st)))? {
            return Ok(true);
        }
    }
    let why = format!("the state of the policy [{id}] is being changed by others all the time");
    Err(EsError::new(503, "process_cluster_event_timeout_exception", why))
}

fn add(st: &mut Map<String, J>, key: &str, n: u64) {
    let all = st.get(key).and_then(J::as_u64).unwrap_or(0) + n;
    st.insert(key.into(), json!(all));
}

const COUNTERS: [&str; 4] = [
    "snapshots_taken",
    "snapshots_failed",
    "snapshots_deleted",
    "snapshot_deletion_failures",
];

pub(crate) fn stats_of(id: &str, state: &J) -> J {
    let mut o = Map::new();
    o.insert("policy".into(), json!(id));
    for c in COUNTERS {
        o.insert(c.into(), json!(state[c].as_u64().unwrap_or(0)));
    }
    J::Object(o)
}

/// `GET _slm/stats`.
pub(crate) fn stats(srv: &Server) -> J {
    let retention = srv.meta_doc(STATUS, "retention");
    let of = |k: &str| retention.as_ref().and_then(|r| r[k].as_u64()).unwrap_or(0);
    let took = of("deletion_ms");
    let mut out = json!({
        "retention_runs": of("runs"),
        "retention_failed": of("failed"),
        "retention_timed_out": of("timed_out"),
        "retention_deletion_time": if took == 0 { "0s".into() } else { crate::ilmrun::human(took) },
        "retention_deletion_time_millis": took,
    });
    let policies = srv.meta(POLICIES);
    let all: Vec<J> = (srv.meta(STATE).iter())
        .filter(|(id, _)| policies.contains_key(*id))
        .map(|(id, st)| stats_of(id, st))
        // (one that has done nothing is not there)
        .filter(|s| COUNTERS.iter().any(|c| s[*c] != 0))
        .collect();
    for c in COUNTERS {
        let total: u64 = all.iter().filter_map(|s| s[c].as_u64()).sum();
        out[format!("total_{c}")] = json!(total);
    }
    out["policy_stats"] = J::Array(all);
    out
}

// ------------------------------------------------------------------ the times

fn schedule(stored: &J) -> Option<Schedule> {
    Schedule::parse(stored["policy"]["schedule"].as_str()?)
}

/// When a policy makes its next snapshot after `after`.
pub(crate) fn next_time(stored: &J, after: i64) -> Option<i64> {
    schedule(stored)?.next(stored["modified_date"].as_i64().unwrap_or(0), after)
}

/// Whether a policy has a time that came and was not claimed. `started`: when `_slm/start` was called last.
fn is_due(stored: &J, state: &J, started: i64, now: i64) -> bool {
    // (a clock that was wrong, and is right again, does not keep a policy from running)
    let past = |t: &J| t.as_i64().filter(|t| *t < now + 86_400_000).unwrap_or(0);
    let from = past(&stored["modified_date"])
        .max(past(&state["fired"]))
        .max(started)
        .max(now - GRACE_MS);
    next_time(stored, from).is_some_and(|t| t <= now)
}

// ------------------------------------------------------------------ one snapshot

/// A snapshot that is claimed in the state of its policy.
struct Run {
    policy: String,
    uuid: String,
    name: String,
    repository: String,
    config: J,
    owner: String,
}

/// The runs of this process that have a thread. (By their ids: a process of the tests has several servers.)
static ACTIVE: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);

fn active() -> rdb_common::sync::MutexGuard<'static, HashSet<String>> {
    ACTIVE.lock().unwrap_or_else(|p| p.into_inner())
}

/// Claims a snapshot of a policy. `due`: only if this says so of the policy and its state; its time is claimed with it.
fn begin(srv: &Server, id: &str, due: Option<&dyn Fn(&J, &J) -> bool>) -> EsResult<Option<Run>> {
    for _ in 0..50 {
        let Some(stored) = srv.meta_doc(POLICIES, id) else {
            return Err(EsError::illegal(format!("no such snapshot lifecycle policy [{id}]")));
        };
        // (policies that came with the global state of a snapshot have none yet)
        ensure_owner(srv)?;
        let owner = owner(srv).ok_or_else(|| EsError::new(500, "exception", "the policies have no owner"))?;
        let seen = srv.meta_doc(STATE, id);
        let mut st = seen.as_ref().and_then(|s| s.as_object().cloned()).unwrap_or_default();
        if due.is_some_and(|due| !due(&stored, seen.as_deref().unwrap_or(&J::Null))) {
            return Ok(None);
        }
        let policy = &stored["policy"];
        let text = |k: &str| policy[k].as_str().unwrap_or_default();
        let now = now();
        let uuid = crate::util::uuid();
        // (as Elasticsearch does it: each snapshot has a name of its own, at the same date as well)
        let unique = crate::util::uuid().to_lowercase();
        let name = format!("{}-{unique}", crate::dmname::resolve_at(text("name"), now)?);
        let mut config = policy["config"].as_object().cloned().unwrap_or_default();
        let metadata = config.entry("metadata").or_insert_with(|| json!({}));
        metadata["policy"] = json!(id);
        let run = Run {
            policy: id.into(),
            uuid,
            name,
            repository: text("repository").into(),
            config: J::Object(config),
            owner,
        };
        let mut running = st
            .get("running")
            .and_then(|r| r.as_object().cloned())
            .unwrap_or_default();
        if running.len() >= MOST_RUNS {
            return Err(EsError::new(
                503,
                "concurrent_snapshot_execution_exception",
                format!("the policy [{id}] is making [{MOST_RUNS}] snapshots already"),
            ));
        }
        running.insert(
            run.uuid.clone(),
            json!({"name": run.name, "repository": run.repository, "start": now, "run": snapshot::identity(srv).run}),
        );
        st.insert("running".into(), J::Object(running));
        if due.is_some() {
            st.insert("fired".into(), json!(now));
        }
        // (before it is in the state: what is there and has no thread is taken for one that is gone)
        active().insert(run.uuid.clone());
        let claimed = srv.meta_replace(STATE, id, seen.as_deref(), Some(J::Object(st)));
        if !matches!(claimed, Ok(true)) {
            active().remove(&run.uuid);
        }
        if claimed? {
            return Ok(Some(run));
        }
    }
    let why = format!("the state of the policy [{id}] is being changed by others all the time");
    Err(EsError::new(503, "process_cluster_event_timeout_exception", why))
}

/// Makes a claimed snapshot on a thread of its own, and keeps what became of it.
fn go(srv: &Server, run: Run) -> EsResult<()> {
    struct Active(String);
    impl Drop for Active {
        fn drop(&mut self) {
            active().remove(&self.0);
        }
    }
    let of = Active(run.uuid.clone());
    let (id, uuid, name) = (run.policy.clone(), run.uuid.clone(), run.name.clone());
    let work = move |srv: &Server| {
        let of = of;
        let by = ByPolicy {
            policy: &run.policy,
            owner: &run.owner,
            uuid: &run.uuid,
        };
        let made =
            crate::embed::unpanicked(|| snapshot::make(srv, &run.config, &run.repository, &run.name, true, Some(&by)));
        snapshot::note(srv, &run.repository, true, &made);
        let end = match made {
            Ok(Some(done)) => end_of(&run.repository, &done),
            Ok(None) => Err(EsError::new(500, "exception", "nobody waited for the snapshot")),
            Err(e) => Err(e),
        };
        // (if this fails as well, the loop finds the run without a thread and looks into the repository)
        if let Err(e) = crate::embed::unpanicked(|| ended(srv, &run.policy, &run.uuid, &run.name, &end)) {
            warn("the end of a snapshot of a policy could not be kept", &run.policy, &e);
        }
        drop(of);
    };
    snapshot::in_background(srv, work).or_else(|e| ended(srv, &id, &uuid, &name, &Err(e)))
}

/// The start and the end of a snapshot, if it is whole.
fn end_of(repository: &str, done: &J) -> EsResult<(i64, i64, String)> {
    let ms = |k: &str| done[k].as_i64().unwrap_or(0);
    if done["state"] == "SUCCESS" {
        let times = (ms("start_time_in_millis"), ms("end_time_in_millis"));
        return Ok((times.0, times.1, repository.into()));
    }
    Err(EsError::new(
        500,
        "snapshot_exception",
        format!(
            "[{repository}:{}] failed to create snapshot successfully, {} out of {} total shards failed",
            done["snapshot"].as_str().unwrap_or_default(),
            done["shards"]["failed"],
            done["shards"]["total"]
        ),
    ))
}

/// Keeps the end of a run. Each has one: a run that is not in the state any more has ended already.
fn ended(srv: &Server, id: &str, uuid: &str, name: &str, end: &EsResult<(i64, i64, String)>) -> EsResult<()> {
    if let Err(e) = end {
        warn("a snapshot of a policy failed", id, e);
    }
    let time = now();
    change(srv, id, |st| {
        st.get_mut("running")?.as_object_mut()?.remove(uuid)?;
        match end {
            Ok((start, end, repository)) => {
                add(st, "snapshots_taken", 1);
                st.remove("since");
                // (of two that were made at the same time the later one)
                let before = st.get("last_success").and_then(|l| l["start_time"].as_i64());
                if before.is_none_or(|b| b <= *start) {
                    st.insert(
                        "last_success".into(),
                        json!({"snapshot_name": name, "start_time": start, "time": end, "uuid": uuid, "repository": repository}),
                    );
                }
            }
            Err(e) => {
                add(st, "snapshots_failed", 1);
                add(st, "since", 1);
                let mut details = J::Object(e.cause()).to_string();
                if details.len() > MOST_DETAILS {
                    let reason: String = e.reason.chars().take(MOST_DETAILS / 8).collect();
                    details = json!({"type": e.typ, "reason": reason}).to_string();
                }
                st.insert(
                    "last_failure".into(),
                    json!({"snapshot_name": name, "time": time, "details": details}),
                );
            }
        }
        Some(())
    })
    .map(drop)
}

/// `_slm/policy/{id}/_execute`: the name of the snapshot, which is being made.
pub(crate) fn execute(srv: &Server, id: &str) -> EsResult<String> {
    let run = begin(srv, id, None)?;
    let run = run.ok_or_else(|| EsError::new(500, "exception", "the snapshot was not begun"))?;
    let name = run.name.clone();
    go(srv, run)?;
    Ok(name)
}

/// The run of a policy that `GET` shows: the last one that is going on.
pub(crate) fn in_progress<'a>(srv: &Server, state: &'a J) -> Option<(&'a String, &'a J)> {
    let all = state["running"].as_object()?;
    let on = all.iter().filter(|(uuid, run)| !is_gone(srv, uuid, run));
    on.max_by_key(|(_, run)| run["start"].as_i64())
}

/// Whether nobody makes the snapshot of a run any more.
fn is_gone(srv: &Server, uuid: &str, run: &J) -> bool {
    let of = run["run"].as_str().unwrap_or_default();
    if of == snapshot::identity(srv).run {
        return !active().contains(uuid);
    }
    let alive = |n: &Arc<crate::cluster::Node>| n.sm.get().nodes.values().any(|x| x.alive && x.incarnation == of);
    !srv.node.get().is_some_and(alive)
}

/// Gives the runs whose server is gone their end: the repository says what became of them.
fn settle(srv: &Server, id: &str, state: &J) -> EsResult<()> {
    for (uuid, run) in state["running"].as_object().into_iter().flatten() {
        if !is_gone(srv, uuid, run) {
            continue;
        }
        let of = |k: &str| run[k].as_str().unwrap_or_default();
        let end = match snapshot::fate(srv, of("repository"), of("name"), uuid)? {
            // (its server may be there still, and the others do not see it)
            Fate::Made => continue,
            Fate::Done(doc) => end_of(of("repository"), &doc),
            Fate::Nothing => Err(EsError::new(
                500,
                "snapshot_exception",
                format!(
                    "[{}:{}] the server was stopped while it made the snapshot",
                    of("repository"),
                    of("name")
                ),
            )),
        };
        // (it may have ended just now, after all)
        if is_gone(srv, uuid, run) {
            ended(srv, id, uuid, of("name"), &end)?;
        }
    }
    Ok(())
}

// ------------------------------------------------------------------ retention

/// Which snapshots of a policy its `retention` gives up. `all`: what it made, from the oldest to the newest.
///
/// As Elasticsearch counts: `max_count` and `min_count` are numbers of whole snapshots. One that is not whole goes when it
/// has expired, or with `max_count` once there is a later whole one. Without `expire_after` and `max_count` all stay.
fn given_up<'a>(retention: &J, all: &'a [Made], now: i64) -> Vec<&'a Made> {
    let count = |k: &str| retention[k].as_u64().map(|n| n as usize);
    let expire = retention["expire_after"].as_str().map(millis).filter(|ms| *ms >= 0);
    let (max, min) = (count("max_count"), count("min_count").unwrap_or(0));
    if all.iter().any(|m| m.start <= 0) || all.windows(2).any(|w| w[0].start > w[1].start) {
        // (without their order nobody can say which are the last ones)
        return Vec::new();
    }
    let mut later = 0;
    let mut out = Vec::new();
    for m in all.iter().rev() {
        let expired = expire.is_some_and(|ms| now.saturating_sub(m.start) > ms);
        let goes = match m.success {
            true => max.is_some_and(|max| later >= max) || (expired && later >= min),
            false => expired || (max.is_some() && later > 0),
        };
        later += usize::from(m.success);
        if goes {
            out.push(m);
        }
    }
    out.reverse();
    out
}

fn has_retention(stored: &J) -> bool {
    let r = &stored["policy"]["retention"];
    !r["expire_after"].is_null() || !r["max_count"].is_null()
}

fn count(srv: &Server, add_to: &[(&str, u64)]) -> EsResult<()> {
    srv.meta_change(STATUS, "retention", |old| {
        let mut st = old.and_then(|o| o.as_object().cloned()).unwrap_or_default();
        add_to.iter().for_each(|(k, n)| add(&mut st, k, *n));
        Ok(J::Object(st))
    })
}

/// Deletes what the policies give up.
fn retain(srv: &Server) -> EsResult<()> {
    let policies = srv.meta(POLICIES);
    let mut of_repo: BTreeMap<String, Vec<(&String, &Arc<J>)>> = BTreeMap::new();
    for (id, stored) in policies.iter().filter(|(_, p)| has_retention(p)) {
        let repo = stored["policy"]["repository"].as_str().unwrap_or_default();
        of_repo.entry(repo.into()).or_default().push((id, stored));
    }
    let (false, Some(owner)) = (of_repo.is_empty(), owner(srv)) else {
        return Ok(());
    };
    let (began, limit) = (Instant::now(), setting_ms(srv, RETENTION_DURATION).max(0) as u64);
    let late = || began.elapsed() >= Duration::from_millis(limit);
    let (mut failed, mut timed_out, mut deleting) = (false, false, Duration::ZERO);
    'all: for (repo, policies) in of_repo {
        let made = match snapshot::made_by_policies(srv, &repo, &owner) {
            Ok(made) => made,
            Err(e) => {
                warn(
                    "the snapshots of a repository cannot be read for the retention",
                    &repo,
                    &e,
                );
                failed = true;
                continue;
            }
        };
        for (id, stored) in policies {
            let own: Vec<Made> = made.iter().filter(|m| m.policy == *id).cloned().collect();
            let old = given_up(&stored["policy"]["retention"], &own, now());
            for some in old.chunks(AT_ONCE) {
                if late() || snapshot::closing(srv) {
                    timed_out = late();
                    break 'all;
                }
                // (somebody may have changed or deleted the policy since: then nothing more goes by what it said)
                if srv.meta_doc(POLICIES, id).as_ref() != Some(stored) {
                    break;
                }
                let t = Instant::now();
                let gone = snapshot::remove(srv, &repo, some);
                deleting += t.elapsed();
                let (gone, left) = match &gone {
                    Ok(gone) => (gone.len() as u64, 0),
                    Err(e) => {
                        warn("the retention of a policy failed", id, e);
                        (0, some.len() as u64)
                    }
                };
                change(srv, id, |st| {
                    add(st, "snapshots_deleted", gone);
                    add(st, "snapshot_deletion_failures", left);
                    Some(())
                })?;
                if left > 0 {
                    break;
                }
            }
        }
    }
    count(
        srv,
        &[
            ("runs", 1),
            ("failed", failed.into()),
            ("timed_out", timed_out.into()),
            ("deletion_ms", deleting.as_millis() as u64),
        ],
    )
}

/// `_slm/_execute_retention`, and the time of its schedule: it goes on on a thread of its own.
pub(crate) fn retain_now(srv: &Server) -> EsResult<()> {
    if srv.snaps.retaining.swap(true, Ordering::SeqCst) {
        // (what goes on does the same)
        return Ok(());
    }
    let begun = snapshot::in_background(srv, move |srv| {
        if let Err(e) = crate::embed::unpanicked(|| retain(srv)) {
            warn("the retention of snapshots failed", "", &e);
        }
        srv.snaps.retaining.store(false, Ordering::SeqCst);
    });
    if begun.is_err() {
        srv.snaps.retaining.store(false, Ordering::SeqCst);
    }
    begun
}

/// Claims the time of the retention, if it has come.
fn retention_is_due(srv: &Server, led: i64, now: i64) -> EsResult<bool> {
    let Some(cron) = crate::cron::Cron::parse(&setting(srv, RETENTION_SCHEDULE)) else {
        return Ok(false);
    };
    let seen = srv.meta_doc(STATUS, "retention");
    let fired = seen.as_ref().and_then(|s| s["fired"].as_i64()).unwrap_or(0);
    // (nothing is made up for here: what is not deleted today is deleted tomorrow)
    let from = if fired < now + 86_400_000 { fired.max(led) } else { led };
    if cron.next_after(from).is_none_or(|t| t > now) {
        return Ok(false);
    }
    let mut st = seen.as_ref().and_then(|s| s.as_object().cloned()).unwrap_or_default();
    st.insert("fired".into(), json!(now));
    srv.meta_replace(STATUS, "retention", seen.as_deref(), Some(J::Object(st)))
}

// ------------------------------------------------------------------ the loop

pub(crate) fn runner(srv: Arc<Server>, stop: Arc<AtomicBool>) {
    // since when this server leads
    let mut led: Option<i64> = None;
    let mut unsettled: Option<Instant> = None;
    while !stop.load(Ordering::Relaxed) {
        // (one second, in pieces: a server being shut down does not wait for it)
        for _ in 0..10 {
            std::thread::sleep(Duration::from_millis(100));
            if stop.load(Ordering::Relaxed) {
                return;
            }
        }
        let Some(_led) = srv.lead() else {
            led = None;
            continue;
        };
        if let Err(e) = crate::embed::unpanicked(|| ensure_owner(&srv)) {
            warn("the cluster has no id yet", "", &e);
        }
        let since = *led.get_or_insert_with(now);
        // (a repository that cannot be read now is asked again after a while)
        let look = unsettled.is_none_or(|t| t.elapsed() >= Duration::from_secs(30));
        let settled = tick(&srv, now(), since, look);
        if look {
            unsettled = (!settled).then(Instant::now);
        }
    }
}

/// One round of the loop. `led`: since when this server runs the policies; `look`: whether the runs of servers that are
/// gone are looked for. `false`: not all of them have their end yet.
pub(crate) fn tick(srv: &Server, now: i64, led: i64, look: bool) -> bool {
    let policies = srv.meta(POLICIES);
    let states = srv.meta(STATE);
    let mut settled = true;
    for (id, state) in &states {
        let r = crate::embed::unpanicked(|| match policies.contains_key(id) {
            true if look => settle(srv, id, state),
            true => Ok(()),
            // (a run ended as its policy was deleted)
            false if srv.meta_doc(POLICIES, id).is_none() => srv.meta_replace(STATE, id, Some(state), None).map(drop),
            false => Ok(()),
        });
        if let Err(e) = r {
            settled = false;
            warn("the end of a snapshot of a policy is not known", id, &e);
        }
    }
    let mode = srv.meta_doc(STATUS, "mode");
    let of = mode
        .as_ref()
        .map_or("RUNNING", |m| m["mode"].as_str().unwrap_or("RUNNING"));
    if of != "RUNNING" {
        if of == "STOPPING" {
            // (it may have been started again since)
            let _ = srv.meta_replace(STATUS, "mode", mode.as_deref(), Some(json!({"mode": "STOPPED"})));
        }
        return settled;
    }
    let started = mode.as_ref().and_then(|m| m["started"].as_i64()).unwrap_or(0);
    let due = |stored: &J, state: &J| is_due(stored, state, started, now);
    for (id, stored) in &policies {
        if !due(stored, states.get(id).map_or(&J::Null, |s| &**s)) {
            continue;
        }
        // (the work before may have taken long, and another may lead by now)
        if !srv.runs_cluster_work() || snapshot::closing(srv) {
            return settled;
        }
        let r = crate::embed::unpanicked(|| begin(srv, id, Some(&due)));
        if let Err(e) = r.and_then(|run| run.map_or(Ok(()), |run| go(srv, run))) {
            warn("a snapshot of a policy was not begun", id, &e);
        }
    }
    match crate::embed::unpanicked(|| retention_is_due(srv, led, now)) {
        Ok(false) => {}
        Ok(true) => {
            if let Err(e) = retain_now(srv) {
                warn("the retention of snapshots was not begun", "", &e);
            }
        }
        Err(e) => warn("the retention of snapshots was not begun", "", &e),
    }
    settled
}

// ------------------------------------------------------------------ for the index lifecycle

/// Whether a policy has made a whole snapshot that began after `since` and holds this very index.
pub(crate) fn has_saved(srv: &Server, policy: &str, since: i64, i: &crate::index::Index) -> EsResult<Saved> {
    if srv.meta_doc(POLICIES, policy).is_none() {
        return Ok(Saved::NoPolicy);
    }
    let state = srv.meta_doc(STATE, policy);
    let last = state.as_ref().map_or(&J::Null, |s| &s["last_success"]);
    if last["start_time"].as_i64().is_none_or(|t| t < since) {
        return Ok(Saved::NotYet);
    }
    let of = |k: &str| last[k].as_str().unwrap_or_default();
    Ok(
        match snapshot::holds(srv, of("repository"), of("snapshot_name"), of("uuid"), i)? {
            true => Saved::Yes,
            false => Saved::Without(of("snapshot_name").into()),
        },
    )
}

#[derive(Debug, PartialEq)]
pub(crate) enum Saved {
    NoPolicy,
    NotYet,
    /// the last snapshot does not hold the index
    Without(String),
    Yes,
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const DAY: i64 = 86_400_000;

    /// The places of the snapshots that stay, of some made one a day, the last one just now (`S`: whole, `P`: not).
    pub(crate) fn left(made: &str, retention: &J) -> String {
        let now = 1_800_000_000_000;
        let n = made.len() as i64;
        let one = |(i, c): (usize, char)| Made {
            name: i.to_string(),
            uuid: i.to_string(),
            policy: "p".into(),
            start: now - (n - 1 - i as i64) * DAY - 1,
            success: c == 'S',
        };
        let all: Vec<Made> = made.chars().enumerate().map(one).collect();
        let goes = given_up(retention, &all, now);
        let stays = all.iter().filter(|m| !goes.contains(m)).map(|m| m.name.as_str());
        stays.collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn times_that_are_due() {
        let now = 1_800_000_000_000;
        let p = |modified: i64, schedule: &str| json!({"modified_date": modified, "policy": {"schedule": schedule}});
        let hour = 3_600_000;
        let none = json!({});
        assert!(is_due(&p(now - hour, "1h"), &none, 0, now));
        assert!(!is_due(&p(now - hour + 1, "1h"), &none, 0, now));
        // (claimed by a server whose clock is ahead)
        assert!(!is_due(&p(now - hour, "1h"), &json!({"fired": now + 3000}), 0, now));
        assert!(is_due(&p(now - hour, "1h"), &json!({"fired": now - hour}), 0, now));
        // (by one whose clock was years ahead)
        assert!(is_due(&p(now - hour, "1h"), &json!({"fired": now + 900 * DAY}), 0, now));
        // stopped when the time came
        assert!(!is_due(&p(now - hour, "1h"), &none, now, now));
        // 2027-01-15 08:00:00 is `now`
        assert!(is_due(&p(0, "0 0 8 * * ?"), &none, 0, now));
        assert!(is_due(&p(0, "0 55 7 * * ?"), &none, 0, now));
        assert!(!is_due(&p(0, "0 45 7 * * ?"), &none, 0, now));
        assert!(!is_due(&p(0, "1 0 8 * * ?"), &none, 0, now));
        assert!(!is_due(&p(0, "no schedule"), &none, 0, now));
    }
}
