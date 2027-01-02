//! Running index lifecycle policies (single-node mode): a background loop moves each index that names a policy
//! (`index.lifecycle.name`) through the phases of the policy, as Elasticsearch's ILM does.
//!
//! An index enters a phase once its age (since creation, `index.lifecycle.origination_date` or its rollover)
//! reaches the phase's `min_age`, then runs the phase's actions in Elasticsearch's order. Actions that wait
//! (rollover conditions, shard copies of `migrate`) are checked again every `indices.lifecycle.poll_interval`.
//! Actions this server cannot run (`shrink`, `downsample`, `searchable_snapshot`) put the index in the
//! `ERROR` step with the reason.
//!
//! The state of each index is kept as a cluster-wide document of the section `ilm_state`, by index name.

use rdb_common::sync::{Arc, LazyLock, Mutex};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;

pub(crate) const STATE: &str = "ilm_state";

/// Definitions of phases that are too long to be in the state of every index that is in them, by their hash. An index
/// keeps the one it entered the phase with, until a policy with the same actions in the phase takes its place
/// ([`renew_phases`]).
pub(crate) const DEFS: &str = "ilm_phases";

/// The longest definition (as text) that is in the state of the index itself, where versions before 1.3.1 look for it.
const SHORT_DEF: usize = 2 << 10;

/// Puts the definition of the phase an index enters into its state. (Before the state itself is kept: one that names a
/// definition finds it.)
fn enter_phase(srv: &Server, st: &mut Map<String, J>, policy: &str, stored: &J, def: &J) -> EsResult<()> {
    let mut run = json!({
        "policy": policy, "version": stored["version"], "modified_date_in_millis": stored["modified_date"]
    });
    let text = def.to_string();
    // (a master of a version before would not find it elsewhere, and leave out what is still to be done in the phase)
    let all_know = srv.node.get().is_none_or(|n| n.masters_know(2));
    if text.len() <= SHORT_DEF || !all_know {
        run["phase_definition"] = shown_phase(def);
        st.insert("phase_def".into(), def.clone());
        st.remove("phase_ref");
    } else {
        let id = def_id(&text);
        drop(text);
        // (one that no index is in may be about to go, so it is put again then: else it stays as it is, for a thousand
        // indices that enter the phase at the same time)
        let used = |st: &Map<String, J>| st.get("phase_ref").and_then(J::as_str) == Some(id.as_str());
        let there = srv.meta_doc(DEFS, &id).is_some()
            && (used(st) || srv.meta(STATE).values().filter_map(|s| s.as_object()).any(used));
        if !there {
            srv.meta_put(DEFS, &id, def.clone())?;
        }
        st.insert("phase_ref".into(), json!(id));
        st.remove("phase_def");
    }
    st.insert("phase_execution".into(), run);
    Ok(())
}

/// A new version of a policy is there: the indices that are in a phase which has the same actions as before go on with
/// its new definition (as in Elasticsearch: with other actions an index ends the phase as it was when it entered).
pub(crate) fn renew_phases(srv: &Server, policy: &str, stored: &J) -> EsResult<()> {
    let states = srv.meta(STATE);
    let names = |phase: &str, def: &J| actions_of(phase, def).into_iter().map(|a| a.0).collect::<Vec<_>>();
    for phase in PHASES {
        let Some(def) = stored["policy"]["phases"].get(phase) else {
            continue;
        };
        let actions = names(phase, def);
        let is_in = |st: &Map<String, J>| get_str(st, "policy") == policy && get_str(st, "phase") == phase;
        let goes_on = |st: &Map<String, J>| is_in(st) && names(phase, &phase_def(srv, st)) == actions;
        let of = states.iter().filter(|(_, s)| s.as_object().is_some_and(goes_on));
        let of: Vec<&str> = of.map(|(n, _)| n.as_str()).collect();
        if of.is_empty() {
            continue;
        }
        let mut new = Map::new();
        enter_phase(srv, &mut new, policy, stored, def)?;
        for some in of.chunks(500) {
            let done = srv.meta_change_all(STATE, some, |_, old| {
                let gone = || EsError::new(404, "resource_not_found_exception", "the state of an index has gone");
                let mut st = old.cloned().ok_or_else(gone)?;
                // (it may have gone on since)
                if let Some(s) = st.as_object_mut().filter(|s| is_in(s)) {
                    for k in ["phase_execution", "phase_def", "phase_ref"] {
                        s.remove(k);
                    }
                    s.extend(new.clone());
                }
                Ok(st)
            });
            match done {
                // (an index was deleted: the others have the definition of before, which is no harm)
                Err(e) if e.status == 404 => {}
                r => r?,
            }
        }
    }
    Ok(())
}

fn def_id(text: &str) -> String {
    let hash = <sha1::Sha1 as sha1::Digest>::digest(text.as_bytes());
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

/// Keeps the state of an index. The definition it names is there: if the last other index left the phase just before, it
/// may have gone since [`enter_phase`] looked, and it goes no more now that the state names it.
///
/// `seen`: the state the step was made from. If there is another one by now (`_ilm/move`, `_ilm/retry`, another policy),
/// that one is what was asked for, and it stays.
fn keep_state(srv: &Server, index: &str, seen: Option<&J>, st: Map<String, J>) -> EsResult<bool> {
    let of = st.get("phase_ref").and_then(J::as_str).map(String::from);
    // (an index that waits is looked at again and again: what stays as it was is not written)
    let same = seen.and_then(J::as_object) == Some(&st);
    if same && of.as_ref().is_none_or(|id| srv.meta_doc(DEFS, id).is_some()) {
        return Ok(srv.meta_doc(STATE, index).as_deref() == seen);
    }
    if !srv.meta_replace(STATE, index, seen, Some(J::Object(st.clone())))? {
        return Ok(false);
    }
    if let Some(id) = of.filter(|id| srv.meta_doc(DEFS, id).is_none()) {
        let def = phase_def(srv, &st);
        if def_id(&def.to_string()) == id {
            srv.meta_put(DEFS, &id, (*def).clone())?;
        }
    }
    Ok(true)
}

/// The definition of the phase an index is in.
fn phase_def(srv: &Server, st: &Map<String, J>) -> Arc<J> {
    let null = || Arc::new(J::Null);
    // (beside a reference it is of a later phase, which a version before 1.3.1 has entered: that leaves the reference)
    if let Some(def) = st.get("phase_def") {
        return Arc::new(def.clone());
    }
    let Some(id) = st.get("phase_ref").and_then(|r| r.as_str()) else {
        return null();
    };
    srv.meta_doc(DEFS, id).unwrap_or_else(|| {
        // (as the policy has it now)
        let policy = srv.meta_doc("ilm_policies", get_str(st, "policy"));
        let def = policy.and_then(|p| p["policy"]["phases"].get(get_str(st, "phase")).cloned());
        def.map_or_else(null, Arc::new)
    })
}
pub(crate) const STATUS: &str = "ilm_status";
const PHASES: [&str; 5] = ["hot", "warm", "cold", "frozen", "delete"];

/// Whether the loop runs in this process (an index can be put under a policy only then).
pub static RUNNER: AtomicBool = AtomicBool::new(false);

/// In the state of an index: when somebody asked for its next step, which is then looked at at once, whatever the poll
/// interval. (In the state, as the one who asks is seldom on the node that runs the policies.)
const ASKED: &str = "asked";

/// The settings `index.lifecycle.*` this server knows.
pub const SETTINGS: [&str; 7] = [
    "index.lifecycle.name",
    "index.lifecycle.rollover_alias",
    "index.lifecycle.indexing_complete",
    "index.lifecycle.origination_date",
    "index.lifecycle.prefer_ilm",
    "index.lifecycle.skip",
    "index.lifecycle.step.wait_time_threshold",
];

/// Checks the `index.lifecycle.*` settings of an index definition or settings change.
pub fn check_settings(flat: &crate::btree::BTreeMap<String, J>) -> EsResult<()> {
    for (k, v) in flat {
        if !k.starts_with("index.lifecycle.") {
            continue;
        }
        if k == "index.lifecycle.parse_origination_date" {
            if v.is_null() || v == &json!(false) || v == &json!("false") {
                continue;
            }
            return Err(EsError::unsupported("index.lifecycle.parse_origination_date"));
        }
        if !SETTINGS.contains(&k.as_str()) {
            let hint = crate::query::did_you_mean_above(k, &SETTINGS, 0.7);
            return Err(EsError::illegal(format!("unknown setting [{k}]{hint}")));
        }
        if k == "index.lifecycle.name" && !v.is_null() && !RUNNER.load(Ordering::Relaxed) {
            return Err(EsError::unsupported(
                "index lifecycle management in cluster mode (setting [index.lifecycle.name])",
            ));
        }
    }
    Ok(())
}

/// `operation_mode` of `_ilm/status`.
pub fn mode(srv: &Server) -> String {
    srv.meta(STATUS)
        .get("mode")
        .and_then(|m| m.as_str().map(String::from))
        .unwrap_or_else(|| "RUNNING".into())
}

/// `POST _ilm/stop` / `_ilm/start`.
pub fn set_mode(srv: &Server, run: bool) -> EsResult<J> {
    let m = if run { "RUNNING" } else { "STOPPING" };
    srv.meta_put(STATUS, "mode", json!(m))?;
    Ok(json!({"acknowledged": true}))
}

fn setting(i: &Index, key: &str) -> Option<J> {
    i.settings
        .read()
        .ok()
        .and_then(|s| s.raw.get(key).cloned())
        .filter(|v| !v.is_null())
}

fn setting_str(i: &Index, key: &str) -> Option<String> {
    setting(i, key).map(|v| match v {
        J::String(s) => s,
        other => other.to_string(),
    })
}

/// The policy an index is under: none where the lifecycle of its data stream goes before it (`prefer_ilm: false`).
/// Everything that acts by a policy or tells of it asks here.
fn policy_of(srv: &Server, i: &Index) -> Option<String> {
    let policy = setting_str(i, "index.lifecycle.name")?;
    (!crate::dslife::manages(srv, i)).then_some(policy)
}

fn flag(i: &Index, key: &str) -> bool {
    setting_str(i, key).as_deref() == Some("true")
}

fn update(srv: &Server, i: &Arc<Index>, v: J) -> EsResult<()> {
    srv.update_settings_shared(i, &v)
}

pub(crate) fn created(i: &Index) -> u64 {
    i.settings.read().map(|s| s.creation.parse().unwrap_or(0)).unwrap_or(0)
}

fn now() -> u64 {
    crate::util::now_ms() as u64
}

/// A duration as Elasticsearch prints a `TimeValue`: the largest unit it reaches, up to two decimals.
pub fn human(ms: u64) -> String {
    let units = [("d", 86_400_000u64), ("h", 3_600_000), ("m", 60_000), ("s", 1000)];
    for (u, size) in units {
        if ms >= size {
            let t = format!("{}.{:02}", ms / size, ms % size * 100 / size);
            let t = t.trim_end_matches('0').trim_end_matches('.');
            return format!("{t}{u}");
        }
    }
    format!("{ms}ms")
}

/// The actions of a phase in the order they run (with the `migrate` Elasticsearch adds to warm and cold
/// phases), each with its parameters.
fn actions_of<'a>(phase: &str, def: &'a J) -> Vec<(&'static str, Cow<'a, J>)> {
    let acts = def.get("actions").and_then(|a| a.as_object());
    let get = |a: &str| acts.and_then(|acts| acts.get(a));
    let order: &[&'static str] = match phase {
        "hot" => &[
            "set_priority",
            "unfollow",
            "rollover",
            "readonly",
            "downsample",
            "shrink",
            "forcemerge",
            "searchable_snapshot",
        ],
        "warm" => &[
            "set_priority",
            "unfollow",
            "readonly",
            "downsample",
            "allocate",
            "migrate",
            "shrink",
            "forcemerge",
        ],
        "cold" => &[
            "set_priority",
            "unfollow",
            "readonly",
            "downsample",
            "searchable_snapshot",
            "allocate",
            "migrate",
            "freeze",
        ],
        "frozen" => &["unfollow", "searchable_snapshot"],
        "delete" => &["wait_for_snapshot", "delete"],
        _ => &[],
    };
    let routes = |a: &J| {
        ["include", "exclude", "require"]
            .iter()
            .any(|k| a.get(*k).is_some_and(|x| x.as_object().is_some_and(|o| !o.is_empty())))
    };
    let implicit_migrate = matches!(phase, "warm" | "cold")
        && get("migrate").is_none()
        && get("searchable_snapshot").is_none()
        && !get("allocate").is_some_and(routes);
    order
        .iter()
        .filter_map(|a| match get(a) {
            Some(p) => Some((*a, Cow::Borrowed(p))),
            None if *a == "migrate" && implicit_migrate => Some((*a, Cow::Owned(json!({"enabled": true})))),
            None => None,
        })
        .collect()
}

/// The phase definition as explain shows it: rollover gets the conditions ILM adds.
fn shown_phase(def: &J) -> J {
    let mut d = def.clone();
    if let Some(r) = d.pointer_mut("/actions/rollover").and_then(|r| r.as_object_mut()) {
        if !(r.contains_key("min_docs") || r.contains_key("min_primary_shard_docs")) {
            r.insert("min_docs".into(), json!(1));
        }
        let n = r
            .get("max_primary_shard_docs")
            .and_then(|v| v.as_u64().or_else(|| v.as_str()?.trim().parse().ok()));
        r.insert("max_primary_shard_docs".into(), json!(n.unwrap_or(!0).min(200_000_000)));
    }
    d
}

/// The step an action starts with.
fn first_step(action: &str) -> &'static str {
    match action {
        "rollover" => "check-rollover-ready",
        "migrate" => "migrate",
        "allocate" => "allocate",
        "set_priority" => "set_priority",
        "readonly" => "readonly",
        "forcemerge" => "forcemerge",
        "delete" => "delete",
        "unfollow" => "unfollow",
        "freeze" => "freeze",
        "shrink" => "shrink",
        "downsample" => "downsample",
        "searchable_snapshot" => "searchable_snapshot",
        "wait_for_snapshot" => "wait-for-snapshot",
        _ => "complete",
    }
}

/// Merges that the loop does not wait for, by the index: `None` while one goes on.
static MERGES: LazyLock<Mutex<HashMap<String, Option<EsResult<()>>>>> = LazyLock::new(Mutex::default);

/// The indices whose merge found no place: they are looked at again as soon as there is one.
static WAITING: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);

fn waiting() -> rdb_common::sync::MutexGuard<'static, HashSet<String>> {
    WAITING.lock().unwrap_or_else(|p| p.into_inner())
}

/// Whether so many merges run as may.
fn all_merge(all: &HashMap<String, Option<EsResult<()>>>) -> bool {
    all.values().filter(|m| m.is_none()).count() >= MERGES_AT_ONCE
}

/// So many of them at once.
const MERGES_AT_ONCE: usize = 2;

fn merges() -> rdb_common::sync::MutexGuard<'static, HashMap<String, Option<EsResult<()>>>> {
    MERGES.lock().unwrap_or_else(|p| p.into_inner())
}

/// Merges `i` into `n` segments; `false`: that goes on.
fn merge(srv: &Server, i: &Arc<Index>, n: usize) -> EsResult<bool> {
    apart(srv, i, "indices:admin/forcemerge", {
        let i = i.clone();
        move |srv: &Server| match srv.node.get() {
            // (the primaries are on the nodes: the cluster's force merge reaches them)
            Some(_) => srv
                .dispatch(
                    "POST",
                    &format!("/{}/_forcemerge", crate::util::url_encode(&i.name)),
                    vec![("max_num_segments".into(), n.to_string())],
                    &J::Null,
                )
                .map(drop),
            None => i.force_merge(n),
        }
    })
}

/// Runs work that takes long, one for an index at a time; `false`: it goes on.
fn apart(
    srv: &Server,
    i: &Arc<Index>,
    what: &'static str,
    work: impl FnOnce(&Server) -> EsResult<()> + Send + 'static,
) -> EsResult<bool> {
    // (who calls it without the loop waits)
    let Some(shared) = srv.shared().filter(|_| RUNNER.load(Ordering::Relaxed)) else {
        return work(srv).map(|()| true);
    };
    {
        let mut all = merges();
        match all.get(&i.uuid) {
            Some(None) => return Ok(false),
            Some(Some(_)) => return all.remove(&i.uuid).flatten().unwrap_or(Ok(())).map(|()| true),
            None if all_merge(&all) => {
                waiting().insert(i.uuid.clone());
                return Ok(false);
            }
            None => drop(all.insert(i.uuid.clone(), None)),
        }
    }
    let uuid = i.uuid.clone();
    let run = move || {
        // (also if it panics: the step would wait for ever)
        let r = crate::embed::unpanicked(|| work(&shared));
        merges().insert(uuid, Some(r));
        Ok(json!({}))
    };
    let started = crate::tasks::spawn(srv, what, format!("ILM: [{}]", i.name), run);
    if let Err(e) = started {
        merges().remove(&i.uuid);
        return Err(e);
    }
    Ok(false)
}

enum Outcome {
    Done,
    /// still waiting at this step, with what it waits for
    Wait(&'static str, Option<J>),
    /// the index is gone
    Deleted,
}

/// A moment as Java prints a `Date`.
fn java_date(ms: i64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (days, s) = (ms.div_euclid(86_400_000), ms.div_euclid(1000).rem_euclid(86_400));
    let (y, m, d) = crate::util_fmt::civil_from_days(days);
    format!(
        "{} {} {d:02} {:02}:{:02}:{:02} GMT {y}",
        DAYS[days.rem_euclid(7) as usize],
        MONTHS[(m - 1) as usize],
        s / 3600,
        s / 60 % 60,
        s % 60
    )
}

/// Runs an action on an index.
fn run_action(
    srv: &Server,
    i: &Arc<Index>,
    phase: &str,
    action: &str,
    p: &J,
    st: &mut Map<String, J>,
) -> EsResult<Outcome> {
    // (also where it has been done: the index has the name of what would be made of it)
    if action == "downsample" && downsampled(i, p)?.is_none() {
        return Ok(Outcome::Done);
    }
    if matches!(
        action,
        "readonly" | "forcemerge" | "shrink" | "downsample" | "searchable_snapshot"
    ) {
        // (its documents go on coming)
        if let Some((name, _, true)) = crate::datastream::stream_of(srv, &i.name) {
            let why = format!(
                "index [{}] is the write index for data stream [{name}], pausing ILM execution until this index is no longer the write index for the data stream via manual or automated rollover",
                i.name
            );
            return Ok(Outcome::Wait("check-not-write-index", Some(json!({ "message": why }))));
        }
    }
    match action {
        "set_priority" => {
            update(
                srv,
                i,
                json!({"index.priority": p.get("priority").cloned().unwrap_or(J::Null)}),
            )?;
            Ok(Outcome::Done)
        }
        "unfollow" | "freeze" => Ok(Outcome::Done),
        "readonly" => {
            update(srv, i, json!({"index.blocks.write": true}))?;
            Ok(Outcome::Done)
        }
        "forcemerge" => {
            update(srv, i, json!({"index.blocks.write": true}))?;
            let n = p.get("max_num_segments");
            // (a policy may give it as a text)
            let n = n.and_then(|n| n.as_u64().or_else(|| n.as_str()?.trim().parse().ok()));
            let n = n.unwrap_or(1) as usize;
            match merge(srv, i, n)? {
                true => Ok(Outcome::Done),
                false => Ok(Outcome::Wait("forcemerge", None)),
            }
        }
        "allocate" => {
            // (one change, as in Elasticsearch: each is written by every master, and there may be thousands of attributes)
            let mut all = Map::new();
            if let Some(n) = p.get("number_of_replicas").filter(|n| !n.is_null()) {
                all.insert("index.number_of_replicas".into(), n.clone());
            }
            if let Some(n) = p.get("total_shards_per_node").filter(|n| !n.is_null()) {
                all.insert("index.routing.allocation.total_shards_per_node".into(), n.clone());
            }
            for kind in ["include", "exclude", "require"] {
                for (k, v) in p.get(kind).and_then(|x| x.as_object()).into_iter().flatten() {
                    all.insert(format!("index.routing.allocation.{kind}.{k}"), v.clone());
                }
            }
            if !all.is_empty() {
                update(srv, i, J::Object(all))?;
            }
            Ok(Outcome::Done)
        }
        "migrate" => {
            if p.get("enabled").and_then(crate::sparse::boolean) == Some(false) {
                return Ok(Outcome::Done);
            }
            let tiers = if phase == "warm" {
                "data_warm,data_hot"
            } else {
                "data_cold,data_warm,data_hot"
            };
            update(
                srv,
                i,
                json!({"index.routing.allocation.include._tier_preference": tiers}),
            )?;
            // one node: replica copies have nowhere to go (a cluster places them)
            let replicas = i.settings.read().map(|s| s.replicas).unwrap_or(0);
            if replicas == 0 || srv.node.get().is_some() {
                Ok(Outcome::Done)
            } else {
                Ok(Outcome::Wait(
                    "check-migration",
                    Some(json!({
                        "message": "Waiting for all shard copies to be active",
                        "shards_left_to_allocate": -1,
                        "all_shards_active": false,
                        "number_of_replicas": replicas
                    })),
                ))
            }
        }
        "rollover" => rollover(srv, i, p, st),
        "downsample" => downsample(srv, i, phase, p, st),
        "delete" => {
            // the write index of a data stream goes with the stream when it is its only one, else it stays until a
            // rollover
            let stream = crate::datastream::stream_of(srv, &i.name).filter(|s| s.2);
            let gone = match stream {
                Some((name, 1, _)) => crate::datastream::delete_with(srv, &name, i),
                Some((name, ..)) => {
                    let why = format!(
                        "index [{}] is the write index for data stream [{name}]. stopping execution of lifecycle as a data stream's write index cannot be deleted. manually rolling over the index will resume the execution of the policy as the index will not be the data stream's write index anymore",
                        i.name
                    );
                    return Ok(Outcome::Wait("delete", Some(json!({ "message": why }))));
                }
                // (and then its state)
                None => crate::index::more_changes(1, || srv.delete_this_index(i)),
            };
            match gone {
                Ok(()) => Ok(Outcome::Deleted),
                // (Elasticsearch tries again once the snapshot has finished)
                Err(e) if e.typ == "snapshot_in_progress_exception" => {
                    Ok(Outcome::Wait("delete", Some(json!({"message": e.reason}))))
                }
                Err(e) => Err(e),
            }
        }
        "wait_for_snapshot" => {
            use crate::slmrun::Saved;
            let policy = p["policy"].as_str().unwrap_or_default();
            let since = st.get("action_time").and_then(J::as_i64).unwrap_or(i64::MAX);
            let why = match crate::slmrun::has_saved(srv, policy, since, i)? {
                Saved::Yes => return Ok(Outcome::Done),
                Saved::NotYet => format!(
                    "waiting for policy '{policy}' to be executed since {}",
                    java_date(since)
                ),
                // (with the next snapshot it may be there)
                Saved::Without(last) => {
                    format!("the last successful snapshot [{last}] of policy '{policy}' does not hold this index")
                }
                Saved::NoPolicy => {
                    let why = format!("the snapshot lifecycle policy [{policy}] does not exist");
                    return Err(EsError::new(500, "illegal_state_exception", why));
                }
            };
            Ok(Outcome::Wait(first_step(action), Some(json!({ "message": why }))))
        }
        other => Err(EsError::unsupported(format!("the ILM action [{other}]"))),
    }
}

/// The name of the index that the action makes of this one; `None`: there is nothing to do.
fn downsampled(i: &Index, p: &J) -> EsResult<Option<String>> {
    let s = i.settings.read().map_err(|_| EsError::illegal("settings"))?;
    let interval = p["fixed_interval"].as_str().unwrap_or_default();
    let target = crate::downsample::target_name(&s, &i.name, interval);
    Ok((crate::downsample::is_time_series(&s) && target != i.name).then_some(target))
}

/// A downsampled index takes the place of this one.
fn downsample(srv: &Server, i: &Arc<Index>, phase: &str, p: &J, st: &Map<String, J>) -> EsResult<Outcome> {
    use crate::downsample::{begin, end_time, finish, made_of, swap_aliases, swap_in_stream, Config, Method};
    let Some(target) = downsampled(i, p)? else {
        return Ok(Outcome::Done);
    };
    let end = i.settings.read().ok().and_then(|s| end_time(&s));
    if let Some(end) = end.filter(|end| (now() as i64) < *end) {
        let why = format!(
            "The [index.time_series.end_time] setting for index [{}] is [{end}]. Waiting until the index's time series end time lapses before proceeding with action [downsample] as the index can still accept writes.",
            i.name
        );
        return Ok(Outcome::Wait(
            "check-ts-end-time-passed",
            Some(json!({ "message": why })),
        ));
    }
    let Some(made) = made_of(srv, i, &target)? else {
        if !flag(i, "index.blocks.write") {
            update(srv, i, json!({"index.blocks.write": true}))?;
        }
        let method = Method::of(p["sampling_method"].as_str().unwrap_or("aggregate"))?;
        let cfg = Config::new(p["fixed_interval"].as_str().unwrap_or_default(), method)?;
        let (name, to) = (i.name.clone(), target.clone());
        let work = move |srv: &Server| finish(begin(srv, &name, &to, cfg)?);
        return match apart(srv, i, "indices:admin/xpack/downsample", work)? {
            // (the next look goes on with what was made)
            true if srv.cat().indices.contains_key(&target) => downsample(srv, i, phase, p, st),
            _ => Ok(Outcome::Wait("downsample", None)),
        };
    };
    let force = p.get("force_merge_index").and_then(crate::sparse::boolean) == Some(true);
    if force && !merge(srv, &made, 1)? {
        return Ok(Outcome::Wait("forcemerge", None));
    }
    // the new index goes on behind this action, as old as the one it is made of
    let policy = get_str(st, "policy").to_string();
    let mut next = st.clone();
    next.insert("uuid".into(), made.uuid.as_str().into());
    next.insert("lifecycle_date".into(), lifecycle_date(i, st).into());
    let def = phase_def(srv, st);
    let mut actions = actions_of(phase, &def).into_iter().skip_while(|a| a.0 != "downsample");
    match actions.nth(1) {
        Some((a, _)) => set_step(&mut next, Some(a), first_step(a)),
        None => set_step(&mut next, Some("complete"), "complete"),
    }
    let old = srv.meta_doc(STATE, &made.name);
    if old.as_ref().is_none_or(|o| o["uuid"] != made.uuid.as_str()) {
        keep_state(srv, &made.name, old.as_deref(), next)?;
    }
    if setting_str(&made, "index.lifecycle.name").as_deref() != Some(&policy) {
        update(srv, &made, json!({ "index.lifecycle.name": policy }))?;
    }
    match crate::datastream::stream_of(srv, &i.name) {
        Some((name, ..)) => swap_in_stream(srv, &name, i, &made)?,
        // (it took the place in the stream already, and the source was to go)
        None if crate::datastream::stream_of(srv, &made.name).is_some() => {
            crate::index::more_changes(1, || srv.delete_this_index(i))?
        }
        None => swap_aliases(srv, i, &made)?,
    }
    Ok(Outcome::Deleted)
}

fn rollover(srv: &Server, i: &Arc<Index>, p: &J, st: &mut Map<String, J>) -> EsResult<Outcome> {
    let mut conds = shown_phase(&json!({"actions": {"rollover": p}}))["actions"]["rollover"].clone();
    if let Some(o) = conds.as_object_mut() {
        o.retain(|k, _| k.starts_with("max_") || k.starts_with("min_"));
    }
    let conditions = crate::datastream::parse_conditions(&json!({ "conditions": conds }))?;
    // a backing index of a data stream rolls the stream over
    let stream = crate::datastream::stream_of(srv, &i.name);
    let (go, _) = crate::datastream::conditions_met(srv, Some(i), &conditions)?;
    // (`UpdateRolloverLifecycleDateStep`: the age counts from the rollover, whoever asked for it; from now when the
    // index was marked as complete by hand, or was rolled over by a version that kept no date)
    let complete = flag(i, "index.lifecycle.indexing_complete");
    let mut finish = |target: &str| -> EsResult<Outcome> {
        let at = match complete {
            true => None,
            false => crate::datastream::rolled_over_at(srv, &i.name, target),
        };
        if !complete {
            update(srv, i, json!({"index.lifecycle.indexing_complete": true}))?;
        }
        st.insert("lifecycle_date".into(), json!(at.unwrap_or_else(now)));
        Ok(Outcome::Done)
    };
    if let Some((name, _, writes)) = stream {
        if complete || !writes {
            return finish(&name);
        }
        // (one that a client has done since is enough: the next look sees it)
        if !go || !crate::datastream::rollover_from(srv, &name, &i.name)? {
            return Ok(Outcome::Wait("check-rollover-ready", None));
        }
        finish(&name)
    } else {
        let alias = setting_str(i, "index.lifecycle.rollover_alias")
            .filter(|a| !a.is_empty())
            .ok_or_else(|| {
                EsError::illegal(format!(
                    "setting [index.lifecycle.rollover_alias] for index [{}] is empty or not defined",
                    i.name
                ))
            })?;
        // (the alias is checked before indexing_complete, as Elasticsearch does)
        if complete || crate::datastream::rolled_over_at(srv, &i.name, &alias).is_some() {
            return finish(&alias);
        }
        let member = srv.cat().aliases.get(&alias).and_then(|m| m.get(&i.name).cloned());
        let Some(member) = member else {
            return Err(EsError::illegal(format!(
                "index.lifecycle.rollover_alias [{alias}] does not point to index [{}]",
                i.name
            )));
        };
        if member.is_write == Some(false) {
            return Err(EsError::illegal(format!(
                "index [{}] is not the write index for alias [{alias}]",
                i.name
            )));
        }
        if !go || !crate::datastream::rollover_alias_from(srv, &alias, &i.name)? {
            return Ok(Outcome::Wait("check-rollover-ready", None));
        }
        finish(&alias)
    }
}

/// The state document of an index, fresh when there is none or it belongs to an older index of the name or
/// another policy.
pub(crate) fn load(srv: &Server, i: &Index, policy: &str) -> Map<String, J> {
    let st = srv.meta_doc(STATE, &i.name).and_then(|s| s.as_object().cloned());
    match st {
        Some(s)
            if s.get("uuid").and_then(|u| u.as_str()) == Some(&i.uuid)
                && s.get("policy").and_then(|p| p.as_str()) == Some(policy) =>
        {
            s
        }
        old => {
            let t = now();
            let mut s = Map::new();
            // (the age of a rolled-over index counts from its rollover under another policy too)
            let same = old.filter(|o| o.get("uuid").and_then(|u| u.as_str()) == Some(&i.uuid));
            if let Some(d) = same.and_then(|o| o.get("lifecycle_date").cloned()) {
                s.insert("lifecycle_date".into(), d);
            }
            s.insert("uuid".into(), json!(i.uuid));
            s.insert("policy".into(), json!(policy));
            s.insert("phase".into(), json!("new"));
            s.insert("action".into(), json!("complete"));
            s.insert("step".into(), json!("complete"));
            s.insert("phase_time".into(), json!(t));
            s.insert("action_time".into(), json!(t));
            s.insert("step_time".into(), json!(t));
            s
        }
    }
}

fn get_str<'a>(st: &'a Map<String, J>, k: &str) -> &'a str {
    st.get(k).and_then(|v| v.as_str()).unwrap_or("")
}

fn lifecycle_date(i: &Index, st: &Map<String, J>) -> u64 {
    if let Some(d) = setting_str(i, "index.lifecycle.origination_date").and_then(|d| d.parse().ok()) {
        return d;
    }
    st.get("lifecycle_date")
        .and_then(|d| d.as_u64())
        .unwrap_or_else(|| created(i))
}

fn set_step(st: &mut Map<String, J>, action: Option<&str>, step: &str) {
    let t = now();
    if let Some(a) = action {
        st.insert("action".into(), json!(a));
        st.insert("action_time".into(), json!(t));
    }
    st.insert("step".into(), json!(step));
    st.insert("step_time".into(), json!(t));
    for k in ["step_info", "failed_step", RETRIES] {
        st.remove(k);
    }
}

/// How many times the step was done again by itself since it failed first.
const RETRIES: &str = "failed_step_retry_count";

/// A step that failed is done again at every look, as all these steps are in Elasticsearch: what stood in its way, such as
/// a primary on its way to another node, passes.
fn try_again(st: &mut Map<String, J>) {
    let Some(failed) = st.get("failed_step").and_then(|f| f.as_str()).map(String::from) else {
        return;
    };
    let n = st.get(RETRIES).and_then(|n| n.as_u64()).unwrap_or(0);
    set_step(st, None, &failed);
    st.insert(RETRIES.into(), json!(n + 1));
}

/// Moves one index as far as it can go now.
#[cfg(test)]
pub(crate) fn advance(srv: &Server, i: &Arc<Index>) -> EsResult<()> {
    while advance_some(srv, i)? {}
    Ok(())
}

/// Keeps the state of an index after a step of it. One that changed the index is not to be done again because its state
/// could not be kept for want of memory: that is waited for.
fn keep(srv: &Server, i: &Index, seen: Option<&J>, st: Map<String, J>) -> EsResult<()> {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        match keep_state(srv, &i.name, seen, st.clone()) {
            Err(e) if e.status == 429 && crate::memgov::has_changed() && Instant::now() < end => {
                std::thread::sleep(Duration::from_millis(250))
            }
            r => return r.map(|_| ()),
        }
    }
}

/// Moves one index on until a step has changed something: `true` then, and it goes on from the state kept. What a step
/// takes for itself, such as the definition of the next phase, may be refused until then ([`crate::memgov::job`]).
fn advance_some(srv: &Server, i: &Arc<Index>) -> EsResult<bool> {
    let Some(policy) = policy_of(srv, i) else {
        return Ok(false);
    };
    let seen = srv.meta_doc(STATE, &i.name);
    let seen = seen.as_deref();
    let mut st = load(srv, i, &policy);
    if flag(i, "index.lifecycle.skip") {
        return srv
            .meta_replace(STATE, &i.name, seen, Some(J::Object(st)))
            .map(|_| false);
    }
    let Some(stored) = srv.meta_doc("ilm_policies", &policy) else {
        st.insert("step".into(), json!("ERROR"));
        st.insert("missing_policy".into(), json!(true));
        st.insert(
            "step_info".into(),
            json!({"type": "illegal_argument_exception", "reason": format!("policy [{policy}] does not exist")}),
        );
        return srv
            .meta_replace(STATE, &i.name, seen, Some(J::Object(st)))
            .map(|_| false);
    };
    if st.remove("missing_policy").is_some() {
        st.insert("step".into(), json!("complete"));
        st.remove("step_info");
    }
    if get_str(&st, "step") == "ERROR" {
        try_again(&mut st);
    }
    for _ in 0..64 {
        if get_str(&st, "step") == "ERROR" {
            break;
        }
        if crate::memgov::has_changed() {
            keep(srv, i, seen, st)?;
            return Ok(true);
        }
        let phase = get_str(&st, "phase").to_string();
        let action = get_str(&st, "action").to_string();
        if action == "complete" || phase == "new" {
            // the next phase of the policy, once the index is old enough
            let Some(phases) = stored["policy"]["phases"].as_object() else {
                break;
            };
            let at = PHASES.iter().position(|p| *p == phase).map_or(0, |x| x + 1);
            let next = PHASES[at.min(PHASES.len())..].iter().find(|p| phases.contains_key(**p));
            // (after the last phase the index stays where it is)
            let Some(next) = next else { break };
            let def = &phases[*next];
            // (an unparsable min_age never makes a phase due)
            let min_age = match def.get("min_age").and_then(|m| m.as_str()).map(str::trim) {
                None | Some("0" | "-1") => 0,
                Some(m) => match crate::util::parse_duration(m) {
                    Some(d) => d.as_millis() as u64,
                    None => break,
                },
            };
            if now().saturating_sub(lifecycle_date(i, &st)) < min_age {
                break;
            }
            enter_phase(srv, &mut st, &policy, &stored, def)?;
            st.insert("phase".into(), json!(next));
            st.insert("phase_time".into(), json!(now()));
            match actions_of(next, def).first() {
                Some((a, _)) => set_step(&mut st, Some(a), first_step(a)),
                None => set_step(&mut st, Some("complete"), "complete"),
            }
            continue;
        }
        // (what the state takes once more when it is kept)
        crate::memgov::reserve(3 * st.values().map(crate::util::json_heap).sum::<usize>());
        let def = phase_def(srv, &st);
        let actions = actions_of(&phase, &def);
        let Some(k) = actions.iter().position(|(a, _)| *a == action.as_str()) else {
            set_step(&mut st, Some("complete"), "complete");
            continue;
        };
        match run_action(srv, i, &phase, &action, &actions[k].1, &mut st) {
            Ok(Outcome::Done) => match actions.get(k + 1) {
                Some((a, _)) => set_step(&mut st, Some(a), first_step(a)),
                None => set_step(&mut st, Some("complete"), "complete"),
            },
            Ok(Outcome::Wait(step, info)) => {
                if get_str(&st, "step") != step {
                    set_step(&mut st, None, step);
                }
                match info {
                    Some(v) => st.insert("step_info".into(), v),
                    None => st.remove("step_info"),
                };
                break;
            }
            Ok(Outcome::Deleted) => {
                srv.meta_delete(STATE, &i.name)?;
                return Ok(false);
            }
            // (there is no memory for it now: the same step at the next look)
            Err(e) if e.status == 429 => {
                if !crate::memgov::has_changed() {
                    return Err(e);
                }
                st.insert("step_info".into(), json!({"type": e.typ, "reason": e.reason}));
                break;
            }
            Err(e) => {
                let failed = get_str(&st, "step").to_string();
                let retries = st.get(RETRIES).cloned();
                set_step(&mut st, None, "ERROR");
                st.insert("failed_step".into(), json!(failed));
                if let Some(n) = retries {
                    st.insert(RETRIES.into(), n);
                }
                st.insert("step_info".into(), json!({"type": e.typ, "reason": e.reason}));
                break;
            }
        }
    }
    keep(srv, i, seen, st)?;
    Ok(false)
}

fn poll_interval(srv: &Server) -> Duration {
    let cs = srv.meta("cluster_settings");
    ["transient", "persistent"]
        .iter()
        .find_map(|s| {
            cs.get(*s)?
                .get("indices.lifecycle.poll_interval")?
                .as_str()
                .and_then(crate::util::parse_duration)
        })
        .unwrap_or(Duration::from_secs(600))
}

/// The loop: every second, the indices that are new to their policy or were asked for, and every poll interval
/// all of them.
pub fn runner(srv: Arc<Server>, stop: Arc<AtomicBool>) {
    RUNNER.store(true, Ordering::Relaxed);
    // when an index was looked at, and for whom ([`ASKED`])
    let mut checked: HashMap<String, (Instant, J)> = HashMap::new();
    // (definitions that no index was in a minute ago)
    let mut idle: HashMap<String, Instant> = HashMap::new();
    let mut streams_run: Option<Instant> = None;
    while !stop.load(Ordering::Relaxed) {
        // (one second, in pieces: a server being shut down does not wait for it)
        for _ in 0..10 {
            std::thread::sleep(Duration::from_millis(100));
            if stop.load(Ordering::Relaxed) {
                return;
            }
        }
        crate::asyncs::expire();
        // (in a cluster the leader runs the policies, for every index)
        let Some(_led) = srv.lead() else {
            idle.clear();
            continue;
        };
        // (the number of data nodes may be another one; most often no index has anything to change)
        let list: Vec<Arc<Index>> = srv.cat().indices.values().cloned().collect();
        if let Err(e) = crate::embed::unpanicked(|| crate::expandrep::adjust(&srv, &list)) {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "replicas not expanded"; error = e.reason.as_str());
        }
        drop(list);
        if streams_run.is_none_or(|t| t.elapsed() >= crate::dslife::every(&srv)) {
            streams_run = Some(Instant::now());
            let _ = crate::embed::unpanicked(|| {
                crate::dslife::run(&srv);
                Ok(())
            });
        }
        let m = mode(&srv);
        if m != "RUNNING" {
            if m == "STOPPING" {
                // (it may have been started again since)
                let _ = srv.meta_replace(STATUS, "mode", Some(&json!("STOPPING")), Some(json!("STOPPED")));
            }
            continue;
        }
        let poll = poll_interval(&srv);
        let states = srv.meta(STATE);
        let list: Vec<Arc<Index>> = srv.cat().indices.values().cloned().collect();
        let names: HashSet<String> = list.iter().map(|i| i.name.clone()).collect();
        for i in list {
            // (the steps of those before may have taken long, and another may lead by now)
            if !srv.runs_cluster_work() || mode(&srv) != "RUNNING" {
                break;
            }
            if srv.cat().indices.get(&i.name).is_none_or(|now| now.uuid != i.uuid) {
                continue;
            }
            let Some(policy) = policy_of(&srv, &i) else {
                continue;
            };
            let fresh = states.get(&i.name).is_none_or(|s| {
                s.get("uuid").and_then(|u| u.as_str()) != Some(&i.uuid)
                    || s.get("policy").and_then(|p| p.as_str()) != Some(&policy)
            });
            let asked = states.get(&i.name).map_or(J::Null, |s| s[ASKED].clone());
            let due = checked
                .get(&i.name)
                .is_none_or(|(t, a)| t.elapsed() >= poll || (!asked.is_null() && *a != asked));
            let merged = merges().get(&i.uuid).is_some_and(Option::is_some);
            let placed = !all_merge(&merges()) && waiting().remove(&i.uuid);
            if fresh || due || merged || placed {
                checked.insert(i.name.clone(), (Instant::now(), asked));
                let go = || crate::embed::unpanicked(|| advance_some(&srv, &i));
                let mut more = go();
                let goes_on = || !stop.load(Ordering::Relaxed) && srv.runs_cluster_work() && mode(&srv) == "RUNNING";
                while more.as_ref().is_ok_and(|m| *m) && goes_on() {
                    more = go();
                }
                if let Err(e) = more {
                    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "ILM step failed"; index = i.name.as_str(), error = e.reason.as_str());
                }
            }
        }
        // states of indices that are gone
        for n in states.keys().filter(|n| !names.contains(*n)) {
            // (what there is no memory for now is for the next look)
            let _ = crate::memgov::job(|| srv.meta_delete(STATE, n));
        }
        checked.retain(|n, _| names.contains(n));
        let uuids: HashSet<String> = srv.cat().indices.values().map(|i| i.uuid.clone()).collect();
        merges().retain(|u, m| m.is_none() || uuids.contains(u));
        waiting().retain(|u| uuids.contains(u));
        // definitions of phases that no index is in any more (one is kept a moment before the state that names it)
        let defs = srv.meta(DEFS);
        if !defs.is_empty() || !idle.is_empty() {
            let states = srv.meta(STATE);
            let used: HashSet<&str> = states.values().filter_map(|s| s["phase_ref"].as_str()).collect();
            idle.retain(|d, _| defs.contains_key(d) && !used.contains(d.as_str()));
            for d in defs.keys().filter(|d| !used.contains(d.as_str())) {
                let old = idle.entry(d.clone()).or_insert_with(Instant::now).elapsed() > Duration::from_secs(60);
                // (an index may have entered the phase since)
                let now = || srv.meta(STATE).values().any(|s| s["phase_ref"].as_str() == Some(d));
                if old && !now() {
                    let _ = crate::memgov::job(|| srv.meta_delete(DEFS, d));
                }
            }
        }
    }
}

/// `GET <target>/_ilm/explain`.
pub fn explain(srv: &Server, target: &str, only_managed: bool, only_errors: bool) -> EsResult<J> {
    let indices = srv.cat().resolve(target, false)?;
    let states = srv.meta(STATE);
    let mut out = Map::new();
    for i in indices {
        let Some(policy) = policy_of(srv, &i) else {
            if !only_managed && !only_errors {
                out.insert(i.name.clone(), json!({"index": i.name, "managed": false}));
            }
            continue;
        };
        let st = states.get(&i.name).and_then(|s| s.as_object().cloned()).filter(|s| {
            s.get("uuid").and_then(|u| u.as_str()) == Some(&i.uuid)
                && s.get("policy").and_then(|p| p.as_str()) == Some(&policy)
        });
        if only_errors && st.as_ref().is_none_or(|s| get_str(s, "step") != "ERROR") {
            continue;
        }
        let t = now();
        let c = created(&i);
        let mut e = Map::new();
        e.insert("index".into(), json!(i.name));
        e.insert("managed".into(), json!(true));
        e.insert("policy".into(), json!(policy));
        e.insert("index_creation_date_millis".into(), json!(c));
        e.insert("time_since_index_creation".into(), json!(human(t.saturating_sub(c))));
        if let Some(st) = st {
            if st.contains_key("missing_policy") {
                e.insert("step".into(), json!("ERROR"));
                e.insert("step_info".into(), st["step_info"].clone());
            } else {
                let ld = lifecycle_date(&i, &st);
                e.insert("lifecycle_date_millis".into(), json!(ld));
                e.insert("age".into(), json!(human(t.saturating_sub(ld))));
                e.insert("age_in_millis".into(), json!(t.saturating_sub(ld)));
                for k in ["phase", "phase_time", "action", "action_time", "step", "step_time"] {
                    let key = if k.ends_with("_time") {
                        format!("{k}_millis")
                    } else {
                        k.to_string()
                    };
                    if let Some(v) = st.get(k) {
                        e.insert(key, v.clone());
                    }
                }
                if let Some(f) = st.get("failed_step") {
                    if get_str(&st, "step") == "ERROR" {
                        e.insert("failed_step".into(), f.clone());
                        e.insert("is_auto_retryable_error".into(), json!(true));
                    }
                }
                if let Some(n) = st.get(RETRIES) {
                    e.insert(RETRIES.into(), n.clone());
                }
                if let Some(v) = st.get("step_info") {
                    e.insert("step_info".into(), v.clone());
                }
                if let Some(v) = st.get("phase_execution") {
                    let mut v = v.clone();
                    if st.contains_key("phase_ref") {
                        v["phase_definition"] = shown_phase(&phase_def(srv, &st));
                    }
                    e.insert("phase_execution".into(), v);
                }
            }
        }
        e.insert("skip".into(), json!(flag(&i, "index.lifecycle.skip")));
        out.insert(i.name.clone(), J::Object(e));
    }
    Ok(json!({ "indices": out }))
}

/// `POST <target>/_ilm/retry`: indices in the `ERROR` step go back to the step that failed.
pub fn retry(srv: &Server, target: &str) -> EsResult<J> {
    see_steps(srv);
    let indices = srv.cat().resolve(target, false)?;
    let states = srv.meta(STATE);
    let mut changes = Vec::new();
    for i in &indices {
        let st = states.get(&i.name).and_then(|s| s.as_object().cloned());
        match st {
            Some(mut s) if get_str(&s, "step") == "ERROR" && s.contains_key("failed_step") => {
                let f = get_str(&s, "failed_step").to_string();
                set_step(&mut s, None, &f);
                s.insert(ASKED.into(), json!(now()));
                changes.push((i.name.clone(), s));
            }
            _ => {
                return Err(EsError::illegal(format!(
                    "cannot retry an action for an index [{}] that has not encountered an error when running a Lifecycle Policy",
                    i.name
                )))
            }
        }
    }
    for (n, s) in changes {
        // (a state that is another one by now stays)
        keep_state(srv, &n, states.get(&n).map(|s| &**s), s)?;
    }
    Ok(json!({"acknowledged": true}))
}

/// `POST <target>/_ilm/remove`: the indices leave their policies.
pub fn remove(srv: &Server, target: &str) -> EsResult<J> {
    let indices = srv.cat().resolve(target, false)?;
    // (at once: after the first of many changes the request could not be refused any more)
    let own = ["name", "indexing_complete", "rollover_alias"].map(|k| (format!("index.lifecycle.{k}"), J::Null));
    if srv.node.get().is_none() {
        crate::memgov::reserve(srv.cat().change_size());
    }
    srv.update_all_settings_shared(&indices, &own.into_iter().collect())?;
    for i in &indices {
        srv.meta_delete(STATE, &i.name)?;
    }
    Ok(json!({"has_failures": false, "failed_indexes": []}))
}

/// The steps of an action after its first one.
fn other_steps(action: &str) -> &'static [&'static str] {
    match action {
        "rollover" => &["attempt-rollover"],
        "migrate" => &["check-migration"],
        _ => &[],
    }
}

/// The two steps that `_ilm/move` is given, as the parser of Elasticsearch takes them.
fn check_move(body: &J, raw: &[u8]) -> EsResult<()> {
    use crate::error::{position, Spot};
    let at = |path: &str, spot: Spot| match position(raw, path, spot) {
        Some((l, c)) => format!("{l}:{c}"),
        None => "1:1".into(),
    };
    for (of, parser) in [("current_step", "stepkey"), ("next_step", "step_specification")] {
        let Some(step) = body.get(of) else {
            return Err(EsError::illegal(format!("Required [{of}]")));
        };
        let token = crate::docapi::token_name;
        let Some(fields) = step.as_object() else {
            return Err(EsError::x_content(format!(
                "[{}] [move_to_step_request] {of} doesn't support values of type: {}",
                at(of, Spot::Value),
                token(step)
            )));
        };
        let failed = |place: String, cause: EsError, inner: bool| {
            let why = format!("[{place}] [move_to_step_request] failed to parse field [{of}]");
            let mut e = EsError::x_content(why);
            e.extra.push(("caused_by".into(), J::Object(cause.cause())));
            if inner {
                e.inner = Some(Box::new(cause));
            }
            Err(e)
        };
        for (k, v) in fields {
            let path = format!("{of}\0{k}");
            let place = at(&path, Spot::Value);
            if !matches!(k.as_str(), "phase" | "action" | "name") {
                let why = format!("[{}] [{parser}] unknown field [{k}]", at(&path, Spot::Key));
                return failed(place, EsError::x_content(why), true);
            }
            if !v.is_string() {
                let why = format!("[{place}] [{parser}] {k} doesn't support values of type: {}", token(v));
                return failed(place, EsError::x_content(why), true);
            }
        }
        let needed: &[&str] = match of {
            "current_step" => &["phase", "action", "name"],
            _ => &["phase"],
        };
        if let Some(k) = needed.iter().find(|k| !fields.contains_key(**k)) {
            return failed(at(of, Spot::End), EsError::illegal(format!("Required [{k}]")), false);
        }
        if fields.contains_key("name") && !fields.contains_key("action") {
            let mut e = EsError::x_content(format!("Failed to build [{parser}] after last required field arrived"));
            let why = EsError::illegal("phase; phase and action; or phase, action, and step must be provided, but a step name was specified without a corresponding action");
            e.extra.push(("caused_by".into(), J::Object(why.cause())));
            return failed(at(of, Spot::End), e, true);
        }
    }
    Ok(())
}

/// The step an index is on is written by the leader: who read it from another node may be ahead of this one.
fn see_steps(srv: &Server) {
    if let Some(n) = srv.node.get() {
        n.catch_up();
    }
}

/// `POST _ilm/move/<index>`: from the current step to another one.
pub fn move_to(srv: &Server, index: &str, body: &J, raw: &[u8]) -> EsResult<J> {
    check_move(body, raw)?;
    see_steps(srv);
    let i = srv
        .cat()
        .indices
        .get(index)
        .cloned()
        .ok_or_else(|| EsError::index_not_found(index))?;
    let policy = setting_str(&i, "index.lifecycle.name")
        .ok_or_else(|| EsError::illegal(format!("[{index}] is not associated with an Index Lifecycle Policy")))?;
    let cur = body
        .get("current_step")
        .ok_or_else(|| EsError::illegal("Required [current_step]"))?;
    let next = body
        .get("next_step")
        .ok_or_else(|| EsError::illegal("Required [next_step]"))?;
    let mut st = load(srv, &i, &policy);
    let same = |k: &str, s: &str| cur.get(k).and_then(|v| v.as_str()).is_none_or(|v| v == get_str(&st, s));
    if !(same("phase", "phase") && same("action", "action") && same("name", "step")) {
        return Err(EsError::illegal(format!(
            "index [{index}] is not on current step [{{\"phase\":\"{}\",\"action\":\"{}\",\"name\":\"{}\"}}], currently: [{{\"phase\":\"{}\",\"action\":\"{}\",\"name\":\"{}\"}}]",
            cur.get("phase").and_then(|v| v.as_str()).unwrap_or(""),
            cur.get("action").and_then(|v| v.as_str()).unwrap_or(""),
            cur.get("name").and_then(|v| v.as_str()).unwrap_or(""),
            get_str(&st, "phase"),
            get_str(&st, "action"),
            get_str(&st, "step")
        )));
    }
    let phase = next
        .get("phase")
        .and_then(|v| v.as_str())
        .ok_or_else(|| EsError::illegal("Required [phase]"))?;
    let stored = srv
        .meta("ilm_policies")
        .get(&policy)
        .cloned()
        .ok_or_else(|| EsError::illegal(format!("policy [{policy}] does not exist")))?;
    let name = next.get("name").and_then(|v| v.as_str());
    // (it is told as it was asked for)
    let unknown = || {
        let mut key = format!("{{\"phase\":{}", json!(phase));
        for (k, v) in [("action", next.get("action")), ("name", next.get("name"))] {
            if let Some(v) = v {
                key.push_str(&format!(",\"{k}\":{v}"));
            }
        }
        key.push('}');
        EsError::illegal(match name {
            Some(_) => format!("step [{key}] for index [{index}] with policy [{policy}] does not exist"),
            None => format!("cannot move index [{index}] with policy [{policy}]: unable to determine concrete step key from target next step key: {key}"),
        })
    };
    let def = stored["policy"]["phases"].get(phase).cloned().ok_or_else(unknown)?;
    let actions = actions_of(phase, &def);
    let action = next
        .get("action")
        .and_then(|v| v.as_str())
        .map(String::from)
        .or_else(|| actions.first().map(|a| a.0.to_string()))
        .unwrap_or_else(|| "complete".into());
    if action != "complete" && !actions.iter().any(|(a, _)| *a == action.as_str()) {
        return Err(unknown());
    }
    // (an index would stay for ever in a step that nobody does)
    if name.is_some_and(|n| n != first_step(&action) && !other_steps(&action).contains(&n)) {
        return Err(unknown());
    }
    enter_phase(srv, &mut st, &policy, &stored, &def)?;
    st.insert("phase".into(), json!(phase));
    st.insert("phase_time".into(), json!(now()));
    st.remove("failed_step");
    let step = next
        .get("name")
        .and_then(|v| v.as_str())
        .map(String::from)
        .unwrap_or_else(|| first_step(&action).to_string());
    set_step(&mut st, Some(&action), &step);
    st.insert(ASKED.into(), json!(now()));
    // (whatever a step under way made of it meanwhile)
    let mut left = 50;
    while !keep_state(srv, index, srv.meta_doc(STATE, index).as_deref(), st.clone())? {
        left -= 1;
        if left == 0 {
            return Err(EsError::new(
                503,
                "process_cluster_event_timeout_exception",
                format!("the lifecycle state of [{index}] changes all the time"),
            ));
        }
    }
    Ok(json!({"acknowledged": true}))
}

/// Indices that use a policy (for `in_use_by` and policy deletion).
/// (in the order they were created)
pub fn users(srv: &Server, policy: &str) -> Vec<String> {
    let mut list: Vec<(u64, String)> = srv
        .cat()
        .indices
        .values()
        .filter(|i| setting_str(i, "index.lifecycle.name").as_deref() == Some(policy))
        .map(|i| (created(i), i.name.clone()))
        .collect();
    list.sort();
    list.into_iter().map(|(_, n)| n).collect()
}

/// What uses a policy: indices, composable templates whose settings name it, and the data streams made from them.
#[derive(Clone, Default)]
pub struct Users {
    pub indices: Vec<String>,
    pub templates: Vec<String>,
    pub streams: Vec<String>,
}

/// The users of every policy, from one look at the indices, templates and streams.
pub fn users_of_all(srv: &Server) -> HashMap<String, Users> {
    let mut out: HashMap<String, Users> = HashMap::new();
    let mut list: Vec<(u64, String, String)> = Vec::new();
    for i in srv.cat().indices.values() {
        if let Some(p) = setting_str(i, "index.lifecycle.name") {
            list.push((created(i), i.name.clone(), p));
        }
    }
    list.sort();
    for (_, name, policy) in list {
        out.entry(policy).or_default().indices.push(name);
    }
    let mut of_template: HashMap<String, String> = HashMap::new();
    srv.with_templates(|t| {
        for n in t.index.keys() {
            crate::util::in_time();
            let mut flat = crate::btree::BTreeMap::new();
            crate::mapping::flatten_settings("", &J::Object(t.settings_and_meta(n, &J::Null).0), &mut flat);
            if let Some(p) = flat.get("index.lifecycle.name").and_then(|v| v.as_str()) {
                out.entry(p.to_string()).or_default().templates.push(n.clone());
                of_template.insert(n.clone(), p.to_string());
            }
        }
    });
    for (n, ds) in crate::datastream::all(srv) {
        if let Some(p) = ds["template"].as_str().and_then(|t| of_template.get(t)) {
            out.entry(p.clone()).or_default().streams.push(n);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The limit of a rollover keeps what the policy says, also as a text, up to that of Elasticsearch.
    #[test]
    fn a_rollover_keeps_its_own_limit() {
        for (given, want) in [
            (json!("1000"), 1000u64),
            (json!(7), 7),
            (json!(300_000_000), 200_000_000),
            (J::Null, 200_000_000),
        ] {
            let v = shown_phase(&json!({"actions": {"rollover": {"max_primary_shard_docs": given}}}));
            assert_eq!(v["actions"]["rollover"]["max_primary_shard_docs"], want);
        }
    }
}
