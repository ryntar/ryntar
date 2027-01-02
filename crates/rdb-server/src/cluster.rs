//! Cluster mode (ADR-0014, ADR-0032): metadata via Raft, shard copy placement, segment replication
//! through the object store, operation journal on replicas, distributed search with retry on another copy.
use crate::api::Server;
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{AliasMeta, Forced, Index, Manifest, ReplicaOp, SegFile};
use crate::mapping::{Mapping, Settings};
use crate::objstore::{self, ObjectStore};
use crate::raft::{Raft, StateMachine};
use crate::reroute::Placed;
use crate::search::{self, Cand, SearchReq, ShardExec, ShardResult, SortSpec, Target, SK};
use crate::util;
use rdb_common::sync::{Arc, Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value as J};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

// ------------------------------------------------------------------ cluster state

/// How long a node that only coordinated may be dead before it is taken out of the cluster.
const GONE: Duration = Duration::from_secs(3600);

/// The nodes that are dead for [`GONE`] and had no data and no vote: nothing of the cluster is on them, and one of a
/// Deployment never comes back under its name. (One that does come back joins again.)
fn gone_for_good<'a>(s: &CState, dead: &'a HashMap<String, Instant>, now: Instant) -> Vec<&'a str> {
    let long = dead
        .iter()
        .filter(|(_, since)| now.saturating_duration_since(**since) >= GONE);
    let of_none = |id: &&str| s.nodes.get(*id).is_some_and(|n| !n.alive && !n.data && !n.master);
    long.map(|(id, _)| id.as_str()).filter(of_none).collect()
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct NodeInfo {
    /// process launch identifier: a restart under the same name is a new node for copy placement
    #[serde(default)]
    pub incarnation: String,
    pub addr: String,
    pub zone: String,
    pub master: bool,
    pub data: bool,
    pub alive: bool,
    pub draining: bool,
    /// The address of the node's kv module (Redis protocol), empty when it is off.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kv: String,
    /// What the memory of the node may be filled to; 0: there is no limit, or its version does not tell.
    #[serde(default, skip_serializing_if = "none")]
    pub memory: u64,
    /// The commands of the state it knows ([`STATE_FORM`]); 0: its version does not tell.
    #[serde(default, skip_serializing_if = "none")]
    pub form: u64,
}

fn none(n: &u64) -> bool {
    *n == 0
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Routing {
    pub primary: Option<String>,
    pub replicas: Vec<String>,
    /// copies that have finished recovery
    pub started: Vec<String>,
    /// primary copy term: grows on every primary change
    pub term: u64,
    /// the shard has been published at least once: a missing manifest in the store is a failure, not a new empty shard
    #[serde(default)]
    pub published: bool,
    /// allocation id of each assigned copy (node → id): a copy removed and assigned again gets a new id, so a node
    /// that missed the removal cannot report its old copy as started (ADR-0032)
    #[serde(default)]
    pub alloc: BTreeMap<String, u64>,
}

impl Routing {
    pub fn copies(&self) -> Vec<String> {
        self.primary
            .iter()
            .cloned()
            .chain(self.replicas.iter().cloned())
            .collect()
    }
    /// Whether anything here is about the node ([`remove_copy`]).
    fn has(&self, node: &str) -> bool {
        let is = |x: &String| x == node;
        self.alloc.contains_key(node)
            || self.primary.iter().any(is)
            || self.replicas.iter().any(is)
            || self.started.iter().any(is)
    }
    pub(crate) fn is_started(&self, n: &str) -> bool {
        self.started.iter().any(|x| x == n)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct IndexMeta {
    pub uuid: String,
    pub created: u64,
    /// creation body (settings, aliases) without the mapping
    pub body: J,
    pub settings_updates: Vec<J>,
    pub mapping: Mapping,
    pub shards: u32,
    pub replicas: u32,
    pub routing: Vec<Routing>,
    /// documents with a `_routing` live on the shard of their routing (false for indices made before)
    #[serde(default)]
    pub routed: bool,
    /// as in the settings of an index (`mapping::Settings`)
    #[serde(default)]
    pub analysis_version: u32,
    #[serde(default, skip_serializing_if = "crate::analysis_files::Files::is_empty")]
    pub analysis_files: crate::analysis_files::Files,
}

impl IndexMeta {
    /// What a mapping made of this one expects to find (`over` of `mapping_merge`). Of its content: a number that is
    /// counted would be gone at a master that was of an older version in between.
    fn mapping_seen(&self) -> String {
        hex(&digest(&self.mapping))
    }

    /// As [`Serialize`] writes it, with another mapping in the place of its own.
    pub fn serialize_with<S: serde::Serializer>(&self, mapping: &Mapping, s: S) -> Result<S::Ok, S::Error> {
        // (a new field is an error here, until it is below as well)
        let IndexMeta {
            uuid,
            created,
            body,
            settings_updates,
            mapping: _,
            shards,
            replicas,
            routing,
            routed,
            analysis_version,
            analysis_files,
        } = self;
        #[derive(Serialize)]
        struct With<'a> {
            uuid: &'a str,
            created: u64,
            body: &'a J,
            settings_updates: &'a [J],
            mapping: &'a Mapping,
            shards: u32,
            replicas: u32,
            routing: &'a [Routing],
            routed: bool,
            analysis_version: u32,
            #[serde(skip_serializing_if = "crate::analysis_files::Files::is_empty")]
            analysis_files: &'a crate::analysis_files::Files,
        }
        With {
            uuid,
            created: *created,
            body,
            settings_updates,
            mapping,
            shards: *shards,
            replicas: *replicas,
            routing,
            routed: *routed,
            analysis_version: *analysis_version,
            analysis_files,
        }
        .serialize(s)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct CState {
    pub version: u64,
    pub nodes: BTreeMap<String, NodeInfo>,
    /// (a change copies the state for those who still read the one before: an index that stays as it is, is shared)
    pub indices: BTreeMap<String, Arc<IndexMeta>>,
    pub aliases: BTreeMap<String, BTreeMap<String, AliasMeta>>,
    pub repos: BTreeMap<String, J>,
    #[serde(default)]
    pub templates: crate::templates::Templates,
    /// named cluster-wide documents by section (cluster settings, stored scripts, ...)
    #[serde(default)]
    pub meta: crate::index::MetaDocs,
}

impl CState {
    /// The indices of these names, or all: only they are looked at.
    fn those<'a>(&'a self, only: Option<&'a [String]>) -> impl Iterator<Item = (&'a String, &'a Arc<IndexMeta>)> {
        let all = only.is_none().then(|| self.indices.iter());
        let named = only.into_iter().flatten().filter_map(|n| self.indices.get_key_value(n));
        all.into_iter().flatten().chain(named)
    }

    pub fn health(&self, only: Option<&[String]>) -> (&'static str, u64, u64, u64, u64) {
        let (mut active_p, mut active, mut unassigned, mut initializing) = (0u64, 0u64, 0u64, 0u64);
        let mut red = false;
        let mut yellow = false;
        for (_, im) in self.those(only) {
            for r in &im.routing {
                let p_ok = r
                    .primary
                    .as_ref()
                    .is_some_and(|p| r.is_started(p) && self.nodes.get(p).is_some_and(|n| n.alive));
                if p_ok {
                    active_p += 1;
                    active += 1;
                } else {
                    red = true;
                    if r.primary.is_some() {
                        initializing += 1;
                    } else {
                        unassigned += 1;
                    }
                }
                let started_reps = r
                    .replicas
                    .iter()
                    .filter(|x| r.is_started(x) && self.nodes.get(*x).is_some_and(|n| n.alive))
                    .count() as u64;
                active += started_reps;
                let init = r.replicas.len() as u64 - started_reps;
                initializing += init;
                let missing = (im.replicas as u64).saturating_sub(r.replicas.len() as u64);
                unassigned += missing;
                if started_reps < im.replicas as u64 {
                    yellow = true;
                }
            }
        }
        let status = if red {
            "red"
        } else if yellow {
            "yellow"
        } else {
            "green"
        };
        (status, active_p, active, initializing, unassigned)
    }
}

/// Raft state machine over `CState`.
pub struct Sm {
    /// immutable state snapshot behind a pointer: reading is an Arc clone, without copying mappings
    pub state: RwLock<Arc<CState>>,
    changed: (Mutex<u64>, rdb_common::sync::Condvar),
    /// the node ends: other nodes do not wait at it any more
    closed: std::sync::atomic::AtomicBool,
    /// The [`weight`] of the state when it was last measured, that of the commands that were let in since, and when
    /// that was.
    size: Mutex<Option<(usize, usize, Instant)>>,
    /// (taken while `state` is held)
    changes: Mutex<Changes>,
}

/// Which indices changed when, for the nodes that ask for what is new in the state ([`Sm::changed_since`]).
#[derive(Default)]
struct Changes {
    /// the version from which on it is known
    from: u64,
    /// the version that changed an index last, and the digest of the index, if it was asked for since
    at: HashMap<String, (u64, Option<[u8; 32]>)>,
    /// the version that deleted an index
    gone: HashMap<String, u64>,
}

impl Changes {
    /// The state is `s` now; `before`: its indices before.
    fn note(&mut self, s: &CState, before: &[Arc<IndexMeta>]) {
        /// Of more deleted indices it is not known when they went.
        const MOST: usize = 10_000;
        let same: HashSet<*const IndexMeta> = before.iter().map(Arc::as_ptr).collect();
        for (name, im) in &s.indices {
            if !same.contains(&Arc::as_ptr(im)) || !self.at.contains_key(name) {
                self.at.insert(name.clone(), (s.version, None));
                self.gone.remove(name);
            }
        }
        if self.at.len() > s.indices.len() {
            let gone = &mut self.gone;
            self.at.retain(|name, _| {
                let there = s.indices.contains_key(name);
                if !there {
                    gone.insert(name.clone(), s.version);
                }
                there
            });
        }
        if self.gone.len() > MOST {
            self.gone.clear();
            self.from = s.version;
        }
    }

    /// Nothing is known of how the state came to be `s`.
    fn begin(&mut self, s: &CState) {
        *self = Changes {
            from: s.version,
            ..Changes::default()
        };
        self.note(s, &[]);
    }
}

/// The state as a node gets it that has the one of the version `since`.
#[derive(Serialize, Deserialize)]
struct Newer {
    since: u64,
    /// with the indices alone that have changed
    state: CState,
    /// the names of those that were deleted
    gone: Vec<String>,
    /// [`digest_of_all`] of the indices there are now: a node that gets another one had another state
    all: String,
}

/// The header of an answer that is [`Newer`].
const NEWER: &str = "x-ryntar-newer";

/// One digest for the indices with these.
fn digest_of_all(all: &BTreeMap<&str, [u8; 32]>) -> String {
    hex(&digest(all))
}

impl Newer {
    /// The whole state, made from the one before; `known` are the digests of its indices. `None`: it is not the state
    /// that this belongs to.
    fn onto(self, before: &CState, known: &mut Digests) -> Option<CState> {
        if before.version != self.since {
            return None;
        }
        let mut s = self.state;
        let mut now: BTreeMap<&str, [u8; 32]> = BTreeMap::new();
        let changed: Vec<(String, [u8; 32])> = s.indices.iter().map(|(n, im)| (n.clone(), digest(&**im))).collect();
        for (name, im) in &before.indices {
            if !s.indices.contains_key(name) && !self.gone.contains(name) {
                s.indices.insert(name.clone(), im.clone());
                now.insert(name, *known.get(name)?);
            }
        }
        now.extend(changed.iter().map(|(n, d)| (n.as_str(), *d)));
        if digest_of_all(&now) != self.all {
            return None;
        }
        known.retain(|n, _| !self.gone.contains(n));
        known.extend(changed);
        Some(s)
    }
}

impl Sm {
    /// What is new since this version, if that is known.
    fn changed_since(&self, since: u64) -> Option<Newer> {
        let (state, mut all, changed, gone) = {
            let g = self.state.read().unwrap_or_else(|p| p.into_inner());
            let c = self.changes.lock().unwrap_or_else(|p| p.into_inner());
            if since == 0 || since < c.from || since > g.version {
                return None;
            }
            let changed: HashSet<String> =
                c.at.iter()
                    .filter(|(_, a)| a.0 > since)
                    .map(|(n, _)| n.clone())
                    .collect();
            let gone = c.gone.iter().filter(|(_, v)| **v > since).map(|(n, _)| n.clone());
            (g.clone(), c.at.clone(), changed, gone.collect())
        };
        // (without the locks: the first one that asks has all of them made)
        let mut made = Vec::new();
        for (name, (v, d)) in all.iter_mut().filter(|(_, a)| a.1.is_none()) {
            let digest = state.indices.get(name).map_or([0; 32], |im| digest(&**im));
            *d = Some(digest);
            made.push((name.clone(), *v, digest));
        }
        let mut c = self.changes.lock().unwrap_or_else(|p| p.into_inner());
        for (name, v, digest) in made {
            if let Some(a) = c.at.get_mut(&name).filter(|a| a.0 == v) {
                a.1 = Some(digest);
            }
        }
        drop(c);
        let all = all.iter().map(|(n, a)| (n.as_str(), a.1.unwrap_or_default())).collect();
        let mut state = CState::clone(&state);
        state.indices.retain(|n, _| changed.contains(n));
        Some(Newer {
            since,
            state,
            gone,
            all: digest_of_all(&all),
        })
    }
}

impl Sm {
    fn new() -> Arc<Sm> {
        Arc::new(Sm {
            state: RwLock::new(Arc::new(CState::default())),
            changed: (Mutex::new(0), rdb_common::sync::Condvar::new()),
            closed: Default::default(),
            size: Mutex::default(),
            changes: Mutex::default(),
        })
    }
    pub fn get(&self) -> Arc<CState> {
        self.state.read().unwrap_or_else(|p| p.into_inner()).clone()
    }
    pub fn version(&self) -> u64 {
        self.state.read().map(|s| s.version).unwrap_or(0)
    }
    fn bump(&self, v: u64) {
        let mut g = self.changed.0.lock().unwrap_or_else(|p| p.into_inner());
        *g = v;
        self.changed.1.notify_all();
    }
    /// Answers the nodes that wait for the next state ([`Sm::wait_open`]).
    pub fn close(&self) {
        let _g = self.changed.0.lock().unwrap_or_else(|p| p.into_inner());
        self.closed.store(true, Ordering::SeqCst);
        self.changed.1.notify_all();
    }
    /// Wait for a state version no lower than `v`.
    pub fn wait(&self, v: u64, timeout: Duration) -> bool {
        self.wait_while(timeout, || self.version() < v)
    }
    /// [`Sm::wait`] of another node: it ends with this one.
    pub fn wait_open(&self, v: u64, timeout: Duration) -> bool {
        self.wait_while(timeout, || self.version() < v && !self.closed.load(Ordering::SeqCst))
    }
    fn wait_while(&self, timeout: Duration, waits: impl Fn() -> bool) -> bool {
        let end = Instant::now() + timeout;
        let mut g = self.changed.0.lock().unwrap_or_else(|p| p.into_inner());
        while waits() {
            let now = Instant::now();
            if now >= end {
                return false;
            }
            g = self
                .changed
                .1
                .wait_timeout(g, end - now)
                .map(|r| r.0)
                .unwrap_or_else(|p| p.into_inner().0);
        }
        true
    }
    fn set(&self, s: CState) {
        let v = s.version;
        let mut g = self.state.write().unwrap_or_else(|p| p.into_inner());
        self.changes.lock().unwrap_or_else(|p| p.into_inner()).begin(&s);
        *g = Arc::new(s);
        drop(g);
        self.bump(v);
    }
}

/// Takes an index out of the state, its aliases and its data stream.
fn remove_index(s: &mut CState, name: &str) {
    remove_indices(s, &[name]);
}

fn remove_indices(s: &mut CState, names: &[&str]) {
    for name in names {
        s.indices.remove(*name);
    }
    for m in s.aliases.values_mut() {
        names.iter().for_each(|n| drop(m.remove(*n)));
    }
    s.aliases.retain(|_, m| !m.is_empty());
    crate::datastream::forget(&mut s.meta, names.iter().copied());
}

fn meta_body<'a>(s: &'a CState, c: &J, name: &str) -> &'a J {
    let section = c["section"].as_str().unwrap_or("");
    s.meta.get(section).and_then(|m| m.get(name)).map_or(&J::Null, |d| &**d)
}

/// Puts an index into the state, in the place of one with its name that a restore replaces.
fn add_index(s: &mut CState, name: String, mut m: IndexMeta, aliases: J) {
    // (a data stream the old one is a part of stays as it is)
    if s.indices.remove(&name).is_some() {
        s.aliases.values_mut().for_each(|m| drop(m.remove(&name)));
        s.aliases.retain(|_, m| !m.is_empty());
    }
    m.routing = vec![Routing::default(); m.shards as usize];
    for (an, ad) in m.body.get("aliases").and_then(|x| x.as_object()).into_iter().flatten() {
        let of = s.aliases.entry(an.clone()).or_default();
        let meta = AliasMeta {
            filter: None,
            ..AliasMeta::from_def(ad)
        };
        of.insert(name.clone(), meta);
    }
    s.indices.insert(name, Arc::new(m));
    change_aliases_in(s, aliases);
}

/// The index `name` to change.
fn index_mut<'a>(s: &'a mut CState, name: &str) -> Option<&'a mut IndexMeta> {
    s.indices.get_mut(name).map(Arc::make_mut)
}

/// The settings that a change of settings names, as [`Settings::update`] reads them.
fn names_of(update: &J) -> BTreeMap<String, J> {
    let mut flat = BTreeMap::new();
    crate::mapping::flatten_settings("", update.get("settings").unwrap_or(update), &mut flat);
    flat
}

/// What stands at `key` of a command, taken out of it: a command may be large, and nobody can refuse it here.
fn take(c: &mut J, key: &str) -> J {
    c.get_mut(key).map_or(J::Null, J::take)
}

fn apply_cmd(s: &mut CState, mut c: J) -> J {
    let op = c["op"].as_str().unwrap_or("").to_string();
    let name = c["name"].as_str().unwrap_or("").to_string();
    let res = match op.as_str() {
        "node_join" => {
            if let Ok(mut info) = serde_json::from_value::<NodeInfo>(take(&mut c, "info")) {
                // a new process under the same name: its copies (and "started" marks) belonged to the old
                // process — remove them, as for a dead node; replicas with an operation journal become primaries
                if s.nodes
                    .get(&name)
                    .is_some_and(|old| old.incarnation != info.incarnation)
                {
                    drop_node_copies(s, &name);
                }
                info.alive = true;
                info.draining = false;
                s.nodes.insert(name, info);
            }
            J::Bool(true)
        }
        "node_alive" => {
            if let Some(n) = s.nodes.get_mut(&name) {
                n.alive = c["alive"].as_bool().unwrap_or(false);
                if !n.alive {
                    drop_node_copies(s, &name);
                }
            }
            J::Bool(true)
        }
        "node_drain" => {
            if let Some(n) = s.nodes.get_mut(&name) {
                n.draining = true;
            }
            J::Bool(true)
        }
        "node_remove" => {
            drop_node_copies(s, &name);
            s.nodes.remove(&name);
            J::Bool(true)
        }
        "create_index" => {
            // (nothing changes before it is certain that all of it does)
            // (`unique`: from masters that all look at it; `views`: at those too, of masters of form 4)
            let taken = (c["unique"] == true).then(|| name_taken(s, &name, &c["aliases"], c["views"] == true));
            // (`instead`: the closed index that a restore takes the place of)
            let old = c["instead"].as_str();
            let old = old.and_then(|u| s.indices.get(&name).filter(|i| i.uuid == u));
            // (`closed`: it may have been opened since; of masters of form 5)
            let opened = c["closed"] == true && old.is_some_and(|i| !is_closed(i));
            let other = s.indices.get(&name).filter(|_| old.is_none() || opened);
            // (`rolls`: an alias and its write index, which another rollover may have moved on; from masters of form 4)
            let of = |a: &J| s.aliases.get(a.as_str()?).and_then(crate::datastream::written_to);
            let moved = c.get("rolls").is_some_and(|r| of(&r[0]).is_none_or(|w| r[1] != *w.0));
            if let Some(other) = other {
                json!({"error": "exists", "uuid": other.uuid})
            } else if moved {
                json!({"error": "moved"})
            } else if let Some(what) = taken
                .flatten()
                .or_else(|| second_writer(s, &c["aliases"], &J::Null, &name, c["writers"] == true))
            {
                what
            } else {
                let goes = old.map_or(0, |i| copies_of(i));
                match serde_json::from_value::<IndexMeta>(take(&mut c, "meta")) {
                    Err(e) => json!({"error": e.to_string()}),
                    Ok(m) => match over_shard_limit(s, copies_of(&m), goes, c["live"] == true) {
                        Some(reason) => json!({"error": "shard_limit", "reason": reason}),
                        None => {
                            // (`keeps`: the aliases of the one before are those of this one; of masters of form 5)
                            let has = |(a, m): (&String, &BTreeMap<String, AliasMeta>)| {
                                Some((a.clone(), m.get(&name)?.clone()))
                            };
                            let kept: Vec<(String, AliasMeta)> = match c["keeps"] == true {
                                true => s.aliases.iter().filter_map(has).collect(),
                                false => Vec::new(),
                            };
                            add_index(s, name.clone(), m, take(&mut c, "aliases"));
                            for (a, m) in kept {
                                s.aliases.entry(a).or_default().insert(name.clone(), m);
                            }
                            J::Bool(true)
                        }
                    },
                }
            }
        }
        "delete_index" => {
            // (an index made with the name of the one that was meant stays)
            let other = c["uuid"]
                .as_str()
                .is_some_and(|u| s.indices.get(&name).is_some_and(|i| i.uuid != u));
            if !other {
                remove_index(s, &name);
            }
            J::Bool(!other)
        }
        // (`uuid`: an index made with the name since is another one)
        "mapping_merge"
            if c["uuid"]
                .as_str()
                .is_some_and(|u| s.indices.get(&name).is_none_or(|im| im.uuid != u)) =>
        {
            json!({"error": "no index", "index": name})
        }
        // (`over`: a mapping made of the one that was seen there; another one meanwhile, and nothing changes)
        "mapping_merge"
            if c["over"]
                .as_str()
                .is_some_and(|o| s.indices.get(&name).is_some_and(|im| o != im.mapping_seen())) =>
        {
            json!({"error": "changed"})
        }
        "mapping_merge" => match (
            index_mut(s, &name),
            serde_json::from_value::<Mapping>(take(&mut c, "mapping")),
            // (what cannot be read changes nothing)
            c.get("replace")
                .is_some()
                .then(|| serde_json::from_value::<Mapping>(take(&mut c, "replace")))
                .transpose(),
        ) {
            (Some(im), Ok(m), Ok(replace)) => {
                // (`all`: every master does it, see `MappingMerge`)
                let all = c["all"] == J::Bool(true);
                let mut m = m;
                // (two nodes may have learned a name at the same time, one as a field and one as an object: the first stays)
                if c["constants"] == J::Bool(true) && replace.is_none() {
                    m.leave_fitting(&im.mapping);
                }
                im.mapping.merge_new_fields(&m, all);
                if all {
                    im.mapping.merge_quiet(&m);
                }
                // (from a node that knows that all masters do it)
                if c["constants"] == J::Bool(true) {
                    im.mapping.take_constants(&m);
                }
                drop(m);
                if let Some(mut merged) = replace {
                    // explicit mapping update (PUT _mapping): field parameters; columns already match
                    merged.merge_new_fields(&im.mapping, all);
                    if all {
                        merged.merge_quiet(&im.mapping);
                    }
                    im.mapping = merged;
                }
                J::Bool(true)
            }
            _ => json!({"error": "no index", "index": name}),
        },
        "settings_update" => {
            let u = take(&mut c, "update");
            let replicas = replicas_of(&u);
            // (`names`: several indices, all or none; of masters of form 2)
            // (one index, from a node that does not know that all masters are of form 2: the limit is not looked at, as one
            // of them might not)
            let several = serde_json::from_value::<Vec<String>>(take(&mut c, "names")).ok();
            // (`uuids`: those of `names`, of masters of form 4)
            let uuids = serde_json::from_value::<Vec<String>>(take(&mut c, "uuids")).ok();
            for (name, uuid) in several.iter().flatten().zip(uuids.iter().flatten()) {
                if s.indices.get(name).is_none_or(|im| im.uuid != *uuid) {
                    return json!({"error": "no index", "index": name});
                }
            }
            if let Some(names) = &several {
                let more = replicas.map_or(0, |r| more_copies(s, names, r));
                if let Some(reason) = (more > 0)
                    .then(|| over_shard_limit(s, more, 0, c["live"] == true))
                    .flatten()
                {
                    // (nothing has changed)
                    return json!({"error": "shard_limit", "reason": reason});
                }
            }
            // (`only`: a setting and the value it must have, of masters of form 6)
            let only = serde_json::from_value::<(String, String)>(take(&mut c, "only")).ok();
            let fits = |im: &IndexMeta| {
                let has =
                    |(k, v): &(String, String)| setting_of(im, k).is_some_and(|x| crate::mapping::json_word(&x) == *v);
                only.as_ref().is_none_or(has)
            };
            for name in several.as_deref().unwrap_or(std::slice::from_ref(&name)) {
                if s.indices.get(name).is_some_and(|im| !fits(im)) {
                    continue;
                }
                if let Some(im) = index_mut(s, name) {
                    if let Some(r) = replicas {
                        im.replicas = r as u32;
                    }
                    if uuids.is_some() {
                        // (a setting that is changed all the time would make the index longer for ever)
                        let new = names_of(&u);
                        im.settings_updates
                            .retain(|was| !names_of(was).keys().all(|k| new.contains_key(k)));
                    }
                    im.settings_updates.push(u.clone());
                }
            }
            J::Bool(true)
        }
        // (several changes that belong together; of masters of form 2)
        "many" => {
            // (`whole`: only if all of them are over what they were made from; of masters of form 6)
            let other = |c: &J| {
                let name = c["name"].as_str().unwrap_or("");
                c.get("expect").is_some_and(|e| *e != *meta_body(s, c, name))
            };
            if c["whole"] == true && c["cmds"].as_array().is_some_and(|l| l.iter().any(other)) {
                return J::Bool(false);
            }
            // (`seen`: indices with their aliases and streams, and an alias that becomes a stream; of masters of form 6)
            let uuid = |i: &str| s.indices.get(i).map(|m| m.uuid.clone());
            if c.get("seen")
                .is_some_and(|seen| !crate::dschange::as_seen(uuid, &s.aliases, &s.meta, seen))
            {
                return J::Bool(false);
            }
            // (one whose index is gone meanwhile does not hold back the others)
            let mut first = J::Bool(true);
            for c in take(&mut c, "cmds").as_array_mut().into_iter().flatten() {
                let r = apply_cmd(s, c.take());
                if r.get("error").is_some() && first == J::Bool(true) {
                    first = r;
                }
            }
            first
        }
        "analysis_files" => match (index_mut(s, &name), serde_json::from_value(take(&mut c, "files"))) {
            (Some(im), Ok(files)) if c["uuid"].as_str() == Some(im.uuid.as_str()) => {
                im.analysis_files = files;
                J::Bool(true)
            }
            _ => json!({"error": "no index", "index": name}),
        },
        "alias_changes" => {
            let gone = take(&mut c, "delete");
            // (`unique`: from masters that all look at it)
            if let Some(a) = (c["unique"] == true).then(|| alias_taken(s, &c, &gone)).flatten() {
                return json!({"error": "taken", "alias": a});
            }
            if let Some(e) = second_writer(s, &c, &gone, "", c["writers"] == true) {
                return e;
            }
            change_aliases_in(s, c);
            // (names alone from nodes of an older version; an index made with the name since stays)
            let mut names = Vec::new();
            for i in gone.as_array().into_iter().flatten() {
                let name = i[0].as_str().or(i.as_str()).unwrap_or("");
                let other = |u: &str| s.indices.get(name).is_some_and(|x| x.uuid != u);
                if !i[1].as_str().is_some_and(other) {
                    names.push(name);
                }
            }
            remove_indices(s, &names);
            s.aliases.retain(|_, m| !m.is_empty());
            J::Bool(true)
        }
        // (of nodes of an older version)
        "set_aliases" => {
            if let Ok(a) = serde_json::from_value(take(&mut c, "aliases")) {
                s.aliases = a;
            }
            J::Bool(true)
        }
        "set_routing" => {
            let mut return_val = J::Bool(true);
            if let (Some(im), Some(sh)) = (index_mut(s, &name), c["shard"].as_u64()) {
                if c["uuid"].as_str() == Some(im.uuid.as_str()) {
                    if let (Some(r), Ok(new)) = (
                        im.routing.get_mut(sh as usize),
                        serde_json::from_value::<Routing>(c["routing"].clone()),
                    ) {
                        // compare-and-set: the leader computed `new` from `expect`; if the routing changed meanwhile
                        // (shard_started / shard_failed / another set_routing) the stale decision is dropped (ADR-0032)
                        let expect = c
                            .get("expect")
                            .and_then(|e| serde_json::from_value::<Routing>(e.clone()).ok());
                        if expect.as_ref().is_none_or(|e| e == r) && new.term >= r.term {
                            *r = new;
                        } else {
                            return_val = J::Bool(false);
                        }
                    }
                }
            }
            return_val
        }
        // (what a request asked for; of masters of form 6)
        "reroute" => crate::reroute::apply(s, &c),
        "shard_started" => {
            let node = c["node"].as_str().unwrap_or("");
            if let (Some(im), Some(sh)) = (index_mut(s, &name), c["shard"].as_u64()) {
                if c["uuid"].as_str() == Some(im.uuid.as_str()) {
                    if let Some(r) = im.routing.get_mut(sh as usize) {
                        let alloc_ok = c["alloc"]
                            .as_u64()
                            .is_none_or(|a| r.alloc.get(node).copied().unwrap_or(0) == a);
                        if alloc_ok && r.copies().iter().any(|x| x == node) && !r.is_started(node) {
                            r.started.push(node.to_string());
                        }
                    }
                }
            }
            J::Bool(true)
        }
        "shard_published" => {
            if let (Some(im), Some(sh)) = (index_mut(s, &name), c["shard"].as_u64()) {
                if c["uuid"].as_str() == Some(im.uuid.as_str()) {
                    if let Some(r) = im.routing.get_mut(sh as usize) {
                        r.published = true;
                    }
                }
            }
            J::Bool(true)
        }
        // (false: the shard has another primary by now, or is gone. Nobody who reports a copy then speaks for it)
        "shard_failed" => {
            let node = c["node"].as_str().unwrap_or("").to_string();
            let mut heard = false;
            if let (Some(im), Some(sh)) = (index_mut(s, &name), c["shard"].as_u64()) {
                // (an index of the same name made since is another one)
                let same = c["uuid"].as_str().is_none_or(|u| u == im.uuid);
                if let Some(r) = im.routing.get_mut(sh as usize).filter(|_| same) {
                    // a failure report from the primary copy of a stale term does not remove the copy
                    if c["term"].as_u64().is_none_or(|t| t == r.term) {
                        // (`alloc`, of masters of form 6: the copy that failed. One made since is another)
                        let now = r.alloc.get(&node).copied();
                        if c["alloc"].as_u64().is_none_or(|a| now.is_none_or(|now| now == a)) {
                            remove_copy(r, &node);
                        }
                        heard = true;
                    }
                }
            }
            J::Bool(heard)
        }
        "repo_put" => {
            s.repos.insert(name, take(&mut c, "body"));
            J::Bool(true)
        }
        "repo_delete" => {
            s.repos.remove(&name);
            J::Bool(true)
        }
        "unknown_indices" => {
            let known: HashSet<&str> = s.indices.values().map(|i| i.uuid.as_str()).collect();
            let of = c["uuids"].as_array().into_iter().flatten();
            let unknown: Vec<&J> = of.filter(|u| u.as_str().is_some_and(|u| !known.contains(u))).collect();
            json!({ "unknown": unknown })
        }
        // (`expect`: only over this body, null for none)
        "meta_put" | "meta_delete" if c.get("expect").is_some_and(|e| *e != *meta_body(s, &c, &name)) => J::Bool(false),
        // (`unique`: a view, of masters of form 4)
        "meta_put" if c["unique"] == true && view_taken(s, &name).is_some() => {
            json!({"error": "taken", "what": view_taken(s, &name)})
        }
        // (`most`: no more of them than so many, of masters of form 6)
        "meta_put" if c["most"].as_u64().is_some_and(|most| is_full(s, &c, &name, most)) => json!({"error": "full"}),
        "meta_put" => {
            let section = c["section"].as_str().unwrap_or("").to_string();
            s.meta
                .entry(section)
                .or_default()
                .insert(name, Arc::new(take(&mut c, "body")));
            J::Bool(true)
        }
        "meta_delete" => {
            let section = c["section"].as_str().unwrap_or("");
            let removed = s.meta.get_mut(section).is_some_and(|m| m.remove(&name).is_some());
            J::Bool(removed)
        }
        // (`expect`: only over those the change was made from)
        "templates_set" if c.get("expect").is_some_and(|e| *e != json!(s.templates.digest())) => J::Bool(false),
        "templates_set" => match serde_json::from_value(take(&mut c, "body")) {
            Ok(t) => {
                s.templates = t;
                J::Bool(true)
            }
            Err(e) => json!({"error": e.to_string()}),
        },
        _ => json!({"error": format!("unknown op {op}")}),
    };
    s.version += 1;
    res
}

/// The body of an answer of another node, of any size (`into_string` ends at 10 MB).
fn bytes_of(r: ureq::Response) -> EsResult<Vec<u8>> {
    let mut b = Vec::new();
    std::io::Read::read_to_end(&mut r.into_reader(), &mut b).map_err(err500)?;
    Ok(b)
}

/// Which copy of a shard a node has: each that is made anew gets another number.
fn alloc_of(r: &Routing, node: &str) -> u64 {
    r.alloc.get(node).copied().unwrap_or(0)
}

/// The copies that were given up while a request went on: the node, and its allocation.
type Gone = HashSet<(String, u64)>;

/// The replicas that get the operations. (A node that lost its copy may have a new one: that one needs them.)
fn still_to_send<'a>(r: &'a Routing, gone: &Gone) -> Vec<&'a String> {
    let there = |x: &&String| !gone.contains(&((*x).clone(), alloc_of(r, x)));
    r.replicas.iter().filter(there).collect()
}

/// Whether a section of the state has `most` bodies, and none of this name.
fn is_full(s: &CState, c: &J, name: &str, most: u64) -> bool {
    let of = s.meta.get(c["section"].as_str().unwrap_or(""));
    of.is_some_and(|m| m.len() as u64 >= most && !m.contains_key(name))
}

pub(crate) fn remove_copy(r: &mut Routing, node: &str) {
    r.alloc.remove(node);
    r.started.retain(|x| x != node);
    r.replicas.retain(|x| x != node);
    if r.primary.as_deref() == Some(node) {
        // promotion of a started replica; otherwise the primary is empty (it will be restored from the store)
        let pos = r.replicas.iter().position(|x| r.started.iter().any(|s| s == x));
        r.primary = pos.map(|p| r.replicas.remove(p));
        r.term += 1;
    }
}

fn drop_node_copies(s: &mut CState, node: &str) {
    for im in s.indices.values_mut() {
        if im.routing.iter().any(|r| r.has(node)) {
            for r in Arc::make_mut(im).routing.iter_mut() {
                remove_copy(r, node);
            }
        }
    }
}

fn flatten(v: &J) -> Map<String, J> {
    fn walk(p: &str, v: &J, out: &mut Map<String, J>) {
        match v {
            J::Object(o) => {
                for (k, x) in o {
                    walk(&if p.is_empty() { k.clone() } else { format!("{p}.{k}") }, x, out);
                }
            }
            x => {
                out.insert(
                    if p.starts_with("index.") || p.is_empty() {
                        p.to_string()
                    } else {
                        format!("index.{p}")
                    },
                    x.clone(),
                );
            }
        }
    }
    let mut out = Map::new();
    walk("", v.get("settings").unwrap_or(v), &mut out);
    out
}

/// The digests of the indices of the state a node has read last, by name.
type Digests = HashMap<String, [u8; 32]>;

/// Has the state `new`, read whole from a master, share with the state `before` the indices that are as they were, as the
/// states of a master do: what is made of an index is made anew only when it changes ([`Node::apply_local`], where
/// requests wait meanwhile).
fn share(new: &mut CState, before: &CState, known: &mut Digests) {
    let mut now = Digests::with_capacity(new.indices.len());
    for (name, im) in new.indices.iter_mut() {
        let digest = digest(&**im);
        // (zeros: there is none)
        if digest != [0; 32] && known.get(name) == Some(&digest) {
            if let Some(was) = before.indices.get(name) {
                *im = was.clone();
            }
        }
        now.insert(name.clone(), digest);
    }
    *known = now;
}

/// The commands that make the state larger.
const GROWING: [&str; 10] = [
    "many",
    "create_index",
    "mapping_merge",
    "settings_update",
    "analysis_files",
    "alias_changes",
    "set_aliases",
    "repo_put",
    "meta_put",
    "templates_set",
];

/// The primaries of the kv shards: few and little, and no client decides how much of it there is. It has no limit.
const KV: &str = "kv";

/// The documents the server keeps itself: with the state full, an index still gets its next step. A part of the limit is for them alone; they have none beyond it.
const OWN: [&str; 6] = [
    crate::ilmrun::DEFS,
    crate::ilmrun::STATE,
    crate::ilmrun::STATUS,
    crate::slmrun::STATE,
    crate::slmrun::STATUS,
    crate::datastream::ROLLOVERS,
];

/// The most the state may take ([`weight`]). A node has to hold the state, the one in place of which it comes, the text
/// it is read from and the mappings of the catalog at once: a state that has grown beyond that could not be read by any
/// of them, and nothing could be changed any more.
fn state_limit(s: &CState) -> usize {
    let own = crate::memgov::GOV.ceiling() as u64;
    let nodes = s.nodes.values().filter(|n| n.alive).map(|n| n.memory);
    // (0: it has no limit, or is of a version that does not tell)
    match nodes.chain([own]).filter(|m| *m > 0).min() {
        None => usize::MAX,
        Some(c) => (c / 5) as usize,
    }
}

/// About what the state takes in memory, as a tree of values; the routing that new shards get is counted already.
fn weight(s: &CState) -> usize {
    struct Count(util::TreeBytes);
    impl std::io::Write for Count {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.add(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut n = Count(Default::default());
    let _ = serde_json::to_writer(&mut n, s);
    // (the copies that no node has yet)
    let coming = |im: &Arc<IndexMeta>| {
        let there = im.routing.iter().map(|r| r.primary.iter().len() + r.replicas.len());
        (im.shards as usize)
            .saturating_mul(1 + im.replicas as usize)
            .saturating_sub(there.sum())
            .saturating_mul(1 << 10)
    };
    s.indices.values().map(coming).fold(n.0.total(), usize::saturating_add)
}

/// The part of the limit of the state that is for what clients ask for: the rest is for [`OWN`].
fn of_clients(limit: usize) -> usize {
    match limit {
        usize::MAX => limit,
        _ => limit / 8 * 7,
    }
}

impl StateMachine for Sm {
    fn admit(&self, cmd: &serde_json::value::RawValue) -> EsResult<()> {
        #[derive(Deserialize)]
        struct Op<'a> {
            #[serde(borrow)]
            op: std::borrow::Cow<'a, str>,
            #[serde(default, borrow)]
            section: Option<std::borrow::Cow<'a, str>>,
            #[serde(default)]
            names: Vec<serde::de::IgnoredAny>,
        }
        let before = self.get();
        let (text, limit) = (cmd.get(), state_limit(&before));
        let grows = |c: &Op| GROWING.contains(&&*c.op);
        let Some(op) = crate::jsonin::borrowed::<Op>(text.as_bytes()).ok().filter(grows) else {
            return Ok(());
        };
        if limit == usize::MAX {
            return Ok(());
        }
        let of = |s: &[&str]| op.section.as_ref().is_some_and(|x| s.contains(&&**x));
        if of(&[KV]) {
            return Ok(());
        }
        let limit = if of(&OWN) { limit } else { of_clients(limit) };
        // (each of the indices named gets it)
        let own = util::tree_bytes(text.as_bytes()).saturating_mul(op.names.len().max(1)) + (4 << 10);
        let last = || self.size.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((was, more, at)) = last().as_mut() {
            // (another master may have led meanwhile)
            if *was + *more + own <= limit && at.elapsed() < Duration::from_secs(10) {
                *more += own;
                return Ok(());
            }
        }
        let was = weight(&before);
        if was + own <= limit {
            *last() = Some((was, own, Instant::now()));
            return Ok(());
        }
        // Close to the limit the command is tried on a copy: what it takes the place of goes, and a command after which
        // the state is no larger is always let in.
        let after = crate::api::guarded_reading(|| {
            let cmd = util::read_deep::<J>(text.as_bytes()).map_err(err500)?;
            let mut after = CState::clone(&before);
            apply_cmd(&mut after, cmd);
            Ok(weight(&after))
        })?;
        *last() = Some((was.max(after), 0, Instant::now()));
        if after > limit && after > was {
            return Err(crate::qmem::parent_error("<cluster_state>", after, limit));
        }
        Ok(())
    }
    fn apply(&self, cmd: J) -> J {
        let mut g = self.state.write().unwrap_or_else(|p| p.into_inner());
        // (held here, an index that changes becomes another one)
        let before: Vec<Arc<IndexMeta>> = g.indices.values().cloned().collect();
        let r = apply_cmd(Arc::make_mut(&mut g), cmd);
        let v = g.version;
        self.changes.lock().unwrap_or_else(|p| p.into_inner()).note(&g, &before);
        drop(g);
        self.bump(v);
        r
    }
    fn without(&self) -> Vec<String> {
        crate::voting::without(&self.get())
    }
    fn snapshot(&self) -> Arc<dyn crate::raft::Frozen> {
        self.get()
    }
    fn restore(&self, snap: &str) -> EsResult<Box<dyn FnOnce() + '_>> {
        let s = util::read_deep::<CState>(snap.as_bytes()).map_err(err500)?;
        Ok(Box::new(move || self.set(s)))
    }
}

// ------------------------------------------------------------------ placement (leader only)

/// Whether a node can have the shards of a closed index.
pub(crate) fn closes(s: Option<&CState>, node: &str) -> bool {
    s.is_none_or(|s| s.nodes.get(node).is_some_and(|n| n.form >= CLOSING))
}

/// The started copy of a shard whose node has the most copies; of several a replica rather than the primary. Not one that
/// a request has put where it is.
fn most_loaded(r: &Routing, load: &HashMap<String, usize>, asked: &Placed) -> Option<String> {
    let free = |c: &String| r.is_started(c) && !asked.stays(c) && !asked.moves.iter().any(|m| m.0 == *c);
    let copies = r.copies().into_iter().filter(free);
    copies.max_by_key(|c| {
        let replica = r.primary.as_deref() != Some(c.as_str());
        (load.get(c).copied().unwrap_or(0), replica, c.clone())
    })
}

/// The commands for what [`allocate`] gives, in the parts they are sent in: each part is written by all masters, and the
/// nodes are not looked after meanwhile.
fn routing_commands(changes: Vec<(String, String, u32, Routing, Routing)>, many: bool) -> Vec<Vec<J>> {
    let most = if many { 200 } else { 1 };
    let all: Vec<J> = changes
        .into_iter()
        .map(|(name, uuid, shard, old, to)| {
            json!({"op": "set_routing", "name": name, "uuid": uuid, "shard": shard, "routing": to, "expect": old})
        })
        .collect();
    all.chunks(most).map(<[J]>::to_vec).collect()
}

/// Desired placement: live copies, missing replicas (different nodes, different zones where possible),
/// moving off nodes being drained, balancing the number of copies across nodes.
pub fn allocate(s: &CState) -> Vec<(String, String, u32, Routing, Routing)> {
    let mut next_alloc = (s.version + 1) << 20;
    let mut new_id = move || {
        next_alloc += 1;
        next_alloc
    };
    let data_nodes: Vec<(&String, &NodeInfo)> = s
        .nodes
        .iter()
        .filter(|(_, n)| n.data && n.alive && !n.draining)
        .collect();
    let mut load: HashMap<String, usize> = data_nodes.iter().map(|(id, _)| ((*id).clone(), 0)).collect();
    for im in s.indices.values() {
        for r in &im.routing {
            for c in r.copies() {
                if let Some(l) = load.get_mut(&c) {
                    *l += 1;
                }
            }
        }
    }
    let mut primaries: HashMap<String, usize> = HashMap::new();
    for p in s
        .indices
        .values()
        .flat_map(|im| &im.routing)
        .filter_map(|r| r.primary.as_ref())
    {
        *primaries.entry(p.clone()).or_default() += 1;
    }
    // the copies that go when those that take their places have started: their nodes do not count them any more, or ever
    // more would be moved away while the first ones are on their way
    let mut goes: HashMap<(&str, usize), String> = HashMap::new();
    for (name, im) in &s.indices {
        for (sh, r) in im.routing.iter().enumerate() {
            let asked = Placed::of(s, &im.uuid, sh, r, data_nodes.iter().map(|n| n.0));
            for (from, _) in &asked.moves {
                if let Some(n) = load.get_mut(from) {
                    *n = n.saturating_sub(1);
                }
            }
            let most = im.replicas as usize + 1 + asked.moves.len();
            if r.copies().len() <= most || r.copies().iter().any(|c| !load.contains_key(c)) {
                continue;
            }
            if let Some(c) = most_loaded(r, &load, &asked) {
                if let Some(n) = load.get_mut(&c) {
                    *n = n.saturating_sub(1);
                }
                goes.insert((name.as_str(), sh), c);
            }
        }
    }
    let alive = |n: &str| s.nodes.get(n).is_some_and(|x| x.alive);
    let draining = |n: &str| s.nodes.get(n).is_some_and(|x| x.draining);
    let zone = |n: &str| s.nodes.get(n).map(|x| x.zone.clone()).unwrap_or_default();
    let mut out = Vec::new();
    for (name, im) in &s.indices {
        let data_nodes: Vec<_> = match data_nodes.iter().all(|(_, n)| n.form >= CLOSING) || !is_closed(im) {
            true => data_nodes.clone(),
            false => data_nodes.iter().filter(|(_, n)| n.form >= CLOSING).copied().collect(),
        };
        for (sh, r0) in im.routing.iter().enumerate() {
            let mut r = r0.clone();
            for c in r0.copies() {
                if !alive(&c) {
                    remove_copy(&mut r, &c);
                }
            }
            let pick = |r: &Routing, load: &HashMap<String, usize>| -> Option<String> {
                let used: HashSet<String> = r.copies().into_iter().collect();
                let zones: HashSet<String> = r.copies().iter().map(|c| zone(c)).collect();
                data_nodes
                    .iter()
                    .filter(|(id, _)| !used.contains(*id))
                    .min_by_key(|(id, n)| {
                        (
                            zones.contains(&n.zone) as u8,
                            load.get(*id).copied().unwrap_or(0),
                            (*id).clone(),
                        )
                    })
                    .map(|(id, _)| (*id).clone())
            };
            if r.primary.is_none() {
                // a shard without copies: the new primary will be restored from the store
                if let Some(n) = pick(&r, &load) {
                    // (a copy that started without a primary has what was published, not the journal after it: it is made
                    // anew, or it would be promoted without that when this primary goes)
                    for x in std::mem::take(&mut r.started) {
                        r.alloc.insert(x, new_id());
                    }
                    *load.entry(n.clone()).or_default() += 1;
                    r.alloc.insert(n.clone(), new_id());
                    r.primary = Some(n);
                    r.term += 1;
                } else if let Some(p) = r
                    .replicas
                    .iter()
                    .position(|x| data_nodes.iter().any(|(id, _)| *id == x))
                {
                    // every node has a copy: one of them becomes the primary, and is recovered as such. (A copy that
                    // started without a primary has what was published, not the journal after it)
                    let n = r.replicas.remove(p);
                    r.started.retain(|x| *x != n);
                    r.alloc.insert(n.clone(), new_id());
                    r.primary = Some(n);
                    r.term += 1;
                }
            }
            // the moves that were asked for: first the new copy, then removal of the old one
            let asked = Placed::of(s, &im.uuid, sh, &r, data_nodes.iter().map(|n| n.0));
            let mut moving = 0;
            for (from, to) in &asked.moves {
                if !r.is_started(to) {
                    moving += usize::from(!draining(from));
                    continue;
                }
                if r.primary.as_deref() == Some(from.as_str()) {
                    // (it has every operation, as all that have started)
                    r.replicas.retain(|x| x != to);
                    r.primary = Some(to.clone());
                    r.term += 1;
                }
                r.replicas.retain(|x| x != from);
                r.started.retain(|x| x != from);
            }
            // moving off nodes being drained: the same
            let leaving: Vec<String> = r.copies().into_iter().filter(|c| draining(c)).collect();
            let healthy_started = |r: &Routing| r.copies().iter().filter(|c| r.is_started(c) && !draining(c)).count();
            let want = im.replicas as usize + 1;
            let target = want + moving + leaving.len();
            while r.copies().len() < target.min(data_nodes.len() + leaving.len()) {
                match pick(&r, &load) {
                    Some(n) => {
                        *load.entry(n.clone()).or_default() += 1;
                        r.alloc.insert(n.clone(), new_id());
                        r.replicas.push(n);
                    }
                    None => break,
                }
            }
            for l in &leaving {
                if healthy_started(&r) >= want.min(data_nodes.len()).max(1) {
                    if r.primary.as_deref() == Some(l.as_str()) {
                        // hand the primary role to a started copy on another node
                        if let Some(p) = r.replicas.iter().position(|x| r.is_started(x) && !draining(x)) {
                            let np = r.replicas.remove(p);
                            r.replicas.push(l.clone());
                            r.primary = Some(np);
                            r.term += 1;
                        }
                    }
                    if r.primary.as_deref() != Some(l.as_str()) {
                        r.replicas.retain(|x| x != l);
                        r.started.retain(|x| x != l);
                    }
                }
            }
            // extra replicas (number_of_replicas was reduced)
            // one extra copy may be in flight (rebalancing): it is trimmed by the victim rule once it has started,
            // removing it here before it starts made the allocator re-add it forever
            while r.replicas.len() > want + moving && leaving.is_empty() {
                let drop = r
                    .replicas
                    .iter()
                    .rposition(|x| !r.is_started(x))
                    .unwrap_or(r.replicas.len() - 1);
                let x = r.replicas.remove(drop);
                r.started.retain(|s| *s != x);
            }
            // rebalancing: a copy from the most loaded node to the least loaded one (by adding a copy)
            if leaving.is_empty() && r.copies().len() == want && r.copies().iter().all(|c| r.is_started(c)) {
                let on = r.copies();
                let of = |n: &str| load.get(n).copied().unwrap_or(0);
                let least = load
                    .iter()
                    // (`data_nodes`: those that may have a copy of this index)
                    .filter(|(k, _)| !on.contains(k) && data_nodes.iter().any(|(id, _)| id == k))
                    .min_by_key(|(k, v)| (**v, (*k).clone()))
                    .map(|(k, v)| (k.clone(), *v));
                let from = most_loaded(&r, &load, &asked);
                if let (Some((minn, minl)), Some(maxn)) = (least, from) {
                    let zones_ok =
                        !on.iter().filter(|c| **c != maxn).any(|c| zone(c) == zone(&minn)) || data_nodes.len() <= want;
                    if of(&maxn) > minl + 1 && zones_ok {
                        r.alloc.insert(minn.clone(), new_id());
                        r.replicas.push(minn.clone());
                        // (the source goes once the new copy has started)
                        *load.entry(minn).or_default() += 1;
                        *load.entry(maxn).or_default() -= 1;
                    }
                }
            }
            // after the moved copy starts, remove the extra one from the most loaded node
            if r.copies().len() > want && leaving.is_empty() && r.copies().iter().all(|c| r.is_started(c)) {
                let chosen = goes.get(&(name.as_str(), sh)).filter(|c| r.has(c)).cloned();
                let other = || most_loaded(&r, &load, &asked).or_else(|| most_loaded(&r, &load, &Placed::default()));
                if let Some(v) = chosen.or_else(other) {
                    if r.primary.as_deref() == Some(v.as_str()) {
                        // the role goes to the copy whose node has the fewest primaries; it has every operation, as all
                        // that have started
                        let of = |n: &String| primaries.get(n).copied().unwrap_or(0);
                        let next = (0..r.replicas.len()).min_by_key(|i| (of(&r.replicas[*i]), r.replicas[*i].clone()));
                        if let Some(p) = next {
                            let np = r.replicas.remove(p);
                            *primaries.entry(np.clone()).or_default() += 1;
                            if let Some(n) = primaries.get_mut(&v) {
                                *n = n.saturating_sub(1);
                            }
                            r.primary = Some(np);
                            r.term += 1;
                            r.started.retain(|x| *x != v);
                        }
                    } else {
                        r.replicas.retain(|x| *x != v);
                        r.started.retain(|x| *x != v);
                    }
                }
            }
            let live = r.copies();
            r.alloc.retain(|k, _| live.contains(k));
            if r != *r0 {
                out.push((name.clone(), im.uuid.clone(), sh as u32, r0.clone(), r));
            }
        }
    }
    out
}

// ------------------------------------------------------------------ node

/// `Read` over a local storage file (1 MiB reads), for streaming uploads.
struct LocalFileReader<'a> {
    st: &'a dyn rdb_format::storage::Storage,
    path: String,
    pos: u64,
    size: u64,
}

impl std::io::Read for LocalFileReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.size {
            return Ok(0);
        }
        let n = buf.len().min(1 << 20).min((self.size - self.pos) as usize);
        let d = self
            .st
            .read_at(&self.path, self.pos, n)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        buf[..d.len()].copy_from_slice(&d);
        self.pos += d.len() as u64;
        Ok(d.len())
    }
}

#[derive(Clone)]
pub struct NodeConf {
    pub id: String,
    pub addr: String,
    pub zone: String,
    pub master: bool,
    pub data: bool,
    pub coordinator: bool,
    pub masters: Vec<(String, String)>,
    pub store_url: String,
    /// write-ahead journal of acknowledged operations in the object store (survives the loss of every copy)
    pub wal: bool,
}

#[derive(Clone, Debug)]
struct Copy {
    primary: bool,
    started: bool,
    term: u64,
    /// manifest from which the copy's local data originates (installed or published by it)
    base: Option<String>,
    /// a recovery stream is running
    recovering: bool,
    /// the last manifest the primary published while this copy was not started: it takes it before it is
    awaited: Option<String>,
    /// shard snapshot version at the last publication
    published: u64,
    /// the term of the last manifest it published
    fenced: u64,
    /// allocation id of this copy in the routing
    alloc: u64,
    /// the last term it has operations of, and (the primary) the number of the first of them
    ops: (u64, u64),
}

/// The part of the state an index of this node has.
struct InPlace {
    of: Arc<IndexMeta>,
    /// of its mapping
    digest: [u8; 32],
}

/// A digest of the JSON text of `v`, which is not kept.
fn digest(v: &impl Serialize) -> [u8; 32] {
    use sha2::Digest as _;
    struct To(sha2::Sha256);
    impl std::io::Write for To {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.update(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut to = std::io::BufWriter::new(To(sha2::Sha256::new()));
    let done = serde_json::to_writer(&mut to, v);
    match to.into_inner() {
        Ok(to) if done.is_ok() => to.0.finalize().into(),
        _ => [0; 32],
    }
}

pub struct Node {
    pub conf: NodeConf,
    pub server: Arc<Server>,
    pub raft: Option<Arc<Raft>>,
    pub sm: Arc<Sm>,
    pub store: Arc<dyn ObjectStore>,
    agent: ureq::Agent,
    /// asks the masters for the state of the cluster
    news: ureq::Agent,
    /// what the indices of this node were made of, by uuid (see [`Node::apply_local`])
    in_place: Mutex<HashMap<String, InPlace>>,
    copies: Mutex<HashMap<(String, u32), Copy>>,
    /// See [`Node::masters_know`]: once they all do, they are not asked again.
    all_know: AtomicBool,
    /// What they knew when they were asked last (1 at most while one was away), and when that was.
    asked_know: Mutex<Option<(Instant, u64)>>,
    /// what each master said when it answered last, by address
    said_know: Mutex<HashMap<String, u64>>,
    /// segments known to be in the object store: base → (ext, size, crc32) of its files (no re-reading to publish)
    uploaded: Mutex<HashMap<String, Vec<(String, u64, u32)>>>,
    shard_locks: Mutex<HashMap<(String, u32), Arc<rdb_common::sync::Turn>>>,
    /// copies that were taken away from this node, and are not cleared yet
    unreset: Mutex<HashSet<(String, u32)>>,
    /// the names of indices by their uuids ([`Node::index_by_uuid`])
    names: RwLock<HashMap<String, String>>,
    /// the state is to be applied once more, though it is the same: a copy waits for its recovery
    again: AtomicBool,
    /// one manifest at a time is installed into a copy
    install_locks: Mutex<HashMap<(String, u32), Arc<rdb_common::sync::Turn>>>,
    /// how far the copies of this node are with segments they take: a number that grows while it goes on
    steps: Mutex<HashMap<(String, u32), u64>>,
    /// segments whose files came before their manifest, with the suffixes of the files ([`Node::fetch_ahead`])
    ahead: Mutex<HashMap<(String, u32), HashMap<String, Vec<String>>>>,
    /// one at a time sends the segments of a shard ahead ([`Node::send_ahead`])
    ahead_locks: Mutex<HashMap<(String, u32), Arc<rdb_common::sync::Turn>>>,
    /// One request of this node at a time changes the templates: all of them are written, over those the change was made
    /// from, so many at once would only spoil each other's work ([`Server::templates_update`]).
    templates_turn: rdb_common::sync::Turn,
    /// when a request of this node last failed for want of a master
    masterless: Mutex<Option<Instant>>,
    /// objects that nothing referred to when the garbage collection last looked
    unreferenced: Mutex<HashMap<(String, u32), HashSet<String>>>,
    /// pinned shard snapshots: PIT/scroll and the fetch phase
    ctxs: Mutex<CtxTable>,
    /// results of recent shard bulks by request id (idempotent retries)
    bulk_dedupe: Mutex<BulkDedupe>,
    /// shard bulks that are done but not safe yet, by request id ([`shard_bulk`])
    unfinished: Mutex<HashMap<String, (Instant, Unfinished)>>,
    pub stop: Arc<AtomicBool>,
    pub draining: AtomicBool,
    /// The address of this node's kv module, once it listens (published in the cluster state).
    pub kv_addr: rdb_common::sync::OnceLock<String>,
    applied: AtomicU64,
    /// See [`Node::wait_joined`].
    joined: AtomicBool,
    gc_at: Mutex<HashMap<(String, u32), Instant>>,
    /// The shards that are published by the clock: since when they wait for it, and whether a thread is at it.
    refreshed: Mutex<HashMap<(String, u32), (Instant, bool)>>,
    rr: AtomicU64,
    incarnation: String,
}

/// Whether a command may be sent again when it is not known what became of it: done twice it is as done once, whatever
/// others changed in between. The others put a whole table, a document or an alias in its place.
fn may_come_twice(cmd: &serde_json::value::RawValue) -> bool {
    #[derive(Deserialize)]
    struct Of<'a> {
        #[serde(borrow)]
        op: std::borrow::Cow<'a, str>,
        // (without the uuid it would be that of an index made since)
        #[serde(default)]
        uuid: Option<serde::de::IgnoredAny>,
        // (a mapping made of one the masters may not have any more)
        #[serde(default)]
        replace: Option<serde::de::IgnoredAny>,
        #[serde(default)]
        over: Option<serde::de::IgnoredAny>,
    }
    crate::jsonin::borrowed::<Of>(cmd.get().as_bytes()).is_ok_and(|c| match &*c.op {
        "create_index" | "node_join" | "set_routing" | "shard_started" | "shard_published" | "shard_failed"
        | "unknown_indices" => true,
        "delete_index" => c.uuid.is_some(),
        "mapping_merge" => c.replace.is_none() || c.over.is_some(),
        _ => false,
    })
}

/// The error of a master that knows no leader: it has not kept the command.
fn nothing_kept(e: &EsError) -> bool {
    matches!(
        e.typ.as_str(),
        "master_not_discovered_exception" | "node_closed_exception"
    )
}

/// How long a request waits for a master, unless it says so itself (`master_timeout`).
const MASTER_TIMEOUT: Duration = Duration::from_secs(30);

/// The header that tells a master how many milliseconds the request of another node waits for a leader. (One of 1.3 does not
/// know it, and waits as long as it always did.)
pub(crate) const MASTER_WAIT: &str = "x-ryntar-master-wait";

/// The error of a request whose turn to change the state of the cluster did not come in time.
pub(crate) fn too_late() -> EsError {
    EsError::new(
        503,
        "process_cluster_event_timeout_exception",
        "failed to process cluster event within the time the request waits for the master",
    )
}

thread_local! {
    /// A change of this request has not reached all nodes in time.
    static LATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Answers a request by `f`: a change that some live node has not applied in time was made, but is not `acknowledged`.
pub(crate) fn acknowledging(f: impl FnOnce() -> EsResult<Response>) -> EsResult<Response> {
    // (a request may be a part of another one, whose answer is then late, too)
    let before = LATE.replace(false);
    let r = f();
    let late = LATE.get();
    LATE.set(before || late);
    let mut r = r?;
    // (the answers that say it are short)
    if late && r.status < 300 && r.body.len() < 64 << 10 {
        if let Ok(mut v) = crate::jsonin::from_slice::<J>(&r.body) {
            if v["acknowledged"] == true {
                v["acknowledged"] = false.into();
                if v.get("shards_acknowledged").is_some() {
                    v["shards_acknowledged"] = false.into();
                }
                r.body = crate::util_fmt::to_vec(&v);
            }
        }
    }
    Ok(r)
}

/// How often it is looked whether the node that a request waits for is still there.
const LOOK: Duration = Duration::from_millis(250);

/// A replica that takes segments and has not got on for so long is given up. (Tests are not to wait that long.)
const STANDSTILL: Duration = Duration::from_secs(if cfg!(debug_assertions) { 10 } else { 60 });

/// The error of a thread that ended without a result: its own ([`crate::memgov::raise`]) or `what`.
fn ended(p: Box<dyn std::any::Any + Send>, what: &str) -> EsError {
    crate::memgov::raised(p).unwrap_or_else(|_| err500(what))
}

/// Runs `f` with each of `jobs` as a part of this request, side by side ([`rdb_common::thread::side_by_side`]); a single
/// one here.
fn beside<I: Send, T: Send>(jobs: Vec<I>, panicked: &str, f: impl Fn(I) -> EsResult<T> + Sync) -> Vec<EsResult<T>> {
    if jobs.len() < 2 {
        return jobs.into_iter().map(f).collect();
    }
    let trace = crate::obs::current();
    let ends = crate::memgov::is_stoppable();
    let one = |job: I| crate::memgov::along_as(ends, || crate::obs::with_current(&trace, || f(job)));
    let all = rdb_common::thread::side_by_side(jobs, one).into_iter();
    all.map(|r| r.unwrap_or_else(|p| Err(ended(p, panicked)))).collect()
}

fn err500(e: impl std::fmt::Display) -> EsError {
    EsError::new(500, "exception", e.to_string())
}

impl Node {
    pub(crate) fn id(&self) -> &str {
        &self.conf.id
    }

    /// The data nodes that are alive.
    pub(crate) fn data_nodes(&self) -> u32 {
        self.sm.get().nodes.values().filter(|x| x.alive && x.data).count() as u32
    }

    /// Instantaneous cluster values for /_prometheus/metrics.
    pub fn metric_gauges(&self) -> Vec<(&'static str, Vec<(&'static str, String)>, f64)> {
        let mut g: Vec<(&'static str, Vec<(&'static str, String)>, f64)> = Vec::new();
        let s = self.sm.get();
        let (status, active_p, active, init, unassigned) = s.health(None);
        g.push((
            "cluster_status",
            vec![],
            match status {
                "green" => 0.0,
                "yellow" => 1.0,
                _ => 2.0,
            },
        ));
        for (k, v) in [
            ("active_primary", active_p),
            ("active", active),
            ("initializing", init),
            ("unassigned", unassigned),
        ] {
            g.push(("cluster_shards", vec![("state", k.into())], v as f64));
        }
        g.push((
            "cluster_nodes",
            vec![("state", "alive".into())],
            s.nodes.values().filter(|n| n.alive).count() as f64,
        ));
        g.push((
            "cluster_nodes",
            vec![("state", "dead".into())],
            s.nodes.values().filter(|n| !n.alive).count() as f64,
        ));
        g.push(("cluster_indices", vec![], s.indices.len() as f64));
        g.push(("cluster_state_version", vec![], s.version as f64));
        g.push((
            "cluster_state_applied_version",
            vec![],
            self.applied.load(Ordering::SeqCst) as f64,
        ));
        if let Some(r) = &self.raft {
            let st = r.status();
            g.push(("raft_term", vec![], st["term"].as_u64().unwrap_or(0) as f64));
            g.push(("raft_commit_index", vec![], st["commit"].as_u64().unwrap_or(0) as f64));
            g.push(("raft_is_leader", vec![], if r.is_leader() { 1.0 } else { 0.0 }));
            g.push((
                "raft_has_leader",
                vec![],
                if st["leader"].is_null() { 0.0 } else { 1.0 },
            ));
        }
        if let Ok(c) = self.copies.lock() {
            let (mut p, mut r, mut rec) = (0, 0, 0);
            for x in c.values() {
                if x.recovering || !x.started {
                    rec += 1;
                } else if x.primary {
                    p += 1;
                } else {
                    r += 1;
                }
            }
            g.push(("node_shard_copies", vec![("role", "primary".into())], p as f64));
            g.push(("node_shard_copies", vec![("role", "replica".into())], r as f64));
            g.push(("node_shard_copies", vec![("role", "recovering".into())], rec as f64));
        }
        if let Ok(c) = self.ctxs.lock() {
            g.push(("node_search_contexts", vec![], c.map.len() as f64));
        }
        g
    }

    pub fn start(
        conf: NodeConf,
        server: Arc<Server>,
        data_dir: std::path::PathBuf,
        stop: Arc<AtomicBool>,
    ) -> EsResult<Arc<Node>> {
        let sm = Sm::new();
        let store = objstore::open(&conf.store_url)?;
        if conf.masters.is_empty() {
            return Err(EsError::illegal("the list of masters (--masters) is empty"));
        }
        let raft = if conf.master {
            if !conf.masters.iter().any(|(id, _)| *id == conf.id) {
                return Err(EsError::illegal(format!(
                    "this node [{}] has the role [master] and is not in the list of masters",
                    conf.id
                )));
            }
            Some(Raft::new(
                conf.id.clone(),
                conf.masters.clone(),
                data_dir.join("raft"),
                sm.clone(),
                stop.clone(),
            )?)
        } else {
            None
        };
        let agent = crate::tls::peer_agent(ureq::AgentBuilder::new())
            .timeout_connect(Duration::from_secs(1))
            .timeout(Duration::from_secs(60))
            .max_idle_connections_per_host(32)
            .build();
        // (a master answers within two seconds, news or not, and one that is silent for long is not waited for; a large
        // state may take its time, as long as it comes)
        let news = crate::tls::peer_agent(ureq::AgentBuilder::new())
            .timeout_connect(Duration::from_secs(1))
            .timeout_read(Duration::from_secs(6))
            .timeout_write(Duration::from_secs(6))
            .max_idle_connections_per_host(1)
            .build();
        let node = Arc::new(Node {
            conf,
            server,
            raft,
            sm,
            store,
            agent,
            news,
            copies: Mutex::new(HashMap::new()),
            all_know: AtomicBool::new(false),
            asked_know: Mutex::new(None),
            said_know: Mutex::default(),
            in_place: Mutex::new(HashMap::new()),
            uploaded: Mutex::new(HashMap::new()),
            shard_locks: Mutex::new(HashMap::new()),
            unreset: Mutex::new(HashSet::new()),
            names: RwLock::default(),
            again: AtomicBool::new(false),
            install_locks: Mutex::default(),
            steps: Mutex::default(),
            ahead: Mutex::default(),
            ahead_locks: Mutex::default(),
            templates_turn: rdb_common::sync::Turn::new(),
            masterless: Mutex::new(None),
            unreferenced: Mutex::default(),
            gc_at: Mutex::new(HashMap::new()),
            refreshed: Mutex::new(HashMap::new()),
            ctxs: Mutex::new(CtxTable::new()),
            bulk_dedupe: Mutex::new(BulkDedupe::default()),
            unfinished: Mutex::default(),
            stop,
            draining: AtomicBool::new(false),
            kv_addr: rdb_common::sync::OnceLock::new(),
            applied: AtomicU64::new(0),
            joined: AtomicBool::new(false),
            rr: AtomicU64::new(0),
            incarnation: util::uuid(),
        });
        for (name, f) in [
            ("state-sync", Node::sync_loop as fn(Arc<Node>)),
            ("join", Node::join_loop),
            ("leader", Node::leader_loop),
            // (a shard whose replica or store is slow does not hold up the others)
            ("refresher", Node::refresh_loop),
            ("refresher-2", Node::refresh_loop),
            ("refresher-3", Node::refresh_loop),
            ("refresher-4", Node::refresh_loop),
            ("merger", Node::merge_loop),
            ("kv-elect", Node::kv_elect_loop),
        ] {
            let n = node.clone();
            rdb_common::thread::Builder::new()
                .name(name.into())
                .spawn(move || {
                    let ended = |why: &str| {
                        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error, "a background thread failed, it is begun again"; thread = name, error = why);
                    };
                    rdb_common::thread::kept(|| f(n.clone()), ended);
                })
                .map_err(err500)?;
        }
        Ok(node)
    }

    /// Internal GET to another node, authenticated with the cluster secret.
    pub(crate) fn internal_get(&self, addr: &str, path: &str) -> ureq::Request {
        let r = crate::auth::sign(self.agent.get(&crate::tls::peer_url(addr, path)));
        meant_for(r, self.name_at(addr).as_deref(), addr)
    }

    /// The node that is to be at `addr`; `None`: nobody known, or more than one.
    fn name_at(&self, addr: &str) -> Option<String> {
        if let Some((id, _)) = self.conf.masters.iter().find(|(_, a)| a == addr) {
            return Some(id.clone());
        }
        let s = self.sm.get();
        let mut there = s.nodes.iter().filter(|(_, n)| n.alive && n.addr == addr);
        let (id, _) = there.next()?;
        there.next().is_none().then(|| id.clone())
    }

    /// What `/_health/ready` reports: shard copies are started and the node is not being drained. A node that is nothing
    /// but a master is ready when the others can do without one more of them. (One with other roles goes on answering
    /// reads without a majority.)
    pub fn probe_ready(&self) -> bool {
        let only_master = self.conf.master && !self.conf.data && !self.conf.coordinator;
        let in_step = || self.raft.as_ref().is_none_or(|r| r.in_step());
        self.ready() && !self.draining.load(Ordering::Relaxed) && (!only_master || in_step())
    }

    /// Internal request; continues the trace of the current request (W3C traceparent).
    fn req(&self, addr: &str, path: &str) -> ureq::Request {
        let r = crate::auth::sign(self.agent.post(&crate::tls::peer_url(addr, path)))
            .set("content-type", "application/json");
        let r = meant_for(r, self.name_at(addr).as_deref(), addr);
        match crate::obs::current() {
            Some(t) => r.set("traceparent", &t.traceparent()),
            None => r,
        }
    }

    /// `post` for work whose time grows with the data.
    pub(crate) fn post_long(&self, addr: &str, path: &str, body: &J) -> EsResult<J> {
        self.post_timeout(addr, path, body, Some(Duration::from_secs(6 * 3600)))
    }

    pub(crate) fn post(&self, addr: &str, path: &str, body: &J) -> EsResult<J> {
        self.post_timeout(addr, path, body, None)
    }

    /// What runs at this address by the state of the cluster; `None`: no node is known there.
    fn runs_at(&self, addr: &str) -> Option<String> {
        let s = self.sm.get();
        let at = || s.nodes.values().filter(|n| n.addr == addr);
        let n = at().find(|n| n.alive).or_else(|| at().next())?;
        Some(n.incarnation.clone())
    }

    /// Whether the masters still see at this address what ran there ([`Node::runs_at`]).
    fn still_runs(&self, addr: &str, run: &Option<String>) -> bool {
        run.as_ref().is_none_or(|run| {
            let s = self.sm.get();
            let same = |n: &NodeInfo| n.alive && n.addr == addr && n.incarnation == *run;
            s.nodes.values().any(same)
        })
    }

    /// Sends a request with `send` and waits for the answer as long as `goes_on`. A node that falls silent keeps the
    /// connection, and nothing tells it from one that is at work but the masters: so the request has a thread of its own,
    /// which is left behind then, until the time of the request is over.
    fn ask_while(
        &self,
        addr: &str,
        r: ureq::Request,
        send: impl FnOnce(ureq::Request) -> Asked + Send + 'static,
        goes_on: &dyn Fn() -> bool,
    ) -> Asked {
        use std::sync::mpsc::{channel, RecvTimeoutError};
        if addr == self.conf.addr {
            return send(r);
        }
        let take = |j: &Mutex<Option<_>>| j.lock().unwrap_or_else(|p| p.into_inner()).take();
        let job = Arc::new(Mutex::new(Some((r, send))));
        let (tx, rx) = channel();
        let there = job.clone();
        let asked = rdb_common::thread::Builder::new()
            .name("ask-node".into())
            .spawn(move || {
                let Some((r, send)) = take(&there) else { return };
                // (nobody may wait for it any more)
                let _ = tx.send(send(r));
            });
        // (where no thread is to be had it waits for as long as the request may take)
        if asked.is_err() {
            if let Some((r, send)) = take(&job) {
                return send(r);
            }
        }
        loop {
            let why = match rx.recv_timeout(LOOK) {
                Ok(r) => return r,
                Err(RecvTimeoutError::Timeout) if goes_on() => continue,
                Err(RecvTimeoutError::Timeout) => "it was not waited for any longer",
                Err(RecvTimeoutError::Disconnected) => "the request ended without an answer",
            };
            return Err(Box::new(std::io::Error::other(why).into()));
        }
    }

    /// [`Node::ask_while`] the node that is at this address now is there.
    fn ask(
        &self,
        addr: &str,
        r: ureq::Request,
        send: impl FnOnce(ureq::Request) -> Asked + Send + 'static,
    ) -> EsResult<J> {
        let run = self.runs_at(addr);
        let r = self.ask_while(addr, for_run(r, &run), send, &|| self.still_runs(addr, &run));
        answer_of(addr, r.map_err(|e| *e))
    }

    /// [`Node::post`] of a body that is a text already.
    fn post_text(&self, addr: &str, path: &str, body: String) -> EsResult<J> {
        self.ask(addr, self.req(addr, path), move |r| {
            r.send_string(&body).map_err(Box::new)
        })
    }

    /// Sends operations to a replica with what is said of them (`head`): as they are, with that in a header, or to a node
    /// of an `old` version as `{…,"ops":"hex"}`. (The digits are made while they are sent: nobody could refuse the room
    /// for them any more.)
    fn post_ops(&self, addr: &str, head: &str, ops: &Arc<Vec<u8>>, old: bool) -> EsResult<J> {
        if !old {
            let r = self
                .req(addr, "/_internal/shard/replicate")
                .set("content-type", "application/octet-stream")
                .set(OPS_HEAD, head);
            let ops = ops.clone();
            return self.ask(addr, r, move |r| r.send_bytes(&ops).map_err(Box::new));
        }
        let head = &format!("{},\"ops\":\"", &head[..head.len() - 1]);
        let len = head.len() + 2 * ops.len() + 2;
        let r = self
            .req(addr, "/_internal/shard/replicate")
            .set("content-length", &len.to_string());
        let (head, ops) = (head.to_string(), ops.clone());
        self.ask(addr, r, move |r| {
            let digits = Hex {
                of: &ops,
                text: vec![],
                at: 0,
            };
            r.send(std::io::Read::chain(
                head.as_bytes(),
                std::io::Read::chain(digits, &b"\"}"[..]),
            ))
            .map_err(Box::new)
        })
    }

    /// `post` with its own overall timeout in place of the agent's 60 s (shard refresh and force merge of a
    /// large shard take longer; Elasticsearch waits for them without a limit).
    pub(crate) fn post_timeout(&self, addr: &str, path: &str, body: &J, timeout: Option<Duration>) -> EsResult<J> {
        let mut q = self.req(addr, path);
        if let Some(t) = timeout {
            q = q.timeout(t);
        }
        let body = body.to_string();
        self.ask(addr, q, move |q| q.send_string(&body).map_err(Box::new))
    }

    /// Sends a request that may be sent again (one that comes twice waits for the first, and finds it done) until it is
    /// answered: what takes long, as a download, does not make it fail while `goes_on`.
    fn post_patiently(&self, addr: &str, path: &str, body: &Arc<String>, goes_on: &dyn Fn() -> bool) -> EsResult<J> {
        self.post_again(addr, path, body, Duration::from_secs(60), goes_on)
    }

    fn post_again(
        &self,
        addr: &str,
        path: &str,
        body: &Arc<String>,
        each: Duration,
        goes_on: &dyn Fn() -> bool,
    ) -> EsResult<J> {
        let end = Instant::now() + SHARD_OP_TIMEOUT;
        loop {
            let t = Instant::now();
            let (r, body) = (self.req(addr, path).timeout(each), body.clone());
            let r = self.ask_while(addr, r, move |r| r.send_string(&body).map_err(Box::new), goes_on);
            let late = matches!(r.as_ref().map_err(|e| &**e), Err(ureq::Error::Transport(_))) && t.elapsed() >= each;
            if late && Instant::now() < end && goes_on() && !self.stop.load(Ordering::Relaxed) {
                continue;
            }
            return answer_of(addr, r.map_err(|e| *e));
        }
    }

    /// Has a replica take segments of the shard (`path`), as long as it is one and something moves there: whoever waits
    /// for it holds up the writes, or the refreshes, of the shard. A node that answers and does not get on, as its disk
    /// or its store stands still, would do so for ever.
    fn hand_over(
        &self,
        index: &Index,
        shard: u32,
        (rep, addr): (&str, &str),
        term: u64,
        path: &str,
        body: &Arc<String>,
    ) -> EsResult<J> {
        let ask = json!({"uuid": index.uuid, "shard": shard}).to_string();
        // the steps it told of last, since when it is at them, and when it was asked
        let seen = std::cell::Cell::new((None, Instant::now(), Instant::now()));
        let moves = || {
            let (steps, since, asked) = seen.get();
            if asked.elapsed() < STANDSTILL / 10 {
                return true;
            }
            let r = self.req(addr, "/_internal/shard/steps").timeout(Duration::from_secs(2));
            let now = match r.send_string(&ask) {
                Ok(r) => bytes_of(r)
                    .ok()
                    .and_then(|b| std::str::from_utf8(&b).ok()?.trim().parse::<u64>().ok()),
                // (one of a version before 1.7 does not tell)
                Err(ureq::Error::Status(..)) => {
                    seen.set((None, Instant::now(), Instant::now()));
                    return true;
                }
                Err(_) => None,
            };
            let on = now.is_some() && now != steps;
            let since = if on { Instant::now() } else { since };
            seen.set((now.or(steps), since, Instant::now()));
            since.elapsed() < STANDSTILL
        };
        self.post_patiently(addr, path, body, &|| {
            self.is_replica(index, shard, rep, term) && moves()
        })
    }

    /// A copy of this node gets on with the segments it takes ([`Node::hand_over`]).
    fn step(&self, uuid: &str, shard: u32) {
        let mut m = self.steps.lock().unwrap_or_else(|p| p.into_inner());
        match m.get_mut(&(uuid.to_string(), shard)) {
            Some(n) => *n += 1,
            None => drop(m.insert((uuid.to_string(), shard), 1)),
        }
    }

    /// Asks another node for its part of a search, which may take `time`.
    #[allow(clippy::result_large_err)]
    fn ask_part(&self, addr: &str, path: &str, text: String, time: Duration) -> Result<ureq::Response, ureq::Error> {
        let run = self.runs_at(addr);
        let goes_on = || self.still_runs(addr, &run) && !self.stop.load(Ordering::Relaxed);
        let r = for_run(self.req(addr, path).timeout(time), &run);
        let r = self.ask_while(addr, r, move |r| r.send_string(&text).map_err(Box::new), &goes_on);
        r.map_err(|e| *e)
    }

    /// [`Self::ask_part`] with an answer in JSON.
    fn post_part(&self, addr: &str, path: &str, body: &J, time: Duration) -> EsResult<J> {
        answer_of(addr, self.ask_part(addr, path, body.to_string(), time))
    }

    fn post_bin<T: Serialize>(&self, addr: &str, path: &str, body: &T) -> EsResult<Vec<u8>> {
        let text = crate::api::guarded_reading(|| serde_json::to_string(body).map_err(err500))?;
        match self.ask_part(addr, path, text, search_time(None)) {
            Ok(r) => bytes_of(r),
            Err(ureq::Error::Status(MISDIRECTED, _)) => Err(another_node(addr)),
            Err(ureq::Error::Status(code, resp)) => {
                let v: J = crate::util::read_deep(resp.into_string().unwrap_or_default().as_bytes()).unwrap_or(J::Null);
                let mut e = EsError::new(
                    code,
                    v["error"]["type"].as_str().unwrap_or("node_exception"),
                    v["error"]["reason"].as_str().unwrap_or("remote error").to_string(),
                );
                // (a shard names its index in the errors of a query)
                for k in ["index_uuid", "index"] {
                    if let Some(x) = v["error"].get(k) {
                        e.extra.push((k.into(), x.clone()));
                    }
                }
                keep_place(&mut e, &v);
                Err(e)
            }
            Err(e) => Err(EsError::new(
                503,
                "node_not_connected_exception",
                format!("[{addr}] {e}"),
            )),
        }
    }

    /// Has the masters do `cmd`. An error of the memory comes before anybody has seen it.
    pub fn propose<T: Serialize>(&self, cmd: T) -> EsResult<J> {
        let r = self.proposed(cmd);
        if r.as_ref().is_err_and(|e| e.typ == "master_not_discovered_exception") {
            *self.masterless.lock().unwrap_or_else(|p| p.into_inner()) = Some(Instant::now());
        }
        r
    }

    /// The turn of a request that changes the templates. It waits no longer than it would for a master, and not at all once
    /// there is none for those before it.
    pub(crate) fn templates_turn(&self) -> EsResult<rdb_common::sync::Taken<'_>> {
        let (began, end) = (Instant::now(), crate::raft::master_by(MASTER_TIMEOUT));
        self.templates_turn.wait_while(|| {
            crate::util::in_time();
            let masterless = *self.masterless.lock().unwrap_or_else(|p| p.into_inner());
            if masterless.is_some_and(|t| t >= began) || rdb_common::holders::is_over() {
                return Err(crate::raft::no_master());
            }
            if Instant::now() < end {
                return Ok(());
            }
            Err(match self.raft.as_ref().is_some_and(|r| r.leader().is_none()) {
                true => crate::raft::no_master(),
                false => too_late(),
            })
        })
    }

    fn proposed<T: Serialize>(&self, cmd: T) -> EsResult<J> {
        let cmd: Arc<serde_json::value::RawValue> = crate::api::guarded_reading(move || {
            let text = serde_json::value::to_raw_value(&cmd).map_err(err500)?;
            drop(cmd);
            Ok(text.into())
        })?;
        crate::raft::check_size(&cmd)?;
        crate::memgov::commit();
        let r = match &self.raft {
            Some(r) => r.propose(cmd)?,
            None => {
                let mut last = None;
                let mut out = None;
                let again = may_come_twice(&cmd);
                // (a master without a leader looks for one for a while before it answers)
                let end = crate::raft::master_by(MASTER_TIMEOUT);
                while last.is_none() || Instant::now() < end && !rdb_common::holders::is_over() {
                    // (the one that answered last comes first: another may be silent)
                    static ANSWERED: rdb_common::sync::atomic::AtomicUsize =
                        rdb_common::sync::atomic::AtomicUsize::new(0);
                    let (all, first) = (self.conf.masters.len(), ANSWERED.load(Ordering::Relaxed));
                    for at in (0..all).map(|k| (first + k) % all) {
                        let addr = &self.conf.masters[at].1;
                        // (each of them for a while, or one that knows no leader would be asked all the time)
                        let left = end
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_secs(15));
                        let r = self
                            .req(addr, "/_internal/raft/propose")
                            .set(MASTER_WAIT, &left.as_millis().to_string())
                            // (one that has not said by then what became of it has gone)
                            .timeout(left + Duration::from_secs(5))
                            .send_string(cmd.get())
                            .map_err(Box::new);
                        // (it never reached a master)
                        let unsent = matches!(&r, Err(e) if match &**e {
                            ureq::Error::Transport(t) => {
                                matches!(t.kind(), ureq::ErrorKind::ConnectionFailed | ureq::ErrorKind::Dns)
                            }
                            ureq::Error::Status(code, _) => *code == MISDIRECTED,
                        });
                        match answer_of(addr, r.map_err(|e| *e)) {
                            Ok(v) => {
                                ANSWERED.store(at, Ordering::Relaxed);
                                out = Some(v["result"].clone());
                                break;
                            }
                            // (the leader has no memory for it, or it is no command)
                            Err(e) if matches!(e.status, 400 | 429) => return Err(e),
                            // (a node that is no master, or not yet, and a master that knows no leader have kept nothing)
                            Err(e) if unsent || again || e.status < 500 || nothing_kept(&e) => last = Some(e),
                            // the outcome is unknown: it may be in the log, and what others changed since would be undone
                            Err(e) => {
                                return Err(EsError::new(
                                    503,
                                    "failed_to_commit_cluster_state_exception",
                                    format!("outcome of the cluster state update is unknown: {}", e.reason),
                                ))
                            }
                        }
                    }
                    if out.is_some() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(200));
                }
                match out {
                    Some(v) => v,
                    None => {
                        return Err(
                            last.unwrap_or_else(|| EsError::new(503, "master_not_discovered_exception", "no master"))
                        )
                    }
                }
            }
        };
        Ok(r)
    }

    /// The identifier of this run of the node.
    pub(crate) fn incarnation(&self) -> &str {
        &self.incarnation
    }

    /// The same internal request to every other live node: (node, answer).
    pub(crate) fn ask_peers(&self, path: &str, body: &J) -> Vec<(String, EsResult<J>)> {
        self.sm
            .get()
            .nodes
            .iter()
            .filter(|(id, n)| n.alive && **id != self.conf.id)
            .map(|(id, n)| (id.clone(), self.post(&n.addr, path, body)))
            .collect()
    }

    /// Propose and wait until the local catalog applies the result.
    pub fn propose_sync<T: Serialize>(&self, cmd: T) -> EsResult<J> {
        let r = self.propose(cmd)?;
        self.catch_up();
        Ok(r)
    }

    /// Whether the catalog of this node is that of the state it has.
    pub(crate) fn is_up_to_date(&self) -> bool {
        self.applied.load(Ordering::SeqCst) >= self.sm.version()
    }

    /// Whether [`Node::wait_joined`] would return at once.
    pub(crate) fn has_joined(&self) -> bool {
        self.joined.load(Ordering::Acquire) || self.wait_joined_for(Duration::ZERO).is_ok()
    }

    /// Returns once this node has, for the first time since its start, all that the cluster had decided: the state on its
    /// disk is that of before, and until its catalog is made an index that exists is none it knows. (Elasticsearch opens
    /// its port only then.) From there on it answers with what it knows, also when it loses the others.
    pub(crate) fn wait_joined(&self) -> EsResult<()> {
        self.wait_joined_for(Duration::from_secs(30))
    }

    fn wait_joined_for(&self, time: Duration) -> EsResult<()> {
        if self.joined.load(Ordering::Acquire) {
            return Ok(());
        }
        let end = Instant::now() + time;
        // the version of the state that has it all, once it is here
        let mut all = None;
        loop {
            if all.is_none() && self.raft.as_ref().is_none_or(|r| r.is_current()) {
                all = Some(self.sm.version()).filter(|v| *v > 0);
            }
            if all.is_some_and(|v| self.applied.load(Ordering::SeqCst) >= v) {
                self.joined.store(true, Ordering::Release);
                return Ok(());
            }
            let ended = self.stop.load(Ordering::Relaxed) || rdb_common::holders::is_over();
            if ended || Instant::now() >= end {
                return Err(EsError::new(
                    503,
                    "cluster_block_exception",
                    "blocked by: [SERVICE_UNAVAILABLE/1/state not recovered / initialized];",
                ));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Waits until all live nodes have applied a state no lower than the current one, for a while. Whether they have is
    /// what the answer calls `acknowledged` ([`acknowledging`]).
    pub(crate) fn catch_up(&self) -> bool {
        let all = self.all_caught_up();
        if !all {
            LATE.set(true);
        }
        all
    }

    fn all_caught_up(&self) -> bool {
        let target = self.remote_version();
        let end = Instant::now() + Duration::from_secs(10);
        while self.applied.load(Ordering::SeqCst) < target {
            if Instant::now() >= end {
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let nodes: Vec<String> = self
            .sm
            .get()
            .nodes
            .values()
            .filter(|n| n.alive)
            .map(|n| n.addr.clone())
            .collect();
        for addr in nodes {
            loop {
                if Instant::now() >= end {
                    return false;
                }
                let v = self
                    .internal_get(&addr, "/_internal/state/applied")
                    .timeout(Duration::from_secs(1))
                    .call()
                    .ok()
                    .and_then(|r| r.into_string().ok())
                    .and_then(|s| s.trim().parse::<u64>().ok());
                match v {
                    Some(v) if v >= target => break,
                    None => break, // node unavailable — the leader will remove it
                    _ => std::thread::sleep(Duration::from_millis(10)),
                }
            }
        }
        true
    }

    /// Waits until this node has the state the masters have: the next change is made from it.
    pub(crate) fn hears_of_it(&self) {
        let target = self.remote_version();
        let end = Instant::now() + Duration::from_secs(10);
        while self.sm.version() < target && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Whether every master runs a version that knows the commands of `form` ([`STATE_FORM`]): a master that does not
    /// would leave them out, and its state would differ from that of the others. One that does not answer is taken for
    /// one of form 1: the commands before that put whole tables in the place of what others changed, those before form 2
    /// do the same in more steps.
    pub(crate) fn masters_know(&self, form: u64) -> bool {
        if self.all_know.load(Ordering::Relaxed) {
            return true;
        }
        let mut asked = self.asked_know.lock().unwrap_or_else(|p| p.into_inner());
        // (the join loop asks again: nobody waits for those that are away)
        let least = match *asked {
            Some((_, least)) => least,
            None => {
                let least = self.ask_masters();
                *asked = Some((Instant::now(), least));
                least
            }
        };
        least >= form
    }

    /// [`Node::masters_know`] for a request that would be refused otherwise: a master that is away is of the version it
    /// had when it joined last, and one that was away a moment ago is asked anew.
    pub(crate) fn masters_will_know(&self, form: u64) -> bool {
        if self.masters_know(form) {
            return true;
        }
        let s = self.sm.get();
        let joined = |id: &String| s.nodes.get(id).map_or(0, |n| n.form);
        let know = |(id, addr): &(String, String)| self.form_of(addr).unwrap_or_else(|| joined(id)) >= form;
        self.conf.masters.iter().all(know)
    }

    /// Asks the masters from time to time what they know, until all know all of it ([`Node::masters_know`]).
    fn ask_again(&self) {
        const AGAIN: Duration = Duration::from_secs(2);
        let last = *self.asked_know.lock().unwrap_or_else(|p| p.into_inner());
        if self.all_know.load(Ordering::Relaxed) || last.is_none_or(|(t, _)| t.elapsed() < AGAIN) {
            return;
        }
        let least = self.ask_masters();
        *self.asked_know.lock().unwrap_or_else(|p| p.into_inner()) = Some((Instant::now(), least));
    }

    /// What a master says it knows; `None`: it is away.
    fn form_of(&self, addr: &str) -> Option<u64> {
        let form = self
            .internal_get(addr, "/_internal/state/form")
            .timeout(Duration::from_secs(2))
            .call();
        match form.map(|r| r.into_string()) {
            Ok(Ok(t)) => Some(t.trim().parse().unwrap_or(0)),
            Err(ureq::Error::Status(MISDIRECTED, _)) => None,
            // (it does not know the path. 5xx: it starts, or stops)
            Err(ureq::Error::Status(400..=499, _)) => Some(0),
            Ok(Err(_)) | Err(_) => None,
        }
    }

    fn ask_masters(&self) -> u64 {
        let all = self.conf.masters.iter();
        let answers: Vec<(&String, Option<u64>)> = all.map(|(_, a)| (a, self.form_of(a))).collect();
        let (away, least) = {
            let mut said = self.said_know.lock().unwrap_or_else(|p| p.into_inner());
            least_form(&answers, &mut said)
        };
        self.all_know.store(!away && least >= STATE_FORM, Ordering::Relaxed);
        least
    }

    /// Whether the cluster may have these indices too, all of them, in the place of those named.
    pub(crate) fn has_room<'a>(&self, new: impl Iterator<Item = (&'a IndexMeta, Option<&'a str>)>) -> EsResult<()> {
        let s = self.sm.get();
        let (mut add, mut goes) = (0u64, 0u64);
        for (m, old) in new {
            add = add.saturating_add(copies_of(m));
            goes += old.and_then(|o| s.indices.get(o)).map_or(0, |i| copies_of(i));
        }
        match over_shard_limit(&s, add, goes, self.masters_know(6)) {
            Some(reason) => Err(shard_limit_error(&reason)),
            None => Ok(()),
        }
    }

    /// Refuses `what` while a node may be there that does not know of it.
    pub(crate) fn none_older(&self, what: &str) -> EsResult<()> {
        self.none_below(CLOSING, what)
    }

    /// The same, for what the nodes of `form` know.
    pub(crate) fn none_below(&self, form: u64, what: &str) -> EsResult<()> {
        let old = self.without(form);
        if old.is_empty() && self.masters_know(form) {
            return Ok(());
        }
        Err(EsError::unsupported(format!(
            "{what} while nodes that are of an older version, or masters that are away and may be, belong to the cluster {old:?}"
        )))
    }

    /// The nodes that may be of a version before `least`. One that does not know what a closed index is, or a view, would
    /// answer from it and write to it as before. A data node that is away and comes back as it was gets no copy of a
    /// closed index ([`allocate`]), and the others tell it nothing of one ([`Node::open_by_uuid`]); a master may lead, and
    /// would not know that.
    fn without(&self, least: u64) -> Vec<String> {
        let nodes = self.sm.get();
        let others = nodes
            .nodes
            .iter()
            .filter(|(id, n)| n.form < least && **id != self.conf.id && (n.alive || n.master));
        let knows = |addr: &str| {
            let form = self
                .internal_get(addr, "/_internal/state/form")
                .timeout(Duration::from_secs(2))
                .call();
            let form = form.ok().and_then(|r| r.into_string().ok());
            form.and_then(|t| t.trim().parse::<u64>().ok())
                .is_some_and(|f| f >= least)
        };
        others
            // (a master of an older version leaves out what the node told of itself)
            .filter(|(_, n)| !n.alive || !knows(&n.addr))
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Highest state version among masters (the leader knows the last committed one).
    fn remote_version(&self) -> u64 {
        let ask = |addr: &str| -> Option<u64> {
            let r = self.internal_get(addr, "/_internal/state/version");
            let v = r.timeout(Duration::from_secs(2)).call().ok()?;
            v.into_string().ok()?.trim().parse().ok()
        };
        // (one that is known to be gone is waited for only where no other answers)
        let s = self.sm.get();
        let is_gone = |id: &str| s.nodes.get(id).is_some_and(|x| !x.alive);
        let (gone, there): (Vec<_>, Vec<_>) = self.conf.masters.iter().partition(|m| is_gone(&m.0));
        let best = |of: Vec<&(String, String)>| of.into_iter().filter_map(|m| ask(&m.1)).max();
        best(there).or_else(|| best(gone)).unwrap_or(0).max(s.version)
    }

    // ------------------------------------------------------------ background loops

    /// The leader chooses the primary of the kv modules (on whatever node the leader is).
    fn kv_elect_loop(self: Arc<Self>) {
        crate::kvglue::elect(self)
    }

    fn join_loop(self: Arc<Self>) {
        while !self.stop.load(Ordering::Relaxed) {
            let info = NodeInfo {
                incarnation: self.incarnation.clone(),
                addr: self.conf.addr.clone(),
                zone: self.conf.zone.clone(),
                master: self.conf.master,
                data: self.conf.data,
                alive: true,
                draining: false,
                kv: self.kv_addr.get().cloned().unwrap_or_default(),
                memory: crate::memgov::GOV.ceiling() as u64,
                form: STATE_FORM,
            };
            self.ask_again();
            let s = self.sm.get();
            let ok = s.nodes.get(&self.conf.id).is_some_and(|n| {
                n.alive
                    && n.incarnation == self.incarnation
                    && n.addr == self.conf.addr
                    && n.kv == info.kv
                    // (masters before form 2 leave it out)
                    && (n.memory == info.memory || !self.masters_know(2))
                    && (n.form == info.form || !self.masters_know(4))
                    && (!n.draining || self.draining.load(Ordering::Relaxed))
            });
            // (a node that leaves does not join again: that would end its leaving)
            if !ok && !self.draining.load(Ordering::Relaxed) {
                let _ = self.propose(json!({"op": "node_join", "name": self.conf.id, "info": info}));
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    fn sync_loop(self: Arc<Self>) {
        let mut seen = 0u64;
        let mut at = 0usize;
        // the error of the last try, and when that was
        let mut failed: Option<(String, Instant)> = None;
        let mut known = Digests::new();
        // the whole state is asked for until then, not what is new in it
        let mut whole = Instant::now();
        while !self.stop.load(Ordering::Relaxed) {
            if self.raft.is_none() {
                // non-master: state from any master (long poll). The one that had news last is asked first; when it has
                // none, or does not answer, the next one is: it may be cut off from the others
                for _ in 0..self.conf.masters.len() {
                    let (_, addr) = &self.conf.masters[at % self.conf.masters.len()];
                    let have = self.sm.version();
                    let newer = if Instant::now() < whole { "" } else { "&newer=true" };
                    let path = format!("/_internal/state?since={have}&brief=true{newer}");
                    let r = crate::auth::sign(self.news.get(&crate::tls::peer_url(addr, &path)));
                    let r = meant_for(r, self.name_at(addr).as_deref(), addr).call();
                    if let Ok(r) = r.map_err(|_| ()).and_then(|r| match r.status() {
                        204 => Err(()),
                        _ => Ok(r),
                    }) {
                        // (a state there is no room for now is asked for again)
                        let newer = r.header(NEWER).is_some();
                        let state = crate::api::guarded_reading(|| {
                            let b = bytes_of(r)?;
                            if !newer {
                                let s = crate::util::read_deep::<CState>(&b).map_err(err500)?;
                                return Ok((Some(s), None));
                            }
                            Ok((None, Some(crate::util::read_deep::<Newer>(&b).map_err(err500)?)))
                        });
                        match state {
                            Ok((_, Some(newer))) => {
                                if let Some(s) = newer.onto(&self.sm.get(), &mut known) {
                                    self.sm.set(s);
                                    break;
                                }
                                // (the masters begin anew, or write an index in another way)
                                whole = Instant::now() + Duration::from_secs(60);
                                continue;
                            }
                            Ok((None, None)) => {}
                            Ok((Some(mut s), None)) => {
                                if s.version > have {
                                    share(&mut s, &self.sm.get(), &mut known);
                                    self.sm.set(s);
                                    break;
                                }
                            }
                            Err(e) => {
                                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "cluster state not read"; master = addr.as_str(), error = e.reason.as_str());
                            }
                        }
                    }
                    at += 1;
                }
            } else {
                self.sm.wait(seen + 1, Duration::from_millis(500));
            }
            let s = self.sm.get();
            // (tried again: what stood in the way may go, a full disk for one)
            let again = failed
                .as_ref()
                .is_some_and(|(_, t)| t.elapsed() >= Duration::from_secs(1));
            let again = self.again.swap(false, Ordering::SeqCst) || again;
            if s.version != seen || again {
                seen = s.version;
                match self.apply_local(&s) {
                    Ok(()) => failed = None,
                    // (the rest is applied: those who wait for this version go on)
                    Err(e) => {
                        if failed.as_ref().is_none_or(|(r, _)| *r != e.reason) {
                            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "apply state failed"; error = e.reason.as_str());
                        }
                        failed = Some((e.reason, Instant::now()));
                    }
                }
                self.applied.store(s.version, Ordering::SeqCst);
            }
            if self.raft.is_none() {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }

    fn leader_loop(self: Arc<Self>) {
        let mut misses: HashMap<String, u32> = HashMap::new();
        // those that are dead, and since when this leader knows
        let mut dead: HashMap<String, Instant> = HashMap::new();
        while !self.stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(500));
            let Some(r) = &self.raft else { return };
            let Some(_led) = r.lead() else {
                misses.clear();
                dead.clear();
                continue;
            };
            let s = self.sm.get();
            // liveness: 3 consecutive misses (~3 s) — the node is unavailable
            // (all at once: nodes that are gone must not delay the word to the others)
            let me = &*self;
            let oks: Vec<bool> = rdb_common::thread::scope(|sc| {
                let hs: Vec<_> = s
                    .nodes
                    .iter()
                    .map(|(id, n)| {
                        sc.spawn(move || {
                            if id == &me.conf.id {
                                return true;
                            }
                            me.internal_get(&n.addr, "/_internal/ping")
                                .timeout(Duration::from_millis(800))
                                .call()
                                .is_ok()
                        })
                    })
                    .collect();
                hs.into_iter().map(|h| h.join().unwrap_or(false)).collect()
            });
            for ((id, n), ok) in s.nodes.iter().zip(oks) {
                let m = misses.entry(id.clone()).or_default();
                if ok {
                    *m = 0;
                    if !n.alive {
                        let _ = self.propose(json!({"op": "node_alive", "name": id, "alive": true}));
                    }
                } else {
                    *m += 1;
                    if *m >= 3 && n.alive {
                        let _ = self.propose(json!({"op": "node_alive", "name": id, "alive": false}));
                    }
                }
            }
            let s = self.sm.get();
            dead.retain(|id, _| s.nodes.get(id).is_some_and(|n| !n.alive));
            for (id, _) in s.nodes.iter().filter(|(_, n)| !n.alive) {
                dead.entry(id.clone()).or_insert_with(Instant::now);
            }
            for id in gone_for_good(&s, &dead, Instant::now()) {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "a node that coordinated only is gone for long: it is removed"; node = id);
                let _ = self.propose(json!({"op": "node_remove", "name": id}));
            }
            self.change_voters(&s);
            let changes = allocate(&s);
            for (name, _, shard, old, routing) in &changes {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "routing change";
                    index = name.as_str(), shard = *shard as u64,
                    from = format!("p={:?} r={:?} s={:?} t={}", old.primary, old.replicas, old.started, old.term).as_str(),
                    to = format!("p={:?} r={:?} s={:?} t={}", routing.primary, routing.replicas, routing.started, routing.term).as_str());
            }
            for part in routing_commands(changes, self.masters_know(2)) {
                match &part[..] {
                    [one] => drop(self.propose(one)),
                    // (many are refused where one of them is not: when there is hardly any room for the state)
                    _ if self.propose(json!({"op": "many", "cmds": part})).is_ok() => {}
                    _ => part.iter().for_each(|c| drop(self.propose(c))),
                }
            }
        }
    }

    /// Has the masters that are excluded vote no more, and the others again, one at a time.
    fn change_voters(&self, s: &CState) {
        let Some(r) = &self.raft else { return };
        let excluded = crate::voting::excluded(s, &self.conf.masters);
        if excluded.is_empty() && r.without().is_none_or(|w| w.is_empty()) || !self.masters_voted(s) {
            return;
        }
        if let Some(without) = r.next_config(&excluded) {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "the masters that vote change"; without = format!("{without:?}").as_str());
            let _ = self.propose(crate::raft::Config::new(&without));
        }
    }

    /// Whether all masters know that some of them may not vote. One that is away is of the version it had when it joined
    /// last.
    pub(crate) fn masters_voted(&self, s: &CState) -> bool {
        let known = |m: &(String, String)| s.nodes.get(&m.0).is_some_and(|n| n.form >= STATE_FORM);
        self.conf.masters.iter().all(known) || self.masters_know(STATE_FORM)
    }

    fn refresh_loop(self: Arc<Self>) {
        /// A shard that one of the threads is at.
        struct Taken<'a>(&'a Node, (String, u32));
        impl Drop for Taken<'_> {
            fn drop(&mut self) {
                let mut m = self.0.refreshed.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(e) = m.get_mut(&self.1) {
                    e.1 = false;
                }
            }
        }
        let take = |i: &Index, sh: u32, every: Duration| -> Option<Taken<'_>> {
            let key = (i.uuid.clone(), sh);
            let mut m = self.refreshed.lock().unwrap_or_else(|p| p.into_inner());
            let e = m.entry(key.clone()).or_insert_with(|| (Instant::now(), false));
            if e.1 || e.0.elapsed() < every {
                return None;
            }
            *e = (Instant::now(), true);
            Some(Taken(&self, key))
        };
        while !self.stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(200));
            // expired search contexts release their pinned segments even when no search touches the table
            if let Ok(mut c) = self.ctxs.lock() {
                c.sweep(Instant::now(), false);
            }
            let list: Vec<Arc<Index>> = self.server.cat().indices.values().cloned().collect();
            let primaries = self.local_primaries();
            for i in &list {
                let Some(here) = primaries.get(&i.uuid) else { continue };
                let iv = i.settings.read().ok().and_then(|s| s.refresh_every());
                let Some(iv) = iv else { continue };
                for &sh in here {
                    let Some(_taken) = take(i, sh, iv) else { continue };
                    // (a panic must not end the thread: nothing would become searchable any more)
                    if let Err(e) = crate::embed::unpanicked(|| self.publish(i, sh).map(|_| ())) {
                        if e.reason.starts_with("panic: ") {
                            rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Error, "the refresh of a shard failed"; index = i.name.as_str(), error = e.reason.as_str());
                        }
                    }
                }
            }
        }
    }

    /// Background merges of the primary copies of this node; the merged segments reach the replicas with the
    /// next publication of the shard.
    fn merge_loop(self: Arc<Self>) {
        if !crate::merge_policy::enabled() {
            return;
        }
        while !self.stop.load(Ordering::Relaxed) {
            let list: Vec<Arc<Index>> = self.server.cat().indices.values().cloned().collect();
            let mut merged = false;
            let primaries = self.local_primaries();
            for i in list {
                for &sh in primaries.get(&i.uuid).into_iter().flatten() {
                    if self.stop.load(Ordering::Relaxed) {
                        return;
                    }
                    let merge = || i.merge_once(sh, &|| self.is_local_primary(&i.uuid, sh));
                    match crate::embed::unpanicked(merge) {
                        Ok(m) => merged |= m,
                        Err(e) => {
                            rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Warn, "background merge failed"; index = i.name.as_str(), error = e.reason.as_str())
                        }
                    }
                }
            }
            if !merged {
                std::thread::sleep(crate::merge_policy::IDLE);
            }
        }
    }

    /// The started primaries of this node, by the uuid of their index.
    fn local_primaries(&self) -> HashMap<String, Vec<u32>> {
        let mut out: HashMap<String, Vec<u32>> = HashMap::new();
        let copies = self.copies.lock().unwrap_or_else(|p| p.into_inner());
        for ((uuid, shard), _) in copies.iter().filter(|(_, c)| c.primary && c.started) {
            out.entry(uuid.clone()).or_default().push(*shard);
        }
        out
    }

    // ------------------------------------------------------------ applying state

    /// Brings the indices and shard copies of this node to the state `s`. One index that cannot be made does not
    /// stop the others: its error is given at the end.
    fn apply_local(self: &Arc<Self>, s: &CState) -> EsResult<()> {
        let mut failed: Option<EsError> = None;
        {
            let mut cat = self.server.cat_mut();
            let mut in_place = self.in_place.lock().unwrap_or_else(|p| p.into_inner());
            let there: HashSet<&str> = s.indices.values().map(|i| i.uuid.as_str()).collect();
            in_place.retain(|uuid, _| there.contains(uuid.as_str()));
            cat.indices.retain(|n, i| {
                let stays = s.indices.get(n).is_some_and(|m| m.uuid == i.uuid) || crate::percolate::is_live(n);
                if !stays {
                    i.give_up();
                }
                stays
            });
            for (name, im) in &s.indices {
                match cat.indices.get(name) {
                    Some(i) => {
                        let cur = i.mapping().fields.len();
                        let before = in_place.get(&im.uuid);
                        // (most changes are about one index, and a master shares the others with the state before)
                        if before.is_some_and(|b| Arc::ptr_eq(&b.of, im)) && im.mapping.fields.len() == cur {
                            continue;
                        }
                        let digest = digest(&im.mapping);
                        if im.mapping.fields.len() != cur || before.is_none_or(|b| b.digest != digest) {
                            // (dimensions this node learned before the masters kept them stay)
                            let mut new = im.mapping.clone();
                            new.take_dims(&i.mapping());
                            // (the masters keep it as it was declared: what the settings make of it is made here)
                            let made = settings_for(im).and_then(|s| crate::memgov::acknowledged(|| new.resolve(&s)));
                            if let Err(e) = made {
                                failed.get_or_insert(e);
                            }
                            if let Ok(mut m) = i.mapping.write() {
                                m.replace(new);
                            }
                        }
                        let want = match settings_for(im) {
                            Ok(w) => w,
                            Err(e) => {
                                failed.get_or_insert(e);
                                continue;
                            }
                        };
                        let files_changed = i.settings.read().is_ok_and(|s| s.analysis_files != want.analysis_files);
                        if files_changed {
                            // (checked by the node that read them; the analyzers stay as they are otherwise)
                            if let Err(e) =
                                crate::memgov::acknowledged(|| i.set_analysis_files(want.analysis_files.clone()))
                            {
                                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "analyzers not reloaded"; index = name.as_str(), error = e.reason.as_str());
                            }
                        }
                        if let Ok(mut st) = i.settings.write() {
                            if st.replicas != want.replicas
                                || st.refresh_interval != want.refresh_interval
                                || st.max_result_window != want.max_result_window
                                || st.raw != want.raw
                            {
                                *st = Arc::new(want);
                            }
                        }
                        in_place.insert(im.uuid.clone(), InPlace { of: im.clone(), digest });
                    }
                    None => {
                        let made = settings_for(im).and_then(|set| {
                            let (storage, cache) = (self.server.storage.clone(), self.server.cache.clone());
                            crate::memgov::acknowledged(|| Index::new(name, set, im.mapping.clone(), storage, cache))
                        });
                        match made {
                            Ok(i) => {
                                let digest = digest(&im.mapping);
                                in_place.insert(im.uuid.clone(), InPlace { of: im.clone(), digest });
                                i.listed();
                                cat.indices.insert(name.clone(), Arc::new(i));
                            }
                            Err(e) => {
                                failed.get_or_insert(e);
                            }
                        }
                    }
                }
            }
            cat.aliases = s.aliases.clone();
            // (data streams and other cluster-wide documents are read through the catalog too)
            cat.meta = s.meta.clone();
            cat.put();
        }
        // shard copies of this node
        let me = self.conf.id.clone();
        let mut want: HashMap<(String, u32), (bool, u64, String, u64)> = HashMap::new();
        for (name, im) in &s.indices {
            for (sh, r) in im.routing.iter().enumerate() {
                let aid = r.alloc.get(&me).copied().unwrap_or(0);
                if r.primary.as_deref() == Some(me.as_str()) {
                    want.insert((im.uuid.clone(), sh as u32), (true, r.term, name.clone(), aid));
                } else if r.replicas.contains(&me) {
                    want.insert((im.uuid.clone(), sh as u32), (false, r.term, name.clone(), aid));
                }
            }
        }
        let mut start_recovery = Vec::new();
        let mut to_reset: Vec<(String, u32)> = Vec::new();
        let mut reports = Vec::new();
        {
            let mut copies = self.copies.lock().map_err(err500)?;
            // removed copies, and copies assigned again under a new allocation id (the old local data is stale)
            let gone: Vec<(String, u32)> = copies
                .iter()
                .filter(|(k, c)| want.get(*k).is_none_or(|w| w.3 != c.alloc))
                .map(|(k, _)| k.clone())
                .collect();
            for k in gone {
                copies.remove(&k);
                // (before anybody sees the copy that comes after it)
                self.unreset.lock().unwrap_or_else(|p| p.into_inner()).insert(k.clone());
                to_reset.push(k);
            }
            for (k, (primary, term, name, aid)) in want {
                match copies.get_mut(&k) {
                    Some(c) => {
                        c.primary = primary;
                        c.term = term;
                        if !c.started && !c.recovering {
                            c.recovering = true;
                            start_recovery.push((name.clone(), k.0.clone(), k.1, primary, c.alloc));
                        }
                        // the copy may have been removed and assigned again: the state says it is not started
                        let started_in_state = s
                            .indices
                            .get(&name)
                            .and_then(|im| im.routing.get(k.1 as usize))
                            .is_some_and(|r| r.is_started(&me));
                        if c.started && !started_in_state {
                            reports.push(
                                json!({"op": "shard_started", "name": name, "uuid": k.0, "shard": k.1, "node": me, "alloc": aid}),
                            );
                        }
                    }
                    None => {
                        copies.insert(
                            k.clone(),
                            Copy {
                                primary,
                                started: false,
                                term,
                                base: None,
                                recovering: true,
                                awaited: None,
                                published: 0,
                                fenced: 0,
                                alloc: aid,
                                ops: (term, 0),
                            },
                        );
                        start_recovery.push((name, k.0.clone(), k.1, primary, aid));
                    }
                }
            }
        }
        // (however it ends, and also where no thread is to be had: the next look at the state begins it again)
        struct Recovering(Arc<Node>, (String, u32), u64);
        impl Drop for Recovering {
            fn drop(&mut self) {
                if let Ok(mut c) = self.0.copies.lock() {
                    if let Some(x) = c.get_mut(&self.1).filter(|x| x.alloc == self.2) {
                        x.recovering = false;
                    }
                }
            }
        }
        // (from here on: what comes before the threads may fail, too)
        let start_recovery: Vec<_> = start_recovery
            .into_iter()
            .map(|x| (Recovering(self.clone(), (x.1.clone(), x.2), x.4), x))
            .collect();
        // (not under the lock of the copies, which every write needs: the leader may be slow to answer, or missing)
        for r in reports {
            let _ = self.propose(r);
        }
        // what is kept about the shards of indices that are gone
        let there: HashSet<&str> = s.indices.values().map(|i| i.uuid.as_str()).collect();
        if let Ok(mut m) = self.shard_locks.lock() {
            m.retain(|(u, _), _| there.contains(u.as_str()));
        }
        if let Ok(mut m) = self.names.write() {
            m.retain(|u, _| there.contains(u.as_str()));
        }
        if let Ok(mut m) = self.gc_at.lock() {
            m.retain(|(u, _), _| there.contains(u.as_str()));
        }
        if let Ok(mut m) = self.refreshed.lock() {
            m.retain(|(u, _), _| there.contains(u.as_str()));
        }
        if let Ok(mut m) = self.unreferenced.lock() {
            m.retain(|(u, _), _| there.contains(u.as_str()));
        }
        // (one that is held is somebody's still)
        for locks in [&self.install_locks, &self.ahead_locks] {
            if let Ok(mut m) = locks.lock() {
                m.retain(|(u, _), l| there.contains(u.as_str()) || Arc::strong_count(l) > 1);
            }
        }
        if let Ok(mut m) = self.ahead.lock() {
            m.retain(|(u, _), _| there.contains(u.as_str()));
        }
        if let Ok(mut m) = self.steps.lock() {
            m.retain(|(u, _), _| there.contains(u.as_str()));
        }
        if let Ok(mut m) = self.uploaded.lock() {
            m.retain(|base, _| base.split('/').next().is_some_and(|u| there.contains(u)));
        }
        // (a copy that comes in the place of one that went clears it first, in its recovery. Not here: a write may be at
        // it for long, and wait for this very state)
        to_reset.retain(|k| !start_recovery.iter().any(|(_, x)| (&x.1, x.2) == (&k.0, k.1)));
        if !to_reset.is_empty() {
            let n = self.clone();
            let work = move || {
                let mut delay = 200;
                while !to_reset.is_empty() && !n.stop.load(Ordering::Relaxed) {
                    to_reset.retain(|(uuid, shard)| n.clear_copy(uuid, *shard).is_err());
                    if !to_reset.is_empty() {
                        std::thread::sleep(Duration::from_millis(delay));
                        delay = (delay * 2).min(5000);
                    }
                }
            };
            if let Err(e) = rdb_common::thread::Builder::new().spawn(work) {
                failed.get_or_insert(err500(format!("cannot start a thread: {e}")));
            }
        }
        /// The place of one recovery among those of the process: thousands at once would take its memory and its files. The
        /// primaries have places of their own, as the replicas wait for them.
        struct Turn(usize);
        static TURNS: (Mutex<[usize; 2]>, rdb_common::sync::Condvar) =
            (Mutex::new([0, 0]), rdb_common::sync::Condvar::new());
        impl Turn {
            fn take(primary: bool) -> Turn {
                const MOST: [usize; 2] = [16, 32];
                let of = usize::from(primary);
                let n = TURNS.0.lock().unwrap_or_else(|p| p.into_inner());
                let mut n = (TURNS.1.wait_while(n, |n| n[of] >= MOST[of])).unwrap_or_else(|p| p.into_inner());
                n[of] += 1;
                Turn(of)
            }
        }
        impl Drop for Turn {
            fn drop(&mut self) {
                TURNS.0.lock().unwrap_or_else(|p| p.into_inner())[self.0] -= 1;
                TURNS.1.notify_all();
            }
        }
        for (recovering, (name, uuid, shard, primary, alloc)) in start_recovery {
            let n = self.clone();
            let work = move || {
                let _recovering = recovering;
                let mut delay = 200;
                let t_rec = Instant::now();
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "shard recovery started"; index = name.as_str(), shard = shard as u64, primary = primary);
                loop {
                    // (a panic is one more reason to try again)
                    let made = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _turn = Turn::take(primary);
                        n.recover(&name, &uuid, shard, primary, alloc)
                    }));
                    match made.unwrap_or_else(|p| Err(ended(p, "the recovery panicked"))) {
                        Ok(()) => {
                            crate::obs::count("shard_recoveries_total", &[("result", "ok")], 1);
                            crate::obs::observe("shard_recovery_seconds", &[], t_rec.elapsed());
                            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "shard recovery done"; index = name.as_str(), shard = shard as u64);
                            break;
                        }
                        Err(e) => {
                            crate::obs::count("shard_recoveries_total", &[("result", "retry")], 1);
                            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "shard recovery failed, retrying"; index = name.as_str(), shard = shard as u64, error = e.reason.as_str());
                            if !n.allocated(&uuid, shard, alloc) || n.stop.load(Ordering::Relaxed) {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(delay));
                            delay = (delay * 2).min(5000);
                        }
                    }
                }
            };
            if let Err(e) = rdb_common::thread::Builder::new().spawn(work) {
                failed.get_or_insert(err500(format!("cannot start a thread: {e}")));
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Clears what is left here of a copy that was taken away: it would become a part of the next one.
    fn clear_copy(&self, uuid: &str, shard: u32) -> EsResult<()> {
        let key = (uuid.to_string(), shard);
        let waits = || self.unreset.lock().is_ok_and(|u| u.contains(&key));
        if !waits() {
            return Ok(());
        }
        // (a write that runs ends first, the next one sees that the copy is gone; and so does a recovery of it)
        let lock = self.shard_lock(uuid, shard);
        let _g = lock.wait();
        let installs = self.install_lock(uuid, shard);
        let _i = installs.wait();
        if !waits() {
            return Ok(());
        }
        // (of an index that is gone nothing is left)
        if let Ok(i) = self.index_by_uuid(uuid) {
            crate::memgov::unstoppable(|| i.reset_shard(shard)).inspect_err(|e| {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a copy that was taken away could not be cleared"; index = i.name.as_str(), shard = shard as u64, error = e.reason.as_str());
            })?;
        }
        self.unreset.lock().map_err(err500)?.remove(&key);
        Ok(())
    }

    pub(crate) fn index_by_uuid(&self, uuid: &str) -> EsResult<Arc<Index>> {
        // (it is asked with every request of another node: the name is found at once, as long as it is that of the index)
        let known = self.names.read().ok().and_then(|n| n.get(uuid).cloned());
        let cat = self.server.cat();
        let same = |i: &&Arc<Index>| i.uuid == uuid;
        if let Some(i) = known.and_then(|name| cat.indices.get(&name)).filter(same) {
            return Ok(i.clone());
        }
        let found = cat.indices.values().find(same).cloned();
        drop(cat);
        let i = found
            .ok_or_else(|| EsError::new(404, "index_not_found_exception", format!("no such index uuid [{uuid}]")))?;
        if let Ok(mut n) = self.names.write() {
            n.insert(uuid.to_string(), i.name.clone());
        }
        Ok(i)
    }

    /// [`Node::index_by_uuid`] for who reads documents: the node that asks may be of a version without closed indices.
    fn open_by_uuid(&self, uuid: &str) -> EsResult<Arc<Index>> {
        let i = self.index_by_uuid(uuid)?;
        match i.is_closed() {
            true => Err(EsError::index_closed(&i.name, &i.uuid)),
            false => Ok(i),
        }
    }

    pub(crate) fn node_addr(&self, id: &str) -> Option<String> {
        self.sm.get().nodes.get(id).map(|n| n.addr.clone())
    }

    /// Copy recovery: (replica) ask the primary to publish a fresh manifest, download segments.
    fn recover(&self, name: &str, uuid: &str, shard: u32, primary: bool, alloc: u64) -> EsResult<()> {
        let index = self.index_by_uuid(uuid)?;
        let started = || {
            self.propose(json!({"op": "shard_started", "name": name, "uuid": uuid, "shard": shard, "node": self.conf.id, "alloc": alloc}))
        };
        // (only the masters have not heard of it: it takes writes already, and publishes)
        if self.has_started(uuid, shard) && self.allocated(uuid, shard, alloc) {
            return started().map(|_| ());
        }
        self.clear_copy(uuid, shard)?;
        // (what is here may not come from the manifest it says: it is installed again, unless a newer one comes first)
        if self.allocated(uuid, shard, alloc) {
            self.set_base(uuid, shard, None);
        }
        if !primary {
            let s = self.sm.get();
            let p = s
                .indices
                .get(name)
                .and_then(|im| im.routing.get(shard as usize))
                .and_then(|r| r.primary.clone());
            // (what was published is not all there is: the journal after it is read by a primary, which gives it to its
            // replicas. A copy without it must not pass for one that has every operation)
            let Some(p) = p else {
                return Err(EsError::new(
                    503,
                    "shard_recovery_exception",
                    format!("[{name}][{shard}] has no primary to recover from"),
                ));
            };
            let Some(addr) = s.nodes.get(&p).map(|n| n.addr.clone()) else {
                return Err(EsError::new(
                    503,
                    "shard_recovery_exception",
                    format!("[{name}][{shard}] the node of its primary [{p}] is not known"),
                ));
            };
            let v = self.applied.load(Ordering::SeqCst);
            let run = self.runs_at(&addr);
            self.post_patiently(
                &addr,
                "/_internal/shard/publish",
                &Arc::new(json!({"uuid": uuid, "shard": shard, "version": v}).to_string()),
                &|| self.allocated(uuid, shard, alloc) && self.still_runs(&addr, &run),
            )?;
        }
        if primary {
            // (before anything is read there: what a former primary writes after this it does not acknowledge)
            let s = self.sm.get();
            let r = s.indices.get(name).and_then(|im| im.routing.get(shard as usize));
            self.end_terms(uuid, shard, r.map_or(0, |r| r.term))?;
        }
        match self.latest_manifest_named(uuid, shard)? {
            Some((mname, m)) => {
                self.install_newer(&index, shard, Some(&mname), &m, Some(alloc))?;
                if primary {
                    self.replay_wal(&index, shard, m.below(), m.term.unwrap_or(0))?;
                }
            }
            None if primary && self.replay_wal(&index, shard, 0, 0)? > 0 => {}
            None => {
                let published = self
                    .sm
                    .get()
                    .indices
                    .get(name)
                    .and_then(|im| im.routing.get(shard as usize))
                    .is_some_and(|r| r.published);
                if published {
                    // the shard was published but there is no manifest: the store is unavailable or answered incompletely — do not start empty
                    return Err(EsError::new(
                        503,
                        "shard_recovery_exception",
                        format!("[{name}][{shard}] no manifest in object store for a published shard"),
                    ));
                }
            }
        }
        loop {
            {
                let mut c = self.copies.lock().map_err(err500)?;
                match c.get_mut(&(uuid.to_string(), shard)) {
                    // (the primary has published since, and did not wait for this copy)
                    Some(x) if x.alloc == alloc && x.awaited > x.base => {}
                    Some(x) if x.alloc == alloc => {
                        x.started = true;
                        break;
                    }
                    // (the copy went, and may have come again since: that one has a recovery of its own)
                    _ => return Ok(()),
                }
            }
            // (one was published: a copy without it is not what it would be taken for)
            let Some((mname, m)) = self.latest_manifest_named(uuid, shard)? else {
                return Err(EsError::new(
                    503,
                    "shard_recovery_exception",
                    format!("[{name}][{shard}] the store does not show the manifest the primary has published"),
                ));
            };
            self.install_newer(&index, shard, Some(&mname), &m, Some(alloc))?;
            if let Ok(mut c) = self.copies.lock() {
                if let Some(x) = c.get_mut(&(uuid.to_string(), shard)).filter(|x| x.awaited <= x.base) {
                    x.awaited = None;
                    continue;
                }
            }
            // (a store whose listing does not show it yet)
            std::thread::sleep(Duration::from_millis(50));
        }
        started().map(|_| ())
    }

    /// Says in the store that the terms of a shard before `term` are over. A primary that is cut off from the masters, but
    /// not from the store, does not hear that another took its place: it looks for this after each write to the store
    /// that no other copy has, before it acknowledges it ([`Self::check_term`]). So either the next primary finds the
    /// write, or it is not acknowledged.
    fn end_terms(&self, uuid: &str, shard: u32, term: u64) -> EsResult<()> {
        if term <= 1 {
            return Ok(());
        }
        let names = self.store.list(&format!("idx/{uuid}/{shard}/over/"))?;
        let last = names
            .iter()
            .filter_map(|n| n.rsplit('/').next()?.parse::<u64>().ok())
            .max();
        // (without any the shard is of an older version, whose primaries do not look)
        for t in last.map_or(term.saturating_sub(16).max(1), |l| l + 1)..term {
            self.store.put(&over(uuid, shard, t), b"over")?;
        }
        Ok(())
    }

    /// Whether what the primary of `term` has just written to the store is read by the primary after it.
    fn check_term(&self, index: &Index, shard: u32, term: u64) -> EsResult<()> {
        let stale = |why: String| {
            EsError::new(
                503,
                "shard_not_in_primary_mode_exception",
                format!(
                    "[{}][{shard}] primary term {term} on [{}]: {why}",
                    index.name, self.conf.id
                ),
            )
        };
        match self.store.head(&over(&index.uuid, shard, term)) {
            Ok(None) => Ok(()),
            Ok(Some(_)) => Err(stale("another copy took its place".into())),
            Err(e) => Err(stale(format!("it is not known whether it is over: {}", e.reason))),
        }
    }

    fn latest_manifest_named(&self, uuid: &str, shard: u32) -> EsResult<Option<(String, Manifest)>> {
        let names = self.store.list(&format!("idx/{uuid}/{shard}/manifest-"))?;
        let Some(last) = names.last() else { return Ok(None) };
        let m = crate::api::guarded_reading(|| {
            let b = self
                .store
                .get(last)?
                .ok_or_else(|| EsError::new(503, "storage_exception", format!("manifest vanished: {last}")))?;
            crate::jsonin::from_slice(&b).map_err(err500)
        })?;
        Ok(Some((last.clone(), m)))
    }

    /// The manifest the data of a copy here comes from.
    fn base_of(&self, uuid: &str, shard: u32) -> Option<String> {
        let c = self.copies.lock().unwrap_or_else(|p| p.into_inner());
        c.get(&(uuid.to_string(), shard))?.base.clone()
    }

    fn set_base(&self, uuid: &str, shard: u32, name: Option<String>) {
        if let Ok(mut c) = self.copies.lock() {
            if let Some(x) = c.get_mut(&(uuid.to_string(), shard)) {
                x.base = name;
            }
        }
    }

    fn install_lock(&self, uuid: &str, shard: u32) -> Arc<rdb_common::sync::Turn> {
        self.install_locks
            .lock()
            .map(|mut m| m.entry((uuid.to_string(), shard)).or_default().clone())
            .unwrap_or_default()
    }

    /// Whether the copy of this node is the one of the allocation `alloc`.
    fn allocated(&self, uuid: &str, shard: u32, alloc: u64) -> bool {
        self.copies
            .lock()
            .is_ok_and(|c| c.get(&(uuid.to_string(), shard)).is_some_and(|c| c.alloc == alloc))
    }

    /// The term of the copy of this node that a primary speaks to: the one of the allocation `alloc` in the state `state`,
    /// where it says so. The primary may know of a new copy before this node does, or before the one that was here is
    /// gone: it is waited for, as a copy that is said not to be here is given up, and a move to it with it.
    fn copy_here(&self, uuid: &str, shard: u32, state: u64, alloc: Option<u64>) -> Option<u64> {
        let key = (uuid.to_string(), shard);
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            // (before the copies: they follow the state)
            let s = self.sm.get();
            let here = self
                .copies
                .lock()
                .ok()
                .and_then(|c| c.get(&key).map(|c| (c.term, c.alloc)));
            if let Some((term, _)) = here.filter(|h| alloc.is_none_or(|a| a == h.1)) {
                return Some(term);
            }
            let comes = || {
                let im = s.indices.values().find(|im| im.uuid == uuid);
                let r = im.and_then(|im| im.routing.get(shard as usize));
                r.is_some_and(|r| r.has(&self.conf.id) && alloc.is_none_or(|a| a == alloc_of(r, &self.conf.id)))
            };
            if s.version >= state && !comes() || Instant::now() >= end || self.stop.load(Ordering::Relaxed) {
                return None;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Installs the manifest `name` unless the copy has that one or a newer one. `alloc`: only into the copy of that
    /// allocation.
    fn install_newer(
        &self,
        index: &Index,
        shard: u32,
        name: Option<&str>,
        m: &Manifest,
        alloc: Option<u64>,
    ) -> EsResult<()> {
        let lock = self.install_lock(&index.uuid, shard);
        let _g = lock.wait();
        if alloc.is_some_and(|a| !self.allocated(&index.uuid, shard, a)) {
            return Err(moved_away(&index.name, shard));
        }
        let base = self
            .copies
            .lock()
            .ok()
            .and_then(|c| c.get(&(index.uuid.clone(), shard)).and_then(|c| c.base.clone()));
        // (the names sort by term and generation)
        if base.as_deref().zip(name).is_some_and(|(b, n)| b >= n) {
            return Ok(());
        }
        // (the state of the cluster waits for this lock when the copy goes: the download must not go on then)
        let of = |c: &HashMap<(String, u32), Copy>| c.get(&(index.uuid.clone(), shard)).map(|c| c.alloc);
        let alloc = alloc.or_else(|| self.copies.lock().ok().and_then(|c| of(&c)));
        let there = || match alloc {
            Some(a) if !self.allocated(&index.uuid, shard, a) => Err(moved_away(&index.name, shard)),
            _ => Ok(()),
        };
        self.install_manifest(index, shard, m, &there)?;
        self.set_base(&index.uuid, shard, name.map(String::from));
        Ok(())
    }

    /// Downloads those files of a segment that are not here.
    fn download(
        &self,
        index: &Index,
        shard: u32,
        base: &str,
        files: &[(String, u64, u32)],
        there: &dyn Fn() -> EsResult<()>,
    ) -> EsResult<()> {
        let st = index.storage();
        for (ext, size, crc) in files {
            let path = format!("{base}.{ext}");
            if st.size(&path).ok() == Some(*size) {
                continue;
            }
            // as a stream into a local file with crc checked on the fly (memory does not depend on segment size)
            let (_, r) = self
                .store
                .open(&format!("idx/{path}"))?
                .ok_or_else(|| EsError::new(503, "storage_exception", format!("missing object idx/{path}")))?;
            let mut cr = objstore::CrcReader {
                inner: r,
                hasher: crc32fast::Hasher::new(),
                len: 0,
            };
            let tmp = format!("{path}.dl");
            let mut copy = || -> EsResult<()> {
                // (it comes in large pieces: they need not be gathered)
                let mut w = st.create_small(&tmp).map_err(EsError::from)?;
                let mut buf = vec![0u8; 1 << 20];
                loop {
                    there()?;
                    let k = std::io::Read::read(&mut cr, &mut buf)
                        .map_err(|e| EsError::new(503, "storage_exception", format!("download idx/{path}: {e}")))?;
                    if k == 0 {
                        return w.finish().map(drop).map_err(EsError::from);
                    }
                    w.write_all(&buf[..k]).map_err(EsError::from)?;
                    self.step(&index.uuid, shard);
                }
            };
            if let Err(e) = copy() {
                let _ = st.delete(&tmp);
                return Err(e);
            }
            self.step(&index.uuid, shard);
            if cr.hasher.finalize() != *crc || cr.len != *size {
                let _ = st.delete(&tmp);
                rdb_common::metrics::METRICS.checksum_failures_total.inc();
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("checksum mismatch for [{path}]"),
                ));
            }
            st.rename(&tmp, &path).map_err(EsError::from)?;
        }
        Ok(())
    }

    /// A replica: the files of segments that a manifest will name soon, so that it is installed in a moment then.
    fn fetch_ahead(&self, b: AheadFiles) -> EsResult<()> {
        for (base, files) in &b.segs {
            for (ext, ..) in files {
                crate::snapshot::validate_seg_file(base, ext)?;
            }
        }
        let index = self.index_by_uuid(&b.uuid)?;
        let key = (b.uuid.clone(), b.shard);
        // (a copy that is being made finds them in the manifest)
        let alloc = self
            .copies
            .lock()
            .ok()
            .and_then(|c| c.get(&key).filter(|c| c.started && !c.primary).map(|c| c.alloc));
        let Some(alloc) = alloc else { return Ok(()) };
        let lock = self.install_lock(&b.uuid, b.shard);
        let _g = lock.wait();
        let there = || match self.allocated(&b.uuid, b.shard, alloc) {
            true => Ok(()),
            false => Err(moved_away(&index.name, b.shard)),
        };
        there()?;
        let here: HashSet<String> = index
            .shard_segments(b.shard)
            .into_iter()
            .map(|(s, _)| s.base.clone())
            .collect();
        for (base, files) in b.segs.iter().filter(|(base, _)| !here.contains(base)) {
            if let Ok(mut a) = self.ahead.lock() {
                let of = a.entry(key.clone()).or_default();
                of.insert(base.clone(), files.iter().map(|f| f.0.clone()).collect());
            }
            self.download(&index, b.shard, base, files, &there)?;
        }
        Ok(())
    }

    /// Deletes the files that came ahead ([`Node::fetch_ahead`]) of segments that `m`, installed now, does not have.
    fn drop_ahead(&self, index: &Index, shard: u32, m: &Manifest) {
        let came = self
            .ahead
            .lock()
            .ok()
            .and_then(|mut a| a.remove(&(index.uuid.clone(), shard)));
        let named: HashSet<&str> = m.segs.iter().map(|s| s.base.as_str()).collect();
        for (base, exts) in came.into_iter().flatten().filter(|(b, _)| !named.contains(b.as_str())) {
            for ext in exts {
                let _ = index.storage().delete(&format!("{base}.{ext}"));
            }
        }
    }

    /// Download missing files (with a crc32 check), open segments and swap in the shard snapshot; `there`: an error
    /// once the copy is not this node's any more.
    fn install_manifest(
        &self,
        index: &Index,
        shard: u32,
        m: &Manifest,
        there: &dyn Fn() -> EsResult<()>,
    ) -> EsResult<()> {
        // segment names become object-store and local file paths: a manifest (from a peer or read back from
        // the store) is validated before the first byte is fetched
        for f in &m.segs {
            for (ext, ..) in &f.files {
                crate::snapshot::validate_seg_file(&f.base, ext)?;
            }
        }
        let below = m.below();
        // (until they are open: the last request that reads a copy this node had before may end now)
        let _held: Vec<_> = m.segs.iter().map(|f| crate::index::hold_files(&f.base)).collect();
        let current: HashMap<u64, Arc<crate::index::Seg>> = index
            .shard_segments(shard)
            .into_iter()
            .map(|(s, _)| (s.id, s))
            .collect();
        // (noted: if this does not come to its end, the next manifest may not name them, and nobody else knows of them)
        if let Ok(mut a) = self.ahead.lock() {
            let of = a.entry((index.uuid.clone(), shard)).or_default();
            for f in m.segs.iter().filter(|f| !current.contains_key(&f.id)) {
                of.insert(f.base.clone(), f.files.iter().map(|x| x.0.clone()).collect());
            }
        }
        for f in &m.segs {
            self.download(index, shard, &f.base, &f.files, there)?;
        }
        let mut out = Vec::new();
        for f in &m.segs {
            let del = match &f.deletes {
                Some(b) => Some(roaring::RoaringBitmap::deserialize_from(&b[..]).map_err(err500)?),
                None => None,
            };
            let seg = match current.get(&f.id) {
                Some(s) => s.clone(),
                None => Arc::new(crate::api::guarded_reading(|| index.open_listed(f))?),
            };
            out.push((seg, del));
            self.step(&index.uuid, shard);
        }
        there()?;
        index.install_shared_segments(shard, out, below, below)?;
        self.drop_ahead(index, shard, m);
        let mut up = self.uploaded.lock().map_err(err500)?;
        // (the copy consists of the segments of this manifest: those before it are not asked for again)
        let of = format!("{}/{shard}/", index.uuid);
        up.retain(|base, _| !base.starts_with(&of));
        for f in &m.segs {
            up.insert(f.base.clone(), f.files.clone());
        }
        Ok(())
    }

    /// Replay journal objects with operations from the number `below` on (those the installed manifest does not have) into the shard buffer.
    /// Returns the number of operations applied. Journals of all terms are applied in (term, seq) order.
    /// `term`: that of the manifest. What a term before it has acknowledged is in it. A journal of such a term that goes on
    /// after it is of a primary that did not know that its term was over: its numbers are those of other operations now,
    /// which would lose against them.
    fn replay_wal(&self, index: &Arc<Index>, shard: u32, below: u64, term: u64) -> EsResult<usize> {
        let names = self.store.list(&format!("idx/{}/{shard}/wal/", index.uuid))?;
        let mut parsed: Vec<(u64, u64, u64, String)> = names
            .into_iter()
            .filter_map(|n| {
                let f = n.rsplit('/').next()?.strip_suffix(".bin")?.to_string();
                let mut it = f.split('-');
                let (t, lo, hi) = (
                    it.next()?.parse().ok()?,
                    it.next()?.parse().ok()?,
                    it.next()?.parse().ok()?,
                );
                Some((t, lo, hi, n))
            })
            .filter(|x| x.2 >= below && x.0 >= term)
            .collect();
        parsed.sort();
        let mut applied = 0;
        for (_, _, _, name) in parsed {
            let b = self
                .store
                .get(&name)?
                .ok_or_else(|| EsError::new(503, "storage_exception", format!("journal vanished: {name}")))?;
            let ops: Vec<ReplicaOp> = bincode::deserialize(&b).map_err(err500)?;
            for op in &ops {
                let q = op.seq_no();
                if q >= below {
                    // (there may be no other copy of it)
                    crate::memgov::acknowledged(|| index.apply_replica_op(shard, op))?;
                    applied += 1;
                }
            }
        }
        if applied > 0 {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "journal replayed";
                index = index.name.as_str(), shard = shard as u64, ops = applied as u64);
            crate::obs::count("wal_replayed_ops_total", &[("index", &index.name)], applied as u64);
        }
        Ok(applied)
    }

    /// Object-store garbage collection (at most once a minute per shard): delete segment objects that are not
    /// referenced by any retained manifest and are not in the primary's current snapshot. Snapshots keep own copies.
    fn gc_segments(&self, index: &Arc<Index>, shard: u32) {
        {
            let Ok(mut g) = self.gc_at.lock() else { return };
            let k = (index.uuid.clone(), shard);
            if g.get(&k)
                .is_some_and(|t: &Instant| t.elapsed() < Duration::from_secs(60))
            {
                // (a round that comes too early is made up for: there is something to look for)
                if let Ok(mut u) = self.unreferenced.lock() {
                    let left = u.entry(k).or_default();
                    if left.is_empty() {
                        left.insert(String::new());
                    }
                }
                return;
            }
            g.insert(k, Instant::now());
        }
        let prefix = format!("idx/{}/{shard}/", index.uuid);
        let Ok(mut names) = self.store.list(&prefix) else {
            return;
        };
        // (the pins of snapshots are written again and again: a plain listing can miss one)
        let Ok(pins) = self.store.list_replaced(&format!("{prefix}pin/")) else {
            return;
        };
        for p in pins {
            if !names.contains(&p) {
                names.push(p);
            }
        }
        let mut keep: HashSet<String> = index
            .shard_segments(shard)
            .into_iter()
            .map(|(s, _)| s.base.clone())
            .collect();
        // the operations below this number are in each of them
        let mut below = None;
        for m in names.iter().filter(|n| n.contains("/manifest-")) {
            // a manifest that cannot be read: skip this round (never delete without the full reference set)
            let Ok(Some(b)) = self.store.get(m) else { return };
            let Ok(v) = crate::jsonin::from_slice::<Manifest>(&b) else {
                return;
            };
            // (the pin of a snapshot whose node died)
            if crate::snapshot::dead_pin(m, &v) {
                let _ = self.store.delete(m);
                continue;
            }
            below = Some(below.map_or(v.below(), |b: u64| b.min(v.below())));
            keep.extend(v.segs.into_iter().map(|s| s.base));
        }
        // (nothing goes once this node is not the primary any more)
        if !self.is_local_primary(&index.uuid, shard) || !self.leads_shard(&index.name, &index.uuid, shard) {
            return;
        }
        let mut deleted = 0u64;
        // journals fully covered by every retained manifest
        if let Some(below) = below {
            for n in names.iter().filter(|n| n.contains("/wal/")) {
                let hi = n
                    .rsplit('/')
                    .next()
                    .and_then(|f| f.split('-').nth(2))
                    .and_then(|x| x.parse::<u64>().ok());
                if hi.is_some_and(|h| h < below) && self.store.delete(n).is_ok() {
                    deleted += 1;
                }
            }
        }
        let unused: HashSet<String> = names
            .iter()
            .filter(|n| n.contains("/seg-"))
            .filter(|n| {
                let rel = n.strip_prefix("idx/").unwrap_or(n);
                !keep.contains(rel.rsplit_once('.').map(|x| x.0).unwrap_or(rel))
            })
            .cloned()
            .collect();
        // (only what the last round, a minute ago or more, found unused too: a new primary uploads its segments before
        // the manifest that names them. And nothing once this node is not the primary any more)
        let before = self
            .unreferenced
            .lock()
            .map(|mut u| u.insert((index.uuid.clone(), shard), unused.clone()))
            .unwrap_or_default()
            .unwrap_or_default();
        if !self.is_local_primary(&index.uuid, shard) || !self.leads_shard(&index.name, &index.uuid, shard) {
            return;
        }
        let mut unused: Vec<&String> = unused.iter().filter(|n| before.contains(*n)).collect();
        if !unused.is_empty() {
            // (a publication may have been under way meanwhile, with segments that were merged since: none is now, and what
            // its manifest names stays. One that begins later names only segments the index has, which are not among these)
            let lock = self.shard_lock(&index.uuid, shard);
            let _held = lock.wait();
            let mut has: HashSet<String> = index
                .shard_segments(shard)
                .into_iter()
                .map(|(s, _)| s.base.clone())
                .collect();
            // (the manifests that came since the listing: a shard that is written all the time always has some)
            let Ok(now) = self.store.list(&format!("{prefix}manifest-")) else {
                return;
            };
            if self.base_of(&index.uuid, shard).is_none_or(|b| !now.contains(&b)) {
                return;
            }
            for m in now.iter().filter(|m| !names.contains(m)) {
                let read = self.store.get(m).ok().flatten();
                let Some(v) = read.and_then(|b| crate::jsonin::from_slice::<Manifest>(&b).ok()) else {
                    return;
                };
                has.extend(v.segs.into_iter().map(|s| s.base));
            }
            unused.retain(|n| {
                let rel = n.strip_prefix("idx/").unwrap_or(n);
                !has.contains(rel.rsplit_once('.').map(|x| x.0).unwrap_or(rel))
            });
        }
        for n in unused {
            let rel = n.strip_prefix("idx/").unwrap_or(n);
            let base = rel.rsplit_once('.').map(|x| x.0).unwrap_or(rel);
            if self.store.delete(n).is_ok() {
                deleted += 1;
                if let Ok(mut u) = self.uploaded.lock() {
                    u.remove(base);
                }
            }
        }
        if deleted > 0 {
            crate::obs::count("storage_gc_deleted_total", &[], deleted);
        }
    }

    /// Shard publication by the primary copy: refresh, upload of new segments, manifest, broadcast to replicas.
    pub fn publish(&self, index: &Arc<Index>, shard: u32) -> EsResult<Published> {
        // (what fails there fails here again, once the documents can be found on this node)
        let _ = self.send_ahead(index, shard);
        let lock = self.shard_lock(&index.uuid, shard);
        let held = lock.wait();
        let before = self.base_of(&index.uuid, shard);
        // (it ends where it says so, not at any allocation: a manifest that is stored is that of this copy)
        let r = crate::memgov::unstoppable(|| self.publish_held(index, shard));
        drop(held);
        // (writes do not wait for that: a store deletes one object after the other)
        if self.base_of(&index.uuid, shard) != before {
            self.clean_store(index, shard);
        } else if self.unreferenced.lock().is_ok_and(|u| {
            let left = u.get(&(index.uuid.clone(), shard));
            left.is_some_and(|l| !l.is_empty())
        }) {
            // (what was found unused goes with the second look, also when nothing is written any more)
            self.gc_segments(index, shard);
        }
        r
    }

    /// What the store needs no more after a new manifest.
    fn clean_store(&self, index: &Arc<Index>, shard: u32) {
        // old manifests: keep the last 3 (snapshots reference their own manifest copies)
        if let Ok(all) = self.store.list(&format!("idx/{}/{shard}/manifest-", index.uuid)) {
            for old in all.iter().take(all.len().saturating_sub(3)) {
                let _ = self.store.delete(old);
            }
        }
        self.gc_segments(index, shard);
    }

    /// [`Node::publish`], while the shard is held.
    /// Tells the masters that a copy is no good: the one of the allocation `alloc`, not one that the node got since.
    fn fail_copy(&self, index: &Index, shard: u32, node: &str, term: u64, alloc: u64) -> EsResult<J> {
        let mut c = json!({"op": "shard_failed", "name": index.name, "uuid": index.uuid, "shard": shard, "node": node, "term": term});
        if self.masters_know(6) {
            c["alloc"] = alloc.into();
        }
        self.propose(c)
    }

    fn publish_held(&self, index: &Arc<Index>, shard: u32) -> EsResult<Published> {
        // only a started primary copy publishes (a recovering one or a replica does not)
        if !self.is_local_primary(&index.uuid, shard) {
            return Err(EsError::new(
                503,
                "shard_not_in_primary_mode_exception",
                format!("[{}][{shard}] not a started primary on [{}]", index.name, self.conf.id),
            ));
        }
        let t_pub = Instant::now();
        index.storing(shard);
        let seq = index.refresh_shard_id(shard)?;
        let ver = index.shards[shard as usize].snapshot().version;
        let (term, published, fenced, alloc) = self
            .copies
            .lock()
            .ok()
            .and_then(|c| {
                c.get(&(index.uuid.clone(), shard))
                    .map(|c| (c.term, c.published, c.fenced, c.alloc))
            })
            .unwrap_or((0, 0, 0, 0));
        if published == ver && ver > 0 && (fenced == term || term <= 1) {
            let everywhere = self.leads_term(index, shard, term);
            return Ok(Published { seq, everywhere });
        }
        let mut files = Vec::new();
        for (seg, del) in index.shard_segments(shard) {
            let fl = self.upload(index, &seg)?;
            let deletes = match &del {
                Some(d) => {
                    let mut b = Vec::new();
                    d.serialize_into(&mut b).map_err(err500)?;
                    Some(b)
                }
                None => None,
            };
            files.push(SegFile {
                id: seg.id,
                base: seg.base.clone(),
                files: fl,
                deletes,
            });
        }
        // fencing: local data must originate from the latest manifest in the store (installed by us
        // or published by us); otherwise the copy is behind or empty — do not publish, the copy is rebuilt (ADR-0032)
        let base = self
            .copies
            .lock()
            .ok()
            .and_then(|c| c.get(&(index.uuid.clone(), shard)).and_then(|c| c.base.clone()));
        let mut last_gen = 0;
        if let Some((lname, last)) = self.latest_manifest_named(&index.uuid, shard)? {
            last_gen = last.gen.unwrap_or(0);
            let lt = last.term.unwrap_or(0);
            // a manifest of an older term (a former primary managed to publish after the role handover) does not fence:
            // the new primary was a synchronous replica and contains all operations it acknowledged
            if lt > term || (lt == term && base.as_deref() != Some(lname.as_str())) {
                if let Ok(mut c) = self.copies.lock() {
                    if let Some(x) = c.get_mut(&(index.uuid.clone(), shard)) {
                        x.started = false;
                    }
                }
                // (the state stays as it is then, and nothing would begin the recovery)
                if self.fail_copy(index, shard, &self.conf.id, term, alloc).is_err() {
                    self.again.store(true, Ordering::SeqCst);
                }
                return Err(EsError::new(409, "shard_not_in_primary_mode_exception", format!("[{}][{shard}] local copy does not descend from the latest manifest {lname} (base {base:?}, term {term}/{lt})", index.name)));
            }
        }
        // (a manifest sorts after those before it whatever the clock does)
        let gen = (util::now_ms() as u64).max(last_gen + 1);
        crate::obs::count("publishes_total", &[("index", &index.name)], 1);
        let manifest = Manifest {
            next: None,
            term: Some(term),
            gen: Some(gen),
            seq,
            segs: files,
            heartbeat_ms: None,
        };
        let name = format!("idx/{}/{shard}/manifest-{term:010}-{gen:016}.json", index.uuid);
        self.store.put(&name, &serde_json::to_vec(&manifest).map_err(err500)?)?;
        self.check_term(index, shard, term)?;
        index.stored(shard, manifest.below());
        self.set_base(&index.uuid, shard, Some(name.clone()));
        if let Ok(mut c) = self.copies.lock() {
            if let Some(x) = c.get_mut(&(index.uuid.clone(), shard)) {
                x.fenced = term;
            }
        }
        let s0 = self.sm.get();
        if let Some(im) = s0.indices.get(&index.name) {
            if im.routing.get(shard as usize).is_some_and(|r| !r.published) {
                let _ = self
                    .propose(json!({"op": "shard_published", "name": index.name, "uuid": index.uuid, "shard": shard}));
            }
        }
        // replicas apply the manifest synchronously: after the refresh response the data is visible on all copies
        // (the role may have moved on while this went to the store: this node knows no replicas then, and the new primary
        // has not made its operations visible)
        let s = self.sm.get();
        let moved = AtomicBool::new(!self.leads_term(index, shard, term));
        let route = s.indices.values().find(|m| m.uuid == index.uuid);
        if let Some(r) = route.and_then(|im| im.routing.get(shard as usize)) {
            // (one text for all of them)
            let body = serde_json::to_string(&NewManifest {
                uuid: index.uuid.as_str().into(),
                shard,
                manifest: &manifest,
                name: Some(name.as_str().into()),
                state: s.version,
                allocs: r.alloc.clone(),
            })
            .map_err(err500)?;
            let body = Arc::new(body);
            let reps: Vec<String> = r.replicas.clone();
            rdb_common::thread::scope(|sc| {
                let mut all = Vec::new();
                for rep in &reps {
                    let Some(addr) = s.nodes.get(rep).map(|n| n.addr.clone()) else {
                        continue;
                    };
                    let (body, moved) = (&body, &moved);
                    let name = index.name.clone();
                    let h = sc.spawn(move || {
                        let to = (rep.as_str(), addr.as_str());
                        let path = "/_internal/shard/apply_manifest";
                        if let Err(e) = self.hand_over(index, shard, to, term, path, body) {
                            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a copy did not take the published segments, it is made anew";
                                index = name.as_str(), shard = shard as u64, node = rep.as_str(), error = e.reason.as_str());
                            crate::obs::count(
                                "replication_failures_total",
                                &[("index", &name), ("kind", "manifest")],
                                1,
                            );
                            let heard = self.fail_copy(index, shard, rep, term, alloc_of(r, rep));
                            // (a copy that is behind and stays: the masters know a later primary, or do not answer)
                            if !heard.is_ok_and(|h| h != J::Bool(false)) {
                                moved.store(true, Ordering::SeqCst);
                            }
                        }
                    });
                    all.push(h);
                }
                // (one that ended without an answer: nobody knows whether the copy has them)
                for h in all {
                    if h.join().is_err() {
                        moved.store(true, Ordering::SeqCst);
                    }
                }
            });
        }
        let everywhere = !moved.into_inner() && self.leads_term(index, shard, term);
        // (else it is published again when it is asked for again)
        if let (true, Ok(mut c)) = (everywhere, self.copies.lock()) {
            if let Some(x) = c.get_mut(&(index.uuid.clone(), shard)) {
                x.published = ver;
            }
        }
        crate::obs::observe("publish_seconds", &[("index", &index.name)], t_pub.elapsed());
        Ok(Published { seq, everywhere })
    }

    /// The files of a segment in the object store: uploaded if they are not there, as streams with the crc32 computed on
    /// the way (memory = one buffer).
    fn upload(&self, index: &Index, seg: &crate::index::Seg) -> EsResult<Vec<(String, u64, u32)>> {
        if let Some(fl) = self.uploaded.lock().map_err(err500)?.get(&seg.base) {
            return Ok(fl.clone());
        }
        let mut fl = Vec::new();
        for ext in seg.carried_suffixes()? {
            let path = format!("{}.{ext}", seg.base);
            let size = index.storage().size(&path).map_err(EsError::from)?;
            let mut cr = objstore::CrcReader {
                inner: LocalFileReader {
                    st: index.storage().as_ref(),
                    path: path.clone(),
                    pos: 0,
                    size,
                },
                hasher: crc32fast::Hasher::new(),
                len: 0,
            };
            self.store.put_stream(&format!("idx/{path}"), &mut cr, size)?;
            if cr.len != size {
                return Err(EsError::new(
                    500,
                    "exception",
                    format!("short read of [{path}]: {} of {size}", cr.len),
                ));
            }
            fl.push((ext, size, cr.hasher.finalize()));
        }
        self.uploaded
            .lock()
            .map_err(err500)?
            .insert(seg.base.clone(), fl.clone());
        Ok(fl)
    }

    /// Whether `node` still has a replica of the shard, whose primary with this term is here.
    fn is_replica(&self, index: &Index, shard: u32, node: &str, term: u64) -> bool {
        let s = self.sm.get();
        let r = s.indices.get(&index.name).filter(|im| im.uuid == index.uuid);
        s.nodes.get(node).is_some_and(|n| n.alive)
            && r.and_then(|im| im.routing.get(shard as usize))
                .is_some_and(|r| r.term == term && r.replicas.iter().any(|x| x == node))
    }

    /// Before a publication, while writes go on: the segments of the shard (they do not change) go to the object store, and
    /// large ones from there to the replicas. What is left for the time the shard is held are those of its buffer.
    fn send_ahead(&self, index: &Arc<Index>, shard: u32) -> EsResult<()> {
        /// Files of less than this are fetched with the manifest. (Tests are to go this way, too.)
        const LARGE: u64 = if cfg!(debug_assertions) { 4 << 10 } else { 8 << 20 };
        let lock = {
            let mut m = self.ahead_locks.lock().unwrap_or_else(|p| p.into_inner());
            m.entry((index.uuid.clone(), shard)).or_default().clone()
        };
        let _g = lock.wait();
        if !self.is_local_primary(&index.uuid, shard) {
            return Ok(());
        }
        let mut segs = Vec::new();
        for (seg, _) in index.shard_segments(shard) {
            let known = self.uploaded.lock().map_err(err500)?.contains_key(&seg.base);
            if !known {
                segs.push((seg.base.clone(), self.upload(index, &seg)?));
            }
        }
        if segs.iter().flat_map(|s| &s.1).map(|f| f.1).sum::<u64>() < LARGE {
            return Ok(());
        }
        let s = self.sm.get();
        let r = s.indices.get(&index.name).filter(|im| im.uuid == index.uuid);
        let Some(r) = r.and_then(|im| im.routing.get(shard as usize)) else {
            return Ok(());
        };
        let body = serde_json::to_string(&AheadFiles {
            uuid: index.uuid.clone(),
            shard,
            segs,
        })
        .map_err(err500)?;
        let body = Arc::new(body);
        rdb_common::thread::scope(|sc| {
            for rep in r.replicas.iter().filter(|x| r.is_started(x)) {
                let Some(addr) = s.nodes.get(rep).map(|n| n.addr.clone()) else {
                    continue;
                };
                let body = &body;
                // (one that fails, or does not know the request, fetches them with the manifest)
                sc.spawn(move || {
                    let _ = self.hand_over(index, shard, (rep, &addr), r.term, "/_internal/shard/ahead", body);
                });
            }
        });
        Ok(())
    }

    /// Orders the operations of a shard and what is done with their result (it guards no data).
    fn shard_lock(&self, uuid: &str, shard: u32) -> Arc<rdb_common::sync::Turn> {
        self.shard_locks
            .lock()
            .map(|mut m| m.entry((uuid.to_string(), shard)).or_default().clone())
            .unwrap_or_default()
    }

    /// Whether the cluster state names this node as the primary of the shard.
    fn leads_shard(&self, name: &str, uuid: &str, shard: u32) -> bool {
        self.sm.get().indices.get(name).is_some_and(|im| {
            im.uuid == uuid
                && im
                    .routing
                    .get(shard as usize)
                    .is_some_and(|r| r.primary.as_deref() == Some(self.conf.id.as_str()))
        })
    }

    /// Whether the cluster state names this node as the primary of the shard with the term `term`.
    fn leads_term(&self, index: &Index, shard: u32, term: u64) -> bool {
        let s = self.sm.get();
        let im = s.indices.get(&index.name).filter(|im| im.uuid == index.uuid);
        im.and_then(|im| im.routing.get(shard as usize))
            .is_some_and(|r| r.term == term && r.primary.as_deref() == Some(self.conf.id.as_str()))
    }

    /// Has the primary of the shard, whichever node it is by then, do what `path` asks for: something that may be done
    /// twice. A role that moves on meanwhile is followed for a while.
    fn ask_primary(&self, uuid: &str, shard: u32, path: &str, body: &J) -> EsResult<J> {
        let time = crate::search::time_left().map_or(SHARD_OP_TIMEOUT, |t| t.min(SHARD_OP_TIMEOUT));
        let end = Instant::now() + time.min(PRIMARY_MOVES);
        loop {
            let s = self.sm.get();
            let Some(im) = s.indices.values().find(|im| im.uuid == uuid) else {
                let why = format!("no such index uuid [{uuid}]");
                return Err(EsError::new(404, "index_not_found_exception", why));
            };
            let primary = im.routing.get(shard as usize).and_then(|r| r.primary.as_ref());
            let r = match primary.and_then(|p| s.nodes.get(p)) {
                Some(p) => self.post_timeout(&p.addr, path, body, Some(time)),
                None => Err(EsError::new(
                    503,
                    "unavailable_shards_exception",
                    "primary shard is not allocated",
                )),
            };
            match r {
                Err(e) if Instant::now() < end && no_primary_there(&e) => std::thread::sleep(Duration::from_millis(50)),
                r => return r,
            }
        }
    }

    /// Whether this node has published a manifest of the term `term` of the shard.
    fn fenced(&self, uuid: &str, shard: u32, term: u64) -> bool {
        let copies = self.copies.lock();
        copies.is_ok_and(|c| c.get(&(uuid.to_string(), shard)).is_some_and(|c| c.fenced == term))
    }

    fn is_local_primary(&self, uuid: &str, shard: u32) -> bool {
        self.copies
            .lock()
            .map(|c| {
                c.get(&(uuid.to_string(), shard))
                    .is_some_and(|c| c.primary && c.started)
            })
            .unwrap_or(false)
    }

    pub fn ready(&self) -> bool {
        if self.sm.version() == 0 || self.applied.load(Ordering::SeqCst) < self.sm.version() {
            return false;
        }
        self.copies
            .lock()
            .map(|c| c.values().all(|c| c.started))
            .unwrap_or(false)
    }

    /// Graceful shutdown: drain the node, wait for copies to move (or a timeout), then exit.
    /// `leave` runs when the copies are gone, before the node goes from the state.
    pub fn drain(&self, timeout: Duration, leave: impl FnOnce()) {
        self.draining.store(true, Ordering::Relaxed);
        let _ = self.propose(json!({"op": "node_drain", "name": self.conf.id}));
        let end = Instant::now() + timeout;
        // (who balances the load learns of it by a check that fails: until then requests still come here)
        let told = Instant::now() + Duration::from_secs(5).min(timeout / 4);
        while Instant::now() < end {
            let s = self.sm.get();
            let holds = s
                .indices
                .values()
                .flat_map(|im| im.routing.iter())
                .any(|r| r.copies().contains(&self.conf.id));
            if !holds && Instant::now() >= told {
                break;
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        leave();
        let _ = self.propose(json!({"op": "node_remove", "name": self.conf.id}));
    }
}

pub(crate) fn settings_for(im: &IndexMeta) -> EsResult<Settings> {
    // (stored by an older version, perhaps, which refused less)
    let old = crate::mapping::as_read_before;
    let body = im.body.get("settings").unwrap_or(&J::Null);
    let parse = |v: &J| Settings::parse(v, im.uuid.clone(), im.created as u128);
    let mut s = parse(body).or_else(|_| parse(&old(body)))?;
    for u in &im.settings_updates {
        let u = u.get("settings").unwrap_or(u);
        s.update(u).or_else(|_| s.update(&old(u)))?;
    }
    s.replicas = im.replicas;
    s.routed = im.routed;
    s.analysis_version = im.analysis_version;
    s.analysis_files = im.analysis_files.clone();
    Ok(s)
}

fn moved_away(name: &str, shard: u32) -> EsError {
    EsError::new(
        503,
        "shard_recovery_exception",
        format!("[{name}][{shard}] the copy was moved away from this node"),
    )
}

// ------------------------------------------------------------------ distributed search

/// The form of the shard results on the wire, which has no names of its own (bincode): nodes of versions that differ
/// in it do not take each other's results for something else. Goes up with every change of `ShardResult` or what is in it.
const WIRE: u64 = 2;

/// Which commands of the cluster state this version knows; see [`Node::masters_know`]. 1: aliases and streams changed
/// together with an index, and changes that expect a state (1.3). 2: the limit of shards on changes of settings, new
/// fields without a column, one more index for a stream as it is by then. 3: mappings that expect the one they were made
/// of (1.3.2). 4: changes of mappings and settings that name the index by its uuid, too, changes of aliases that look
/// for an index of the name, and a new index that expects the write index of an alias (1.4). 5: changes of aliases that
/// leave an alias one index to write to, and values of `constant_keyword` that come from a document (1.6). 6: semantic
/// fields with sparse vectors, endpoints of other inference services than `openai`, a limit on the number of views,
/// tokens of service accounts and role mappings, changes of data streams together with their indices and aliases, and
/// settings and mappings of their own, `reroute`, and masters that do not vote (1.7).
const STATE_FORM: u64 = 6;

/// The form from which on a node knows what a closed index is.
const CLOSING: u64 = 4;

/// Whether the index is closed.
pub(crate) fn is_closed(im: &IndexMeta) -> bool {
    setting_of(im, crate::mapping::CLOSED) == Some(J::Bool(true))
}

/// A setting of the index as the state has it.
fn setting_of(im: &IndexMeta, key: &str) -> Option<J> {
    let mut all = im.settings_updates.iter().rev().chain([&im.body["settings"]]);
    all.find_map(|u| names_of(u).remove(key))
}

/// Whether a master is away, and the least form of all of them. One that is away is taken for one of form 1 at most
/// ([`Node::masters_know`]), and for one of form 0 if it `said` so when it answered last: it is slow, or starts again, and
/// has the log still to apply.
fn least_form(answers: &[(&String, Option<u64>)], said: &mut HashMap<String, u64>) -> (bool, u64) {
    let (mut away, mut least) = (false, STATE_FORM);
    for (addr, form) in answers {
        let form = match form {
            Some(f) => {
                said.insert(addr.to_string(), *f);
                *f
            }
            None => {
                away = true;
                said.get(*addr).map_or(1, |f| 1.min(*f))
            }
        };
        least = least.min(form);
    }
    (away, least)
}

fn other_wire(node: &str) -> EsError {
    EsError::new(
        503,
        "node_version_exception",
        format!("[{node}] has another version of the search protocol: update all data nodes"),
    )
}

struct RShard {
    /// the form of the rows for ES|QL its node has, once `ctx` is open; 0: none
    rows: u64,
    index: String,
    uuid: String,
    shard: u32,
    copies: Vec<String>,
    /// pinned context (PIT/scroll): (node, id)
    ctx: Option<(String, String)>,
}

struct Remote<'a> {
    node: &'a Node,
    shards: Vec<RShard>,
    body: J,
    params: Vec<(String, String)>,
    /// where the query phase ran: (node, snapshot token)
    used: Mutex<HashMap<usize, (String, String)>>,
    /// term statistics of all shards from the DFS phase
    dfs: Option<J>,
    /// how long the contexts it uses are kept from now on, if the request says so (ms)
    keep: Option<u64>,
}

impl Remote<'_> {
    /// The term and phrase suggestions of every shard, each asked of a node that holds a started copy.
    fn collect_suggest(&self, sg: &J) -> Vec<EsResult<J>> {
        self.of_every_shard("suggest panicked", |i| {
            let rs = &self.shards[i];
            let body = json!({"uuid": rs.uuid, "shard": rs.shard, "suggest": sg});
            let mut last = EsError::new(
                503,
                "no_shard_available_action_exception",
                format!("[{}][{}] no started copies", rs.index, rs.shard),
            );
            for n in self.order(i) {
                let res = if n == self.node.conf.id {
                    self.node.shard_suggest(&body)
                } else {
                    match self.node.node_addr(&n) {
                        Some(addr) => {
                            let time = search_time(None);
                            self.node.post_part(&addr, "/_internal/shard/suggest", &body, time)
                        }
                        None => continue,
                    }
                };
                match res {
                    Ok(v) => return Ok(v),
                    Err(e) if e.status == 400 => return Err(e),
                    Err(e) => last = e,
                }
            }
            Err(last)
        })
    }

    /// What `f` gives for each of the shards, side by side.
    fn of_every_shard<T: Send>(&self, panicked: &str, f: impl Fn(usize) -> EsResult<T> + Sync) -> Vec<EsResult<T>> {
        beside((0..self.shards.len()).collect(), panicked, f)
    }

    /// The DFS phase: each shard's term statistics for the query, summed (as Elasticsearch's
    /// `dfs_query_then_fetch` does before the query phase).
    /// `partial`: the shards that do not answer are left out, and are failures of the search itself.
    fn collect_dfs(&self, partial: bool) -> EsResult<J> {
        let results: Vec<EsResult<crate::query::DfsStats>> = self.of_every_shard("dfs panicked", |i| {
                        let rs = &self.shards[i];
                        let body = json!({"uuid": rs.uuid, "shard": rs.shard, "idx": i, "body": self.body, "params": self.params, "k": 1, "ctx": rs.ctx.as_ref().map(|c| c.1.clone())});
                        let mut last = EsError::new(
                            503,
                            "no_shard_available_action_exception",
                            format!("[{}][{}] no started copies", rs.index, rs.shard),
                        );
                        for n in self.order(i) {
                            let res = if n == self.node.conf.id {
                                self.node.shard_dfs(&body)
                            } else {
                                match self.node.node_addr(&n) {
                                    Some(addr) => self
                                        .node
                                        .post_part(&addr, "/_internal/shard/dfs", &body, search_time(None))
                                        .and_then(|v| serde_json::from_value(v).map_err(err500)),
                                    None => continue,
                                }
                            };
                            match res {
                                Ok(st) => return Ok(st),
                                Err(e) if e.status == 400 => return Err(e),
                                Err(e) => last = e,
                            }
                        }
                        Err(last)
        });
        let mut all = crate::query::DfsStats::default();
        let (mut some, mut failed) = (false, None);
        for r in results {
            match r {
                Ok(r) => {
                    some = true;
                    all.add(&r);
                }
                Err(e) if partial && e.status != 400 => failed = failed.or(Some(e)),
                Err(e) => return Err(e),
            }
        }
        if let Some(e) = failed.filter(|_| !some) {
            return Err(e);
        }
        serde_json::to_value(all).map_err(err500)
    }

    fn order(&self, i: usize) -> Vec<String> {
        let rs = &self.shards[i];
        if let Some((n, _)) = &rs.ctx {
            return vec![n.clone()];
        }
        let mut c = rs.copies.clone();
        // own copy first, the rest round-robin (load distribution)
        let k = self.node.rr.fetch_add(1, Ordering::Relaxed) as usize;
        let len = c.len();
        if len > 0 {
            c.rotate_left(k % len);
        }
        if let Some(p) = c.iter().position(|x| *x == self.node.conf.id) {
            let me = c.remove(p);
            c.insert(0, me);
        }
        c
    }
}

/// A finished search releases the snapshots its query phase pinned on each node at once, as Elasticsearch frees
/// its search contexts, instead of leaving them until they expire: under a steady load the expiring pins
/// reached the node's context limit and every search failed with too_many_scroll_contexts_exception.
impl Drop for Remote<'_> {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        let used = match self.used.get_mut() {
            Ok(u) => std::mem::take(u),
            Err(_) => return,
        };
        let mut by_node: HashMap<String, Vec<String>> = HashMap::new();
        for (_, (n, tok)) in used {
            if !tok.is_empty() {
                by_node.entry(n).or_default().push(tok);
            }
        }
        for (n, toks) in by_node {
            if n == self.node.conf.id {
                self.node.free_ctxs(&toks);
            } else if let Some(addr) = self.node.node_addr(&n) {
                let r = self.node.req(&addr, "/_internal/shard/free");
                let body = json!({"tokens": toks}).to_string();
                // off the request path, on one thread; a lost release only leaves the pins to expire
                release_later(r, body);
            }
        }
    }
}

/// Releases of search contexts on other nodes waiting for the thread that sends them.
const RELEASES_QUEUED: usize = 1024;

/// Sends a release of search contexts from one long-lived thread. With [`RELEASES_QUEUED`] waiting (a node
/// that does not answer) it is dropped and counted: the pins it would release expire anyway.
fn release_later(r: ureq::Request, body: String) {
    use rdb_common::sync::mpsc::{sync_channel, SyncSender, TrySendError};
    static TX: rdb_common::sync::OnceLock<Option<SyncSender<(ureq::Request, String)>>> =
        rdb_common::sync::OnceLock::new();
    let tx = TX.get_or_init(|| {
        let (tx, rx) = sync_channel::<(ureq::Request, String)>(RELEASES_QUEUED);
        rdb_common::thread::Builder::new()
            .name("free-ctx".into())
            .spawn(move || {
                // (a node that does not answer is not waited for by the others: its pins expire)
                let mut silent: HashMap<String, Instant> = HashMap::new();
                for (r, body) in rx {
                    let at = r.url().to_string();
                    silent.retain(|_, t| t.elapsed() < Duration::from_secs(10));
                    if silent.contains_key(&at) {
                        crate::obs::count("search_context_releases_dropped_total", &[], 1);
                        continue;
                    }
                    let sent = r.timeout(Duration::from_secs(2)).send_string(&body);
                    if matches!(sent, Err(ureq::Error::Transport(_))) {
                        silent.insert(at, Instant::now());
                    }
                }
            })
            .ok()
            .map(|_| tx)
    });
    let sent = match tx {
        Some(tx) => match tx.try_send((r, body)) {
            Ok(()) => true,
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => false,
        },
        None => false,
    };
    if !sent {
        crate::obs::count("search_context_releases_dropped_total", &[], 1);
    }
}

impl Remote<'_> {
    /// Runs a search; what all shards refuse is the error of a search.
    fn search(&self, req: &SearchReq, allow_partial: bool) -> EsResult<(J, Vec<Cand>)> {
        search::search_with(self, req, &self.node.server.pool, allow_partial).map_err(|e| {
            let first = self.shards.first().map(|s| (s.index.as_str(), s.uuid.as_str()));
            crate::api::shard_error_in(e, first)
        })
    }
}

impl ShardExec for Remote<'_> {
    fn shards(&self) -> usize {
        self.shards.len()
    }
    fn query(
        &self,
        i: usize,
        req: &SearchReq,
        _specs: &[SortSpec],
        k: usize,
        _after: Option<&Vec<SK>>,
    ) -> EsResult<ShardResult> {
        let rs = &self.shards[i];
        let mut last = EsError::new(
            503,
            "no_shard_available_action_exception",
            format!("[{}][{}] no started copies", rs.index, rs.shard),
        );
        for n in self.order(i) {
            let cursor = req
                .cursor
                .as_ref()
                .and_then(|c| bincode::serialize(c).ok())
                .map(|b| hex(&b));
            // (what the search is a part of has an end of its own)
            let left = req
                .until
                .map(|t| t.saturating_duration_since(Instant::now()).as_millis() as u64);
            let body = json!({"uuid": rs.uuid, "shard": rs.shard, "idx": i, "body": self.body, "params": self.params, "k": k, "ctx": rs.ctx.as_ref().map(|c| c.1.clone()), "cursor": cursor, "dfs": self.dfs, "wire": WIRE, "script_values": true, "keep_alive_ms": self.keep, "left_ms": left});
            let res = if n == self.node.conf.id {
                // (ended for want of memory, it is asked of the next copy)
                crate::memgov::guarded(|| self.node.shard_query(&body))
            } else {
                match self.node.node_addr(&n) {
                    Some(addr) => self
                        .node
                        .post_bin(&addr, "/_internal/shard/query", &body)
                        .and_then(|b| match b.strip_prefix(&WIRE.to_le_bytes()) {
                            Some(b) => bincode::deserialize::<(ShardResult, String)>(b).map_err(err500),
                            None => Err(other_wire(&n)),
                        }),
                    None => Err(EsError::new(
                        503,
                        "node_not_connected_exception",
                        format!("node [{n}] left"),
                    )),
                }
            };
            match res {
                Ok((mut r, tok)) => {
                    self.used.lock().map_err(err500)?.insert(i, (n, tok));
                    if let (Some(a), Some(spec)) = (r.aggs.as_mut(), req.aggs.as_ref()) {
                        a.attach_defs(spec)?;
                    }
                    return Ok(r);
                }
                Err(e) if e.status == 400 => return Err(e),
                Err(e) => last = e,
            }
        }
        Err(last)
    }
    fn fetch(&self, page: &[Cand], req: &SearchReq, _specs: &[SortSpec]) -> EsResult<Vec<J>> {
        let used = self.used.lock().map_err(err500)?.clone();
        let mut by_shard: BTreeMap<usize, Vec<(usize, &Cand)>> = BTreeMap::new();
        for (pos, c) in page.iter().enumerate() {
            by_shard.entry(c.shard_idx).or_default().push((pos, c));
        }
        struct Part<'c> {
            node: String,
            body: J,
            cs: Vec<(usize, &'c Cand)>,
        }
        let mut parts = Vec::with_capacity(by_shard.len());
        for (i, cs) in by_shard {
            let (node, tok) = used.get(&i).cloned().ok_or_else(|| err500("fetch without query"))?;
            let cands: Vec<Cand> = cs.iter().map(|(_, c)| (*c).clone()).collect();
            let body = json!({"token": tok, "body": self.body, "params": self.params, "cands": hex(&bincode::serialize(&cands).map_err(err500)?)});
            parts.push(Part { node, body, cs });
        }
        // (the shards of this node here, where the search runs, while the other nodes do theirs)
        let (here, there): (Vec<Part>, Vec<Part>) = parts.into_iter().partition(|p| p.node == self.node.conf.id);
        let own = || -> Vec<EsResult<Vec<J>>> { here.iter().map(|p| self.node.shard_fetch(&p.body)).collect() };
        let ask = |p: &Part| -> EsResult<Vec<J>> {
            let addr = self.node.node_addr(&p.node);
            let addr = addr.ok_or_else(|| EsError::new(503, "node_not_connected_exception", "node left"))?;
            let time = search_time(req.until);
            let found = self.node.post_part(&addr, "/_internal/shard/fetch", &p.body, time)?;
            serde_json::from_value(found).map_err(err500)
        };
        let others = || beside(there.iter().collect(), "fetch panicked", ask);
        let (own, others) = if here.is_empty() || there.is_empty() {
            (own(), others())
        } else {
            let trace = crate::obs::current();
            let others = crate::memgov::along(|| crate::obs::with_current(&trace, others));
            rdb_common::thread::scope(|sc| {
                let others = sc.spawn(others);
                (
                    own(),
                    others.join().unwrap_or_else(|p| vec![Err(ended(p, "fetch panicked"))]),
                )
            })
        };
        let mut out = vec![J::Null; page.len()];
        for (hits, p) in own.into_iter().zip(&here).chain(others.into_iter().zip(&there)) {
            for ((pos, _), h) in p.cs.iter().zip(hits?) {
                out[*pos] = h;
            }
        }
        Ok(out)
    }
    fn index_uuid(&self, i: usize) -> String {
        self.shards[i].uuid.clone()
    }
    fn of_group<'b>(&'b self, group: &J, page: &Map<String, J>, end: Option<Instant>) -> Box<dyn ShardExec + 'b> {
        let mut body = page.clone();
        // (what of the request decides which documents there are, and how they are read)
        for k in ["post_filter", "min_score", "indices_boost", "__runtime_cols"] {
            if let Some(v) = self.body.get(k) {
                body.insert(k.into(), v.clone());
            }
        }
        let all = json!({"match_all": {}});
        let query = self.body.get("query").unwrap_or(&all);
        body.insert("query".into(), json!({"bool": {"must": [query], "filter": [group]}}));
        if let Some(end) = end {
            let left = end.saturating_duration_since(Instant::now()).as_millis().max(1);
            body.insert("timeout".into(), J::String(format!("{left}ms")));
        }
        // (on the snapshots the page was found in, as long as they are held)
        let used = self.used.lock().map(|u| u.clone()).unwrap_or_default();
        let mut shards: Vec<RShard> = self.shards.iter().map(|s| s.clone_rs()).collect();
        for (i, at) in used {
            if !at.1.is_empty() {
                shards[i].ctx = Some(at);
            }
        }
        Box::new(Remote {
            node: self.node,
            shards,
            body: J::Object(body),
            params: vec![],
            used: Mutex::new(HashMap::new()),
            dfs: None,
            keep: None,
        })
    }
    fn describe(&self, i: usize) -> (String, u32, String) {
        let rs = &self.shards[i];
        (
            rs.index.clone(),
            rs.shard,
            rs.copies.first().cloned().unwrap_or_default(),
        )
    }
}

/// A shard snapshot pinned for a coordinator: the fetch phase of one search, or a scroll / point in time.
struct ShardCtx {
    index: Arc<Index>,
    shard: u32,
    snap: Arc<crate::index::ShardSnapshot>,
    expires: Instant,
    /// Every use extends the context by this much, so a scroll or PIT in active use does not expire mid-way.
    keep_alive: Duration,
    of: Holder,
    /// where the reader of ES|QL is in it
    rows: Arc<crate::esql::Parked>,
}

/// What a context was opened for.
enum Holder {
    /// a search that is running
    Search,
    PointInTime,
    Scroll(Scroll),
}

/// A scroll, as each of its contexts knows it: what `_all` closes is found by this.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Scroll {
    id: String,
    /// who opened it ([`crate::scope::caller`])
    owner: Option<String>,
}

/// Pinned shard snapshots of this data node. Bounded in number ([`util::MAX_SHARD_CONTEXTS`]) and in lifetime
/// ([`util::MAX_KEEP_ALIVE`]): a pinned snapshot keeps its segments from being deleted after merges.
struct CtxTable {
    map: HashMap<String, ShardCtx>,
    swept: Instant,
}

impl CtxTable {
    fn new() -> Self {
        CtxTable {
            map: HashMap::new(),
            swept: Instant::now(),
        }
    }

    /// Drops expired contexts. Cheap to call on every request: the full scan runs at most once a second.
    fn sweep(&mut self, now: Instant, force: bool) {
        if force || now.duration_since(self.swept) >= Duration::from_secs(1) {
            self.map.retain(|_, c| c.expires > now);
            self.swept = now;
        }
    }

    fn insert(
        &mut self,
        id: String,
        index: Arc<Index>,
        shard: u32,
        snap: Arc<crate::index::ShardSnapshot>,
        keep_alive: Duration,
        of: Holder,
    ) -> EsResult<()> {
        let now = Instant::now();
        self.sweep(now, self.map.len() >= util::MAX_SHARD_CONTEXTS / 2);
        // (scrolls and points in time take one half at most: the other is for the searches themselves, whose pins
        // live for the time of a request)
        let held = |of: &Holder| !matches!(of, Holder::Search);
        let full = self.map.len() >= util::MAX_SHARD_CONTEXTS
            || held(&of)
                && self.map.len() >= util::MAX_SHARD_CONTEXTS / 2
                && self.map.values().filter(|c| held(&c.of)).count() >= util::MAX_SHARD_CONTEXTS / 2;
        if full {
            return Err(util::too_many_contexts("search", util::MAX_SHARD_CONTEXTS));
        }
        let keep_alive = keep_alive.min(util::MAX_KEEP_ALIVE);
        self.map.insert(
            id,
            ShardCtx {
                index,
                shard,
                snap,
                expires: now + keep_alive,
                keep_alive,
                of,
                rows: Arc::default(),
            },
        );
        Ok(())
    }

    /// Closes the scrolls of `owner`; their ids.
    fn close_scrolls(&mut self, owner: Option<&str>) -> HashSet<String> {
        let now = Instant::now();
        let mut closed = HashSet::new();
        self.map.retain(|_, c| match &c.of {
            Holder::Scroll(s) if s.owner.as_deref() == owner => {
                if c.expires > now {
                    closed.insert(s.id.clone());
                }
                false
            }
            _ => true,
        });
        closed
    }

    /// The live context `id`, with its expiry pushed out by its keep-alive.
    fn touch(&mut self, id: &str, keep: Option<Duration>) -> Option<&ShardCtx> {
        let now = Instant::now();
        if self.map.get(id).is_some_and(|c| c.expires <= now) {
            self.map.remove(id);
        }
        let c = self.map.get_mut(id)?;
        // (as in Elasticsearch a request makes it longer, never shorter)
        c.keep_alive = c.keep_alive.max(keep.unwrap_or_default().min(util::MAX_KEEP_ALIVE));
        c.expires = c.expires.max(now + c.keep_alive);
        Some(c)
    }
}

/// How long the result of an applied shard bulk is remembered for retries of the same request.
const BULK_DEDUPE_TTL: Duration = Duration::from_secs(120);
/// Total bytes of the results that are remembered (that of an item takes a couple of hundred).
fn bulk_dedupe_bytes() -> usize {
    const MOST: usize = 48 << 20;
    match crate::memgov::GOV.ceiling() {
        0 => MOST,
        c => (c / 64).min(MOST),
    }
}

/// The text of the answer to a shard bulk. (As a tree it takes ten times that, and it is kept a while.)
type Answer = Arc<[u8]>;

/// One shard bulk request seen by this primary: in flight (`None`) or finished.
struct BulkSlot {
    /// `Some(Ok)` — applied, the response to repeat; `Some(Err)` — failed, the caller should send it again.
    done: Mutex<Option<Result<Answer, ()>>>,
    cv: rdb_common::sync::Condvar,
}

/// Makes shard bulks idempotent against coordinator retries. A coordinator retries a shard bulk when the
/// response is lost or late (timeout, connection reset) although the primary applied it — replaying would run
/// the operations twice (a `create` would turn into a conflict, an update would bump the version again).
/// Every shard bulk carries a request id; the primary answers a repeated id with the stored response and makes
/// a concurrent duplicate wait for the first execution instead of racing it.
#[derive(Default)]
struct BulkDedupe {
    slots: HashMap<String, Arc<BulkSlot>>,
    /// finished requests, oldest first: (id, when, bytes of the answer)
    finished: std::collections::VecDeque<(String, Instant, usize)>,
    bytes: usize,
}

impl BulkDedupe {
    fn evict(&mut self, now: Instant) {
        while let Some((_, at, n)) = self.finished.front() {
            // (the last one stays: it is the one most likely to be asked for again)
            let fits = self.bytes <= bulk_dedupe_bytes() || self.finished.len() == 1;
            if fits && now.duration_since(*at) < BULK_DEDUPE_TTL {
                break;
            }
            self.bytes -= *n;
            if let Some((id, ..)) = self.finished.pop_front() {
                self.slots.remove(&id);
            }
        }
    }
}

/// Where a script failed on the other node, and why: its answer has it beside the type and the reason.
fn keep_place(e: &mut EsError, answer: &J) {
    if e.typ != "script_exception" {
        return;
    }
    for k in ["script_stack", "script", "lang", "position", "caused_by"] {
        if let Some(x) = answer["error"].get(k) {
            e.extra.push((k.into(), x.clone()));
        }
    }
}

/// Whom a request of the internal protocol is for: name and address.
const MEANT_FOR: &str = "x-ryntar-to";
/// Which start of that node it is for.
const MEANT_FOR_RUN: &str = "x-ryntar-run";
/// The answer of a node that is not the one a request is for, which has done nothing.
pub(crate) const MISDIRECTED: u16 = 421;

/// Says in the request which node it is for. A connection stays with the node it was made to: when the addresses of nodes
/// change hands (Kubernetes gives those of pods anew after a restart), it leads to another one, which answers, too, and would be
/// asked for ever. That one refuses the request and closes the connection ([`misdirected`]), and the next one is made to
/// where the name leads then.
pub(crate) fn meant_for(r: ureq::Request, id: Option<&str>, addr: &str) -> ureq::Request {
    let plain = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic());
    match id.filter(|id| plain(id) && plain(addr)) {
        Some(id) => r.set(MEANT_FOR, &format!("{id} {addr}")),
        None => r,
    }
}

/// Says in the request which start of the node it is for. Who waits for the answer gives up once the masters see another
/// start there, and sends it again, maybe to another copy: had the later one taken it, it would be done twice.
fn for_run(r: ureq::Request, run: &Option<String>) -> ureq::Request {
    match run {
        Some(run) => r.set(MEANT_FOR_RUN, run),
        None => r,
    }
}

/// The refusal of a request that is for another start of this node.
fn of_another_run(conf: &NodeConf, mine: &str, run: &str) -> Option<EsError> {
    (run != mine).then(|| {
        EsError::new(
            MISDIRECTED,
            "node_not_connected_exception",
            format!("the request is for the node [{}] before it was started again", conf.id),
        )
    })
}

/// The refusal of a request for another node. (One that has the address the request is for, or the name, is the right one: a
/// node may be listed under an address or a name that is not its own.)
fn misdirected(conf: &NodeConf, to: &str) -> Option<EsError> {
    let (id, addr) = to.split_once(' ')?;
    (id != conf.id && addr != conf.addr).then(|| {
        EsError::new(
            MISDIRECTED,
            "node_not_connected_exception",
            format!("the request is for the node [{id}] at [{addr}], this is [{}]", conf.id),
        )
    })
}

/// The answer of another node, or why there is none.
type Asked = Result<ureq::Response, Box<ureq::Error>>;

/// What the node at `addr` answered.
fn answer_of(addr: &str, r: Result<ureq::Response, ureq::Error>) -> EsResult<J> {
    match r {
        Err(ureq::Error::Status(MISDIRECTED, _)) => Err(another_node(addr)),
        Ok(resp) => crate::util::read_deep(&bytes_of(resp)?).map_err(err500),
        Err(ureq::Error::Status(code, resp)) => {
            let v: J = crate::util::read_deep(resp.into_string().unwrap_or_default().as_bytes()).unwrap_or(J::Null);
            let mut e = EsError::new(
                code,
                v["error"]["type"].as_str().unwrap_or("node_exception"),
                v["error"]["reason"].as_str().unwrap_or("remote error").to_string(),
            );
            if code >= 500 {
                e.typ = v["error"]["type"]
                    .as_str()
                    .unwrap_or("node_not_connected_exception")
                    .into();
            }
            keep_place(&mut e, &v);
            Err(e)
        }
        Err(e) => Err(EsError::new(
            503,
            "node_not_connected_exception",
            format!("[{addr}] {e}"),
        )),
    }
}

/// The node that is to be at `addr` was not reached.
fn another_node(addr: &str) -> EsError {
    let why = format!("[{addr}] another node answered");
    EsError::new(503, "node_not_connected_exception", why)
}

/// Finishes a slot on every exit path, including a panic in the bulk: waiters are never left hanging.
struct BulkSlotGuard<'a> {
    table: &'a Mutex<BulkDedupe>,
    id: &'a str,
    slot: Arc<BulkSlot>,
    result: Option<Answer>,
}

impl Drop for BulkSlotGuard<'_> {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        let outcome = self.result.take();
        if let Ok(mut t) = self.table.lock() {
            match &outcome {
                Some(text) => {
                    t.finished.push_back((self.id.to_string(), Instant::now(), text.len()));
                    t.bytes += text.len();
                    t.evict(Instant::now());
                }
                None => {
                    t.slots.remove(self.id);
                }
            }
        }
        if let Ok(mut d) = self.slot.done.lock() {
            *d = Some(outcome.ok_or(()));
        }
        self.slot.cv.notify_all();
    }
}

/// [`shard_bulk`] executed at most once per request id (see [`BulkDedupe`]).
fn shard_bulk_once(n: &Node, b: &ShardBulk) -> EsResult<Answer> {
    let once = || Ok(serde_json::to_vec(&shard_bulk(n, b)?).map_err(err500)?.into());
    let Some(id) = b.req.as_deref() else {
        return once();
    };
    let retry_later = || {
        EsError::new(
            503,
            "shard_not_in_primary_mode_exception",
            "the first attempt of this bulk did not complete, retry",
        )
    };
    let (slot, owner) = {
        let mut t = n.bulk_dedupe.lock().map_err(err500)?;
        t.evict(Instant::now());
        match t.slots.get(id) {
            Some(s) => (s.clone(), false),
            None => {
                let s = Arc::new(BulkSlot {
                    done: Mutex::new(None),
                    cv: rdb_common::sync::Condvar::new(),
                });
                t.slots.insert(id.to_string(), s.clone());
                (s, true)
            }
        }
    };
    if !owner {
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut d = slot.done.lock().map_err(err500)?;
        loop {
            match &*d {
                Some(Ok(v)) => return Ok(v.clone()),
                Some(Err(())) => return Err(retry_later()),
                None => {}
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(retry_later());
            }
            d = slot.cv.wait_timeout(d, left).map_err(err500)?.0;
        }
    }
    let mut guard = BulkSlotGuard {
        table: &n.bulk_dedupe,
        id,
        slot,
        result: None,
    };
    let r = once();
    if let Ok(v) = &r {
        guard.result = Some(v.clone());
    }
    r
}

/// The digits of [`hex`], made as they are read.
struct Hex<'a> {
    of: &'a [u8],
    text: Vec<u8>,
    at: usize,
}

impl std::io::Read for Hex<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.at == self.text.len() {
            let (part, rest) = self.of.split_at(self.of.len().min(32 << 10));
            (self.of, self.at) = (rest, 0);
            self.text = hex(part).into_bytes();
        }
        let n = buf.len().min(self.text.len() - self.at);
        buf[..n].copy_from_slice(&self.text[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

fn hex(b: &[u8]) -> String {
    let digit = |x: u8| char::from(b"0123456789abcdef"[x as usize]);
    let mut out = String::with_capacity(2 * b.len());
    for x in b {
        out.push(digit(x >> 4));
        out.push(digit(x & 15));
    }
    out
}
fn unhex(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    (0..b.len() / 2)
        .filter_map(|i| {
            std::str::from_utf8(&b[i * 2..i * 2 + 2])
                .ok()
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        })
        .collect()
}

impl Node {
    /// Query phase on a shard of this node: snapshot (current or pinned) → shard result + snapshot token.
    pub fn shard_query(&self, b: &J) -> EsResult<(ShardResult, String)> {
        match b["left_ms"].as_u64() {
            Some(ms) => search::until(Instant::now() + Duration::from_millis(ms), || {
                self.shard_query_with(b, None)
            }),
            None => self.shard_query_with(b, None),
        }
    }

    /// The documents, size and segments of one shard copy of this node.
    pub fn shard_numbers(&self, b: &J) -> EsResult<J> {
        // (`all`: of many, `null` for those that are not here)
        if let Some(all) = b["all"].as_array() {
            let mut known: HashMap<&str, Vec<crate::admin::IndexNumbers>> = HashMap::new();
            let out = all.iter().map(|x| {
                let uuid = x[0].as_str().unwrap_or("");
                let of = known.entry(uuid).or_insert_with(|| {
                    let i = self.index_by_uuid(uuid);
                    i.map(|i| crate::admin::shard_numbers(&i)).unwrap_or_default()
                });
                let n = of.get(x[1].as_u64().unwrap_or(u64::MAX) as usize);
                let n = n.filter(|_| self.has_started(uuid, x[1].as_u64().unwrap_or(0) as u32));
                n.map_or(J::Null, |n| serde_json::to_value(n).unwrap_or(J::Null))
            });
            return Ok(J::Array(out.collect()));
        }
        let i = self.index_by_uuid(b["uuid"].as_str().unwrap_or(""))?;
        let sh = b["shard"].as_u64().unwrap_or(0) as usize;
        self.check_started(&i, sh as u32)?;
        let all = crate::admin::shard_numbers(&i);
        all.get(sh)
            .map(|x| serde_json::to_value(x).unwrap_or(J::Null))
            .ok_or_else(|| EsError::new(404, "shard_not_found_exception", format!("[{}][{sh}]", i.name)))
    }

    /// Statistics of a text field over one shard copy of this node (`_termvectors`).
    pub fn shard_text_stats(&self, b: &J) -> EsResult<J> {
        let i = self.open_by_uuid(b["uuid"].as_str().unwrap_or(""))?;
        let sh = b["shard"].as_u64().unwrap_or(0) as usize;
        let s = i
            .shards
            .get(sh)
            .ok_or_else(|| EsError::new(404, "shard_not_found_exception", format!("[{}][{sh}]", i.name)))?;
        self.check_started(&i, sh as u32)?;
        let path = b["field"].as_str().unwrap_or("");
        let mapping = i.mapping().clone();
        let f = mapping
            .fields
            .get(path)
            .ok_or_else(|| EsError::illegal(format!("no field [{path}]")))?;
        let terms: Vec<String> = serde_json::from_value(b["terms"].clone()).unwrap_or_default();
        let (fs, ts) = (
            b["field_stats"].as_bool().unwrap_or(true),
            b["term_stats"].as_bool().unwrap_or(false),
        );
        let (totals, per) = crate::docapi::text_stats(&i, std::iter::once(s), f, &terms, fs, ts)?;
        Ok(json!({"totals": [totals.0, totals.1, totals.2], "terms": per}))
    }

    /// Statistics of a text field over every shard of `idx`, each from the node of its primary.
    pub fn text_stats(
        &self,
        idx: &crate::index::Index,
        field: &str,
        terms: &[String],
        field_stats: bool,
        term_stats: bool,
    ) -> EsResult<crate::docapi::TextStats> {
        let s = self.sm.get();
        let Some(im) = s.indices.get(&idx.name) else {
            return Err(EsError::index_not_found(&idx.name));
        };
        let mut totals = (0u64, 0u64, 0u64);
        let mut per: std::collections::HashMap<String, (u64, u64)> = Default::default();
        for (sh, r) in im.routing.iter().enumerate() {
            let p = r.primary.as_deref().ok_or_else(|| {
                EsError::new(
                    503,
                    "no_shard_available_action_exception",
                    format!("[{}][{sh}]", idx.name),
                )
            })?;
            let body = json!({"uuid": idx.uuid, "shard": sh, "field": field, "terms": terms,
                              "field_stats": field_stats, "term_stats": term_stats});
            let v = if p == self.conf.id {
                self.shard_text_stats(&body)?
            } else {
                self.node_addr(p)
                    .ok_or_else(|| EsError::new(503, "node_not_connected_exception", format!("node [{p}] left")))
                    .and_then(|a| self.post(&a, "/_internal/shard/textstats", &body))?
            };
            let t = |k: usize| v["totals"][k].as_u64().unwrap_or(0);
            totals = (totals.0 + t(0), totals.1 + t(1), totals.2 + t(2));
            if let Some(m) = v["terms"].as_object() {
                for (k, x) in m {
                    let e = per.entry(k.clone()).or_default();
                    e.0 += x[0].as_u64().unwrap_or(0);
                    e.1 += x[1].as_u64().unwrap_or(0);
                }
            }
        }
        Ok((totals, per))
    }

    /// The segments of one shard copy of this node: `[{"n", "docs", "deleted", "bytes"}]`.
    pub fn shard_segments(&self, b: &J) -> EsResult<J> {
        // (`all`: of many, each its own list or error)
        if let Some(all) = b["all"].as_array() {
            let one = |x: &J| match self.shard_segments(&json!({"uuid": x[0], "shard": x[1]})) {
                Ok(segs) => json!({"segments": segs}),
                Err(e) => json!({"cause": e.cause()}),
            };
            return Ok(all.iter().map(one).collect());
        }
        let i = self.index_by_uuid(b["uuid"].as_str().unwrap_or(""))?;
        let sh = b["shard"].as_u64().unwrap_or(0) as usize;
        let s = i
            .shards
            .get(sh)
            .ok_or_else(|| EsError::new(404, "shard_not_found_exception", format!("[{}][{sh}]", i.name)))?;
        self.check_started(&i, sh as u32)?;
        Ok(J::Array(crate::admin::segment_rows(s)))
    }

    /// What this node tells of copies it has ([`about_copies`]), each its own or an error.
    fn shards_about(&self, b: &J) -> EsResult<J> {
        let what = crate::diskuse::About::named(b["what"].as_str().unwrap_or(""))?;
        let of = |x: &J| -> EsResult<J> {
            let i = self.index_by_uuid(x[0].as_str().unwrap_or(""))?;
            let sh = x[1].as_u64().unwrap_or(0) as u32;
            self.check_started(&i, sh)?;
            what.here(&i, sh)
        };
        let one = |x: &J| match of(x) {
            Ok(told) => json!({ "told": told }),
            Err(e) => json!({"cause": e.cause()}),
        };
        Ok(b["all"].as_array().into_iter().flatten().map(one).collect())
    }

    /// Whether this node has a copy of the shard that has all its documents.
    fn has_started(&self, uuid: &str, shard: u32) -> bool {
        let copies = self.copies.lock().unwrap_or_else(|p| p.into_inner());
        copies.get(&(uuid.to_string(), shard)).is_some_and(|c| c.started)
    }

    /// Refuses what would be told of a copy that is not filled yet.
    fn check_started(&self, i: &Index, shard: u32) -> EsResult<()> {
        match self.has_started(&i.uuid, shard) {
            true => Ok(()),
            false => Err(EsError::new(
                503,
                "shard_not_available_exception",
                format!("[{}][{shard}] copy not started on [{}]", i.name, self.conf.id),
            )),
        }
    }

    /// The term and phrase suggestions of one shard copy of this node.
    pub fn shard_suggest(&self, b: &J) -> EsResult<J> {
        let i = self.open_by_uuid(b["uuid"].as_str().unwrap_or(""))?;
        let sh = b["shard"].as_u64().unwrap_or(0) as u32;
        self.check_started(&i, sh)?;
        let t = crate::search::Target {
            snap: i.shards[sh as usize].snapshot(),
            shard: sh,
            index: i.clone(),
        };
        crate::suggest::run(&self.server, &i.name, &b["suggest"], None, &[], &[t])
    }

    /// The DFS phase on a shard: the query runs and the term statistics it looks up come back.
    pub fn shard_dfs(&self, b: &J) -> EsResult<crate::query::DfsStats> {
        let c = Arc::new(Mutex::new(crate::query::DfsStats::default()));
        self.shard_query_with(b, Some(c.clone()))?;
        let stats = c.lock().map_err(err500)?.clone();
        Ok(stats)
    }

    fn shard_query_with(
        &self,
        b: &J,
        collect: Option<Arc<Mutex<crate::query::DfsStats>>>,
    ) -> EsResult<(ShardResult, String)> {
        let (index, shard, snap) = match b["ctx"].as_str() {
            Some(c) => {
                let mut m = self.ctxs.lock().map_err(err500)?;
                let x = m
                    .touch(c, b["keep_alive_ms"].as_u64().map(Duration::from_millis))
                    .filter(|x| !x.index.is_closed())
                    .ok_or_else(|| {
                        EsError::new(
                            404,
                            "search_context_missing_exception",
                            format!("No search context found for id [{c}]"),
                        )
                    })?;
                (x.index.clone(), x.shard, x.snap.clone())
            }
            None => {
                let i = self.open_by_uuid(b["uuid"].as_str().unwrap_or(""))?;
                let sh = b["shard"].as_u64().unwrap_or(0) as u32;
                let started = self
                    .copies
                    .lock()
                    .map(|c| c.get(&(i.uuid.clone(), sh)).is_some_and(|c| c.started))
                    .unwrap_or(false);
                if !started {
                    return Err(EsError::new(
                        503,
                        "shard_not_available_exception",
                        format!("[{}][{sh}] copy not started on [{}]", i.name, self.conf.id),
                    ));
                }
                let sn = i.shards[sh as usize].snapshot();
                (i, sh, sn)
            }
        };
        let params: Vec<(String, String)> = serde_json::from_value(b["params"].clone()).unwrap_or_default();
        // (the node that asks has looked at it)
        let mut req = crate::eql::own(|| SearchReq::parse(&b["body"], &params))?;
        if !b["dfs"].is_null() {
            req.dfs_stats = Some(Arc::new(serde_json::from_value(b["dfs"].clone()).map_err(err500)?));
        }
        req.dfs_collect = collect;
        if let Some(c) = b["cursor"].as_str() {
            req.cursor = Some(bincode::deserialize(&unhex(c)).map_err(|_| EsError::illegal("invalid scroll cursor"))?);
        }
        let specs = search::effective_specs(&req);
        let after = req
            .search_after
            .as_ref()
            .map(|a| search::after_keys(&specs, a))
            .transpose()?;
        let t = Target {
            index: index.clone(),
            shard,
            snap: snap.clone(),
        };
        let (i, k) = (
            b["idx"].as_u64().unwrap_or(0) as usize,
            // (no shard has more rows)
            b["k"].as_u64().unwrap_or(10).min(u64::from(u32::MAX)) as usize,
        );
        let r = match self.cache_key(b, &req, &params, &t) {
            Some(base) if k == 0 => search::cached(&t, i, &base, (&req, &specs, k, after.as_ref()))?,
            _ => search::run_shard(&t, i, &req, &specs, k, after.as_ref())?,
        };
        // no hits asked (size 0, aggregations only), or the statistics alone: no fetch phase follows, nothing to pin
        if b["k"].as_u64() == Some(0) || req.dfs_collect.is_some() {
            return Ok((r, String::new()));
        }
        let tok = util::new_id();
        // the fetch phase follows within the same request: a short-lived pin of the snapshot that was searched,
        // released by the coordinator when the search is over (`free_ctxs`), or expiring after 60 s
        self.ctxs.lock().map_err(err500)?.insert(
            tok.clone(),
            index,
            shard,
            snap,
            Duration::from_secs(60),
            Holder::Search,
        )?;
        Ok((r, tok))
    }

    /// What the result of this shard is kept under in the cache of requests, with the version of the shard; `None` where it
    /// is not to be kept. The rules are those of a single node.
    fn cache_key(&self, b: &J, req: &SearchReq, params: &[(String, String)], t: &Target) -> Option<String> {
        let own = !b["ctx"].is_string() && b["cursor"].is_null() && b["dfs"].is_null() && req.dfs_collect.is_none();
        let asked = params
            .iter()
            .find(|(k, _)| k == "request_cache")
            .map(|(_, v)| v.as_str());
        let on = match asked {
            Some("true") => true,
            Some("false") => false,
            _ => t.index.settings.read().map(|s| s.request_cache).unwrap_or(true),
        };
        if !own || !on || req.knn.is_some() || req.rank.is_some() || !req.runtime.is_empty() {
            return None;
        }
        let text = b["body"].to_string();
        if crate::datemath::mentions_now(&text) || crate::datemath::leaves_to_chance(&text) {
            return None;
        }
        let term = self.copies.lock().ok()?.get(&(t.index.uuid.clone(), t.shard))?.term;
        // (a copy that went to another node and came back counts its versions anew: its segments tell)
        let segs = t
            .snap
            .segs
            .iter()
            .map(|s| s.seg.base.as_str())
            .collect::<Vec<_>>()
            .join(",");
        let names = match text.contains("_index") {
            true => t.index.names().join(","),
            false => String::new(),
        };
        let (reloads, mapped) = (t.index.analyzers.generation(), t.index.mapping.generation());
        Some(format!("{text}?{params:?}#{reloads}~{mapped}~{term}~{names}~{segs}"))
    }

    /// The next rows of a shard for ES|QL, from the snapshot of its context.
    fn shard_rows(&self, ask: &AskedRows) -> EsResult<crate::esql::Page> {
        let id = ask.ctx;
        let (index, shard, snap, rows) = {
            let mut m = self.ctxs.lock().map_err(err500)?;
            let x = m.touch(id, None).filter(|x| !x.index.is_closed()).ok_or_else(|| {
                EsError::new(
                    404,
                    "search_context_missing_exception",
                    format!("No search context found for id [{id}]"),
                )
            })?;
            (x.index.clone(), x.shard, x.snap.clone(), x.rows.clone())
        };
        let make = || crate::esql::Reader::asked(index, shard, snap, ask.asked);
        rows.page(make, (ask.after, ask.most, ask.bytes))
    }

    fn shard_rows_wire(&self, b: &J) -> EsResult<Vec<u8>> {
        let ask = AskedRows {
            ctx: b["ctx"].as_str().unwrap_or(""),
            asked: &b["asked"],
            after: b["after"].as_u64().unwrap_or(0),
            most: b["most"].as_u64().unwrap_or(1) as usize,
            // (told by a node since 1.4)
            bytes: b["bytes"].as_u64().map_or(crate::esql::PAGE_BYTES, |n| n as usize),
        };
        bincode::serialize(&self.shard_rows(&ask)?).map_err(err500)
    }

    /// Releases the fetch-phase pins of a finished search.
    fn free_ctxs(&self, toks: &[String]) {
        if let Ok(mut m) = self.ctxs.lock() {
            for t in toks {
                m.map.remove(t);
            }
        }
    }

    pub fn shard_fetch(&self, b: &J) -> EsResult<Vec<J>> {
        let tok = b["token"].as_str().unwrap_or("");
        let (index, shard, snap) = {
            let mut m = self.ctxs.lock().map_err(err500)?;
            let x = m
                .touch(tok, None)
                .ok_or_else(|| EsError::new(404, "search_context_missing_exception", "fetch context expired"))?;
            (x.index.clone(), x.shard, x.snap.clone())
        };
        let params: Vec<(String, String)> = serde_json::from_value(b["params"].clone()).unwrap_or_default();
        let req = crate::eql::own(|| SearchReq::parse(&b["body"], &params))?;
        let specs = search::effective_specs(&req);
        let mut cands: Vec<Cand> = bincode::deserialize(&unhex(b["cands"].as_str().unwrap_or(""))).map_err(err500)?;
        for c in cands.iter_mut() {
            c.shard_idx = 0;
        }
        search::fetch(&[Target { index, shard, snap }], &cands, &req, &specs)
    }

    fn open_ctx(&self, b: &J) -> EsResult<String> {
        let i = self.open_by_uuid(b["uuid"].as_str().unwrap_or(""))?;
        let sh = b["shard"].as_u64().unwrap_or(0) as u32;
        let ka = Duration::from_millis(b["keep_alive_ms"].as_u64().unwrap_or(60_000));
        let id = util::new_id();
        // (none: a point in time, or a node of 1.3.2 asks)
        let of = serde_json::from_value(b["scroll"].clone()).map_or(Holder::PointInTime, Holder::Scroll);
        let shard = i
            .shards
            .get(sh as usize)
            .ok_or_else(|| EsError::illegal(format!("[{}] has no shard [{sh}]", i.name)))?;
        // (a copy that is being made has nothing yet, or not all: another one is asked)
        let started = |n: &Node| {
            let key = (i.uuid.clone(), sh);
            n.copies.lock().is_ok_and(|c| c.get(&key).is_some_and(|c| c.started))
        };
        let sn = started(self).then(|| shard.snapshot()).filter(|_| started(self));
        let sn = sn.ok_or_else(|| {
            EsError::new(
                503,
                "shard_not_available_exception",
                format!("[{}][{sh}] copy not started on [{}]", i.name, self.conf.id),
            )
        })?;
        self.ctxs
            .lock()
            .map_err(err500)?
            .insert(id.clone(), i, sh, sn, ka, of)?;
        Ok(id)
    }

    /// Shards of the expression in ES order (index name, shard number) with started copies on live nodes.
    /// (`cat`: as in [`crate::api::Server::routed_targets`])
    fn rshards(&self, cat: &crate::index::Catalog, expr: &str, req: &Request) -> EsResult<Vec<RShard>> {
        let named = crate::scope::narrow(&self.server, "POST", "_search", Some(expr))?;
        let expr = named.as_deref().unwrap_or(expr);
        let list = cat.resolve(expr, true)?;
        let only = crate::params::shards_of_preference(req)?;
        let s = self.sm.get();
        let routes = crate::api::Server::search_routes(cat, expr, req)?;
        let mut out = Vec::new();
        for i in list {
            let Some(im) = s.indices.get(&i.name) else { continue };
            let routed = routes.shards(&i)?;
            for (sh, r) in im.routing.iter().enumerate() {
                if only.as_ref().is_some_and(|o| !o.contains(&(sh as u32))) {
                    continue;
                }
                if routed.as_ref().is_some_and(|k| !k.contains(&(sh as u32))) {
                    continue;
                }
                let copies = r
                    .copies()
                    .into_iter()
                    .filter(|c| r.is_started(c) && s.nodes.get(c).is_some_and(|n| n.alive))
                    .collect();
                out.push(RShard {
                    rows: 0,
                    index: i.name.clone(),
                    uuid: im.uuid.clone(),
                    shard: sh as u32,
                    copies,
                    ctx: None,
                });
            }
        }
        Ok(out)
    }
}

// ------------------------------------------------------------------ HTTP: internal and client routes

fn ok(v: J) -> EsResult<Response> {
    Ok(Response::json(200, util::to_json_bytes(&v)))
}

/// The body as a tree. Reading it changes nothing: it may end, whatever the request does with it then.
fn body(req: &Request) -> J {
    match crate::api::may_end(req) {
        true => crate::memgov::stoppable(|| body_whole(req)),
        false => body_whole(req),
    }
}

/// [`body`] of a request that must not be refused for the memory it takes.
fn body_whole(req: &Request) -> J {
    crate::util::read_deep(&req.body).unwrap_or(J::Null)
}

/// Cluster mode routes. `None` — handle as on a single node.
pub fn route(n: &Arc<Node>, req: &Request, parts: &[&str]) -> Option<EsResult<Response>> {
    if parts.first() == Some(&"_snapshot") {
        return crate::snapshot::route(&n.server, req, parts);
    }
    // the temporary index of a `percolate` query lives on the node that rewrites the query only (another index whose name
    // begins like that is one of the cluster)
    if parts.first().is_some_and(|p| crate::percolate::is_live(p)) {
        return None;
    }
    if parts.first() == Some(&"_internal") {
        if let Some(e) = req.header(MEANT_FOR).and_then(|to| misdirected(&n.conf, to)) {
            return Some(Err(e));
        }
        let run = req.header(MEANT_FOR_RUN);
        if let Some(e) = run.and_then(|run| of_another_run(&n.conf, &n.incarnation, run)) {
            return Some(Err(e));
        }
    }
    let m = req.method.as_str();
    let r = match (m, parts) {
        ("POST", ["_internal", "raft", what]) => {
            let raft = n.raft.as_ref()?;
            match *what {
                "vote" => ok(raft.on_vote(&body(req))),
                "prevote" => ok(raft.on_prevote(&body(req))),
                "append" => raft.append(&req.body).and_then(ok),
                "propose" => crate::api::guarded_reading(|| {
                    util::read_deep(&req.body).map_err(|e| EsError::x_content(e.to_string()))
                })
                .and_then(|cmd| {
                    let limit = req.header(MASTER_WAIT).and_then(|ms| ms.parse().ok());
                    crate::raft::patient(limit.map(Duration::from_millis), || raft.propose(cmd))
                })
                .map(|r| json!({"result": r}))
                .and_then(ok),
                _ => return None,
            }
        }
        ("GET", ["_internal", "raft", "status"]) => ok(n.raft.as_ref().map(|r| r.status()).unwrap_or(J::Null)),
        ("GET", ["_internal", "state", "version"]) => Ok(Response::text(200, n.sm.version().to_string())),
        ("GET", ["_internal", "state", "form"]) => Ok(Response::text(200, STATE_FORM.to_string())),
        ("GET", ["_internal", "state", "applied"]) => {
            Ok(Response::text(200, n.applied.load(Ordering::SeqCst).to_string()))
        }
        ("GET", ["_internal", "state"]) => {
            let since: u64 = req.param("since").and_then(|x| x.parse().ok()).unwrap_or(0);
            // (a master that knows no leader may be cut off from the others: they are asked at once)
            let brief = req.param("brief").is_some();
            let alone = || n.raft.as_ref().is_some_and(|r| r.leader().is_none());
            if !(brief && alone()) {
                n.sm.wait_open(since + 1, Duration::from_secs(2));
            }
            let state = n.sm.get();
            if brief && state.version <= since {
                return Some(Ok(Response::text(204, String::new())));
            }
            crate::api::guarded_reading(|| {
                // (asked for by nodes from 1.7 on)
                let newer = req.param("newer").and_then(|_| n.sm.changed_since(since));
                let Some(newer) = newer else {
                    return Ok(Response::json(200, serde_json::to_vec(&*state).map_err(err500)?));
                };
                let mut r = Response::json(200, serde_json::to_vec(&newer).map_err(err500)?);
                r.headers.push((NEWER.into(), "1".into()));
                Ok(r)
            })
        }
        ("GET", ["_internal", "ping"]) => ok(json!({"id": n.conf.id, "ready": n.ready()})),
        ("POST", ["_internal", "kv", what @ ("dump" | "restore")]) => {
            crate::kvglue::shard_snapshot(n, what, &body(req)).and_then(ok)
        }
        ("GET", ["_internal", "kv", "lease"]) => {
            let granted = crate::kvglue::may_lead(n, req.param("node").unwrap_or(""), req.param("history"));
            let majority = n.raft.as_ref().is_some_and(|r| r.in_step());
            ok(json!({"granted": granted, "majority": majority}))
        }
        ("GET", ["_internal", "copies"]) => {
            let c = n.copies.lock().map(|c| c.iter().map(|((u, s), x)| json!({"uuid": u, "shard": s, "primary": x.primary, "started": x.started, "term": x.term, "base": x.base, "recovering": x.recovering})).collect::<Vec<_>>()).unwrap_or_default();
            ok(J::Array(c))
        }
        ("GET", ["_internal", "ready"]) => {
            let r = n.ready() && !n.draining.load(Ordering::Relaxed);
            Ok(Response::json(
                if r { 200 } else { 503 },
                serde_json::to_vec(&json!({"ready": r})).unwrap_or_default(),
            ))
        }
        ("POST", ["_internal", "snapshot", "analyze"]) => {
            crate::snapshot::analysis::analyze_here(&n.server, &body(req)).and_then(ok)
        }
        ("POST", ["_internal", "snapshot", "verify"]) => crate::snapshot::verify_here(&body(req)).and_then(ok),
        ("POST", ["_internal", "shard", "query"]) => match reading_part(|| shard_query_wire(n, &body(req))) {
            Ok(body) => Ok(Response {
                status: 200,
                body,
                content_type: "application/octet-stream",
                headers: vec![],
                on_sent: None,
            }),
            Err(e) => Err(e),
        },
        ("GET", [_, "_ryntar", "termstats"]) => Err(EsError::unsupported(
            "[_ryntar/termstats] in a cluster: it tells of the shards of one node only",
        )),
        ("GET", ["_stats"]) => cluster_stats(n, req, None, None),
        ("GET", ["_stats", metric]) => cluster_stats(n, req, None, Some(metric)),
        ("GET", [idx, "_stats"]) if crate::util::names_indices(idx) => cluster_stats(n, req, Some(idx), None),
        ("GET", [idx, "_stats", metric]) if crate::util::names_indices(idx) => {
            cluster_stats(n, req, Some(idx), Some(metric))
        }
        ("GET", ["_internal", "node", "info"]) => ok(crate::layout::tell(&n.server, crate::layout::Ask::Info)),
        ("GET", ["_internal", "node", "dashboard"]) => ok(crate::dashboard::tell(&n.server, req)),
        ("GET", ["_internal", "node", "health"]) => ok(crate::layout::tell(&n.server, crate::layout::Ask::Health)),
        ("GET", ["_internal", "node", "stats"]) => ok(crate::layout::tell(&n.server, crate::layout::Ask::Stats)),
        ("POST", ["_internal", "shard", "numbers"]) => n.shard_numbers(&body(req)).and_then(ok),
        ("POST", ["_internal", "shard", "segments"]) => n.shard_segments(&body(req)).and_then(ok),
        ("POST", ["_internal", "shard", "about"]) => n.shards_about(&body(req)).and_then(ok),
        ("POST", ["_internal", "shard", "textstats"]) => {
            crate::pools::reading(|| n.shard_text_stats(&body(req))).and_then(ok)
        }
        ("POST", ["_internal", "shard", "suggest"]) => {
            crate::pools::reading(|| n.shard_suggest(&body(req))).and_then(ok)
        }
        ("POST", ["_internal", "shard", "dfs"]) => {
            reading_part(|| n.shard_dfs(&body(req))).and_then(|st| ok(serde_json::to_value(st).unwrap_or(J::Null)))
        }
        ("POST", ["_internal", "shard", "free"]) => {
            let toks: Vec<String> = serde_json::from_value(body(req)["tokens"].clone()).unwrap_or_default();
            n.free_ctxs(&toks);
            ok(json!({"acknowledged": true}))
        }
        ("POST", ["_internal", "shard", "fetch"]) => {
            reading_part(|| n.shard_fetch(&body(req))).and_then(|h| ok(J::Array(h)))
        }
        // (rows for ES|QL, in a form that `_internal/ctx/open` tells of)
        ("POST", ["_internal", "shard", "rows"]) => match reading_part(|| n.shard_rows_wire(&body(req))) {
            Ok(body) => Ok(Response {
                status: 200,
                body,
                content_type: "application/octet-stream",
                headers: vec![],
                on_sent: None,
            }),
            Err(e) => Err(e),
        },
        ("POST", ["_internal", "shard", "bulk"]) => crate::api::guarded_reading(|| {
            crate::util::read_deep(&req.body).map_err(|e| EsError::x_content(e.to_string()))
        })
        .and_then(|b| shard_bulk_once(n, &b))
        .map(|text| Response::json(200, text.to_vec())),
        // (the primary has done these operations: a replica that refuses them is no replica any more)
        ("POST", ["_internal", "shard", "replicate"]) => {
            sent_ops(req).and_then(|(b, ops)| replica_ops(n, &b, ops)).and_then(ok)
        }
        ("POST", ["_internal", "shard", "publish"]) => {
            let b = body(req);
            // a recovering replica passes the state version in which it was assigned: the primary copy
            // must apply it before publishing, otherwise subsequent _bulk requests will not send it the journal (ADR-0032)
            if let Some(v) = b["version"].as_u64() {
                let end = Instant::now() + Duration::from_secs(10);
                while n.applied.load(Ordering::SeqCst) < v {
                    if Instant::now() > end {
                        return Some(Err(EsError::new(
                            503,
                            "shard_recovery_exception",
                            format!("primary has not applied cluster state version {v}"),
                        )));
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            let sh = b["shard"].as_u64().unwrap_or(0) as u32;
            n.index_by_uuid(b["uuid"].as_str().unwrap_or(""))
                .and_then(|i| Ok((publish_everywhere(n, &i, sh)?, n.base_of(&i.uuid, sh))))
                .and_then(|(seq, manifest)| ok(json!({"seq": seq, "manifest": manifest})))
        }
        ("POST", ["_internal", "shard", "apply_manifest"]) => {
            let b: NewManifest<Manifest> = match crate::jsonin::from_slice(&req.body) {
                Ok(b) => b,
                Err(e) => return Some(Err(EsError::x_content(e.to_string()))),
            };
            let sh = b.shard;
            let alloc = b.allocs.get(&n.conf.id).copied();
            let local_term = n.copy_here(&b.uuid, sh, b.state, alloc).unwrap_or(0);
            if b.manifest.term.unwrap_or(0) < local_term {
                return Some(Err(EsError::new(
                    409,
                    "stale_primary_term_exception",
                    "manifest from a stale primary term",
                )));
            }
            // (a copy that is being made has a download under way that may be long, and the primary holds back writes: it
            // takes the manifest at the end)
            if let (Ok(mut c), Some(name)) = (n.copies.lock(), &b.name) {
                if let Some(x) = c
                    .get_mut(&(b.uuid.to_string(), sh))
                    .filter(|x| !x.started && !x.primary)
                {
                    if x.awaited.as_deref().is_none_or(|a| a < &**name) {
                        x.awaited = Some(name.to_string());
                    }
                    return Some(ok(json!({"ok": true, "later": true})));
                }
            }
            n.index_by_uuid(&b.uuid)
                .and_then(|i| {
                    let t0 = Instant::now();
                    let r = n.install_newer(&i, sh, b.name.as_deref(), &b.manifest, None);
                    crate::obs::observe("replica_apply_seconds", &[("index", &i.name)], t0.elapsed());
                    if let Some(gen) = b.manifest.gen {
                        let lag = (util::now_ms() as u64).saturating_sub(gen);
                        crate::obs::observe(
                            "replication_lag_seconds",
                            &[("index", &i.name)],
                            Duration::from_millis(lag),
                        );
                    }
                    r
                })
                .and_then(|_| ok(json!({"ok": true})))
        }
        ("POST", ["_internal", "shard", "ahead"]) => match crate::jsonin::from_slice::<AheadFiles>(&req.body) {
            Ok(b) => n.fetch_ahead(b).and_then(|()| ok(json!({"ok": true}))),
            Err(e) => Err(EsError::x_content(e.to_string())),
        },
        ("POST", ["_internal", "shard", "forcemerge"]) => {
            let b = body(req);
            let sh = b["shard"].as_u64().unwrap_or(0) as u32;
            n.index_by_uuid(b["uuid"].as_str().unwrap_or(""))
                .and_then(|i| {
                    i.forcemerge_shard(sh, Forced::read(&b), &|| n.is_local_primary(&i.uuid, sh))?;
                    publish_everywhere(n, &i, sh)
                })
                .and_then(|_| ok(json!({"ok": true})))
        }
        ("POST", ["_internal", "shard", "steps"]) => {
            let b = body(req);
            let key = (
                b["uuid"].as_str().unwrap_or("").to_string(),
                b["shard"].as_u64().unwrap_or(0) as u32,
            );
            let steps = n.steps.lock().unwrap_or_else(|p| p.into_inner()).get(&key).copied();
            Ok(Response::text(200, steps.unwrap_or(0).to_string()))
        }
        ("POST", ["_internal", "shard", "get"]) => doc_here(n, &body(req)).and_then(ok),
        ("POST", ["_internal", "shard", "mget"]) => {
            let docs = match body(req)["docs"].take() {
                J::Array(asks) => docs_here(n, &asks),
                _ => Vec::new(),
            };
            ok(util::object([("docs", docs.into())]))
        }
        ("POST", ["_internal", "async"]) => crate::asyncs::act_for(&body(req)),
        ("GET", ["_internal", "lifecycle"]) => ok(crate::dslife::noted(&n.server)),
        ("POST", ["_internal", "tasks"]) => {
            let b = body(req);
            crate::tasks::here(&n.server, b["actions"].as_str(), b["detailed"] == true).and_then(|t| ok(J::Object(t)))
        }
        ("POST", ["_internal", "tasks", "act"]) => crate::tasks::act_here(&n.server, &body(req)).and_then(ok),
        ("POST", ["_internal", "task"]) => {
            let b = body(req);
            let wait = Duration::from_millis(b["wait"].as_u64().unwrap_or(0));
            crate::tasks::get_here(b["id"].as_str().unwrap_or(""), wait)
        }
        ("POST", ["_internal", "ctx", "open"]) => n
            .open_ctx(&body(req))
            .and_then(|id| ok(json!({"id": id, "rows": crate::esql::ROWS_WIRE}))),
        ("POST", ["_internal", "ctx", "close"]) => {
            let b = body(req);
            if b["scrolls"] == true {
                let closed = match n.ctxs.lock() {
                    Ok(mut m) => m.close_scrolls(b["owner"].as_str()),
                    Err(_) => HashSet::new(),
                };
                return Some(ok(json!({ "closed": closed })));
            }
            let removed = n
                .ctxs
                .lock()
                .map(|mut m| m.map.remove(b["id"].as_str().unwrap_or("")).is_some())
                .unwrap_or(false);
            ok(json!({"freed": removed}))
        }
        // ---- client APIs that work differently in a cluster
        // (not carried over to the cluster yet: refused rather than applied on one node only)
        (_, ["_data_stream", ..]) => n.server.route_local(req),
        ("POST", [target, "_rollover"]) => rollover(n, req, target, None),
        ("POST", [target, "_rollover", new]) => rollover(n, req, target, Some(new)),
        ("PUT", [idx, "_block", block]) => set_block(n, idx, block, true),
        ("DELETE", [idx, "_block", block]) => set_block(n, idx, block, false),
        ("PUT", [idx]) if !idx.starts_with('_') => create_index(n, idx, req),
        ("DELETE", [idx]) if !idx.starts_with('_') || idx.contains(',') || *idx == "_all" => {
            match crate::datastream::deletable(&n.server, idx) {
                Ok(Some(list)) => delete_index(n, &list),
                Ok(None) => ok(json!({"acknowledged": true})),
                Err(e) => Err(e),
            }
        }
        ("PUT" | "POST", [idx, "_mapping"]) => put_mapping(n, idx, req),
        ("PUT", [idx, "_settings"]) => put_settings(n, idx, req),
        ("PUT", ["_settings"]) => put_settings(n, "_all", req),
        ("POST" | "GET", [idx, "_reload_search_analyzers"]) => crate::synsets::reload_request(&n.server, req, idx),
        ("POST", ["_aliases"]) | ("PUT" | "POST" | "DELETE", [_, "_alias" | "_aliases", _]) => {
            n.server.route_local(req)
        }
        ("POST" | "PUT", ["_bulk"]) => bulk(n, req, None),
        ("POST" | "PUT", [idx, "_bulk"]) => bulk(n, req, Some(idx)),
        ("PUT" | "POST", [idx, "_doc" | "_create", id]) => single_write(n, req, idx, Some(id), parts[1] == "_create"),
        ("POST", [idx, "_doc"]) => single_write(n, req, idx, None, false),
        ("DELETE", [idx, "_doc", id]) => single_delete(n, req, idx, id),
        ("POST", [idx, "_update", id] | [idx, "_doc", id, "_update"]) => single_update(n, req, idx, id),
        ("GET" | "HEAD", [idx, "_doc", id]) => get_doc(n, req, idx, id),
        // (what is written is in the journal: a flush has only to show the same on every node)
        ("POST" | "GET", ["_refresh" | "_flush"]) => refresh(n, "_all"),
        ("POST" | "GET", [idx, "_refresh" | "_flush"]) => refresh(n, idx),
        ("POST", ["_forcemerge"]) => forcemerge(n, "_all", req),
        ("POST", [idx, "_forcemerge"]) => forcemerge(n, idx, req),
        (_, ["_cluster", "health"]) => health(n, req, None),
        (_, ["_cluster", "health", idx]) => health(n, req, Some(idx)),
        ("GET", ["_cluster", "state"]) => ok(shown_state(&n.sm.get())),
        ("GET", ["_cluster", "state", metrics]) => state_by_metric(n, req, metrics, None),
        ("GET", ["_cluster", "state", metrics, idx]) => state_by_metric(n, req, metrics, Some(idx)),
        ("GET", ["_cat", "segments"]) => cat_segments(n, req, None),
        ("GET", ["_cat", "segments", idx]) => cat_segments(n, req, Some(idx)),
        ("GET", ["_segments"]) => segments_api(n, None),
        ("GET", [idx, "_segments"]) if crate::util::names_indices(idx) => segments_api(n, Some(idx)),
        ("GET", ["_cluster", "stats"] | ["_cluster", "stats", "nodes", _]) => cluster_wide_stats(n),
        ("GET", ["_cat", "indices"]) => cat_indices(n, req, None),
        ("GET", ["_cat", "indices", idx]) => cat_indices(n, req, Some(idx)),
        ("POST" | "GET", ["_search"]) => search(n, req, None),
        ("POST" | "GET", [idx, "_search"]) if crate::util::names_indices(idx) => search(n, req, Some(idx)),
        ("POST" | "GET", ["_count"]) => count(n, req, "_all"),
        ("POST" | "GET", [idx, "_count"]) => count(n, req, idx),
        ("GET" | "HEAD", [idx, "_source", id]) => get_source(n, req, idx, id),
        ("POST", [idx, "_pit"]) => open_pit(n, req, idx),
        ("DELETE", ["_pit"]) => close_pit(n, req),
        ("POST" | "GET", ["_search", "scroll"]) | ("POST" | "GET", ["_search", "scroll", _]) => {
            scroll(n, req, parts.get(2).copied()).and_then(|r| crate::scope::explained(&n.server, None, r))
        }
        ("DELETE", ["_search", "scroll"]) | ("DELETE", ["_search", "scroll", _]) => {
            clear_scroll(n, req, parts.get(2).copied())
        }
        _ => return None,
    };
    Some(r)
}

/// The cluster state without the texts of the analysis files: those are shown nowhere.
/// `_cluster/state/{metrics}` in the form of Elasticsearch.
fn state_by_metric(n: &Node, req: &Request, metrics: &str, expr: Option<&str>) -> EsResult<Response> {
    let s = n.sm.get();
    let copies = |i: &Index, sh: u32| {
        let Some(r) = s.indices.get(&i.name).and_then(|im| im.routing.get(sh as usize)) else {
            return vec![];
        };
        let one = |node: &String, primary: bool| (Some(node.clone()), primary, r.is_started(node));
        let mut all: Vec<(Option<String>, bool, bool)> = match &r.primary {
            Some(p) => vec![one(p, true)],
            None => vec![(None, true, false)],
        };
        all.extend(r.replicas.iter().map(|x| one(x, false)));
        all
    };
    let all = crate::admin::StateOf {
        version: s.version,
        master: leader_of(n),
        masters: {
            let without = crate::voting::without(&s);
            let all = n.conf.masters.iter().map(|m| m.0.clone());
            all.filter(|m| !without.contains(m)).collect()
        },
        nodes: s
            .nodes
            .iter()
            .filter(|(_, x)| x.alive)
            .map(|(id, x)| (id.clone(), x.addr.clone(), x.data, x.master))
            .collect(),
        copies: &copies,
    };
    crate::admin::cluster_state_with(&n.server, req, Some(metrics), expr, Some(all))
}

fn shown_state(s: &CState) -> J {
    let mut v = serde_json::to_value(s).unwrap_or(J::Null);
    // (what is not listed may hold a secret: users with the hashes of their passwords, roles, API keys, the keys of
    // inference services)
    const SHOWN: [&str; 15] = [
        "cluster_settings",
        "data_streams",
        "enrich_policies",
        "esql_views",
        "ilm_phases",
        "ilm_policies",
        "ilm_state",
        "ilm_status",
        "pipelines",
        "rollovers",
        "scripts",
        "slm_policies",
        "slm_state",
        "slm_status",
        "voting_config",
    ];
    if let Some(m) = v["meta"].as_object_mut() {
        m.retain(|section, _| SHOWN.contains(&section.as_str()));
    }
    for im in v["indices"].as_object_mut().into_iter().flat_map(|m| m.values_mut()) {
        if let Some(im) = im.as_object_mut() {
            im.remove("analysis_files");
        }
    }
    v
}

// ---- indices and metadata

fn wait_primaries(n: &Node, name: &str, timeout: Duration) -> bool {
    wait_copies(n, name, crate::params::Copies::These(1), timeout)
}

/// Waits until each shard of an index has that many started copies, the primary one among them; whether they came.
pub(crate) fn wait_copies(n: &Node, name: &str, copies: crate::params::Copies, timeout: Duration) -> bool {
    let end = Instant::now() + timeout;
    loop {
        let s = n.sm.get();
        let there = s.indices.get(name).is_some_and(|im| {
            let needed = copies.needed(im.replicas) as usize;
            let started = |r: &Routing| r.copies().iter().filter(|c| r.is_started(c)).count();
            let primary = |r: &Routing| r.primary.as_ref().is_some_and(|p| r.is_started(p));
            needed == 0 || im.routing.iter().all(|r| primary(r) && started(r) >= needed)
        });
        if there || Instant::now() >= end || rdb_common::holders::is_over() {
            return there;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Shard copies one data node may hold (ES `cluster.max_shards_per_node`).
const MAX_SHARDS_PER_NODE: u64 = 1000;

/// The Elasticsearch shard limit: creating `m` must not take the cluster over
/// `MAX_SHARDS_PER_NODE × data nodes` shard copies. It is what bounds index auto-creation by writes.
/// Evaluated inside the state machine, so concurrent creations cannot overshoot it.
fn copies_of(m: &IndexMeta) -> u64 {
    m.shards as u64 * (1 + m.replicas as u64)
}

/// The shard copies that these indices get with `replicas` replicas and do not have.
fn more_copies(s: &CState, names: &[String], replicas: u64) -> u64 {
    let metas = names.iter().filter_map(|n| s.indices.get(n));
    metas
        .map(|m| {
            replicas
                .saturating_sub(m.replicas as u64)
                .saturating_mul(m.shards as u64)
        })
        .fold(0, u64::saturating_add)
}

/// `number_of_replicas` of a settings change.
fn replicas_of(update: &J) -> Option<u64> {
    flatten(update)
        .get("index.number_of_replicas")
        .and_then(|x| x.as_u64().or_else(|| x.as_str().and_then(|v| v.parse().ok())))
}

/// What is wrong with `add` more shard copies, once `goes` of those there are have gone.
fn over_shard_limit(s: &CState, add: u64, goes: u64, live: bool) -> Option<String> {
    let open: u64 = s.indices.values().map(|i| copies_of(i)).sum();
    let open = open.saturating_sub(goes);
    // (`live`: a node that has gone, and has no copies to come back to, holds none; of masters of form 6)
    let holds = |id: &String| {
        let all = s.indices.values().flat_map(|i| &i.routing);
        all.into_iter().any(|r| r.copies().contains(id))
    };
    let counts = |(id, n): &(&String, &NodeInfo)| n.data && (!live || n.alive || holds(id));
    let max = MAX_SHARDS_PER_NODE * s.nodes.iter().filter(counts).count().max(1) as u64;
    (open.saturating_add(add) > max).then(|| {
        format!(
            "this action would add [{add}] shards, but this cluster currently has [{open}]/[{max}] maximum normal shards open"
        )
    })
}

/// The shard copies of the cluster, and how many it may have.
pub(crate) fn shard_room(n: &Node) -> (u64, u64) {
    let s = n.sm.get();
    let data = s.nodes.values().filter(|x| x.data && x.alive).count().max(1) as u64;
    let used = s.indices.values().map(|i| copies_of(i)).sum();
    (used, MAX_SHARDS_PER_NODE * data)
}

/// Turns the state machine's answer to `create_index` into a result: `Ok(true)` — created,
/// `Ok(false)` — an index with this name already exists.
fn created(name: &str, r: &J) -> EsResult<bool> {
    match r["error"].as_str() {
        None => Ok(true),
        Some("exists") => Ok(false),
        Some("shard_limit") => Err(shard_limit_error(r["reason"].as_str().unwrap_or("shard limit reached"))),
        Some("moved") => Err(crate::datastream::moved_on()),
        Some("taken") => Err(match (r["alias"].as_str(), r["view"].as_str()) {
            (Some(a), _) => crate::api::alias_name_taken(a),
            (_, Some(v)) if r["of"] == "data_stream" => crate::datastream::is_a_view(v),
            (_, Some(v)) => crate::esql::view::is_a_view(v),
            _ => crate::datastream::name_taken(r["reason"].as_str().unwrap_or(name)),
        }),
        Some(other) => Err(EsError::illegal(format!("cannot create index [{name}]: {other}"))),
    }
}

/// What has the name of the index `index` already, or that of a data stream or an alias made with it (`changes`): the
/// answer of the command. `views`: whether they are looked at.
fn name_taken(s: &CState, index: &str, changes: &J, views: bool) -> Option<J> {
    let alias = |n: &str| s.aliases.get(n).is_some_and(|m| !m.is_empty());
    let stream = |n: &str| crate::datastream::is_in(&s.meta, n);
    let view = |n: &str| views && crate::esql::view::is_in(&s.meta, n);
    let taken = |reason: String| Some(json!({"error": "taken", "reason": reason}));
    if alias(index) {
        return taken(format!("{index} (alias) conflicts with index"));
    }
    if stream(index) {
        return taken(format!("data stream [{index}] conflicts with index"));
    }
    if view(index) {
        return Some(json!({"error": "taken", "view": index}));
    }
    let list = |k: &str| changes[k].as_array().into_iter().flatten();
    for x in list("meta").filter(|x| x[0] == crate::datastream::SECTION && x[3].is_null()) {
        let n = x[1].as_str().unwrap_or_default();
        if s.indices.contains_key(n) {
            return taken(format!("data stream [{n}] conflicts with index"));
        }
        if alias(n) {
            return taken(format!("{n} (alias) conflicts with data stream"));
        }
        if view(n) {
            return Some(json!({"error": "taken", "view": n, "of": "data_stream"}));
        }
    }
    for a in list("set").filter_map(|x| x[0].as_str()) {
        if s.indices.contains_key(a) || stream(a) {
            return taken(format!("{a} (alias of [{index}]) conflicts with index or data stream"));
        }
        if view(a) {
            return Some(json!({"error": "taken", "alias": a}));
        }
    }
    None
}

/// What has the name of a new view already.
fn view_taken(s: &CState, name: &str) -> Option<&'static str> {
    match () {
        () if s.indices.contains_key(name) => Some("concrete index"),
        () if s.aliases.get(name).is_some_and(|m| !m.is_empty()) => Some("alias"),
        () if crate::datastream::is_in(&s.meta, name) => Some("data stream"),
        () => None,
    }
}

/// The first alias that `alias_changes` would make with the name of an index or a data stream; `gone`: the indices that go
/// with the same command.
fn alias_taken(s: &CState, changes: &J, gone: &J) -> Option<String> {
    // (`same`: an index made with the name of the one that goes stays; of masters of form 6)
    let same = |i: &J, now: &IndexMeta| changes["same"] != true || i[1].is_null() || i[1] == now.uuid.as_str();
    let goes = |a: &str, now: &IndexMeta| {
        let mut all = gone.as_array().into_iter().flatten();
        all.any(|i| i[0] == a && same(i, now))
    };
    let index = |a: &str| s.indices.get(a).is_some_and(|now| !goes(a, now));
    let made = changes["set"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| x[0].as_str());
    let view = |a: &str| changes["views"] == true && crate::esql::view::is_in(&s.meta, a);
    let mut taken = made.filter(|a| index(a) || crate::datastream::is_in(&s.meta, a) || view(a));
    taken.next().map(String::from)
}

/// The refusal of `changes` (as in `alias_changes`) that would give an alias a second index to write to. `gone`: the
/// indices that go with the same command, `made`: the one that it makes; `asked`: masters of an older version do not look
/// at it, and their states have to stay the same as this one.
fn second_writer(s: &CState, changes: &J, gone: &J, made: &str, asked: bool) -> Option<J> {
    let list = |k: &str| changes[k].as_array().into_iter().flatten();
    let mut after: HashMap<&str, crate::btree::BTreeSet<&str>> = HashMap::new();
    for x in list("set").filter(|_| asked) {
        let (Some(a), Some(i)) = (x[0].as_str(), x[1].as_str()) else {
            continue;
        };
        let writes = x[2]["is_write"] == true;
        if i != made && !s.indices.contains_key(i) {
            continue;
        }
        let now = after.entry(a).or_insert_with(|| {
            let mut now: crate::btree::BTreeSet<&str> = s
                .aliases
                .get(a)
                .map(crate::index::writers)
                .into_iter()
                .flatten()
                .collect();
            for x in list("remove").filter(|x| x[0] == a) {
                now.remove(x[1].as_str().unwrap_or(""));
            }
            for i in gone.as_array().into_iter().flatten() {
                now.remove(i[0].as_str().unwrap_or(""));
            }
            // (one that a restore takes the place of)
            now.remove(made);
            now
        });
        match writes {
            true => now.insert(i),
            false => now.remove(i),
        };
    }
    let two = |a: &str, now: &crate::btree::BTreeSet<&str>| {
        let before = s.aliases.get(a).map(crate::index::writers);
        now.len() > 1 && before.is_none_or(|b| !b.iter().copied().eq(now.iter().copied()))
    };
    let (alias, now) = after.iter().filter(|(a, now)| two(a, now)).min_by_key(|(a, _)| **a)?;
    Some(json!({"error": "writers", "alias": alias, "indices": now}))
}

/// The error for the answer of [`second_writer`].
fn refused_writers(r: &J) -> Option<EsError> {
    let of: Vec<&str> = r["indices"].as_array()?.iter().filter_map(J::as_str).collect();
    (r["error"] == "writers").then(|| crate::index::two_writers(r["alias"].as_str().unwrap_or(""), &of))
}

/// How an index is made beside its body.
#[derive(Default)]
pub(crate) struct Making {
    /// changes of aliases made together with it (`set` and `remove` as in `alias_changes`)
    pub moves: Option<J>,
    /// the body is whole, and the templates that match the name add nothing
    pub composed: bool,
    /// an alias and its write index: none is made when that is another one by then
    pub rolls: Option<[String; 2]>,
}

fn create_index_cmd(n: &Node, name: &str, b: &J, how: Making) -> EsResult<J> {
    // (a bulk may have written into other indices before this one: what is made of the templates may end even then)
    let (meta, moves) = crate::api::guarded_reading(|| {
        let meta = new_index_meta(n, name, b, how.composed)?;
        check_types(n, &meta.mapping)?;
        let moves = with_aliases_of(name, &meta.body, how.moves)?;
        Ok((meta, moves))
    })?;
    let mut c = json!({"op": "create_index", "name": name, "meta": meta, "aliases": moves});
    if n.masters_know(6) {
        c["live"] = true.into();
    }
    if n.masters_know(3) {
        c["unique"] = true.into();
    }
    if n.masters_know(4) {
        c["views"] = true.into();
        if let Some(r) = how.rolls {
            c["rolls"] = json!(r);
        }
    }
    if n.masters_know(5) {
        c["writers"] = true.into();
    }
    let r = n.propose_sync(c)?;
    if let Some(e) = refused_writers(&r) {
        return Err(e);
    }
    // (a synonym set may have been changed while the index was made)
    let made = n
        .server
        .cat()
        .indices
        .get(name)
        .filter(|i| i.uuid == meta.uuid)
        .cloned();
    if let Some(i) = made {
        crate::synsets::settle(&n.server, &i);
    }
    Ok(if is_own(&r, &meta.uuid) { J::Bool(true) } else { r })
}

/// `moves` with the aliases that the definition of the index gives, whole: `create_index` itself makes them without
/// their filters, and has to go on doing so, as masters of an older version and the log do.
fn with_aliases_of(name: &str, body: &J, moves: Option<J>) -> EsResult<Option<J>> {
    let Some(of) = body
        .get("aliases")
        .and_then(|a| a.as_object())
        .filter(|a| !a.is_empty())
    else {
        return Ok(moves);
    };
    let mut set = Vec::with_capacity(of.len());
    for (alias, def) in of {
        let m = AliasMeta::from_def(def);
        if let Some(f) = &m.filter {
            crate::api::check_alias_filter(alias, f)?;
        }
        set.push(json!([alias, name, m]));
    }
    let mut moves = moves.unwrap_or_else(|| json!({}));
    // (what is asked for beside the definition, as by a rollover, comes last and holds)
    if let Some(J::Array(more)) = moves.get_mut("set").map(J::take) {
        set.extend(more);
    }
    moves["set"] = J::Array(set);
    Ok(Some(moves))
}

/// The index `name` as the masters keep it.
fn new_index_meta(n: &Node, name: &str, b: &J, composed: bool) -> EsResult<IndexMeta> {
    // index templates contribute settings, mappings and aliases; the request goes on top
    let b = &match composed {
        true => b.clone(),
        false => n.sm.get().templates.apply(name, b),
    };
    crate::api::check_read_block(&b["settings"])?;
    if let Some(a) = b.get("aliases").and_then(|x| x.as_object()) {
        crate::api::check_own_aliases(name, a.keys())?;
        let cat = n.server.cat();
        // (an index that is there already gets the error of its own)
        for a in a.keys().filter(|_| !cat.indices.contains_key(name)) {
            crate::api::check_alias_name(&cat, a)?;
        }
    }
    // validation and parsing as on a single node
    let mut settings = Settings::parse(b.get("settings").unwrap_or(&J::Null), util::uuid(), util::now_ms())?;
    let expanded = crate::expandrep::wanted(&settings, n.data_nodes().max(1));
    settings.replicas = expanded.unwrap_or(settings.replicas);
    // (a node of an older version, which may get a copy, would read the settings as those of version 1)
    if !n.masters_know(3) {
        settings.analysis_version = 1;
    } else if !n.masters_know(6) {
        settings.analysis_version = 2;
    }
    if !crate::analysis_files::sets_of(&settings.analysis).is_empty() {
        n.server.masters_know(6, "[synonyms_set] of a synonym filter")?;
    }
    let sets = |name: &str| crate::synsets::text(&n.server, name);
    settings.analysis_files = crate::analysis_files::collect(&settings.analysis, &sets)?;
    let mut mapping = match b.get("mappings") {
        Some(m) => Mapping::from_json(m)?,
        None => Mapping::new(),
    };
    mapping.source.off = crate::keptsource::is_off(&settings);
    mapping.check_index_sort(&settings)?;
    crate::nested::check_fields_limit(&mapping, &settings)?;
    let analyzers =
        crate::analysis::Registry::new(&settings.analysis, settings.analysis_version, &settings.analysis_files)?;
    crate::index::check_analyzers(&mapping, &analyzers)?;
    crate::index::check_templates(mapping.dynamic_templates.iter(), &analyzers, &settings)?;
    // (the nodes make the index after the masters have taken it: what they would refuse is refused here)
    mapping.clone().resolve(&settings)?;
    crate::index::check_similarities(&mapping, None, &settings)?;
    let mut body = b.clone();
    if let Some(o) = body.as_object_mut() {
        o.remove("mappings");
        // (the nodes make the index of these)
        if let Some(r) = expanded {
            let mut flat = Default::default();
            crate::mapping::flatten_settings("", &b["settings"], &mut flat);
            flat.insert("index.number_of_replicas".into(), r.into());
            o.insert("settings".into(), J::Object(flat.into_iter().collect()));
        }
    }
    Ok(IndexMeta {
        uuid: settings.uuid.clone(),
        created: settings.creation.parse().unwrap_or(0),
        body,
        settings_updates: vec![],
        mapping,
        shards: settings.shards,
        replicas: settings.replicas,
        routing: vec![],
        routed: true,
        analysis_version: settings.analysis_version,
        analysis_files: settings.analysis_files,
    })
}

/// Whether the index that is said to exist is the one of this very proposal, sent again after its answer was lost.
pub(crate) fn is_own(r: &J, uuid: &str) -> bool {
    r["error"] == "exists" && r["uuid"] == uuid
}

/// Creates an index through the cluster state and waits for its primaries (for features of the server).
pub(crate) fn create_index_with(n: &Node, name: &str, body: &J, how: Making) -> EsResult<Arc<Index>> {
    crate::api::valid_index_name(name)?;
    let r = create_index_cmd(n, name, body, how)?;
    if !created(name, &r)? {
        return Err(EsError::exists(name, r["uuid"].as_str().unwrap_or("")));
    }
    wait_primaries(n, name, Duration::from_secs(30));
    n.server
        .cat()
        .indices
        .get(name)
        .cloned()
        .ok_or_else(|| EsError::index_not_found(name))
}

fn create_index(n: &Node, name: &str, req: &Request) -> EsResult<Response> {
    let b: J = if req.body.iter().all(|c| c.is_ascii_whitespace()) {
        J::Null
    } else {
        crate::jsonin::from_slice(&req.body)
            .map_err(|e| EsError::x_content(format!("[1:{}] Failed to parse request body: {e}", e.column())))?
    };
    crate::api::check_create_body(&b)?;
    crate::api::valid_index_name(name)?;
    let b = crate::ixsettings::of_index(b)?;
    crate::semantic::check_endpoints(&n.server, &b["mappings"]["properties"])?;
    if n.server.cat().aliases.contains_key(name) {
        return Err(EsError::new(
            400,
            "invalid_index_name_exception",
            format!("Invalid index name [{name}], already exists as alias"),
        ));
    }
    crate::esql::view::name_taken(&n.sm.get().meta, name)?;
    n.server.check_no_stream(name)?;
    let copies = crate::params::Copies::of(req)?;
    if !matches!(copies, crate::params::Copies::These(0 | 1)) {
        let all = crate::api::guarded_reading(|| Ok(n.server.templates().apply(name, &b)))?;
        copies.of_new(crate::api::replicas_in(&all["settings"]))?;
    }
    let time = crate::params::timeout(req, Duration::from_secs(30), crate::api::LONGEST_WAIT)?;
    let r = create_index_cmd(n, name, &b, Making::default())?;
    if !created(name, &r)? {
        return Err(EsError::exists(name, r["uuid"].as_str().unwrap_or("")));
    }
    let whole = wait_copies(n, name, copies, time);
    ok(json!({"acknowledged": true, "shards_acknowledged": whole, "index": name}))
}

pub(crate) fn delete_index(n: &Node, expr: &str) -> EsResult<Response> {
    util::check_destructive(expr)?;
    // (one that the masters took and no node could make, or that this node has not heard of yet)
    let unmade: Vec<(String, String)> = {
        let (cat, state) = (n.server.cat(), n.sm.get());
        let names = expr.split(',').map(str::trim);
        let names = names.filter(|p| !cat.indices.contains_key(*p) && !cat.aliases.contains_key(*p));
        names
            .filter_map(|p| Some((p, state.indices.get(p)?)))
            .map(|(p, im)| {
                let set = |key: &str| setting_of(im, key).is_some_and(|v| v == true || v == "true");
                Index::check_blocks_of(p, &Index::KEEP, set)?;
                Ok((p.to_string(), im.uuid.clone()))
            })
            .collect::<EsResult<_>>()?
    };
    let ids: Vec<_> = unmade.iter().map(|(n, u)| (n.as_str(), u.as_str())).collect();
    crate::snapshot::check_none_in_snapshot(&n.server, &ids)?;
    let rest: Vec<&str> = expr
        .split(',')
        .filter(|p| !unmade.iter().any(|(u, _)| u == p.trim()))
        .collect();
    let rest = rest.join(",");
    let list = match unmade.is_empty() || !rest.is_empty() {
        true => n.server.cat().resolve_own(&rest, true)?,
        false => Vec::new(),
    };
    if list.is_empty() && unmade.is_empty() && !util::may_name_nothing(expr) {
        return Err(EsError::index_not_found(expr));
    }
    for i in &list {
        i.check_delete_block()?;
    }
    crate::snapshot::check_not_in_snapshot(&n.server, &list)?;
    for (name, uuid) in &unmade {
        n.propose_sync(json!({"op": "delete_index", "name": name, "uuid": uuid}))?;
        drop_objects(n, vec![uuid.clone()]);
    }
    delete_these(n, list.iter().map(|i| &**i))?;
    ok(json!({"acknowledged": true}))
}

fn delete_these<'a>(n: &Node, list: impl Iterator<Item = &'a Index>) -> EsResult<()> {
    let mut gone = Vec::new();
    let mut list = list;
    let done = match n.masters_know(1) {
        // (all of them, or none)
        true => {
            gone.extend(list);
            let all: Vec<J> = gone.iter().map(|i| json!([i.name, i.uuid])).collect();
            match all.is_empty() {
                true => Ok(()),
                false => applied(&n.propose(json!({"op": "alias_changes", "delete": all}))?),
            }
        }
        false => list.try_for_each(|i| {
            n.propose(json!({"op": "delete_index", "name": i.name, "uuid": i.uuid}))?;
            gone.push(i);
            Ok(())
        }),
    };
    n.catch_up();
    drop_objects(n, gone.iter().map(|i| i.uuid.clone()).collect());
    done
}

/// Deletes this very index: not one that was made with its name since.
pub(crate) fn delete_this_index(n: &Node, i: &Index) -> EsResult<()> {
    i.check_delete_block()?;
    let now = n
        .server
        .cat()
        .indices
        .get(&i.name)
        .filter(|x| x.uuid == i.uuid)
        .cloned();
    let Some(now) = now else {
        return Err(EsError::index_not_found(&i.name));
    };
    crate::snapshot::check_not_in_snapshot(&n.server, &[now])?;
    delete_these(n, std::iter::once(i))
}

/// Deletes the objects of a deleted index in the object store, in the background (snapshots keep their own copies).
pub(crate) fn drop_objects(n: &Node, uuids: Vec<String>) {
    if uuids.is_empty() {
        return;
    }
    let store = n.store.clone();
    let stopped = n.stop.clone();
    let mut late = LATE.get();
    let first = uuids[0].clone();
    // (one thread, however many there are)
    let work = move || {
        let uuid = &uuids[0];
        let drop_of = |uuid: &String| -> EsResult<()> {
            let names = store.list(&format!("idx/{uuid}/"))?;
            let all: Vec<EsResult<()>> = names.iter().map(|x| store.delete(x)).collect();
            store.tidy(&format!("idx/{uuid}"));
            all.into_iter().collect()
        };
        let drop_all = || -> EsResult<()> {
            let all: Vec<EsResult<()>> = uuids.iter().map(drop_of).collect();
            all.into_iter().collect()
        };
        // (nothing comes back to them later: a storage that is away for some minutes is waited for)
        for t in 0..8u32 {
            let e = match drop_all() {
                // (a node that had not heard of it by then went on writing objects: once more, and that was all)
                Ok(()) if late => {
                    late = false;
                    let end = Instant::now() + Duration::from_secs(60);
                    while Instant::now() < end && !stopped.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(500));
                    }
                    let _ = drop_all();
                    return;
                }
                Ok(()) => return,
                Err(e) => e,
            };
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "the objects of a deleted index stay"; uuid = uuid.as_str(), attempt = t as u64 + 1, error = e.reason.as_str());
            let end = Instant::now() + Duration::from_secs(5 << t.min(6));
            while Instant::now() < end {
                if stopped.load(Ordering::Relaxed) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    };
    if let Err(e) = rdb_common::thread::Builder::new().spawn(work) {
        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "the objects of a deleted index stay"; uuid = first.as_str(), error = e.to_string().as_str());
    }
}

fn put_mapping(n: &Node, expr: &str, req: &Request) -> EsResult<Response> {
    let b = crate::api::mapping_body(req)?;
    let list = n.server.cat().resolve(expr, false)?;
    for i in &list {
        i.check_mapping_block()?;
    }
    crate::api::check_copies(&b, list.len())?;
    list.iter()
        .try_for_each(|i| crate::semantic::check_change(&n.server, i, &b))?;
    // (another request changed a mapping between the look at it and the command: once more, over what it made)
    const TRIES: usize = 50;
    for t in 0..TRIES {
        if merge_mappings(n, &list, &b)? {
            n.catch_up();
            return ok(json!({"acknowledged": true}));
        }
        n.catch_up();
        std::thread::sleep(Duration::from_millis(10 * t as u64));
    }
    Err(EsError::new(
        503,
        "process_cluster_event_timeout_exception",
        format!("failed to process cluster event (put-mapping [{expr}]): the mapping changes all the time"),
    ))
}

/// Gives these indices the mappings of a request, through the masters; `false`: one of them has another mapping by now
/// than the one it was made of. (Done again, the request changes nothing where it was taken.)
/// A node of an older version takes the metrics of an `aggregate_metric_double` for plain numbers.
pub(crate) fn check_types(n: &Node, m: &Mapping) -> EsResult<()> {
    match m.fields.values().find(|f| crate::aggmetric::is(f)) {
        Some(f) => {
            let what = format!("the type [{}] of the field [{}]", crate::aggmetric::TYPE, f.path);
            n.server.masters_know(6, &what)
        }
        None => Ok(()),
    }
}

fn merge_mappings(n: &Node, list: &[Arc<Index>], b: &J) -> EsResult<bool> {
    #[derive(Serialize)]
    struct Merge<'a> {
        op: &'static str,
        name: &'a str,
        mapping: &'a Mapping,
        replace: &'a Mapping,
        all: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        over: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        uuid: Option<&'a str>,
    }
    let all = n.masters_know(2);
    let compared = n.masters_know(3);
    let named = n.masters_know(4);
    let seen = n.sm.get();
    // (every index takes it, and there is memory for all of them, before the first is changed. The columns are those of
    // the masters: this node may have the state that comes before)
    let of = |i: &Arc<Index>| match seen.indices.get(&i.name).filter(|im| compared && im.uuid == i.uuid) {
        Some(im) => Ok((Some(im.mapping_seen()), i.mapping_over(&im.mapping, b)?)),
        None => Ok((None, i.updated_mapping(b)?.1)),
    };
    let made: Vec<(Option<String>, Mapping)> = list.iter().map(of).collect::<EsResult<_>>()?;
    drop(seen);
    #[derive(Serialize)]
    struct Many<'a> {
        op: &'static str,
        cmds: &'a [Merge<'a>],
    }
    let cmds: Vec<Merge> = list
        .iter()
        .zip(&made)
        .map(|(i, (over, copy))| Merge {
            op: "mapping_merge",
            name: &i.name,
            mapping: copy,
            replace: copy,
            all,
            over: over.as_deref(),
            uuid: named.then_some(i.uuid.as_str()),
        })
        .collect();
    made.iter().try_for_each(|m| check_types(n, &m.1))?;
    // (in memory, and as text)
    let tree = |m: &Mapping| serde_json::to_vec(m).map_or((0, 0), |t| (util::tree_bytes(&t), t.len()));
    let sizes: Vec<(usize, usize)> = match cmds.len() {
        1 => vec![(0, 0)],
        _ => made.iter().map(|m| tree(&m.1)).collect(),
    };
    // (one command for all of them, which the masters take whole or not at all, if the smallest node has the memory for
    // it: as a tree it has every mapping twice)
    let state = n.sm.get();
    let limit = state_limit(&state);
    let most = if all { limit / 8 } else { 0 };
    let mut parts: Vec<&[Merge]> = Vec::new();
    // (every master that follows gets the text in one message, which is the heartbeat, too)
    const TEXT: usize = 16 << 20;
    let (mut from, mut held, mut text) = (0, 0usize, 0usize);
    for (k, (size, len)) in sizes.iter().enumerate() {
        if k > from && (held + size > most || text + len > TEXT) {
            parts.push(&cmds[from..k]);
            (from, held, text) = (k, 0, 0);
        }
        held += size;
        text += len;
    }
    parts.push(&cmds[from..]);
    if parts.len() > 1 && limit != usize::MAX {
        // (what no state has the place for is refused before the first part)
        let had = list
            .iter()
            .filter_map(|i| state.indices.get(&i.name))
            .map(|im| tree(&im.mapping).0);
        let more = sizes.iter().map(|s| s.0).sum::<usize>().saturating_sub(had.sum());
        let (after, limit) = (weight(&state) + more, of_clients(limit));
        if more > 0 && after > limit {
            return Err(crate::qmem::parent_error("<cluster_state>", after, limit));
        }
    }
    drop(state);
    let end = Instant::now() + Duration::from_secs(30);
    // (an index that is gone does not hold back the others)
    let mut gone = Ok(());
    for (k, part) in parts.iter().enumerate() {
        loop {
            // (the masters merge it into what they have by then)
            let r = match part {
                [one] => n.propose(one),
                _ => n.propose(Many { op: "many", cmds: part }),
            };
            match r {
                // (the ones before have it: memory is waited for, as with a write)
                Err(e) if e.status == 429 && k > 0 && Instant::now() < end => {
                    std::thread::sleep(Duration::from_millis(250))
                }
                Ok(r) if r["error"] == "changed" => return Ok(false),
                r => break gone = gone.and(applied(&r?)),
            }
        }
    }
    gone.map(|()| true)
}

fn put_settings(n: &Node, expr: &str, req: &Request) -> EsResult<Response> {
    let b = crate::api::body_json(req)?;
    let b = crate::mapping::with_default_replicas(&b);
    let list = n.server.cat().resolve(expr, false)?;
    let s = crate::api::settings_to_update(&b)?;
    crate::ixsettings::change(s, req.flag("reopen"), &list)?;
    crate::api::check_settings_change(&list, s)?;
    // all of them, or none: validated on the local copies, and against the limit of shards together
    for i in &list {
        let mut s = Settings::clone(&*i.settings.read().map_err(err500)?);
        s.update(b.get("settings").unwrap_or(&b))?;
    }
    if let Some(r) = replicas_of(&b).filter(|_| !req.flag("preserve_existing")) {
        let s = n.sm.get();
        let metas = list.iter().filter_map(|i| s.indices.get(&i.name));
        let more = metas.map(|m| r.saturating_sub(m.replicas as u64).saturating_mul(m.shards as u64));
        let more = more.fold(0, u64::saturating_add);
        if let Some(reason) = (more > 0)
            .then(|| over_shard_limit(&s, more, 0, n.masters_know(6)))
            .flatten()
        {
            return Err(shard_limit_error(&reason));
        }
    }
    crate::api::check_copies(&b, list.len())?;
    // (the nodes are waited for once, not for each index)
    let changes = crate::ixsettings::to_change(req, s, &list)?;
    let done = changes.iter().try_for_each(|(s, of)| propose_settings(n, of, s, None));
    n.catch_up();
    done?;
    crate::expandrep::adjust(&n.server, &list)?;
    ok(json!({"acknowledged": true}))
}

/// A settings change of indices through the cluster state, validated on the local copies first.
pub(crate) fn update_settings(n: &Node, list: &[Arc<Index>], update: &J) -> EsResult<()> {
    update_settings_where(n, list, update, None)
}

/// [`update_settings`] of those of the indices that have the setting `only.0` with the value `only.1`.
pub(crate) fn update_settings_where(
    n: &Node,
    list: &[Arc<Index>],
    update: &J,
    only: Option<(&str, &str)>,
) -> EsResult<()> {
    if list.is_empty() {
        return Ok(());
    }
    let update = &*crate::mapping::with_default_replicas(update);
    for i in list {
        let mut s = Settings::clone(&*i.settings.read().map_err(err500)?);
        s.update(update)?;
    }
    propose_settings(n, list, update, only)?;
    n.catch_up();
    Ok(())
}

/// A change of the settings of these indices through the cluster state: all of them take it, or none (one after the
/// other as long as a master may be of a version that knows only that). More replicas count against the limit of shards,
/// as in Elasticsearch: here, and in the one change where it is applied (two at once cannot pass it then). The caller
/// waits for the nodes ([`Node::catch_up`]).
fn propose_settings(n: &Node, list: &[Arc<Index>], update: &J, only: Option<(&str, &str)>) -> EsResult<()> {
    let names: Vec<String> = list.iter().map(|i| i.name.clone()).collect();
    #[derive(Serialize)]
    struct Update<'a> {
        op: &'static str,
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        names: Option<&'a [String]>,
        #[serde(skip_serializing_if = "Option::is_none")]
        uuids: Option<Vec<&'a str>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        only: Option<(&'a str, &'a str)>,
        update: &'a J,
    }
    // (masters of an older form would not look at it, and have another state then)
    let only = only.filter(|_| n.masters_know(6));
    if let Some(r) = replicas_of(update) {
        let s = n.sm.get();
        let more = more_copies(&s, &names, r);
        if let Some(reason) = (more > 0)
            .then(|| over_shard_limit(&s, more, 0, n.masters_know(6)))
            .flatten()
        {
            return Err(shard_limit_error(&reason));
        }
    }
    let uuids = n
        .masters_know(4)
        .then(|| list.iter().map(|i| i.uuid.as_str()).collect());
    let send = |name: Option<&str>, names: Option<&[String]>, uuids: Option<Vec<&str>>| {
        let r = n.propose(Update {
            op: "settings_update",
            name,
            names,
            uuids,
            only,
            update,
        })?;
        match r["error"].as_str() {
            Some("shard_limit") => Err(shard_limit_error(r["reason"].as_str().unwrap_or("shard limit reached"))),
            _ => applied(&r),
        }
    };
    if names.is_empty() {
        return Ok(());
    }
    if n.masters_know(2) {
        return send(None, Some(&names), uuids);
    }
    names.iter().try_for_each(|name| send(Some(name), None, None))
}

fn shard_limit_error(reason: &str) -> EsError {
    EsError::new(400, "validation_exception", format!("Validation Failed: 1: {reason};"))
}

/// The document count and rollover numbers of an index, from the nodes of its primaries.
pub(crate) fn rollover_measure(n: &Node, i: &Index) -> EsResult<(u64, (u64, u64, u64))> {
    let shards = cluster_numbers(n, i)?;
    Ok((
        shards.iter().map(|s| s.docs).sum(),
        crate::admin::rollover_numbers_of(&shards),
    ))
}

/// `PUT|DELETE /{index}/_block/{block}`: the setting `index.blocks.{block}` through the cluster state.
fn set_block(n: &Node, expr: &str, block: &str, on: bool) -> EsResult<Response> {
    if !matches!(
        block,
        "write" | "read_only" | "read_only_allow_delete" | "metadata" | "read"
    ) {
        return Err(EsError::illegal(format!("No block found with name {block}")));
    }
    if block == "read" && on {
        return Err(EsError::unsupported("the index read block (index.blocks.read)"));
    }
    let update = json!({ format!("index.blocks.{block}"): if on { json!(true) } else { J::Null } });
    crate::api::check_block_names(expr)?;
    let list = n.server.cat().resolve(expr, false)?;
    if list.is_empty() {
        return crate::api::no_blocks(on);
    }
    let (list, out) = crate::api::blocked_each(list, on);
    if !list.is_empty() {
        propose_settings(n, &list, &update, None)?;
        n.catch_up();
    }
    if on {
        ok(json!({"acknowledged": true, "shards_acknowledged": true, "indices": out}))
    } else {
        ok(json!({"acknowledged": true, "indices": out}))
    }
}

/// The files of an index, which this node read, go to all nodes by the cluster state.
pub(crate) fn put_analysis_files(n: &Node, i: &Index, files: crate::analysis_files::Files) -> EsResult<()> {
    applied(&n.propose_sync(json!({"op": "analysis_files", "name": i.name, "uuid": i.uuid, "files": files}))?)
}

/// The nodes that have a copy of a shard of the index.
pub(crate) fn holders(n: &Node, index: &str) -> Vec<String> {
    let state = n.sm.get();
    let routing = state.indices.get(index).into_iter().flat_map(|m| &m.routing);
    let holders: crate::btree::BTreeSet<String> = routing.flat_map(|r| r.copies()).collect();
    holders.into_iter().collect()
}

/// A change of the state that the leader did not make is an error.
fn applied(r: &J) -> EsResult<()> {
    if let Some(e) = refused_writers(r) {
        return Err(e);
    }
    match r["error"].as_str() {
        // (an index that was deleted meanwhile, or made anew)
        Some("no index") => Err(EsError::index_not_found(r["index"].as_str().unwrap_or("_unknown"))),
        Some("taken") if r["alias"].is_string() => Err(crate::api::alias_name_taken(r["alias"].as_str().unwrap_or(""))),
        Some(e) => Err(EsError::new(
            503,
            "process_cluster_event_exception",
            format!("the cluster state was not changed: {e}"),
        )),
        None => Ok(()),
    }
}

/// Puts the differences of the aliases, and the removal of the indices `gone`, into the cluster state in one step.
pub(crate) fn change_aliases(
    n: &Node,
    before: &crate::api::Aliases,
    after: &crate::api::Aliases,
    gone: &[Arc<Index>],
) -> EsResult<()> {
    let (mut set, mut remove) = (Vec::new(), Vec::new());
    for (a, members) in after {
        for (i, m) in members {
            let m = json!(m);
            if before.get(a).and_then(|b| b.get(i)).is_none_or(|b| json!(b) != m) {
                set.push(json!([a, i, m]));
            }
        }
    }
    for (a, members) in before {
        for i in members.keys() {
            if !after.get(a).is_some_and(|m| m.contains_key(i)) {
                remove.push(json!([a, i]));
            }
        }
    }
    let delete: Vec<J> = gone.iter().map(|i| json!([i.name, i.uuid])).collect();
    if set.is_empty() && remove.is_empty() && delete.is_empty() {
        return Ok(());
    }
    if !n.masters_know(1) {
        // (as the version before did it: in steps)
        applied(&n.propose_sync(json!({"op": "set_aliases", "aliases": after}))?)?;
        return delete_these(n, gone.iter().map(|i| &**i));
    }
    let mut c = json!({"op": "alias_changes", "set": set, "remove": remove, "delete": delete});
    if n.masters_know(4) {
        c["unique"] = true.into();
        c["views"] = true.into();
    }
    if n.masters_know(5) {
        c["writers"] = true.into();
    }
    if n.masters_know(6) {
        c["same"] = true.into();
    }
    applied(&n.propose_sync(c)?)?;
    drop_objects(n, gone.iter().map(|i| i.uuid.clone()).collect());
    Ok(())
}

fn health(n: &Node, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
    let wait = crate::api::health_awaited(req)?;
    let timeout = crate::api::health_timeout(req)?;
    let rank = crate::api::health_rank;
    // (the names of the indices, and whether one that was named is not there)
    let look_up = || -> EsResult<(Option<Vec<String>>, bool)> {
        let Some(i) = idx else { return Ok((None, false)) };
        let cat = n.server.cat();
        let names = cat.resolve(i, true)?.iter().map(|x| x.name.clone()).collect();
        Ok((Some(names), cat.missing_in(i).is_some()))
    };
    let (mut only, mut missing) = look_up()?;
    // (as in Elasticsearch; and there may be many that wait here for an hour, each with what it sent)
    if !req.body.is_empty() {
        return Err(EsError::illegal(format!(
            "request [{} {}] does not support having a body",
            req.method, req.path
        )));
    }
    let also = crate::api::HealthWaits::of(req)?;
    let end = Instant::now() + timeout;
    let mut waits = false;
    // (counted again when the state is another one: many may wait here)
    let mut last: Option<(Arc<CState>, _)> = None;
    loop {
        let s = n.sm.get();
        let known = last.take().filter(|(old, _)| Arc::ptr_eq(old, &s)).map(|l| l.1);
        let health = known.unwrap_or_else(|| s.health(only.as_deref()));
        let (status, ap, a, init, un) = health;
        last = Some((s.clone(), health));
        let status = if missing { "red" } else { status };
        let nodes = s.nodes.values().filter(|x| x.alive).count();
        let timed_out =
            missing || wait.is_some_and(|w| w < rank(status)) || !also.met(nodes as u64, a, a + init + un, init);
        if !timed_out || Instant::now() >= end || rdb_common::holders::is_over() {
            let data = s.nodes.values().filter(|x| x.alive && x.data).count();
            let total = a + init + un;
            let mut b = json!({
                "cluster_name": n.server.conf.cluster_name, "status": status, "timed_out": timed_out,
                "number_of_nodes": nodes, "number_of_data_nodes": data,
                "active_primary_shards": ap, "active_shards": a,
                "relocating_shards": 0, "initializing_shards": init, "unassigned_shards": un, "unassigned_primary_shards": s.those(only.as_deref()).flat_map(|x| &x.1.routing).filter(|r| r.primary.is_none()).count(),
                "delayed_unassigned_shards": 0, "number_of_pending_tasks": 0, "number_of_in_flight_fetch": 0,
                "task_max_waiting_in_queue_millis": 0,
                "active_shards_percent_as_number": if total == 0 { 100.0 } else { a as f64 * 100.0 / total as f64 }
            });
            if matches!(req.param("level"), Some("indices" | "shards")) {
                let mut of = serde_json::Map::new();
                for (name, im) in s.those(only.as_deref()) {
                    let (status, ap, a, init, un) = s.health(Some(std::slice::from_ref(name)));
                    let v = json!({
                        "status": status, "number_of_shards": im.shards, "number_of_replicas": im.replicas,
                        "active_primary_shards": ap, "active_shards": a, "relocating_shards": 0,
                        "initializing_shards": init, "unassigned_shards": un,
                        "unassigned_primary_shards": im.routing.iter().filter(|r| r.primary.is_none()).count()
                    });
                    of.insert(name.clone(), v);
                }
                b["indices"] = J::Object(of);
            }
            return Ok(Response::json(
                if timed_out { 408 } else { 200 },
                serde_json::to_vec(&b).unwrap_or_default(),
            ));
        }
        // (what the stack was used for by the requests before)
        if !std::mem::replace(&mut waits, true) {
            rdb_common::thread::shed_stack(32 << 10);
        }
        std::thread::sleep(Duration::from_millis(100));
        if missing {
            (only, missing) = look_up()?;
            last = None;
        }
    }
}

/// The nodes that are alive, for [`crate::layout`].
pub(crate) fn members(n: &Node) -> Vec<crate::layout::Member> {
    let s = n.sm.get();
    let alive = s.nodes.iter().filter(|(_, x)| x.alive);
    alive
        .map(|(id, x)| crate::layout::Member {
            id: id.clone(),
            name: id.clone(),
            addr: x.addr.clone(),
            zone: x.zone.clone(),
            master: x.master,
            data: x.data,
            draining: x.draining,
        })
        .collect()
}

/// The nodes the cluster knows and that do not answer it.
pub(crate) fn away(n: &Node) -> Vec<String> {
    let s = n.sm.get();
    s.nodes
        .iter()
        .filter(|(_, x)| !x.alive)
        .map(|(id, _)| id.clone())
        .collect()
}

/// The elected master, which a node that is none asks the masters for.
pub(crate) fn leader_of(n: &Node) -> Option<String> {
    n.raft.as_ref().and_then(|r| r.leader()).map(|l| l.0).or_else(|| {
        // (all at once, and they only have to look: a page waits for those that stand still)
        let ask = |a: &String| ask_node_for(n, a, "/_internal/raft/status", Duration::from_secs(1));
        let all = beside(n.conf.masters.iter().map(|m| &m.1).collect(), "a master panicked", ask);
        let mut all = all.into_iter().flatten();
        all.find_map(|v| v["leader"].as_str().map(String::from))
    })
}

/// A GET of the internal protocol; a node that does not answer soon is one that failed.
pub(crate) fn ask_node(n: &Node, addr: &str, path: &str) -> EsResult<J> {
    ask_node_for(n, addr, path, Duration::from_secs(10))
}

/// [`ask_node`], for so long.
pub(crate) fn ask_node_for(n: &Node, addr: &str, path: &str, time: Duration) -> EsResult<J> {
    let r = n.internal_get(addr, path);
    answer_of(addr, r.timeout(time).call())
}

/// Where the copies of these indices are, with the numbers of their shards when they are asked for.
pub(crate) fn shards_of(n: &Node, list: &[Arc<Index>], measured: bool) -> Vec<crate::layout::IndexOf> {
    let mut numbers = match measured {
        // (a page: the numbers of a node that does not answer are left out)
        true => numbers_within(n, list.iter().map(|i| &**i), Some(Duration::from_secs(3))),
        false => HashMap::new(),
    };
    let s = n.sm.get();
    let alive = |id: &str| s.nodes.get(id).is_some_and(|x| x.alive);
    let mut out = Vec::new();
    for i in list {
        let Some(im) = s.indices.get(&i.name) else { continue };
        let mut numbers = numbers.remove(&im.uuid).unwrap_or_default().into_iter();
        let shards = im.routing.iter().map(|r| {
            let copies = r.copies();
            // (the copy of a node that left is not there any more, whether its place is given to another or not yet)
            let copies = copies.into_iter().enumerate().filter(|(_, c)| alive(c));
            let copies: Vec<_> = copies
                .map(|(k, c)| crate::layout::CopyOf {
                    primary: k == 0 && r.primary.is_some(),
                    started: r.is_started(&c),
                    id: format!("{}-{}", im.uuid, r.alloc.get(&c).copied().unwrap_or(0)),
                    node: c,
                })
                .collect();
            let replicas = copies.iter().filter(|c| !c.primary).count();
            crate::layout::ShardOf {
                copies,
                missing: (im.replicas as usize).saturating_sub(replicas),
                numbers: numbers.next().flatten(),
            }
        });
        out.push(crate::layout::IndexOf {
            name: i.name.clone(),
            shards: shards.collect(),
        });
    }
    out
}

// ---- write

/// The operations of a bulk request, the answers to those that are not done, and how long its pipelines took.
type Parsed = (Vec<WOp>, Vec<(usize, String, J)>, Option<Duration>);

struct WOp {
    /// its place in the request
    pos: usize,
    index: Arc<Index>,
    op: ShardOp,
}

/// An operation as the node of the primary gets it.
#[derive(serde::Serialize, serde::Deserialize)]
struct ShardOp {
    action: String,
    id: String,
    #[serde(default)]
    src: String,
    /// `retry_on_conflict` of an update
    #[serde(default)]
    retry: u32,
    /// `if_seq_no` + `if_primary_term`
    #[serde(default)]
    cas: Option<(u64, u64)>,
    #[serde(default)]
    routing: Option<String>,
}

/// The operations of one shard (`_internal/shard/bulk`).
#[derive(serde::Serialize, serde::Deserialize)]
struct ShardBulk {
    uuid: String,
    #[serde(default)]
    name: String,
    shard: u32,
    ops: Vec<ShardOp>,
    #[serde(default)]
    refresh: bool,
    /// the same in all attempts: the primary does the operations once
    #[serde(default)]
    req: Option<String>,
}

/// What an operation takes on its way through the lists of a request, beside its texts.
const LISTED: usize = 4 * std::mem::size_of::<WOp>() + 256;

/// What the answer of one operation takes, in the trees of the shard and of the request.
const ANSWER: usize = 3 << 10;

/// The text of a document (one that is no UTF-8 is refused by the shard, as no JSON).
fn text_of(src: Vec<u8>, action: &str) -> EsResult<String> {
    String::from_utf8(src).map_err(|e| {
        // (the words of the parser, which reads it on a node of its own)
        let why = crate::jsonin::from_slice::<J>(e.as_bytes()).err();
        let (at, why) = why.map_or((1, "invalid UTF-8".to_string()), |e| (e.column(), e.to_string()));
        match action {
            "update" => EsError::x_content(why),
            _ => EsError::document_parsing(format!("[1:{at}] failed to parse: {why}")),
        }
    })
}

fn write_index(n: &Node, name: &str, create: bool, source: Option<&[u8]>) -> EsResult<Arc<Index>> {
    write_index_soon(n, name, create, source, START)
}

/// So long a write waits for the primaries of the index it has made.
const START: Duration = Duration::from_secs(30);

/// [`write_index`] that waits so long for the primaries of an index it makes.
fn write_index_soon(n: &Node, name: &str, create: bool, source: Option<&[u8]>, wait: Duration) -> EsResult<Arc<Index>> {
    crate::scope::check_write(&n.server, name)?;
    // (an index that is made for them stays, whatever becomes of the documents)
    let i = crate::memgov::apart(|| write_index_unchecked(n, name, create, source, wait))?;
    i.check_write_block()?;
    Ok(i)
}

/// Whether writes to `name` go to a data stream (one that exists, or one a template would create).
fn is_stream(n: &Node, name: &str) -> bool {
    crate::datastream::get(&n.server, name).is_some()
        || n.server.with_templates(|t| t.data_stream_template(name).is_some())
}

fn write_index_unchecked(
    n: &Node,
    name: &str,
    create: bool,
    source: Option<&[u8]>,
    wait: Duration,
) -> EsResult<Arc<Index>> {
    if let Some(i) = crate::datastream::write_index(&n.server, name, create, source)? {
        return Ok(i);
    }
    if let Some(i) = n.server.cat().write_index(name)? {
        return Ok(i);
    }
    // auto-creation, as with action.auto_create_index
    crate::api::valid_index_name(name)?;
    n.server.with_templates(|t| t.check_auto_create(name))?;
    // losing the race to a concurrent creation of the same index is fine; hitting the shard limit is an error
    created(name, &create_index_cmd(n, name, &J::Null, Making::default())?)?;
    wait_primaries(n, name, wait);
    n.server
        .cat()
        .write_index(name)?
        .ok_or_else(|| EsError::index_not_found(name))
}

/// Runs a part of a search of another node.
fn reading_part<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    // (it ends with the request, too)
    let mode = crate::exec::Mode::current();
    crate::pools::reading(|| crate::util::names_of_part(|| mode.run(f)))
}

/// A shard query of another node: the result after the number of its form ([`WIRE`]).
fn shard_query_wire(n: &Node, b: &J) -> EsResult<Vec<u8>> {
    if b["wire"] != json!(WIRE) {
        return Err(other_wire(&n.conf.id));
    }
    /// The snapshot of an answer that is not sent.
    struct Unsent<'a>(&'a Node, Option<String>);
    impl Drop for Unsent<'_> {
        fn drop(&mut self) {
            if let Some(token) = self.1.take().filter(|t| !t.is_empty()) {
                self.0.free_ctxs(&[token]);
            }
        }
    }
    let (result, token) = n.shard_query(b)?;
    let mut unsent = Unsent(n, Some(token));
    let mut out = WIRE.to_le_bytes().to_vec();
    // (a node of version 1.3 does not know all the values the scripts of this one have)
    crate::painless::written(b["script_values"] != true, || {
        bincode::serialize_into(&mut out, &(&result, unsent.1.as_deref().unwrap_or(""))).map_err(err500)
    })?;
    unsent.1 = None;
    Ok(out)
}

/// What became of a publication.
pub struct Published {
    pub seq: u64,
    /// This node was the primary to the end, and no copy is left without it. (Else what is in the store is of a primary
    /// that was: the one there is now has to publish.)
    pub everywhere: bool,
}

/// So long a request follows the primary of a shard that moves from node to node.
const PRIMARY_MOVES: Duration = Duration::from_secs(10);

/// Whether the error says that the primary of a shard is not, or not yet, where it was looked for.
fn no_primary_there(e: &EsError) -> bool {
    matches!(
        e.typ.as_str(),
        "shard_not_in_primary_mode_exception" | "unavailable_shards_exception" | "node_not_connected_exception"
    )
}

/// [`Node::publish`] for who needs it to be seen on all copies.
fn publish_everywhere(n: &Node, index: &Arc<Index>, shard: u32) -> EsResult<u64> {
    let done = n.publish(index, shard)?;
    match done.everywhere {
        true => Ok(done.seq),
        false => Err(EsError::new(
            503,
            "shard_not_in_primary_mode_exception",
            format!(
                "[{}][{shard}] the primary is not on [{}] any more",
                index.name, n.conf.id
            ),
        )),
    }
}

/// Publishes the primaries of an index. Of every shard: the manifest its primary has then in the object store (None: the
/// node is of a version that does not say it), or why there is none.
/// `version`: of the state the primaries must have by then.
pub(crate) fn publish_shards(n: &Node, i: &Index, version: Option<u64>) -> Vec<Result<Option<String>, String>> {
    let publish = |sh: u32| {
        let mut b = json!({"uuid": i.uuid, "shard": sh});
        if let Some(v) = version {
            b["version"] = v.into();
        }
        n.ask_primary(&i.uuid, sh, "/_internal/shard/publish", &b)
            .map(|r| r["manifest"].as_str().map(String::from))
            .map_err(|e| e.reason)
    };
    rdb_common::thread::side_by_side((0..i.shard_count()).collect(), publish)
        .into_iter()
        .map(|r| r.unwrap_or_else(|_| Err("its publication ended without an answer".into())))
        .collect()
}

/// Send operations to primary copies (in parallel by shard), retrying on primary change.
/// `held`: bytes that what the answer has already will take.
fn send_ops(n: &Node, ops: Vec<WOp>, refresh: bool, held: usize) -> EsResult<Vec<(usize, String, J)>> {
    // (from the first shard on nothing is refused: the texts sent to the nodes and the answers have to have their place)
    let ids = |o: &WOp| util::escaped(&o.op.id) + o.op.routing.as_deref().map_or(0, util::escaped);
    let ids: usize = ops.iter().map(ids).sum();
    let text: usize = ops.iter().map(|o| util::escaped(&o.op.src)).sum::<usize>() + ids;
    let answer: usize = ops.iter().map(|o| ANSWER + o.index.name.len()).sum::<usize>() + 3 * ids;
    let all = answer + 2 * text + held + ops.len() * LISTED;
    crate::memgov::check_room(all, "<bulk>")?;
    crate::memgov::granted(all - held);
    let mut groups: BTreeMap<(String, u32), (Vec<usize>, ShardBulk)> = BTreeMap::new();
    for WOp { pos, index, op } in ops {
        let sh = index.shard_of(&op.id, op.routing.as_deref());
        let (at, bulk) = groups.entry((index.name.clone(), sh)).or_insert_with(|| {
            let bulk = ShardBulk {
                uuid: index.uuid.clone(),
                name: index.name.clone(),
                shard: sh,
                ops: Vec::new(),
                refresh,
                req: Some(util::new_id()),
            };
            (Vec::new(), bulk)
        });
        at.push(pos);
        bulk.ops.push(op);
    }
    crate::memgov::commit();
    type Group = ((String, u32), (Vec<usize>, ShardBulk));
    let results = rdb_common::thread::side_by_side(
        groups.into_iter().collect(),
        |((name, sh), (at, body)): Group| -> Vec<(usize, String, J)> {
            let mut last = EsError::new(
                503,
                "unavailable_shards_exception",
                format!("[{name}][{sh}] primary shard is not active"),
            );
            // (the other shards have done their part: only the operations of this one fail)
            let failed = |e: &EsError| -> Vec<(usize, String, J)> {
                crate::memgov::granted(at.len() * (LISTED + ANSWER));
                at.iter()
                    .zip(&body.ops)
                    .map(|(pos, o)| (*pos, o.action.clone(), crate::api::Server::item_err(&name, &o.id, e)))
                    .collect()
            };
            // (a try whose answer did not arrive may have been done)
            let mut sent = false;
            for attempt in 0..40 {
                let s = n.sm.get();
                // (deleted, and maybe made anew: its primary is not waited for)
                let index = s.indices.get(&name).filter(|im| im.uuid == body.uuid);
                if index.is_none() {
                    return failed(&EsError::index_not_found(&name));
                }
                let prim = index
                    .and_then(|im| im.routing.get(sh as usize))
                    .filter(|r| r.primary.as_ref().is_some_and(|p| r.is_started(p)))
                    .and_then(|r| r.primary.clone());
                if let Some(p) = prim {
                    let res = if p == n.conf.id {
                        // (no answer gets lost on the way: it need not be kept. As on another node it is a
                        // request of its own, which may end until it changes something)
                        crate::memgov::job(|| shard_bulk(n, &body))
                    } else {
                        n.node_addr(&p).map_or(Err(last.clone()), |a| {
                            let text = crate::api::guarded_reading(|| serde_json::to_string(&body).map_err(err500))?;
                            n.post_text(&a, "/_internal/shard/bulk", text)
                        })
                    };
                    match res {
                        Ok(mut v) => {
                            // (its part of what was asked for)
                            crate::memgov::granted(at.len() * LISTED);
                            let items = match v["items"].take() {
                                J::Array(items) => items,
                                _ => vec![],
                            };
                            return at
                                .iter()
                                .zip(&body.ops)
                                .zip(items)
                                .map(|((pos, o), it)| (*pos, o.action.clone(), it))
                                .collect();
                        }
                        // (the primary has no memory for them: they were refused before the first of them)
                        Err(e) if !sent && (e.status == 400 || e.typ == "circuit_breaking_exception") => {
                            return failed(&e)
                        }
                        Err(e) => {
                            sent = true;
                            last = e;
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(250.min(50 * (attempt + 1))));
            }
            failed(&last)
        },
    );
    let mut out = Vec::new();
    for r in results {
        out.extend(r.map_err(|p| ended(p, "bulk worker panicked"))?);
    }
    out.sort_by_key(|x| x.0);
    Ok(out)
}

/// How far a shard bulk came whose operations could not all be made safe: a store or masters that did not answer. The
/// operations are done on the primary, and the same request, sent again, goes on from there: done twice, an update would
/// count twice.
#[derive(Default)]
struct Unfinished {
    term: u64,
    /// the operations that are done, and their answers
    done: usize,
    items: Vec<J>,
    /// what became of the operation at `done`, if only its document could not be read for the replicas
    outcome: Option<(crate::index::OpOutcome, u16)>,
    /// operations that no replica has yet
    rops: Vec<ReplicaOp>,
    /// operations that were not taken by all replicas, or not by the store
    journal: Option<Journal>,
    /// copies that did not take a part, and that the masters have removed since
    gone: Gone,
    /// nothing but this copy holds the operations: they have to be published before they are acknowledged
    publish: bool,
    /// the answers that say how many copies have the operation
    told: usize,
}

impl Unfinished {
    /// About what it takes.
    fn bytes(&self) -> usize {
        let items: usize = self.items.iter().map(crate::util::json_heap).sum();
        let ops: usize = self.rops.iter().map(ReplicaOp::bytes).sum();
        512 + items + ops + self.journal.as_ref().map_or(0, |j| j.text.len())
    }
}

/// Primary copy: [`shard_bulk_on`], from where an earlier attempt of the same request stopped.
fn shard_bulk(n: &Node, b: &ShardBulk) -> EsResult<J> {
    let Some(id) = b.req.as_deref() else {
        return shard_bulk_on(n, b, &mut Unfinished::default());
    };
    let kept = n.unfinished.lock().ok().and_then(|mut u| {
        u.retain(|_, (at, _)| at.elapsed() < BULK_DEDUPE_TTL);
        u.remove(id)
    });
    let mut at = kept.map(|k| k.1).unwrap_or_default();
    let r = shard_bulk_on(n, b, &mut at);
    // (not what never began)
    if r.is_err() && (at.done > 0 || at.outcome.is_some()) {
        if let Ok(mut u) = n.unfinished.lock() {
            u.insert(id.to_string(), (Instant::now(), at));
            // (the oldest go first: what is asked again then is done again, as after the time they are kept)
            let mut all: usize = u.values().map(|(_, x)| x.bytes()).sum();
            while all > bulk_dedupe_bytes() && u.len() > 1 {
                let old = u.iter().min_by_key(|(_, x)| x.0).map(|(k, _)| k.clone());
                let Some(gone) = old.and_then(|k| u.remove(&k)) else {
                    break;
                };
                all = all.saturating_sub(gone.1.bytes());
            }
        }
    }
    r
}

/// Applies operations, sends the journal to replicas, on new fields — agrees the mapping.
fn shard_bulk_on(n: &Node, b: &ShardBulk, at: &mut Unfinished) -> EsResult<J> {
    let (uuid, sh) = (b.uuid.clone(), b.shard);
    let not_primary = || {
        EsError::new(
            503,
            "shard_not_in_primary_mode_exception",
            format!("[{uuid}][{sh}] not a started primary on [{}]", n.conf.id),
        )
    };
    if !n.is_local_primary(&uuid, sh) {
        return Err(not_primary());
    }
    let index = n.index_by_uuid(&uuid)?;
    // (the node that sent them did not know yet, or is of a version that has no closed indices. What has begun is ended)
    if index.is_closed() && at.done == 0 && at.outcome.is_none() {
        return Err(EsError::index_closed(&index.name, &index.uuid));
    }
    crate::memgov::check_room(b.ops.len() * ANSWER, "<bulk>")?;
    crate::memgov::granted(b.ops.len() * ANSWER);
    // dynamic fields: agreed through the masters before anything is written (under the shard lock only what the
    // operations do not show, the fields a script adds)
    // (the masters may have to be asked: not for each operation, and not while others wait for the shard)
    let fix: fn() -> crate::mapping::Fixed = match (n.masters_know(2), n.masters_know(5)) {
        (true, true) => crate::mapping::fix,
        (true, false) => crate::mapping::fix_but_constants,
        (false, _) => crate::mapping::fix_columns,
    };
    let mut ready = n.server.pool.install(|| ready_docs(&index, &b.ops, at.done, fix));
    let waits = |i: usize| i >= at.done && ready.get(i).is_none_or(Option::is_none);
    if b.ops.iter().enumerate().any(|(i, o)| o.action != "delete" && waits(i)) {
        NewFields::of(&index, &b.ops, &waits).agree(n, &index)?;
    }
    let lock = n.shard_lock(&uuid, sh);
    let _g = lock.wait();
    // re-check under the shard lock: the copy may have been removed (and its shard cleared) meanwhile
    if !n.is_local_primary(&uuid, sh) {
        return Err(not_primary());
    }
    let my_term = n
        .copies
        .lock()
        .ok()
        .and_then(|c| c.get(&(uuid.clone(), sh)).map(|c| c.term))
        .unwrap_or(0);
    // (the role went and came back: another copy may have done them since, or never heard of them)
    if at.term != my_term {
        *at = Unfinished {
            term: my_term,
            ..Unfinished::default()
        };
    }
    // (closed or blocked while the operations were on their way. What has begun is ended)
    if at.done == 0 && at.outcome.is_none() && at.journal.is_none() {
        index.check_write_block()?;
    }
    let mut kept = crate::error::KeptErrors::new();
    let srv = &n.server;
    // the bytes of the documents in `at.rops`
    let mut journal = 0;
    let mut replicas = Replicas {
        index: &index,
        shard: sh,
        term: my_term,
    };
    if at.journal.is_some() {
        replicas.send(n, at)?;
    }
    // (once one was refused for want of memory all after it are: a later operation on a document must not overtake an
    // earlier one that the client sends again)
    let mut full: Option<EsError> = None;
    for (i, o) in b.ops.iter().enumerate().skip(at.done) {
        let (action, id, src, cas) = (o.action.as_str(), &o.id, o.src.as_bytes(), o.cas);
        let routing = o.routing.as_deref();
        // (what is done goes to the replicas whatever it takes: as a text of twice its size, made of a copy)
        let texts = src.len() + id.len() + routing.map_or(0, str::len);
        let takes = 4 * texts + crate::index::NewDoc::HANDED_ON;
        if full.is_none() {
            full = crate::memgov::check_room(takes, "<bulk>").err();
        }
        // (one that is done is never refused)
        if let Some(e) = full.as_ref().filter(|_| at.outcome.is_none()) {
            at.items.push(crate::api::Server::item_err(&index.name, id, e));
            at.done += 1;
            continue;
        }
        crate::memgov::granted(takes);
        let got = std::cell::RefCell::new(None);
        let mut apply = || -> EsResult<(crate::index::OpOutcome, u16)> {
            match action {
                "index" | "create" => {
                    let out = match ready.get_mut(i).and_then(Option::take) {
                        Some((text, doc)) => index.index_doc(id.clone(), text, doc, action == "create", cas)?,
                        None => {
                            srv.do_index(&index, Some(id.clone()), src, action == "create", cas, routing)?
                                .1
                        }
                    };
                    let st = if matches!(out.result, crate::index::OpResult::Created) {
                        201
                    } else {
                        200
                    };
                    Ok((out, st))
                }
                "delete" => {
                    let out = index.delete_doc_cas(id, routing, cas)?;
                    let st = if matches!(out.result, crate::index::OpResult::NotFound) {
                        404
                    } else {
                        200
                    };
                    Ok((out, st))
                }
                _ => {
                    let body: J = crate::api::guarded_reading(|| {
                        crate::jsonin::from_slice(src).map_err(|e| EsError::x_content(e.to_string()))
                    })?;
                    let (out, g) = srv.do_update(&index, id, routing, &body, o.retry, cas)?;
                    *got.borrow_mut() = g;
                    let st = if matches!(out.result, crate::index::OpResult::Created) {
                        201
                    } else {
                        200
                    };
                    Ok((out, st))
                }
            }
        };
        // (an operation that takes too much ends here, as an item with an error: those before it were done, and their
        // journal has to reach the replicas)
        let mut apply = || crate::memgov::guarded(&mut apply);
        // a primary copy takes no fields but those the masters have
        let fixed = fix();
        let mut res = match at.outcome.take() {
            Some(done) => Ok(done),
            None => apply(),
        };
        for _ in 0..3 {
            if !res.as_ref().is_err_and(crate::mapping::is_not_agreed) {
                break;
            }
            let new = crate::api::guarded_reading(|| {
                let v = crate::jsonin::from_slice::<J>(src).map_err(err500)?;
                let made = match action {
                    "index" | "create" => Some(v),
                    _ if v.get("script").is_some() => srv.scripted_doc(&index, id, routing, &v)?,
                    _ => Some(v["doc"].clone()),
                };
                let new = NewFields::new(&index);
                made.iter().try_for_each(|d| new.look(d))?;
                Ok(new)
            });
            res = new.and_then(|new| new.agree(n, &index)).and_then(|_| apply());
        }
        drop(fixed);
        match res {
            Ok((out, st)) => {
                match out.result {
                    crate::index::OpResult::Deleted => at.rops.push(ReplicaOp::Delete {
                        id: id.clone(),
                        seq_no: out.seq_no,
                        version: out.version,
                    }),
                    // (its version keeps older writes away on every copy)
                    crate::index::OpResult::NotFound
                        if matches!(cas, Some((_, crate::index::EXTERNAL | crate::index::EXTERNAL_GTE))) =>
                    {
                        at.rops.push(ReplicaOp::Delete {
                            id: id.clone(),
                            seq_no: out.seq_no,
                            version: out.version,
                        })
                    }
                    crate::index::OpResult::NotFound | crate::index::OpResult::Noop => {}
                    _ => {
                        // (it was done: the replicas get it, or are told to go)
                        let whole = matches!(action, "index" | "create");
                        let (source, routing) = if whole {
                            (src.to_vec(), o.routing.clone())
                        } else {
                            match crate::memgov::acknowledged(|| index.get_doc(id, routing, true)) {
                                Ok(d) => (
                                    d.map(|x| x.0.to_vec()).unwrap_or_default(),
                                    index.get_routing(id, routing).map(|r| r.to_string()),
                                ),
                                Err(e) => {
                                    at.outcome = Some((out, st));
                                    return Err(e);
                                }
                            }
                        };
                        // (the document came from trees that took more than its copies here, and are gone)
                        crate::memgov::granted(4 * source.len());
                        journal += source.len() + id.len() + routing.as_ref().map_or(0, String::len);
                        at.rops.push(match routing {
                            Some(r) => ReplicaOp::IndexRouted {
                                id: id.clone(),
                                source,
                                seq_no: out.seq_no,
                                version: out.version,
                                routing: r,
                            },
                            None => ReplicaOp::Index {
                                id: id.clone(),
                                source,
                                seq_no: out.seq_no,
                                version: out.version,
                            },
                        });
                    }
                }
                let mut item = crate::api::Server::item_ok(&index, id, &out, st, b.refresh);
                if let Some(g) = got.take() {
                    item["get"] = g;
                }
                at.items.push(item);
            }
            Err(e) => {
                if crate::api::short_of_memory(&e) {
                    full = Some(e.clone());
                }
                at.items
                    .push(crate::api::Server::item_err(&index.name, id, &kept.keep(e)))
            }
        }
        at.done += 1;
        if journal >= JOURNAL_PART {
            journal = 0;
            replicas.send(n, at)?;
        }
    }
    replicas.send(n, at)?;
    let publish = b.refresh || at.publish;
    drop(_g);
    if at.publish {
        crate::obs::count("degraded_sync_publishes_total", &[("index", &index.name)], 1);
    }
    if publish {
        let done = n.publish(&index, sh);
        match done {
            // (what was published is that of a primary that was, and nothing else has the operations)
            Ok(p) if at.publish && !p.everywhere => {
                return Err(EsError::new(
                    503,
                    "shard_not_in_primary_mode_exception",
                    format!("[{}][{sh}] the primary is not on [{}] any more", index.name, n.conf.id),
                ));
            }
            Ok(p) if p.everywhere || !b.refresh => {}
            Err(e) if at.publish || !no_primary_there(&e) => {
                // (the operations are done: this is no refusal of them, whatever it was. The same request goes on from
                // here)
                return Err(match e.status {
                    503 => e,
                    _ => EsError::new(503, "unavailable_shards_exception", e.reason),
                });
            }
            // (the operations are done and other copies, or the store, have them: whoever is the primary now makes them
            // visible. Sent again they would be done twice)
            _ => {
                let ask = json!({"uuid": uuid, "shard": sh});
                if let Err(e) = n.ask_primary(&uuid, sh, "/_internal/shard/publish", &ask) {
                    rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Warn, "the refresh after a bulk failed";
                        index = index.name.as_str(), shard = sh as u64, error = e.reason.as_str());
                }
            }
        }
    }
    Ok(util::object([("items", std::mem::take(&mut at.items).into())]))
}

/// So many bytes of documents go to the replicas at once.
const JOURNAL_PART: usize = 4 << 20;

/// The object that says that a term of a shard is over.
fn over(uuid: &str, shard: u32, term: u64) -> String {
    format!("idx/{uuid}/{shard}/over/{term:010}")
}

/// The way of the operations of one request to the other copies of the shard, in parts.
struct Replicas<'a> {
    index: &'a Index,
    shard: u32,
    term: u64,
}

/// Operations as the replicas and the store get them. (Taken twice they are as taken once: each has its number.)
struct Journal {
    text: Arc<Vec<u8>>,
    /// the first and the last number
    lo: u64,
    hi: u64,
}

impl Journal {
    fn of(rops: Vec<ReplicaOp>) -> EsResult<Journal> {
        let (lo, hi) = rops.iter().fold((u64::MAX, 0u64), |(lo, hi), op| {
            let q = op.seq_no();
            (lo.min(q), hi.max(q))
        });
        let text = Arc::new(bincode::serialize(&rops).map_err(err500)?);
        Ok(Journal { text, lo, hi })
    }
}

impl Replicas<'_> {
    /// Sends the operations of `at` that were done here, synchronously and under the shard lock: that keeps their order.
    /// What fails stays in `at`, to be sent again.
    fn send(&mut self, n: &Node, at: &mut Unfinished) -> EsResult<()> {
        // (nothing but the network may keep them from the replicas)
        crate::memgov::unstoppable(|| {
            let replicas = self.send_held(n, at)?;
            for it in at.items.iter_mut().skip(at.told) {
                let of = &mut it["_shards"];
                if of["successful"] == 1 {
                    let all = of["total"].as_u64().unwrap_or(1);
                    of["successful"] = json!((1 + replicas as u64).min(all));
                }
            }
            at.told = at.items.len();
            Ok(())
        })
    }

    /// The replicas that have them.
    fn send_held(&mut self, n: &Node, at: &mut Unfinished) -> EsResult<usize> {
        if at.journal.is_none() {
            if at.rops.is_empty() {
                return Ok(0);
            }
            at.journal = Some(Journal::of(std::mem::take(&mut at.rops))?);
        }
        let Some(j) = &at.journal else { return Ok(0) };
        let (wal, lo, hi) = (&j.text, j.lo, j.hi);
        let (index, sh, uuid) = (self.index, self.shard, &self.index.uuid);
        let s = n.sm.get();
        let Some(im) = s.indices.get(&index.name).filter(|im| im.uuid == index.uuid) else {
            return Ok(0);
        };
        let r = &im.routing[sh as usize];
        // the state snapshot must still name this node as the primary of the copy's term; otherwise the role moved
        // on while the operations were applied: they are not acknowledged (the client retries on the new primary)
        if r.primary.as_deref() != Some(n.conf.id.as_str()) || r.term != self.term {
            return Err(EsError::new(
                503,
                "shard_not_in_primary_mode_exception",
                format!("[{uuid}][{sh}] not a started primary on [{}]", n.conf.id),
            ));
        }
        let to = still_to_send(r, &at.gone);
        // (where the operations of this term begin: a copy that has others from there on, which the last primary did not get
        // to all, is made anew. This one has had none of the term but under the lock of the shard)
        let from = {
            let mut c = n.copies.lock().map_err(err500)?;
            match c.get_mut(&(uuid.to_string(), sh)) {
                Some(c) if c.ops.0 < r.term => {
                    c.ops = (r.term, lo);
                    Some(lo)
                }
                Some(c) if c.ops.0 == r.term && c.ops.1 > 0 => Some(c.ops.1),
                _ => None,
            }
        };
        // (`state`, `allocs`: for [`Node::copy_here`])
        let head =
            json!({"uuid": uuid, "shard": sh, "term": r.term, "from": from, "state": s.version, "allocs": r.alloc})
                .to_string();
        let send = |rep: &String| -> Option<(String, bool)> {
            let sent = match s.nodes.get(rep) {
                Some(x) => n.post_ops(&x.addr, &head, wal, x.form < 6),
                None => return Some((rep.clone(), false)),
            };
            let e = sent.err()?;
            if e.typ == "stale_primary_term_exception" {
                return Some((rep.clone(), true));
            }
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "replication to replica failed";
                index = index.name.as_str(), shard = sh as u64, replica = rep.as_str(), error = format!("{}: {}", e.typ, e.reason).as_str());
            Some((rep.clone(), false))
        };
        let failed: Vec<(String, bool)> = match to[..] {
            [] => Vec::new(),
            [rep] => send(rep).into_iter().collect(),
            _ => rdb_common::thread::scope(|sc| {
                let send = &send;
                let hs: Vec<_> = to.iter().map(|&rep| sc.spawn(move || send(rep))).collect();
                // (a copy whose thread ended without an answer did not say that it has them)
                hs.into_iter()
                    .zip(&to)
                    .filter_map(|(h, &rep)| h.join().unwrap_or_else(|_| Some((rep.clone(), false))))
                    .collect()
            }),
        };
        // the replica did not accept the journal — before acknowledging the client it must be removed via the master
        // (otherwise it could be promoted without these operations); on failure — the client gets an error (ADR-0032)
        if failed.iter().any(|f| f.1) {
            // this copy is no longer primary: operations are not acknowledged, the client will retry on the new primary
            return Err(EsError::new(
                503,
                "shard_not_in_primary_mode_exception",
                format!(
                    "[{}][{sh}] primary term {} is stale on [{}]",
                    index.name, r.term, n.conf.id
                ),
            ));
        }
        // durability when no started replica holds these operations (all failed, or none started yet): there is no
        // local translog, so before acknowledging, the primary publishes them to the object store (ADR-0032)
        let acked = to.len() - failed.len();
        let started_acked = to
            .iter()
            .filter(|x| r.is_started(x) && !failed.iter().any(|f| f.0 == ***x))
            .count();
        for (rep, _) in failed {
            crate::obs::count(
                "replication_failures_total",
                &[("index", &index.name), ("kind", "ops")],
                1,
            );
            let alloc = alloc_of(r, &rep);
            let heard = n.fail_copy(index, sh, &rep, r.term, alloc).map_err(|e| {
                EsError::new(
                    503,
                    "replication_failed_exception",
                    format!(
                        "[{}][{sh}] replica [{rep}] failed and could not be removed: {}",
                        index.name, e.reason
                    ),
                )
            })?;
            // (the copy that did not answer, or had no memory to look at the term, may be the primary now: whatever
            // its error was, it is the masters who know)
            if heard == J::Bool(false) {
                return Err(EsError::new(
                    503,
                    "shard_not_in_primary_mode_exception",
                    format!(
                        "[{}][{sh}] primary term {} is stale on [{}]",
                        index.name, r.term, n.conf.id
                    ),
                ));
            }
            at.gone.insert((rep, alloc));
        }
        if n.conf.wal {
            // journal object before the acknowledgement: an empty primary recovering from storage replays the
            // journals newer than the manifest (ADR-0032); removed by GC once a manifest covers them
            let name = format!(
                "idx/{uuid}/{sh}/wal/{:010}-{lo:016}-{hi:016}-{}.bin",
                r.term,
                util::new_id()
            );
            n.store.put(&name, wal).map_err(|e| {
                EsError::new(
                    503,
                    "translog_exception",
                    format!("[{}][{sh}] journal not persisted: {}", index.name, e.reason),
                )
            })?;
            crate::obs::count("wal_writes_total", &[("index", &index.name)], 1);
            if started_acked == 0 {
                n.check_term(index, sh, r.term)?;
            }
        } else if started_acked == 0 {
            at.publish = true;
        }
        // a former primary that is cut off from the masters, but not from the store, may still publish what it could not
        // replicate, under the same numbers as the operations of this term: a recovery would take its manifest and leave
        // out the journals up to there. The first operations of a term are acknowledged with a manifest of the term,
        // which comes after all of the terms before it (ADR-0032)
        if r.term > 1 && !n.fenced(uuid, sh, r.term) {
            at.publish = true;
        }
        at.journal = None;
        Ok(acked)
    }
}
/// The command that gives an index the fields of a mapping. (No tree is made of it on the way to its text.)
#[derive(Serialize)]
struct MappingMerge<'a> {
    op: &'static str,
    name: &'a str,
    mapping: &'a Mapping,
    /// with the fields that have no column: masters before form 2 ([`STATE_FORM`]) would leave them out, and the states
    /// of the masters would differ
    all: bool,
    /// with the values of fields `constant_keyword`: of masters of form 5
    #[serde(skip_serializing_if = "Option::is_none")]
    constants: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    uuid: Option<&'a str>,
}

/// The documents of operations from `from` on made ready to be written, side by side and while nobody waits for the
/// shard: whole ones that bring no field. The others, those that are refused too, are looked at one after the other when
/// it is their turn, and so are those beyond what may be held at once.
fn ready_docs(index: &Index, ops: &[ShardOp], from: usize, fix: fn() -> crate::mapping::Fixed) -> Vec<Option<Ready>> {
    use rayon::prelude::*;
    let most = crate::memgov::sizes().bulk_window;
    let mut bytes = 0usize;
    let fits = ops.iter().skip(from).take_while(|o| {
        bytes = bytes.saturating_add(256 + o.src.len());
        bytes <= most
    });
    let end = from + fits.count();
    let known = index.mapping();
    let ready = |(i, o): (usize, &ShardOp)| -> EsResult<Option<Ready>> {
        if i < from || !matches!(o.action.as_str(), "index" | "create") {
            return Ok(None);
        }
        let Ok(v) = crate::jsonin::from_str::<J>(&o.src) else {
            return Ok(None);
        };
        if !v.as_object().is_some_and(|o| known.knows_all_of("", o)) {
            return Ok(None);
        }
        index.check_routing(&o.id, o.routing.as_deref())?;
        crate::join::routing_check(index, &v, o.routing.is_some())?;
        crate::api::Server::check_id(Some(&o.id))?;
        let _fixed = fix();
        let mut doc = index.parse_doc(&v)?;
        doc.set_routing(o.routing.clone())?;
        Ok(Some((Arc::from(o.src.as_bytes()), doc)))
    };
    // (a thread that waits for the parts of a search does some of these meanwhile: the end of that search is not theirs)
    let mode = crate::exec::Mode::current();
    let one = |x| mode.run(|| crate::memgov::guarded(|| ready(x)).ok().flatten());
    let all = || Ok(ops[..end].par_iter().enumerate().map(one).collect());
    crate::memgov::guarded(all).unwrap_or_default()
}

/// The text and the values of a document that [`ready_docs`] has parsed.
type Ready = (Arc<[u8]>, crate::index::ParsedDoc);

/// The fields that documents add to the mapping of an index, found on a copy of it.
struct NewFields {
    known: Arc<crate::mapping::Mapping>,
    probe: Index,
}

impl NewFields {
    fn new(index: &Index) -> NewFields {
        let known = index.mapping();
        let probe = index.learner(known.clone());
        NewFields { known, probe }
    }

    /// The fields of the documents of these operations (those that `waits` names) but those that are refused, which are told why when they are
    /// written. All are looked at on one copy. What a refused one has added is in it, too: then once more without that
    /// one, and if that goes on with a copy for each document that adds something.
    fn of(index: &Index, ops: &[ShardOp], waits: &dyn Fn(usize) -> bool) -> NewFields {
        const TRIES: usize = 3;
        let _own = crate::mapping::unfixed();
        let mut refused = HashSet::new();
        for t in 0.. {
            let new = NewFields::new(index);
            let mut again = false;
            for (i, o) in ops
                .iter()
                .enumerate()
                .filter(|(i, o)| o.action != "delete" && waits(*i))
            {
                // (one that takes too much is refused as well)
                let _ = crate::api::guarded_reading(|| {
                    let Ok(v) = crate::jsonin::from_str::<J>(&o.src) else {
                        return Ok(());
                    };
                    let one = (o.action != "update").then_some(&v);
                    let docs = one
                        .into_iter()
                        .chain(crate::api::Server::update_docs(&v).filter(|_| one.is_none()));
                    for (k, doc) in docs.enumerate() {
                        // (most bring nothing: they are parsed once, when they are written)
                        if doc.as_object().is_some_and(|o| new.known.knows_all_of("", o)) {
                            continue;
                        }
                        if t == TRIES {
                            let _ = new.look(doc);
                        } else if !refused.contains(&(i, k))
                            && crate::memgov::guarded(|| new.probe.parse_doc(doc)).is_err()
                        {
                            refused.insert((i, k));
                            again |= new.has_learned();
                        }
                    }
                    Ok(())
                });
            }
            if t == TRIES || !again && new.check().is_ok() {
                return new;
            }
        }
        unreachable!("the last try returns")
    }

    fn has_learned(&self) -> bool {
        !Arc::ptr_eq(&self.known, &self.probe.mapping())
    }

    /// Whether the index may have what was learned. (That looks at the whole mapping: only if anything was.)
    fn check(&self) -> EsResult<()> {
        match self.has_learned() {
            true => {
                let learned = self.probe.mapping();
                learned.check_learned(&self.known)?;
                let settings = self.probe.settings.read().map_err(|_| EsError::illegal("settings"))?;
                // (the names in the new fields were looked up as they were added; where they may copy to is seen on the whole
                // mapping alone, and few have such fields: the others are spared the copy)
                match learned.fields.values().any(|f| !f.copy_to.is_empty()) {
                    true => crate::api::guarded_reading(|| (*learned).clone().resolve(&settings)),
                    false => Ok(()),
                }
            }
            false => Ok(()),
        }
    }

    /// The error is that of the document: the masters are not asked for the fields of one that is refused.
    fn look(&self, doc: &J) -> EsResult<()> {
        // (its own limits hold for what it learns, also for a document whose write waits for the fields)
        let _own = crate::mapping::unfixed();
        let before = self.probe.mapping();
        let r = crate::memgov::guarded(|| {
            self.probe.parse_doc(doc)?;
            match Arc::ptr_eq(&before, &self.probe.mapping()) {
                true => Ok(()),
                false => self.check(),
            }
        });
        if r.is_err() {
            self.probe.mapping.put_own(before);
        }
        r
    }

    /// Gives them their columns through the masters.
    fn agree(self, n: &Node, index: &Index) -> EsResult<()> {
        let learned = self.probe.mapping();
        if self.has_learned() && learned.learned_over(&self.known) {
            check_types(n, &learned)?;
            let name = &index.name;
            let all = n.masters_know(2);
            // (see `mapping::fix_columns` for those without columns)
            if all || learned.columns_over(&self.known) {
                drop(self);
                applied(&n.propose_sync(MappingMerge {
                    op: "mapping_merge",
                    name,
                    mapping: &learned,
                    all,
                    constants: n.masters_know(5).then_some(true),
                    uuid: n.masters_know(4).then_some(index.uuid.as_str()),
                })?)?;
            }
        }
        Ok(())
    }
}

/// Segments that a manifest will name soon, with their files as in a manifest ([`Node::send_ahead`]).
#[derive(Serialize, Deserialize)]
struct AheadFiles {
    uuid: String,
    shard: u32,
    segs: Vec<(String, Vec<(String, u64, u32)>)>,
}

/// The manifest `name` for a replica.
#[derive(Serialize, Deserialize)]
struct NewManifest<'a, M> {
    #[serde(default)]
    uuid: std::borrow::Cow<'a, str>,
    #[serde(default)]
    shard: u32,
    manifest: M,
    name: Option<std::borrow::Cow<'a, str>>,
    /// The state the primary goes by, and the allocations of the copies in it ([`Node::copy_here`]; not of a node of 1.6).
    #[serde(default)]
    state: u64,
    #[serde(default)]
    allocs: BTreeMap<String, u64>,
}

/// What the primary says of the operations it sends, when they are the body ([`Node::post_ops`]).
const OPS_HEAD: &str = "x-ryntar-ops";

/// The operations that a primary sends, and what it says of them.
fn sent_ops(req: &Request) -> EsResult<(J, Vec<ReplicaOp>)> {
    crate::api::guarded_reading(|| {
        let wrong = |e: serde_json::Error| EsError::x_content(e.to_string());
        if let Some(head) = req.header(OPS_HEAD) {
            let head = crate::jsonin::from_str(head).map_err(wrong)?;
            return Ok((head, bincode::deserialize(&req.body).map_err(err500)?));
        }
        // (of a node of an older version)
        let b: J = crate::util::read_deep(&req.body).map_err(|e| EsError::x_content(e.to_string()))?;
        let ops = bincode::deserialize(&unhex(b["ops"].as_str().unwrap_or(""))).map_err(err500)?;
        Ok((b, ops))
    })
}

fn replica_ops(n: &Node, b: &J, ops: Vec<ReplicaOp>) -> EsResult<J> {
    let uuid = b["uuid"].as_str().unwrap_or("");
    let sh = b["shard"].as_u64().unwrap_or(0) as u32;
    let (state, alloc) = (b["state"].as_u64().unwrap_or(0), b["allocs"][&n.conf.id].as_u64());
    let Some(local_term) = n.copy_here(uuid, sh, state, alloc) else {
        return Err(EsError::new(503, "shard_not_found_exception", "no such copy"));
    };
    // the journal from the primary copy of a stale term is not accepted (the primary role has already been handed over)
    if b["term"].as_u64().unwrap_or(0) < local_term {
        return Err(EsError::new(
            409,
            "stale_primary_term_exception",
            format!("operation term {} is older than copy term {local_term}", b["term"]),
        ));
    }
    let index = n.index_by_uuid(uuid)?;
    let term = b["term"].as_u64().unwrap_or(0);
    let key = (uuid.to_string(), sh);
    let had = n.copies.lock().ok().and_then(|c| c.get(&key).map(|c| c.ops.0));
    if had.is_some_and(|had| had < term) {
        let next = index.next_seq(sh)?;
        if b["from"].as_u64().is_some_and(|from| next > from) {
            return Err(EsError::new(
                503,
                "replication_failed_exception",
                format!("the copy has operations up to [{next}] of a primary before term {term} that the primary of that term has not"),
            ));
        }
        if let Some(c) = n.copies.lock().map_err(err500)?.get_mut(&key) {
            c.ops = (term, 0);
        }
    }

    // (the masters have the fields of these documents already: the state is on its way to this node)
    let _fixed = crate::mapping::fix_columns();
    let end = Instant::now() + Duration::from_secs(10);
    for op in &ops {
        loop {
            match index.apply_replica_op(sh, op) {
                Err(e) if crate::mapping::is_not_agreed(&e) && Instant::now() < end => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                r => break r?,
            }
        }
    }
    // (another copy may have become the primary meanwhile: it does not know of them, so nobody may be told that they
    // are here)
    let now = n.copies.lock().map_err(err500)?.get(&key).map(|c| c.term);
    if now != Some(local_term) && now.is_none_or(|now| now > term) {
        return Err(EsError::new(
            409,
            "stale_primary_term_exception",
            format!("operation term {term} is older than copy term {}", now.unwrap_or(0)),
        ));
    }
    Ok(json!({"ok": true}))
}

fn parse_bulk(
    n: &Node,
    req: &Request,
    default_index: Option<&&str>,
    press: &mut util::PressureGuard,
) -> EsResult<Parsed> {
    crate::api::check_bulk_body(req)?;
    crate::api::check_updates(req, default_index.is_some())?;
    let count = req.body.iter().filter(|b| **b == b'\n').count();
    let all = count * 1024 + req.body.len();
    crate::memgov::check_room(all, "<bulk>")?;
    // (an index may be made for one of the operations: from there on the others are not refused)
    crate::memgov::granted(all);
    let mut lines = crate::bulkline::lines(&req.body);
    let mut ops = Vec::new();
    let mut errs = Vec::new();
    let mut last_checked = None;
    let mut kept = crate::error::KeptErrors::new();
    let mut pos = 0;
    // each index name is resolved (and auto-created) once per request, not once per operation
    let mut resolved: HashMap<String, EsResult<Arc<Index>>> = HashMap::new();
    // the indices that were not there
    let mut made: Vec<String> = Vec::new();
    // which names are those of data streams, or become them
    let mut streams: HashMap<String, bool> = HashMap::new();
    // documents whose pipelines took too long
    let mut slow = 0;
    let mut failed = crate::datastream::Failed::default();
    // which names lead to a pipeline of an index
    let mut piped: HashMap<String, bool> = HashMap::new();
    // (once an operation was refused for want of memory all after it are: see `Server::bulk`)
    let mut full: Option<EsError> = None;
    // (documents whose values were looked up at once, still to come)
    let mut looked_at = 0;
    let mut ingested: Option<Duration> = None;
    while let Some((number, line)) = lines.next() {
        let (action, m) = crate::bulkline::action(number, line)?;
        let (action, m) = (&action.to_string(), &m);
        let mut idx = m
            .get("_index")
            .and_then(|x| x.as_str())
            .map(String::from)
            .or(default_index.map(|s| s.to_string()))
            .ok_or_else(|| {
                EsError::new(
                    400,
                    "action_request_validation_exception",
                    "Validation Failed: 1: index is missing;",
                )
            })?;
        // (what is wrong with one action is the answer to that one)
        let mut early = None;
        idx = crate::dmname::resolve(&idx).unwrap_or_else(|e| {
            early = Some(e);
            idx
        });
        let mut id = m
            .get("_id")
            .filter(|x| !x.is_null())
            .map(|x| x.as_str().map(String::from).unwrap_or_else(|| x.to_string()));
        let mut src = match action.as_str() {
            "delete" => vec![],
            _ => {
                let doc = lines.next().map(|(_, doc)| doc.to_vec());
                doc.ok_or_else(|| EsError::illegal("The bulk request must be terminated by a newline [\\n]"))?
            }
        };
        if action == "update" {
            let source = crate::api::source_of_line(req, m, number)?;
            if let Some(text) = crate::updates::text(&src, crate::updates::look(&src)?, source)? {
                src = text;
            }
        }
        crate::api::Server::check_id(id.as_deref())?;
        let cas = crate::api::Server::cas_meta(m, action, id.as_deref())?;
        let retry = util::retries(m.get("retry_on_conflict"))?;
        if id.as_deref() == Some("") {
            early.get_or_insert_with(|| EsError::illegal("if _id is specified it must not be empty"));
        }
        // (before anything is told of the alias or index)
        if early.is_none() {
            early = crate::scope::check_write(&n.server, &idx).err();
        }
        if early.is_none() {
            let asked = crate::api::Server::required(req, m);
            early = n.server.check_required(&idx, asked).err();
        }
        let given = m.get("routing").and_then(J::as_str).or(req.param("routing"));
        let given = given.map(String::from);
        let mut routing = n.server.write_routing(&idx, given.as_deref()).unwrap_or_else(|e| {
            early.get_or_insert(e);
            None
        });
        if let Some(e) = full.as_ref().or(early.as_ref()) {
            let e = kept.keep(e.clone());
            let it = crate::api::Server::item_err(&idx, id.as_deref().unwrap_or(""), &e);
            errs.push((pos, action.clone(), it));
            pos += 1;
            continue;
        }
        // ingest pipelines run on the coordinator, before the document is routed to its shard
        let requested = m.get("pipeline").and_then(|p| p.as_str()).or(req.param("pipeline"));
        let mut of_index = || {
            let of = || crate::ingest::has_pipeline(&n.server, &idx);
            *piped.entry(idx.clone()).or_insert_with(of)
        };
        if action == "update" && (requested.is_some() || of_index()) {
            let t = Instant::now();
            let (server, id) = (&n.server, id.as_deref());
            let done = crate::bulkline::update_through_pipelines(
                &mut slow,
                server,
                requested,
                &idx,
                id,
                given.as_deref(),
                &src,
            );
            let done = done.and_then(|new| {
                new.map(|new| press.longer(src.len(), new.len()).map(|()| new))
                    .transpose()
            });
            match done {
                Ok(None) => {}
                Ok(Some(new)) => {
                    *ingested.get_or_insert_default() += t.elapsed();
                    src = new;
                }
                Err(e) => {
                    let e = kept.keep(e);
                    let it = crate::api::Server::item_err(&idx, id.unwrap_or(""), &e);
                    errs.push((pos, action.clone(), it));
                    full = Some(e).filter(crate::api::short_of_memory);
                    pos += 1;
                    continue;
                }
            }
        }
        if matches!(action.as_str(), "index" | "create") && (requested.is_some() || of_index()) {
            let t = Instant::now();
            if looked_at == 0 {
                // (the documents after this one are taken as its like: where they are not it is only of no use)
                looked_at = crate::enrich::AHEAD;
                let next = lines.clone().skip(1).step_by(2).map(|(_, doc)| doc);
                let next: Vec<&[u8]> = next.take(looked_at - 1).collect();
                let all = std::iter::once(&src[..]).chain(next);
                crate::enrich::ahead(&n.server, all.map(|s| (requested, &*idx, s)));
            }
            looked_at -= 1;
            let done = crate::ingest::apply_within(
                &mut slow,
                &n.server,
                requested,
                &idx,
                id.as_deref(),
                given.as_deref(),
                &src,
            );
            let done = done.and_then(|d| {
                if let crate::ingest::Ingested::Doc { source, .. } = &d {
                    press.longer(src.len(), source.len())?;
                }
                // (the routing is that of the index or alias it goes to in the end)
                if let crate::ingest::Ingested::Doc { index, .. } = &d {
                    if index != &idx {
                        routing = n.server.write_routing(index, given.as_deref())?;
                    }
                }
                Ok(d)
            });
            if !matches!(done, Ok(crate::ingest::Ingested::Unchanged)) {
                *ingested.get_or_insert_default() += t.elapsed();
            }
            match done {
                Ok(crate::ingest::Ingested::Unchanged) => {}
                Ok(crate::ingest::Ingested::Doc {
                    index,
                    id: new_id,
                    source,
                }) => {
                    idx = index;
                    id = new_id;
                    src = source;
                }
                Ok(crate::ingest::Ingested::Dropped) => {
                    errs.push((pos, action.clone(), json!({
                        "_index": idx, "_id": id.as_deref().unwrap_or("auto-generated"), "_version": -3, "result": "noop",
                        "_shards": {"total": 0, "successful": 0, "failed": 0}, "status": 200
                    })));
                    pos += 1;
                    continue;
                }
                Err(e) => {
                    let e = kept.keep(e);
                    let it = crate::api::Server::item_err(&idx, id.as_deref().unwrap_or(""), &e);
                    errs.push((pos, action.clone(), it));
                    full = Some(e).filter(crate::api::short_of_memory);
                    pos += 1;
                    continue;
                }
            }
        }
        if let Some(i) = id.as_deref().filter(|_| crate::scope::is_limited()) {
            if let Err(e) = crate::scope::check_doc(
                &n.server,
                crate::auth::Role::Write,
                &idx,
                i,
                given.as_deref(),
                &mut last_checked,
            ) {
                errs.push((pos, action.clone(), crate::api::Server::item_err(&idx, i, &e)));
                pos += 1;
                continue;
            }
        }
        // (a data stream judges each document: its action and `@timestamp`)
        let target = match resolved.get(&idx) {
            _ if *(streams.entry(idx.clone())).or_insert_with(|| is_stream(n, &idx)) => {
                let create = action == "create";
                failed
                    .check(&idx, create, Some(&src))
                    .and_then(|_| write_index(n, &idx, create, Some(&src)))
                    .inspect_err(|e| failed.note(&n.server, &idx, create, Some(&src), e))
            }
            Some(r) => r.clone(),
            // (a delete makes no index, unless its version has to be kept. Another action may make it: it is not noted)
            None if action == "delete"
                && !matches!(cas, Some((_, crate::index::EXTERNAL | crate::index::EXTERNAL_GTE))) =>
            {
                crate::scope::check_write(&n.server, &idx).and_then(|()| there_to_delete(n, &idx))
            }
            None => {
                if matches!(n.server.cat().write_index(&idx), Ok(None)) {
                    made.push(idx.clone());
                }
                let r = write_index_soon(n, &idx, action == "create", None, Duration::ZERO);
                resolved.insert(idx.clone(), r.clone());
                r
            }
        };
        match target.and_then(|index| Ok((index, text_of(src, action)?))) {
            Ok((index, src)) => {
                let id = match (id, action.as_str()) {
                    (Some(i), _) => i,
                    (None, "index" | "create") => util::new_id(),
                    (None, _) => {
                        errs.push((
                            pos,
                            action.clone(),
                            crate::api::Server::item_err(
                                &idx,
                                "",
                                &EsError::new(
                                    400,
                                    "action_request_validation_exception",
                                    "Validation Failed: 1: id is missing;",
                                ),
                            ),
                        ));
                        pos += 1;
                        continue;
                    }
                };
                let op = ShardOp {
                    action: action.clone(),
                    id,
                    src,
                    retry,
                    cas,
                    routing,
                };
                ops.push(WOp { pos, index, op });
            }
            Err(e) => {
                let e = kept.keep(e);
                let it = crate::api::Server::item_err(&idx, id.as_deref().unwrap_or(""), &e);
                errs.push((pos, action.clone(), it));
                full = Some(e).filter(crate::api::short_of_memory);
            }
        }
        pos += 1;
    }
    // (the indices this request has made start side by side)
    let end = Instant::now() + START;
    for name in &made {
        wait_primaries(n, name, end.saturating_duration_since(Instant::now()));
    }
    let mut left = Vec::with_capacity(ops.len());
    // (which they are is asked once: a mapping may change while the service works)
    let semantic = |o: &WOp| !o.index.mapping().semantic.is_empty();
    let places: Vec<usize> = (0..ops.len()).filter(|i| semantic(&ops[*i])).collect();
    let made = {
        let found = places.iter().map(|i| &ops[*i]).map(|o| crate::semantic::Op {
            index: o.index.clone(),
            action: &o.op.action,
            text: o.op.src.as_bytes(),
        });
        let found = found.collect::<Vec<_>>();
        crate::semantic::prepare(&n.server, &found, false, &mut |from, to| press.longer(from, to))
    };
    let mut made = places.into_iter().zip(made).peekable();
    for (i, mut o) in ops.into_iter().enumerate() {
        if let Some((_, text)) = made.next_if(|(at, _)| *at == i) {
            match text.and_then(|t| t.map(|t| text_of(t, &o.op.action)).transpose()) {
                Ok(None) => {}
                Ok(Some(text)) => o.op.src = text,
                Err(e) => {
                    let e = kept.keep(e);
                    let it = crate::api::Server::item_err(&o.index.name, &o.op.id, &e);
                    errs.push((o.pos, o.op.action, it));
                    continue;
                }
            }
        }
        left.push(o);
    }
    Ok((left, errs, ingested))
}

/// Keeps the operations whose shard has as many started copies as the request asks for (`wait_for_active_shards`): the
/// others are waited for as long as it says, and refused then.
fn with_copies(n: &Node, req: &Request, ops: Vec<WOp>) -> EsResult<(Vec<WOp>, Vec<(WOp, EsError)>)> {
    let copies = crate::params::Copies::of(req)?;
    // (the primary copy is waited for where the operation is done)
    if matches!(copies, crate::params::Copies::These(0 | 1)) {
        return Ok((ops, Vec::new()));
    }
    let shard = |o: &WOp| o.index.shard_of(&o.op.id, o.op.routing.as_deref());
    let asked: std::collections::HashMap<(String, u32), ()> =
        ops.iter().map(|o| ((o.index.name.clone(), shard(o)), ())).collect();
    let end = Instant::now() + crate::params::timeout(req, crate::params::COPIES_TIME, crate::api::LONGEST_WAIT)?;
    let short = loop {
        let s = n.sm.get();
        let few = |(name, sh): &(String, u32)| {
            let im = s.indices.get(name)?;
            let r = im.routing.get(*sh as usize)?;
            let have = r.copies().iter().filter(|c| r.is_started(c)).count() as u32;
            let needed = copies.needed(im.replicas);
            (have < needed).then(|| ((name.clone(), *sh), (have, needed)))
        };
        let short: std::collections::HashMap<(String, u32), (u32, u32)> = asked.keys().filter_map(few).collect();
        if short.is_empty() || Instant::now() >= end || rdb_common::holders::is_over() {
            break short;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let (mut kept, mut refused) = (Vec::new(), Vec::new());
    for o in ops {
        let sh = shard(&o);
        match short.get(&(o.index.name.clone(), sh)) {
            None => kept.push(o),
            Some((have, needed)) => {
                let e = crate::params::too_few_copies(&o.index.name, sh, *have, *needed, req);
                refused.push((o, e));
            }
        }
    }
    Ok((kept, refused))
}

/// The shards say of each refresh that it was forced: one that is only waited for is not.
fn say_forced(req: &Request, done: &mut [(usize, String, J)]) {
    if !crate::api::Server::forced(req) {
        for o in done.iter_mut().filter_map(|d| d.2.as_object_mut()) {
            o.shift_remove("forced_refresh");
        }
    }
}

/// Carries out the one operation of a request.
fn send_one(n: &Node, req: &Request, index: Arc<Index>, op: ShardOp) -> EsResult<Response> {
    let refresh = crate::params::refresh(req.param("refresh"))?;
    let (ops, refused) = with_copies(n, req, vec![WOp { pos: 0, index, op }])?;
    if let Some((_, e)) = refused.into_iter().next() {
        return Err(e);
    }
    let mut done = send_ops(n, ops, refresh, 0)?;
    say_forced(req, &mut done);
    single_result(done)
}

fn bulk(n: &Node, req: &Request, default_index: Option<&&str>) -> EsResult<Response> {
    let t0 = Instant::now();
    // parsing, source copies and the replica journal — roughly triple the body size
    let mut press = util::PRESSURE.acquire(req.body.len() * 3)?;
    crate::memgov::admit_write(req.body.len())?;
    let refresh = crate::params::refresh(req.param("refresh"))?;
    let (ops, mut errs, ingested) = parse_bulk(n, req, default_index, &mut press)?;
    let (ops, refused) = with_copies(n, req, ops)?;
    errs.extend(refused.into_iter().map(|(o, e)| {
        let it = crate::api::Server::item_err(&o.index.name, &o.op.id, &e);
        (o.pos, o.op.action, it)
    }));
    let held = errs
        .iter()
        // (it is made into a tree of its own, and that into a text, which is copied while it grows)
        .map(|(_, a, it): &(usize, String, J)| 2 * (128 + a.len() + util::json_heap(it)) + 3 * util::json_text(it));
    let held: usize = held.sum();
    let mut all = send_ops(n, ops, refresh, held)?;
    say_forced(req, &mut all);
    crate::memgov::granted(held);
    all.extend(errs);
    all.sort_by_key(|x| x.0);
    let errors = all.iter().any(|(_, _, it)| it.get("error").is_some());
    let items: Vec<J> = all
        .into_iter()
        .map(|(_, a, it)| util::object([(a.as_ref(), it)]))
        .collect();
    let took = |d: Duration| json!(d.as_millis() as u64);
    let mut all = util::object([
        ("errors", J::Bool(errors)),
        ("took", took(t0.elapsed())),
        ("items", items.into()),
    ]);
    if let Some(d) = ingested {
        all["ingest_took"] = took(d);
    }
    ok(all)
}

fn single_write(n: &Node, req: &Request, idx: &str, id: Option<&&str>, create: bool) -> EsResult<Response> {
    crate::memgov::admit_write(req.body.len())?;
    let create = create || req.param("op_type") == Some("create");
    crate::api::Server::check_id(id.copied())?;
    let cas = crate::api::Server::cas_param(
        req,
        if create || id.is_none() { "create" } else { "index" },
        id.copied(),
    )?;
    n.server
        .check_required(idx, crate::api::Server::required(req, &J::Null))?;
    // an ingest pipeline may rewrite the document, send it elsewhere or drop it
    let mut target = (idx.to_string(), id.map(|s| s.to_string()));
    let mut src = req.body.clone();
    let mut chosen = false;
    if req.param("pipeline").is_some() || crate::ingest::has_pipeline(&n.server, idx) {
        let routing = req.param("routing");
        match crate::ingest::apply(&n.server, req.param("pipeline"), idx, id.copied(), routing, &req.body)? {
            crate::ingest::Ingested::Unchanged => {}
            crate::ingest::Ingested::Doc { index, id, source } => {
                target = (index, id);
                src = source;
                chosen = true;
            }
            crate::ingest::Ingested::Dropped => {
                return ok(json!({
                    "_index": idx, "_id": target.1.as_deref().unwrap_or("auto-generated"), "_version": -3,
                    "result": "noop", "_shards": {"total": 0, "successful": 0, "failed": 0}
                }));
            }
        }
    }
    // (the pipelines may have chosen a document that is not there for the one who asks)
    if let (true, Some(id)) = (chosen, &target.1) {
        crate::scope::check_doc(
            &n.server,
            crate::auth::Role::Write,
            &target.0,
            id,
            req.param("routing"),
            &mut None,
        )?;
    }
    // (a document without an id is a new one, unless it is said to be indexed)
    let new = create || target.1.is_none() && req.param("op_type") != Some("index");
    let index = write_index(n, &target.0, new, Some(&src))?;
    if let Some(text) = crate::semantic::prepare_one(&n.server, &index, "index", &src)? {
        src = text;
    }
    let id = target.1.unwrap_or_else(util::new_id);
    let op = ShardOp {
        action: if create { "create" } else { "index" }.into(),
        id,
        src: text_of(src, "index")?,
        retry: 0,
        cas,
        // (of the index or alias it goes to in the end)
        routing: n.server.write_routing(&target.0, req.param("routing"))?,
    };
    send_one(n, req, index, op)
}

/// The index a delete goes to: none is made for it.
fn there_to_delete(n: &Node, name: &str) -> EsResult<Arc<Index>> {
    let index = n.server.cat().write_index(name)?;
    let index = index.ok_or_else(|| EsError::index_not_found(name))?;
    index.check_write_block()?;
    Ok(index)
}

fn single_delete(n: &Node, req: &Request, idx: &str, id: &str) -> EsResult<Response> {
    crate::api::Server::check_id(Some(id))?;
    let cas = crate::api::Server::cas_param(req, "delete", Some(id))?;
    let index = match cas {
        // (the version of a document that is not there is kept, too)
        Some((_, crate::index::EXTERNAL | crate::index::EXTERNAL_GTE)) => write_index(n, idx, false, None)?,
        _ => there_to_delete(n, idx)?,
    };
    let op = ShardOp {
        action: "delete".into(),
        id: id.to_string(),
        src: String::new(),
        retry: 0,
        cas,
        routing: n.server.write_routing(idx, req.param("routing"))?,
    };
    send_one(n, req, index, op)
}

fn single_update(n: &Node, req: &Request, idx: &str, id: &str) -> EsResult<Response> {
    crate::memgov::admit_write(req.body.len())?;
    crate::api::Server::check_id(Some(id))?;
    let cas = crate::api::Server::cas_param(req, "update", Some(id))?;
    let retry = util::retries(req.param("retry_on_conflict").map(J::from).as_ref())?;
    let mut body = crate::api::update_text(req, cas, retry)?;
    n.server
        .check_required(idx, crate::api::Server::required(req, &J::Null))?;
    if crate::ingest::has_pipeline(&n.server, idx) {
        let new = crate::bulkline::update_through_pipelines(
            &mut 0,
            &n.server,
            None,
            idx,
            Some(id),
            req.param("routing"),
            &body,
        )?;
        body = new.unwrap_or(body);
    }
    let index = write_index(n, idx, false, None).map_err(EsError::closed_is_a_block)?;
    let body = crate::semantic::prepare_one(&n.server, &index, "update", &body)?.unwrap_or(body);
    let op = ShardOp {
        action: "update".into(),
        id: id.to_string(),
        src: text_of(body, "update")?,
        retry,
        cas,
        routing: n.server.write_routing(idx, req.param("routing"))?,
    };
    send_one(n, req, index, op)
}

fn single_result(r: Vec<(usize, String, J)>) -> EsResult<Response> {
    let (_, _, mut it) = r.into_iter().next().ok_or_else(|| err500("no result"))?;
    if let Some(e) = it.get("error") {
        let mut err = EsError::new(
            it["status"].as_u64().unwrap_or(500) as u16,
            e["type"].as_str().unwrap_or("exception"),
            e["reason"].as_str().unwrap_or("").to_string(),
        );
        if let Some(o) = e.as_object() {
            err.extra = o
                .iter()
                .filter(|(k, _)| *k != "type" && *k != "reason")
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
        }
        return Err(err);
    }
    let st = it["status"].as_u64().unwrap_or(200) as u16;
    if let Some(o) = it.as_object_mut() {
        o.remove("status");
    }
    Ok(Response::json(st, crate::util_fmt::to_vec(&it)))
}

/// A document as the node that has it gives it.
struct Stored {
    index: Arc<Index>,
    source: String,
    seq: u64,
    version: u64,
    routing: Option<String>,
}

/// The document that `b` asks for, from the copy of this node.
fn doc_here(n: &Node, b: &J) -> EsResult<J> {
    let (id, routing) = (b["id"].as_str().unwrap_or(""), b["routing"].as_str());
    let i = n.open_by_uuid(b["uuid"].as_str().unwrap_or(""))?;
    // (the routing the other node knows may be older than what happened to this copy)
    let sh = i.shard_of(id, routing);
    let started = n
        .copies
        .lock()
        .is_ok_and(|c| c.get(&(i.uuid.clone(), sh)).is_some_and(|c| c.started));
    if !started {
        return Err(EsError::new(
            503,
            "no_shard_available_action_exception",
            format!("the copy of [{}][{sh}] on this node is not started", i.name),
        ));
    }
    Ok(match i.get_doc(id, routing, b["realtime"] != J::Bool(false))? {
        Some((src, seq, ver)) => {
            let routing = i.get_routing(id, routing);
            json!({"found": true, "source": String::from_utf8_lossy(&src), "seq": seq, "version": ver, "routing": routing.as_deref()})
        }
        None => json!({"found": false}),
    })
}

/// [`doc_here`] of each in turn until they are many bytes: the asker comes again for the rest. Null: this copy cannot tell.
fn docs_here(n: &Node, asks: &[J]) -> Vec<J> {
    const BYTES: usize = 4 << 20;
    let (mut out, mut bytes) = (Vec::new(), 0);
    for ask in asks {
        if bytes >= BYTES {
            break;
        }
        util::in_time();
        let doc = doc_here(n, ask).unwrap_or(J::Null);
        bytes += doc["source"].as_str().map_or(0, str::len);
        out.push(doc);
    }
    out
}

/// A document by the uuid of its index, its id and its routing.
type DocKey = (String, String, Option<String>);

thread_local! {
    /// What the nodes said of documents this request is going to read ([`Together`]).
    static TOLD: std::cell::RefCell<HashMap<DocKey, Vec<J>>> = std::cell::RefCell::default();
}

/// The documents of a request that reads many one by one: each node is asked for all that it has of them at once, and
/// [`stored_doc`] finds them told. What is not told, whatever the reason, it asks for as ever.
pub(crate) struct Together<'a> {
    n: &'a Node,
    /// which of them were asked for
    asked: Vec<bool>,
}

impl Drop for Together<'_> {
    fn drop(&mut self) {
        TOLD.with(|t| t.take());
    }
}

impl Together<'_> {
    /// For `all` documents.
    pub(crate) fn new(n: &Node, all: usize) -> Together<'_> {
        Together {
            n,
            asked: vec![false; all],
        }
    }

    /// The request comes to the document `at`. `what` gives the index, the id and the routing of each.
    pub(crate) fn reach(&mut self, at: usize, what: &dyn Fn(usize) -> Option<DocKey>) {
        /// So many are asked of a node at once: those that do not fit into its answer are asked for again.
        const MOST: usize = 1000;
        if self.asked.get(at) != Some(&false) {
            return;
        }
        let s = self.n.sm.get();
        let mut of: BTreeMap<String, Vec<(usize, DocKey)>> = BTreeMap::new();
        for i in at..self.asked.len() {
            if self.asked[i] {
                continue;
            }
            util::in_time();
            let Some((node, key)) = what(i).and_then(|w| self.place(&s, w)) else {
                self.asked[i] = true;
                continue;
            };
            let list = of.entry(node).or_default();
            list.push((i, key));
            if list.len() == MOST {
                break;
            }
        }
        let n = self.n;
        let ask = |(node, list): &(String, Vec<(usize, DocKey)>)| -> EsResult<Vec<J>> {
            let one = |(_, (uuid, id, routing)): &(usize, DocKey)| json!({"uuid": uuid, "id": id, "routing": routing});
            let asks: Vec<J> = list.iter().map(one).collect();
            if *node == n.conf.id {
                return Ok(docs_here(n, &asks));
            }
            let addr = s.nodes.get(node).map(|x| x.addr.as_str()).unwrap_or_default();
            let mut r = n.post(addr, "/_internal/shard/mget", &json!({ "docs": asks }))?;
            match r["docs"].take() {
                J::Array(docs) => Ok(docs),
                _ => Err(err500("no documents in the answer")),
            }
        };
        let of: Vec<_> = of.into_iter().collect();
        let told = beside(of.iter().collect(), "the request for documents panicked", ask);
        TOLD.with_borrow_mut(|t| {
            for ((_, list), docs) in of.into_iter().zip(told) {
                // (a node that did not answer, or does not know the request, is not asked like this again)
                let most = docs.as_ref().map_or(list.len(), Vec::len).max(1);
                let docs = docs
                    .unwrap_or_default()
                    .into_iter()
                    .map(Some)
                    .chain(std::iter::repeat_with(|| None));
                for ((i, key), doc) in list.into_iter().take(most).zip(docs) {
                    self.asked[i] = true;
                    if let Some(doc) = doc.filter(|d| !d.is_null()) {
                        t.entry(key).or_default().push(doc);
                    }
                }
            }
        });
        // (whatever became of it)
        self.asked[at] = true;
    }

    /// The node to ask for a document, if it is in one index.
    fn place(&self, s: &CState, (expr, id, routing): DocKey) -> Option<(String, DocKey)> {
        let srv = &self.n.server;
        let list = srv.cat().resolve(&expr, false).ok()?;
        let [index] = &list[..] else { return None };
        let routing = srv.write_routing(&expr, routing.as_deref()).ok()?;
        index.check_routing(&id, routing.as_deref()).ok()?;
        let im = s.indices.get(&index.name).filter(|im| im.uuid == index.uuid)?;
        let r = im.routing.get(index.shard_of(&id, routing.as_deref()) as usize)?;
        let node = r.primary.iter().chain(&r.replicas).find(|x| r.is_started(x))?;
        Some((node.clone(), (index.uuid.clone(), id, routing)))
    }
}

/// What [`Together`] was told of a document.
fn told(index: &Index, id: &str, routing: Option<&str>) -> Option<J> {
    TOLD.with_borrow_mut(|t| {
        if t.is_empty() {
            return None;
        }
        let key = (index.uuid.clone(), id.to_string(), routing.map(String::from));
        t.get_mut(&key).and_then(Vec::pop)
    })
}

/// The document `id` of the first of these indices that has it.
fn stored_doc(
    n: &Node,
    req: &Request,
    list: &[Arc<Index>],
    id: &str,
    routing: Option<&str>,
) -> EsResult<Option<Stored>> {
    let realtime = req.param("realtime") != Some("false");
    let s = n.sm.get();
    for index in list {
        index.check_routing(id, routing)?;
        let sh = index.shard_of(id, routing);
        let r = s
            .indices
            .get(&index.name)
            .filter(|im| im.uuid == index.uuid)
            .map(|im| im.routing[sh as usize].clone())
            .unwrap_or_default();
        let mut copies: Vec<String> = r
            .primary
            .iter()
            .chain(r.replicas.iter())
            // (a copy that is still recovering does not know its documents)
            .filter(|x| r.is_started(x))
            .cloned()
            .collect();
        copies.dedup();
        let ask = json!({"uuid": index.uuid, "id": id, "routing": routing, "realtime": realtime});
        // (why the last copy that could be asked did not give it)
        let mut last = None;
        let of = |c: &String| {
            let got = match *c == n.conf.id {
                true => doc_here(n, &ask),
                false => n.post(&s.nodes.get(c)?.addr, "/_internal/shard/get", &ask),
            };
            // (a node that is not reached, or has not the index, has said nothing of the document)
            got.map_err(|e| last = Some(e).filter(|e| e.typ != "node_not_connected_exception" && e.status != 404))
                .ok()
        };
        let answer = match told(index, id, routing).filter(|_| realtime) {
            Some(v) => Some(v),
            None => copies.iter().find_map(of),
        };
        match answer {
            Some(mut v) if v["found"] == J::Bool(true) => {
                let source = match v["source"].take() {
                    J::String(s) => s,
                    _ => "null".into(),
                };
                return Ok(Some(Stored {
                    index: index.clone(),
                    source,
                    seq: v["seq"].as_u64().unwrap_or(0),
                    version: v["version"].as_u64().unwrap_or(0),
                    routing: v["routing"].as_str().map(String::from),
                }));
            }
            Some(_) => {}
            None => {
                return Err(last.unwrap_or_else(|| {
                    EsError::new(
                        503,
                        "no_shard_available_action_exception",
                        format!(
                            "No shard available for [get [{}][{id}]: routing [{}]]",
                            index.name,
                            routing.unwrap_or("null")
                        ),
                    )
                }))
            }
        }
    }
    Ok(None)
}

fn get_doc(n: &Node, req: &Request, idx: &str, id: &str) -> EsResult<Response> {
    let index = n.server.one_index(idx)?;
    let routing = n.server.write_routing(idx, req.param("routing"))?;
    match stored_doc(n, req, std::slice::from_ref(&index), id, routing.as_deref())? {
        Some(d) => {
            let doc = (d.source.as_bytes(), d.seq, d.version, d.routing.as_deref());
            crate::api::found_doc(req, &d.index, id, doc)
        }
        None => Ok(Response::json(
            404,
            crate::util_fmt::to_vec(&json!({"_index": index.name, "_id": id, "found": false})),
        )),
    }
}

/// `_source` alone, from the node that has the document.
fn get_source(n: &Node, req: &Request, idx: &str, id: &str) -> EsResult<Response> {
    let filter = crate::api::source_filter(req)?;
    let index = n.server.one_index(idx)?;
    let routing = n.server.write_routing(idx, req.param("routing"))?;
    let d = stored_doc(n, req, std::slice::from_ref(&index), id, routing.as_deref())?
        .ok_or_else(|| crate::api::no_source(idx, id))?;
    crate::api::found_source(req, &d.index, id, d.source.as_bytes(), &filter)
}

/// Overall timeout of an internal shard refresh or force merge.
const SHARD_OP_TIMEOUT: Duration = Duration::from_secs(3600);

/// How long another node may take for its part of a search: as long as the search may, whose end it knows (for a node that
/// is gone see [`Node::ask_part`]).
fn search_time(until: Option<Instant>) -> Duration {
    let left = until.map(|t| t.saturating_duration_since(Instant::now()));
    let left = left.into_iter().chain(crate::search::time_left()).min();
    // (it answers with what it has by then, and that takes a moment)
    left.map_or(SHARD_OP_TIMEOUT, |t| {
        (t + Duration::from_secs(10)).min(SHARD_OP_TIMEOUT)
    })
}

fn each_primary(n: &Node, expr: &str, path: &str, extra: J) -> EsResult<(usize, usize)> {
    let list = n.server.cat().resolve(expr, true)?;
    let s = n.sm.get();
    let (mut jobs, mut copies, mut there) = (Vec::new(), 0, 0);
    for i in &list {
        if let Some(im) = s.indices.get(&i.name) {
            copies += copies_of(im) as usize;
            for (sh, r) in im.routing.iter().enumerate() {
                if r.primary.as_ref().is_some_and(|p| s.nodes.contains_key(p)) {
                    jobs.push((im.uuid.clone(), sh as u32));
                    let replicas = r
                        .replicas
                        .iter()
                        .filter(|x| r.is_started(x) && Some(*x) != r.primary.as_ref());
                    there += 1 + replicas.count();
                }
            }
        }
    }
    crate::memgov::commit();
    // (the shards end what they began; who asked does not wait longer than it can)
    let post = |(uuid, sh): (String, u32)| {
        let mut b = extra.clone();
        b["uuid"] = J::String(uuid.clone());
        b["shard"] = json!(sh);
        n.ask_primary(&uuid, sh, path, &b)
    };
    let done = rdb_common::thread::side_by_side(jobs, post).into_iter();
    // (all of them have ended before one says that it failed)
    done.map(|r| r.unwrap_or_else(|_| Err(err500("a shard gave no answer"))))
        .try_for_each(|r| r.map(|_| ()))?;
    Ok((there, copies))
}

pub(crate) fn refresh(n: &Node, expr: &str) -> EsResult<Response> {
    let (k, all) = each_primary(n, expr, "/_internal/shard/publish", json!({}))?;
    ok(json!({"_shards": {"total": all, "successful": k, "failed": 0}}))
}

fn forcemerge(n: &Node, expr: &str, req: &Request) -> EsResult<Response> {
    let how = Forced::of(req)?;
    let merge = move |n: &Node, expr: &str| -> EsResult<J> {
        let (k, all) = each_primary(n, expr, "/_internal/shard/forcemerge", how.shown())?;
        Ok(json!({"_shards": {"total": all, "successful": k, "failed": 0}}))
    };
    if crate::snapshot::param_bool(req, "wait_for_completion", true)? {
        return ok(merge(n, expr)?);
    }
    let gone = || EsError::new(500, "exception", "the server has not started");
    let srv = n.server.shared().ok_or_else(gone)?;
    let names = expr.to_string();
    let description = format!("Force-merge indices [{expr}]");
    let work = move || merge(srv.node.get().ok_or_else(gone)?, &names);
    ok(json!({"task": crate::tasks::spawn(&n.server, "indices:admin/forcemerge", description, work)?}))
}

// ---- search

pub(crate) fn search(n: &Node, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
    let r = search_all(n, req, idx)?;
    crate::scope::explained(&n.server, idx.copied(), r)
}

fn search_all(n: &Node, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
    let t0 = Instant::now();
    let mut b = n.server.search_body(req)?;
    // (where the searches inside this one look)
    let within = crate::join::target_of(idx.copied(), &b);
    let _runtime = crate::join::runtime_of(&b);
    let typed = crate::typedkeys::Typed::of(&req.query, &b);
    let (rewritten, inner) =
        crate::join::with_inner(|| crate::rewrite::rewrite(&n.server, &mut b, Some(within.as_str())));
    let rewritten = rewritten.map_err(|e| on_shards(n, &within, e))?;
    let joins = crate::joinagg::rewrite(&n.server, &mut b, &within)?;
    // (before the filter of an alias: the fields of the request are none of its)
    if let Err(e) = crate::runtime::rewrite(&mut b) {
        if e.typ != "mapper_parsing_exception" {
            return Err(e);
        }
        // (read on the shards in Elasticsearch: its errors are shard failures)
        let list = n.server.cat().resolve(&within, true)?;
        return Err(EsError::shard_failure(e, list.first().map_or("", |i| i.name.as_str())));
    }
    let pit_context = match b.get("pit") {
        Some(p) if idx.is_none() => {
            let found = decode_pit(p["id"].as_str().unwrap_or(""))?;
            still_read(n, &found.0)?;
            Some(found)
        }
        _ => None,
    };
    let cat = n.server.catalog();
    let seen = match (idx, &pit_context) {
        (Some(i), _) => cat.alias_filter(i),
        (None, Some((_, f))) => f.clone(),
        _ => None,
    };
    let hidden = pit_context.is_some() && seen.is_some();
    if let Some(sg) = b.get("suggest") {
        crate::scope::check_suggest(&n.server, &within, sg, hidden)?;
    }
    crate::scope::check_aggs(&n.server, &within, &b, hidden)?;
    let narrowed = seen.map(|f| crate::index::filter_search(&mut b, &f)).is_some();
    let suggest = b.as_object_mut().and_then(|o| o.remove("suggest"));
    // a request with suggestions and no query finds no hits (Elasticsearch runs only the suggesters)
    if suggest.is_some() && b.get("query").is_none() {
        if let Some(o) = b.as_object_mut() {
            o.insert("query".into(), json!({"match_none": {}}));
        }
    }
    // (a retriever that is another way to write a query or a `knn` section is that)
    if let Some(plain) = b.as_object().map(crate::retrievers::expand).transpose()?.flatten() {
        b = J::Object(plain);
    }
    let had_knn = b.get("knn").is_some_and(|k| !k.is_null());
    let with_query = b.get("query").is_some();
    let keep = match b["pit"].get("keep_alive").and_then(|k| k.as_str()) {
        Some(k) if pit_context.is_some() => Some(util::parse_keep_alive(k)?.as_millis() as u64),
        _ => None,
    };
    if had_knn {
        let shards = match &pit_context {
            Some((shards, _)) => shards.iter().map(|s| s.clone_rs()).collect(),
            None => n.rshards(&cat, idx.copied().unwrap_or("_all"), req)?,
        };
        let partial = req.param("allow_partial_search_results") != Some("false")
            && b.get("allow_partial_search_results") != Some(&J::Bool(false));
        knn_by_id(n, shards, keep, &mut b, partial)?;
    }
    let had_knn = had_knn && with_query;
    let pit = b.get("pit").cloned();
    if let Some(o) = b.as_object_mut() {
        o.remove("pit");
    }
    if pit.is_some() {
        search::break_ties(&mut b);
    }
    // a search with a `knn` section and a query scores the query with the statistics of all shards, as
    // `dfs_query_then_fetch` does
    let dfs = match req.param("search_type") {
        None | Some("query_then_fetch") => had_knn && b.get("query").is_some(),
        Some("dfs_query_then_fetch") => true,
        Some(other) => return Err(EsError::illegal(format!("No search type for [{other}]"))),
    };
    let given = req.query.iter().filter(|(k, _)| k != "scroll").cloned();
    let params: Vec<(String, String)> = given.chain(narrowed.then(search::narrowed)).collect();
    // (a page of a scroll tells how many there are in all)
    let scroll = req.param("scroll").map(util::parse_keep_alive).transpose()?;
    let asked = scroll.map(|_| json!({"track_total_hits": b["track_total_hits"], "search_after": b["search_after"]}));
    if scroll.is_some() {
        if let Some(o) = b.as_object_mut() {
            o.insert("track_total_hits".into(), true.into());
            // (refused below, with all else that a scroll cannot have)
            o.remove("search_after");
        }
    }
    let sreq = SearchReq::parse(&b, &params);
    let sreq = sreq.and_then(|r| crate::join::check_names(&inner, &r.inner).map(|()| r));
    let shards = match &pit {
        Some(p) => {
            if idx.is_some() {
                return Err(EsError::new(
                    400,
                    "action_request_validation_exception",
                    "Validation Failed: 1: [indices] cannot be used with point in time;",
                ));
            }
            crate::api::check_pit_params(req)?;
            match pit_context {
                Some((shards, _)) => shards,
                None => decode_pit(p["id"].as_str().unwrap_or(""))?.0,
            }
        }
        None => n.rshards(&cat, idx.copied().unwrap_or("_all"), req)?,
    };
    let sreq = sreq.map_err(|e| match crate::api::made_on_shards(&e) {
        true => crate::api::shard_error_in(e, shards.first().map(|s| (s.index.as_str(), s.uuid.as_str()))),
        false => e,
    })?;
    drop(cat);
    if let Some(asked) = asked {
        crate::api::check_scroll(&sreq, &asked, req)?;
        // (the client keeps what the next page needs: the slots of all that was found are too much for that)
        if !rewritten.slots.is_empty() {
            return Err(EsError::unsupported("a scroll over a [percolate] query in a cluster"));
        }
    }
    let mut searched: Vec<Arc<Index>> = Vec::new();
    {
        let cat = n.server.cat();
        if typed.is_some() {
            searched.extend(shards.iter().filter_map(|s| cat.indices.get(&s.index)).cloned());
        }
        let window = shards
            .iter()
            .filter_map(|s| cat.indices.get(&s.index))
            .filter_map(|i| i.settings.read().ok().map(|s| s.max_result_window))
            .min();
        crate::api::enforce_result_window(window.unwrap_or(10_000), &sreq, scroll.is_some())
            .map_err(|e| crate::api::window_error(e, shards.first().map_or("", |s| s.index.as_str())))?;
    }
    let allow_partial = req.param("allow_partial_search_results") != Some("false")
        && b.get("allow_partial_search_results") != Some(&J::Bool(false));
    // (closed again if the client never gets the id)
    let mut opened = None;
    let mut out = if let Some(ka) = scroll {
        // scroll: pin shard snapshots and return the first page
        let ms = ka.as_millis() as u64;
        let pinned = &opened.insert(pin(n, shards, ms, For::Scroll)?).shards;
        let mut exec = Remote {
            node: n,
            shards: pinned.iter().map(|x| x.clone_rs()).collect(),
            body: b.clone(),
            params: params.clone(),
            used: Mutex::new(HashMap::new()),
            dfs: None,
            keep: None,
        };
        if dfs {
            exec.dfs = Some(exec.collect_dfs(allow_partial)?);
        }
        let (mut o, page) = exec.search(&sreq, allow_partial)?;
        let mut st = json!({"ctx": encode_rs(pinned), "body": b, "params": params, "cursor": encode_cursor(page.last()), "ms": ms, "dfs": exec.dfs, "total": o["hits"]["total"]});
        if !inner.is_empty() {
            st["inner"] = json!(inner);
            st["within"] = json!(within);
        }
        if let Some(sg) = &suggest {
            o = with_suggestions(n, &exec, &within, sg, &b, &req.query, o)?;
        }
        o["_scroll_id"] = J::String(crate::scope::seal(format!("cdbS{}", hex(st.to_string().as_bytes()))));
        o
    } else {
        let mut exec = Remote {
            node: n,
            shards,
            body: b.clone(),
            params,
            used: Mutex::new(HashMap::new()),
            dfs: None,
            keep,
        };
        if dfs {
            exec.dfs = Some(exec.collect_dfs(allow_partial)?);
        }
        let o = exec.search(&sreq, allow_partial)?.0;
        match &suggest {
            Some(sg) => with_suggestions(n, &exec, &within, sg, &b, &req.query, o)?,
            None => o,
        }
    };
    if let Some(p) = pit {
        out["pit_id"] = p["id"].clone();
    }
    crate::percolate::fill_hits(&mut out, &rewritten.slots);
    crate::joinagg::fill(&n.server, &within, &mut out, &joins)?;
    crate::join::fill_inner_hits(&n.server, &within, &mut out, &inner)?;
    if let Some(t) = &typed {
        t.put(searched.iter(), &mut out);
    }
    let answer = ok(crate::api::with_took_first(out, t0))?;
    if let Some(p) = opened {
        p.keep();
    }
    Ok(answer)
}

/// The numbers of the shards of an index, `None` for one whose primary did not give them.
type Numbers = Vec<Option<crate::admin::IndexNumbers>>;

/// The numbers of every shard of these indices, each from the node of its primary: all nodes at once, and each asked once.
fn numbers_of<'a>(n: &Node, list: impl IntoIterator<Item = &'a Index>) -> HashMap<String, Numbers> {
    numbers_within(n, list, None)
}

/// [`numbers_of`] of the nodes that answer in this time.
fn numbers_within<'a>(
    n: &Node,
    list: impl IntoIterator<Item = &'a Index>,
    time: Option<Duration>,
) -> HashMap<String, Numbers> {
    let s = n.sm.get();
    let mut out: HashMap<String, Numbers> = HashMap::new();
    let mut asked: BTreeMap<&str, Vec<(&str, usize)>> = BTreeMap::new();
    for i in list {
        let Some(im) = s.indices.get(&i.name).filter(|im| im.uuid == i.uuid) else {
            continue;
        };
        out.insert(im.uuid.clone(), vec![None; im.routing.len()]);
        for (sh, r) in im.routing.iter().enumerate() {
            if let Some(p) = r.primary.as_deref() {
                asked.entry(p).or_default().push((&im.uuid, sh));
            }
        }
    }
    let ask = |node: &str, shards: &[(&str, usize)]| -> Numbers {
        let one = |b: &J| match node == n.conf.id {
            true => n.shard_numbers(b),
            false => match n.node_addr(node) {
                Some(a) => n.post_timeout(&a, "/_internal/shard/numbers", b, time),
                None => Err(EsError::new(
                    503,
                    "node_not_connected_exception",
                    format!("node [{node}] left"),
                )),
            },
        };
        match one(&json!({ "all": shards })) {
            Ok(J::Array(all)) => all.into_iter().map(|v| serde_json::from_value(v).ok()).collect(),
            // (a node of a version that is asked for one shard at a time)
            Err(e) if e.status < 500 => shards
                .iter()
                .map(|(uuid, sh)| one(&json!({"uuid": uuid, "shard": sh})).ok())
                .map(|v| v.and_then(|v| serde_json::from_value(v).ok()))
                .collect(),
            _ => vec![],
        }
    };
    let got: Vec<Numbers> = rdb_common::thread::scope(|sc| {
        let hs: Vec<_> = asked
            .iter()
            .map(|(p, l)| sc.spawn(crate::memgov::along(|| ask(p, l))))
            .collect();
        hs.into_iter().map(|h| h.join().unwrap_or_default()).collect()
    });
    for (shards, got) in asked.values().zip(got) {
        for ((uuid, sh), x) in shards.iter().zip(got) {
            if let Some(slot) = out.get_mut(*uuid).and_then(|v| v.get_mut(*sh)) {
                *slot = x;
            }
        }
    }
    out
}

/// The numbers of every shard of an index, each from the node of its primary.
fn cluster_numbers(n: &Node, i: &Index) -> EsResult<Vec<crate::admin::IndexNumbers>> {
    whole_numbers(&numbers_of(n, [i]), i)
}

/// Those of the index `i`, if there are all of them.
fn some_numbers(of: &HashMap<String, Numbers>, i: &Index) -> Vec<Option<crate::admin::IndexNumbers>> {
    match of.get(&i.uuid) {
        Some(shards) => shards.clone(),
        None => crate::admin::shard_numbers(i).into_iter().map(Some).collect(),
    }
}

/// Those of the index `i`; `None`: the primary of a shard gave none.
fn whole_numbers(of: &HashMap<String, Numbers>, i: &Index) -> EsResult<Vec<crate::admin::IndexNumbers>> {
    let Some(shards) = of.get(&i.uuid) else {
        return Ok(crate::admin::shard_numbers(i));
    };
    let missing = |sh: usize| {
        EsError::new(
            503,
            "no_shard_available_action_exception",
            format!("[{}][{sh}] the primary shard gave no numbers", i.name),
        )
    };
    let shards = shards.iter().enumerate();
    shards.map(|(sh, x)| x.clone().ok_or_else(|| missing(sh))).collect()
}

/// The segments of every shard of the indices of `expr`, from the node of its primary: (index, shard, node,
/// segments as `Node::shard_segments` gives them).
fn cluster_segments(
    n: &Node,
    expr: Option<&&str>,
) -> EsResult<(
    Vec<Arc<crate::index::Index>>,
    Vec<(String, usize, String, Vec<J>)>,
    Vec<J>,
)> {
    let list = n.server.cat().resolve(expr.copied().unwrap_or("_all"), true)?;
    let s = n.sm.get();
    let (mut out, mut failed) = (Vec::new(), Vec::new());
    let mut shards: Vec<(&Index, usize, &str)> = Vec::new();
    // (each node is asked once, for the shards at these places of `shards`)
    let mut asked: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for i in &list {
        let Some(im) = s.indices.get(&i.name) else { continue };
        for (sh, r) in im.routing.iter().enumerate() {
            let Some(p) = r.primary.as_deref() else { continue };
            asked.entry(p).or_default().push(shards.len());
            shards.push((i, sh, p));
        }
    }
    let ask = |(p, places): (&str, &Vec<usize>)| -> EsResult<Vec<Result<J, J>>> {
        let one = |b: &J| match p == n.conf.id {
            true => n.shard_segments(b),
            false => n
                .node_addr(p)
                .ok_or_else(|| EsError::new(503, "node_not_connected_exception", format!("node [{p}] left")))
                .and_then(|a| n.post(&a, "/_internal/shard/segments", b)),
        };
        let named = |x: &usize| json!([shards[*x].0.uuid, shards[*x].1]);
        let all = places.iter().map(named).collect::<Vec<_>>();
        Ok(match one(&json!({ "all": all })) {
            Ok(J::Array(got)) if got.len() == places.len() => {
                let of = |mut v: J| match v.get_mut("segments") {
                    Some(s) => Ok(s.take()),
                    None => Err(v["cause"].take()),
                };
                got.into_iter().map(of).collect()
            }
            // (a node of a version that is asked for one shard at a time)
            Err(e) if e.status < 500 => {
                let each = all.iter().map(|x| one(&json!({"uuid": x[0], "shard": x[1]})));
                each.map(|r| r.map_err(|e| J::Object(e.cause()))).collect()
            }
            r => {
                let why = r
                    .err()
                    .unwrap_or_else(|| err500("not an answer for these shards"))
                    .cause();
                vec![Err(J::Object(why)); places.len()]
            }
        })
    };
    let got = beside(
        asked.iter().map(|(p, l)| (*p, l)).collect(),
        "asking for segments panicked",
        ask,
    );
    let mut of_shard: BTreeMap<usize, Result<J, J>> = BTreeMap::new();
    for (places, got) in asked.values().zip(got) {
        let got = got.unwrap_or_else(|e| vec![Err(J::Object(e.cause())); places.len()]);
        of_shard.extend(places.iter().copied().zip(got));
    }
    for (at, got) in of_shard {
        let (i, sh, p) = shards[at];
        // (the others are told all the same)
        match got {
            Ok(segs) => {
                let segs = segs.as_array().cloned().unwrap_or_default();
                out.push((i.name.clone(), sh, p.to_string(), segs));
            }
            Err(why) => failed.push(
                json!({"shard": sh, "index": i.name, "node": p, "status": "INTERNAL_SERVER_ERROR",
                "reason": why}),
            ),
        }
    }
    Ok((list, out, failed))
}

/// What the nodes tell of copies of theirs, given as (node, uuid, shard): all nodes at once, and each asked once. An error
/// is the cause of a failed shard.
pub(crate) fn about_copies(
    n: &Node,
    what: crate::diskuse::About,
    copies: &[(String, String, u32)],
) -> Vec<Result<J, J>> {
    let mut asked: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (at, c) in copies.iter().enumerate() {
        asked.entry(&c.0).or_default().push(at);
    }
    let ask = |(node, places): (&str, &Vec<usize>)| -> EsResult<Vec<Result<J, J>>> {
        let all: Vec<J> = places.iter().map(|x| json!([copies[*x].1, copies[*x].2])).collect();
        let b = json!({"what": what.name(), "all": all});
        let got = match node == n.conf.id {
            true => n.shards_about(&b)?,
            false => {
                let left = || EsError::new(503, "node_not_connected_exception", format!("node [{node}] left"));
                n.post(&n.node_addr(node).ok_or_else(left)?, "/_internal/shard/about", &b)?
            }
        };
        let of = |mut v: J| match v.get_mut("told") {
            Some(t) => Ok(t.take()),
            None => Err(v["cause"].take()),
        };
        match got {
            J::Array(l) if l.len() == places.len() => Ok(l.into_iter().map(of).collect()),
            _ => Err(err500("not an answer for these shards")),
        }
    };
    let jobs = asked.iter().map(|(node, l)| (*node, l)).collect();
    let got = beside(jobs, "asking about shards panicked", ask);
    let mut out = vec![Err(J::Null); copies.len()];
    for (places, got) in asked.values().zip(got) {
        let got = got.unwrap_or_else(|e| vec![Err(J::Object(e.cause())); places.len()]);
        for (at, got) in places.iter().zip(got) {
            out[*at] = got;
        }
    }
    out
}

fn cat_segments(n: &Node, req: &Request, expr: Option<&&str>) -> EsResult<Response> {
    let (_, all, _) = cluster_segments(n, expr)?;
    let mut rows = Vec::new();
    for (name, sh, node, segs) in all {
        let ip = n
            .node_addr(&node)
            .and_then(|a| a.rsplit_once(':').map(|x| x.0.to_string()))
            .unwrap_or_default();
        for g in segs {
            rows.push(crate::admin::segment_cat_row(&name, sh, &ip, &g));
        }
    }
    crate::admin::segments_table(req, rows)
}

fn segments_api(n: &Node, expr: Option<&&str>) -> EsResult<Response> {
    let (list, all, failed) = cluster_segments(n, expr)?;
    let mut indices = serde_json::Map::new();
    for (name, sh, node, segs) in all {
        let e = indices.entry(name).or_insert_with(|| json!({"shards": {}}));
        e["shards"][sh.to_string()] = json!([crate::admin::segments_shard_json(&node, &segs)]);
    }
    let mut shards = crate::admin::shards_header(&list);
    crate::admin::add_failures(&mut shards, failed);
    ok(json!({"_shards": shards, "indices": indices}))
}

/// `_cluster/stats` of a cluster: documents and sizes of every shard from the node of its primary, the
/// nodes and copies from the cluster state.
fn cluster_wide_stats(n: &Node) -> EsResult<Response> {
    let list: Vec<Arc<Index>> = n.server.cat().indices.values().cloned().collect();
    let all = numbers_of(n, list.iter().map(|i| &**i));
    let s = n.sm.get();
    let (status, active_p, active, _, _) = s.health(None);
    let live: Vec<&NodeInfo> = s.nodes.values().filter(|x| x.alive).collect();
    let count = |f: &dyn Fn(&NodeInfo) -> bool| live.iter().filter(|x| f(x)).count() as u64;
    let nodes = (
        live.len() as u64,
        count(&|x| x.data),
        count(&|x| x.master),
        count(&|x| !x.data && !x.master),
    );
    crate::admin::cluster_stats_with(
        &n.server,
        Some(crate::admin::ClusterNumbers {
            numbers: &|i| Ok(some_numbers(&all, i).into_iter().flatten().collect()),
            status,
            shards: (active, active_p),
            of_index: &|i| {
                let (_, primaries, all, ..) = s.health(Some(std::slice::from_ref(&i.name)));
                (all, primaries)
            },
            nodes,
        }),
    )
}

/// `_stats` of a cluster: the numbers of every shard come from the node of its primary.
fn cluster_stats(n: &Node, req: &Request, idx: Option<&&str>, metric: Option<&&str>) -> EsResult<Response> {
    // (what is wrong with the names is said below)
    let list = n.server.cat().resolve(idx.copied().unwrap_or("_all"), true);
    let all = numbers_of(n, list.iter().flatten().map(|i| &**i));
    let s = n.sm.get();
    crate::admin::stats_with(&n.server, req, idx.copied(), metric.copied(), &|i| {
        let (health, _, active, ..) = s.health(Some(std::slice::from_ref(&i.name)));
        let routing = s.indices.get(&i.name).map(|im| &im.routing[..]).unwrap_or_default();
        crate::admin::ShardsOf {
            numbers: some_numbers(&all, i),
            health,
            started: active,
            nodes: routing.iter().map(|r| r.primary.clone()).collect(),
        }
    })
}

/// `POST <alias>/_rollover[/<new>]` in a cluster: the conditions are judged on the numbers of all nodes,
/// the new index is created and the alias moved through the cluster state.
fn rollover(n: &Node, req: &Request, target: &str, new: Option<&&str>) -> EsResult<Response> {
    let body = crate::ixsettings::of_index(crate::api::body_json(req)?)?;
    let conditions = crate::datastream::parse_conditions(&body)?;
    let dry_run = crate::snapshot::param_bool(req, "dry_run", false)?;
    if crate::datastream::get(&n.server, target).is_some() {
        if new.is_some() {
            return Err(EsError::illegal(
                "new index name is not supported for data stream rollover",
            ));
        }
        crate::datastream::check_rollover(&body)?;
        if crate::datastream::lazy(req, true, &conditions)? {
            return ok(crate::datastream::rollover_later(&n.server, target, dry_run)?);
        }
        return ok(crate::datastream::rollover_with(
            &n.server,
            target,
            dry_run,
            &conditions,
            &|w| rollover_measure(n, w),
        )?);
    }
    let cat = n.server.cat();
    if !cat.aliases.contains_key(target) {
        if cat.indices.contains_key(target) {
            return Err(EsError::illegal(
                "rollover target is a [concrete index] but one of [alias,data_stream] was expected",
            ));
        }
        return Err(EsError::new(
            404,
            "resource_not_found_exception",
            format!("rollover target [{target}] does not exist"),
        ));
    }
    drop(cat);
    crate::datastream::lazy(req, false, &conditions)?;
    let new = new.copied();
    ok(crate::datastream::rollover_alias(
        &n.server,
        target,
        new,
        &body,
        dry_run,
        &conditions,
    )?)
}

/// Adds the `suggest` section to a search answer: term and phrase suggestions of every shard reduced as
/// Elasticsearch reduces them, completion suggestions from searches of the coordinator.
fn with_suggestions(
    n: &Node,
    exec: &Remote,
    index: &str,
    sg: &J,
    b: &J,
    params: &[(String, String)],
    mut out: J,
) -> EsResult<J> {
    let (shard, other) = crate::suggest::split_by_shard(sg);
    let mut all = serde_json::Map::new();
    if let Some(s) = &shard {
        let mut parts = Vec::new();
        let mut failed: Vec<(usize, EsError)> = Vec::new();
        for (i, r) in exec.collect_suggest(s).into_iter().enumerate() {
            match r {
                Ok(v) => parts.push(v),
                Err(e) => failed.push((i, e)),
            }
        }
        let partial = params
            .iter()
            .all(|(k, v)| k != "allow_partial_search_results" || v != "false")
            && b.get("allow_partial_search_results") != Some(&J::Bool(false));
        // (what the request itself does wrong is wrong on every shard)
        if let Some((_, e)) = failed
            .iter()
            .find(|(_, e)| !partial || parts.is_empty() || e.status == 400)
        {
            return Err(e.clone());
        }
        for (i, e) in failed {
            let rs = &exec.shards[i];
            let told = |f: &J| f["shard"] == rs.shard && f["index"] == rs.index.as_str();
            let sh = &mut out["_shards"];
            if sh["failures"].as_array().is_some_and(|l| l.iter().any(told)) {
                continue;
            }
            sh["successful"] = sh["successful"].as_u64().unwrap_or(1).saturating_sub(1).into();
            crate::admin::add_failures(
                sh,
                vec![json!({"shard": rs.shard, "index": rs.index, "node": null, "reason": e.cause()})],
            );
        }
        if let J::Object(m) = crate::suggest::reduce(s, parts) {
            all.extend(m);
        }
    }
    if let Some(o) = &other {
        if let J::Object(m) = crate::suggest::run(&n.server, index, o, b.get("_source"), params, &[])? {
            all.extend(m);
        }
    }
    // in the order of the request
    let mut ordered = serde_json::Map::new();
    for k in sg.as_object().into_iter().flat_map(|o| o.keys()) {
        if let Some(v) = all.remove(k) {
            ordered.insert(k.clone(), v);
        }
    }
    if let Some(o) = out.as_object_mut() {
        o.shift_remove("terminated_early");
    }
    out["suggest"] = J::Object(ordered);
    Ok(out)
}

/// The `knn` section of a search in cluster mode. The segments of the shards are on other nodes, so each
/// clause first finds its `k` nearest documents over all shards (as a `knn` query, whose shards each return
/// their own nearest `k`), and the section becomes a query that matches these documents by index and id,
/// each scored with its similarity (`constant_score` keeps the f32 score exactly), added to `query`.
/// `partial`: shards that fail are left out, as they are failures of the search itself.
fn knn_by_id(n: &Node, shards: Vec<RShard>, keep: Option<u64>, b: &mut J, partial: bool) -> EsResult<()> {
    if b.get("profile") == Some(&J::Bool(true)) {
        return Err(EsError::unsupported(
            "[profile] of a search with a [knn] section in cluster mode",
        ));
    }
    let size = b.get("size").and_then(|s| s.as_u64()).unwrap_or(10) as usize;
    let with_query = b.get("query").is_some();
    // (checks the section as the single-node search does)
    crate::vectors::parse_section(&b["knn"], size, with_query)?;
    let clauses: Vec<J> = match b.get_mut("knn").map(J::take) {
        Some(J::Array(a)) => a,
        Some(one) => vec![one],
        None => vec![],
    };
    // (the parameters are about the whole search: its page is not that of the nearest ones)
    let params: Vec<(String, String)> = Vec::new();
    let mut should = Vec::new();
    for mut c in clauses {
        let name = c.as_object_mut().and_then(|o| o.remove("_name"));
        let k = c.get("k").and_then(|k| k.as_u64()).map_or(size, |k| k as usize);
        c["k"] = json!(k);
        if c.as_object_mut().and_then(|o| o.remove("inner_hits")).is_some() {
            return Err(EsError::unsupported("[inner_hits] of a [knn] section in cluster mode"));
        }
        c[crate::vectors::SECTION] = json!(true);
        let mut sub = json!({"size": k, "_source": false, "track_total_hits": false, "query": {"knn": c}});
        // (what is said of the whole search holds for its first part)
        for k in ["indices_boost", "timeout"] {
            if let Some(v) = b.get(k) {
                sub[k] = v.clone();
            }
        }
        let sreq = SearchReq::parse(&sub, &params)?;
        let exec = Remote {
            node: n,
            shards: shards.iter().map(|s| s.clone_rs()).collect(),
            body: sub,
            params: params.clone(),
            used: Mutex::new(HashMap::new()),
            dfs: None,
            keep,
        };
        let out = exec.search(&sreq, partial)?.0;
        let each: Vec<J> = out["hits"]["hits"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|h| {
                json!({"constant_score": {
                    "filter": {"bool": {"filter": [{"ids": {"values": [h["_id"]]}}, {"term": {"_index": h["_index"]}}]}},
                    "boost": h["_score"]}})
            })
            .collect();
        let mut q = json!({"bool": {"should": each}});
        if each_is_empty(&q) {
            q = json!({"match_none": {}});
        }
        if let Some(name) = name {
            q = json!({"bool": {"must": [q], "_name": name}});
        }
        should.push(q);
    }
    if let Some(o) = b.as_object_mut() {
        o.remove("knn");
        if let Some(q) = o.remove("query") {
            should.push(q);
        }
        let query = if should.len() == 1 {
            should.pop().unwrap_or(J::Null)
        } else {
            json!({"bool": {"should": should}})
        };
        o.insert("query".into(), query);
    }
    Ok(())
}

/// An error that the shards of `expr` find, as they tell it.
fn on_shards(n: &Node, expr: &str, e: EsError) -> EsError {
    if !crate::api::made_on_shards(&e) {
        return e;
    }
    let list = n.server.cat().resolve(expr, true).unwrap_or_default();
    crate::api::shard_error_in(e, list.first().map(|i| (i.name.as_str(), i.uuid.as_str())))
}

fn each_is_empty(q: &J) -> bool {
    q["bool"]["should"].as_array().is_some_and(|a| a.is_empty())
}

impl RShard {
    fn clone_rs(&self) -> RShard {
        RShard {
            rows: self.rows,
            index: self.index.clone(),
            uuid: self.uuid.clone(),
            shard: self.shard,
            copies: self.copies.clone(),
            ctx: self.ctx.clone(),
        }
    }
}

fn encode_rs(s: &[RShard]) -> J {
    J::Array(
        s.iter()
            .map(|r| {
                json!([
                    r.index,
                    r.uuid,
                    r.shard,
                    r.ctx.as_ref().map(|c| c.0.clone()),
                    r.ctx.as_ref().map(|c| c.1.clone())
                ])
            })
            .collect(),
    )
}

fn decode_rs(v: &J) -> Vec<RShard> {
    v.as_array()
        .into_iter()
        .flatten()
        .map(|x| RShard {
            rows: 0,
            index: x[0].as_str().unwrap_or("").into(),
            uuid: x[1].as_str().unwrap_or("").into(),
            shard: x[2].as_u64().unwrap_or(0) as u32,
            copies: x[3].as_str().map(|s| vec![s.to_string()]).unwrap_or_default(),
            ctx: match (x[3].as_str(), x[4].as_str()) {
                (Some(a), Some(b)) => Some((a.into(), b.into())),
                _ => None,
            },
        })
        .collect()
}

/// The shards of a point in time and the filters of the aliases it was opened through.
fn decode_pit(id: &str) -> EsResult<(Vec<RShard>, Option<J>)> {
    let raw = crate::scope::unseal(id)
        .and_then(|i| i.strip_prefix("cdbP"))
        .ok_or_else(|| {
            EsError::new(
                404,
                "search_context_missing_exception",
                format!("No search context found for id [{id}]"),
            )
        })?;
    let v: J = crate::jsonin::from_slice(&unhex(raw))
        .map_err(|_| EsError::new(400, "illegal_argument_exception", "invalid point in time id"))?;
    Ok(match v.get("filter") {
        Some(f) => (decode_rs(&v["shards"]), Some(f.clone())),
        None => (decode_rs(&v), None),
    })
}

/// Whether the caller may still read what a context was opened over: the rights may have been taken since.
fn still_read(n: &Node, shards: &[RShard]) -> EsResult<()> {
    let names: crate::btree::BTreeSet<&str> = shards.iter().map(|s| s.index.as_str()).collect();
    crate::scope::still_read(&n.server, names)
}

/// The indices a point in time was opened over.
pub(crate) fn pit_indices(id: &str) -> EsResult<Vec<String>> {
    let mut names: Vec<String> = decode_pit(id)?.0.into_iter().map(|s| s.index).collect();
    names.dedup();
    Ok(names)
}

/// Contexts opened on the nodes for a request: they are closed when it ends before their id is on its way.
struct Pinned<'a> {
    node: &'a Node,
    shards: Vec<RShard>,
}

impl Pinned<'_> {
    /// The client has their id now.
    fn keep(mut self) {
        self.shards = Vec::new();
    }
}

impl Drop for Pinned<'_> {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        for (node, id) in self.shards.iter().filter_map(|rs| rs.ctx.as_ref()) {
            if let Some(addr) = self.node.node_addr(node) {
                let r = self.node.req(&addr, "/_internal/ctx/close");
                release_later(r, json!({ "id": id }).to_string());
            }
        }
    }
}

/// What contexts are opened for.
#[derive(Clone, Copy)]
enum For {
    /// a scroll of the caller
    Scroll,
    PointInTime,
    /// a query of ES|QL, while it runs: nobody's scroll, closing `_all` leaves it
    Rows,
}

/// Open a context on a single copy of each shard.
fn pin(n: &Node, shards: Vec<RShard>, ms: u64, what: For) -> EsResult<Pinned<'_>> {
    let owner = match what {
        For::Scroll => Some(crate::scope::owner().map(|o| o.to_string())),
        For::PointInTime => None,
        For::Rows => Some(Some("\u{0}rows".to_string())),
    };
    let scroll = owner.map(|owner| Scroll {
        id: util::new_id(),
        owner,
    });
    let mut out = Pinned {
        node: n,
        shards: Vec::with_capacity(shards.len()),
    };
    let open = |mut rs: RShard| {
        let ask = json!({"uuid": rs.uuid, "shard": rs.shard, "keep_alive_ms": ms, "scroll": scroll});
        let mut full = None;
        for c in rs.copies.clone() {
            let Some(addr) = n.node_addr(&c) else { continue };
            match n.post(&addr, "/_internal/ctx/open", &ask) {
                Ok(v) => {
                    rs.ctx = Some((c, v["id"].as_str().unwrap_or("").into()));
                    rs.rows = v["rows"].as_u64().unwrap_or(0);
                    return Ok(rs);
                }
                // (it has too many, or no memory for one more: who asks can do something about that)
                Err(e) if e.status == 429 => full = Some(e),
                Err(_) => {}
            }
        }
        Err(full.unwrap_or_else(|| {
            EsError::new(
                503,
                "no_shard_available_action_exception",
                format!("[{}][{}] no copy to open a context", rs.index, rs.shard),
            )
        }))
    };
    // (those that were opened are closed again if one was not)
    let mut failed = None;
    for r in beside(shards, "a context was not opened", open) {
        match r {
            Ok(rs) => out.shards.push(rs),
            Err(e) => failed = failed.or(Some(e)),
        }
    }
    failed.map_or(Ok(out), Err)
}

/// What the node of a shard is asked for with `_internal/shard/rows`.
#[derive(Serialize)]
struct AskedRows<'a> {
    ctx: &'a str,
    asked: &'a J,
    after: u64,
    most: usize,
    bytes: usize,
}

/// The shards of an ES|QL query, each held as it is on the node that reads it.
pub(crate) struct ShardPages<'a> {
    pinned: Pinned<'a>,
    /// what is asked of all of them
    asked: J,
}

/// Opens the shards of `expr` for [`ShardPages`]; `None`: a node of an older version has one of them.
pub(crate) fn shard_pages<'a>(
    n: &'a Node,
    cat: &crate::index::Catalog,
    expr: &str,
    req: &Request,
    asked: &crate::esql::Asked,
) -> EsResult<Option<ShardPages<'a>>> {
    // (nobody else knows these contexts, as those of a scroll within a request)
    let ms = ROWS_KEEP_ALIVE.as_millis() as u64;
    let pinned = crate::memgov::apart(|| pin(n, n.rshards(cat, expr, req)?, ms, For::Rows))?;
    if pinned.shards.iter().any(|s| s.rows != crate::esql::ROWS_WIRE) {
        return Ok(None);
    }
    let asked = serde_json::to_value(asked).map_err(err500)?;
    Ok(Some(ShardPages { pinned, asked }))
}

/// How long the shards of a query wait for the next page to be asked for.
const ROWS_KEEP_ALIVE: Duration = Duration::from_secs(300);

impl ShardPages<'_> {
    pub(crate) fn count(&self) -> usize {
        self.pinned.shards.len()
    }

    /// See [`crate::esql::Reader::page`].
    pub(crate) fn page(&self, i: usize, (after, most, limit): (u64, usize, usize)) -> EsResult<crate::esql::Page> {
        let rs = &self.pinned.shards[i];
        let n = self.pinned.node;
        let (node, id) = rs.ctx.as_ref().ok_or_else(|| err500("a shard without a context"))?;
        // (what is asked is the same for every page and may be long: it is not copied)
        let ask = AskedRows {
            ctx: id,
            asked: &self.asked,
            after,
            most,
            bytes: limit,
        };
        let page = match *node == n.conf.id {
            true => crate::api::guarded_reading(|| reading_part(|| n.shard_rows(&ask))),
            false => {
                let addr = n
                    .node_addr(node)
                    .ok_or_else(|| EsError::new(503, "node_not_connected_exception", format!("node [{node}] left")))?;
                n.post_bin(&addr, "/_internal/shard/rows", &ask)
                    .and_then(|b| crate::api::guarded_reading(|| bincode::deserialize(&b).map_err(err500)))
            }
        };
        page.map_err(|e| crate::api::shard_error_in(e, Some((&rs.index, &rs.uuid))))
    }
}

/// `_cat/indices` in a cluster: health from the routing, documents and sizes from the nodes of the primaries.
fn cat_indices(n: &Node, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
    let s = n.sm.get();
    let list = match idx {
        Some(i) => n.server.cat().resolve(i, true)?,
        None => n.server.cat().resolve("_all", true)?,
    };
    let asked = crate::api::health_asked(req)?;
    let all = numbers_of(n, list.iter().map(|i| &**i));
    let mut rows = Vec::new();
    for i in list {
        let Some(im) = s.indices.get(&i.name) else { continue };
        let (health, ..) = s.health(Some(std::slice::from_ref(&i.name)));
        if asked.is_some_and(|h| h != health) {
            continue;
        }
        let numbers = whole_numbers(&all, &i).ok();
        let sum = |f: fn(&crate::admin::IndexNumbers) -> u64| numbers.as_ref().map(|l| l.iter().map(f).sum::<u64>());
        let shown = |x: Option<u64>| x.map_or(String::new(), |x| x.to_string());
        let pri = sum(|x| x.bytes).unwrap_or(0);
        let copies: u64 = im.routing.iter().map(|r| r.started.len() as u64).sum::<u64>().max(1);
        let total = if im.shards > 0 {
            pri * copies / im.shards as u64
        } else {
            pri
        };
        // (of a closed one nothing is told but that it is there)
        let open = !i.is_closed();
        let told = |c: crate::cat::Cell| -> crate::cat::Cell { open.then_some(c).into() };
        rows.push(vec![
            health.into(),
            i.state().into(),
            i.name.clone().into(),
            im.uuid.clone().into(),
            im.shards.to_string().into(),
            im.replicas.to_string().into(),
            told(shown(sum(|x| x.docs)).into()),
            told(shown(sum(|x| x.deleted)).into()),
            told(crate::cat::size(total)),
            told(crate::cat::size(pri)),
            told(crate::cat::size(pri)),
        ]);
    }
    rows.sort_by(|a, b| a[2].cmp(&b[2]));
    crate::admin::table(
        req,
        &[
            "health",
            "status",
            "index",
            "uuid",
            "pri",
            "rep",
            "docs.count",
            "docs.deleted",
            "store.size",
            "pri.store.size",
            "dataset.size",
        ],
        rows,
    )
}

fn count(n: &Node, req: &Request, idx: &str) -> EsResult<Response> {
    let (mut body, ends) = crate::api::count_body(req)?;
    let rewritten = crate::join::with_inner(|| crate::rewrite::rewrite(&n.server, &mut body, Some(idx))).0;
    rewritten.map_err(|e| on_shards(n, idx, e))?;
    let cat = n.server.catalog();
    let params = match cat.apply_alias_filters(idx, &mut body) {
        true => vec![search::narrowed()],
        false => vec![],
    };
    let sreq = SearchReq::parse(&body, &params).map_err(|e| on_shards(n, idx, e))?;
    let shards = n.rshards(&cat, idx, req)?;
    drop(cat);
    let k = shards.len();
    let exec = Remote {
        node: n,
        shards,
        body,
        params,
        used: Mutex::new(HashMap::new()),
        dfs: None,
        keep: None,
    };
    let (out, _) = exec.search(&sreq, true)?;
    let mut sh = out["_shards"].clone();
    sh["total"] = json!(k);
    crate::api::counted(&out, sh, ends)
}

fn open_pit(n: &Node, req: &Request, idx: &str) -> EsResult<Response> {
    let ka = req.param("keep_alive").ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: [keep_alive] is not specified;",
        )
    })?;
    let ms = util::parse_keep_alive(ka)?.as_millis() as u64;
    let cat = n.server.catalog();
    let (shards, filter) = (n.rshards(&cat, idx, req)?, cat.alias_filter(idx));
    drop(cat);
    let pinned = pin(n, shards, ms, For::PointInTime)?;
    let shards = &pinned.shards;
    let k = shards.len();
    let context = match filter {
        Some(f) => json!({"shards": encode_rs(shards), "filter": f}),
        None => encode_rs(shards),
    };
    let id = crate::scope::seal(format!("cdbP{}", hex(context.to_string().as_bytes())));
    let answer = ok(json!({"id": id, "_shards": {"total": k, "successful": k, "skipped": 0, "failed": 0}}))?;
    pinned.keep();
    Ok(answer)
}

/// Asks the node that runs an async search about it; `None`: that node is not there.
pub(crate) fn async_search_of(n: &Node, node: &str, body: &J, most: Duration) -> EsResult<Option<J>> {
    let Some(addr) = n.node_addr(node) else { return Ok(None) };
    n.post_timeout(&addr, "/_internal/async", body, Some(most)).map(Some)
}

/// The nodes that are there, by their ids.
pub(crate) fn alive_nodes(n: &Node) -> Vec<String> {
    let s = n.sm.get();
    s.nodes
        .iter()
        .filter(|(_, x)| x.alive)
        .map(|(id, _)| id.clone())
        .collect()
}

/// The same of a task.
pub(crate) fn task_of(n: &Node, node: &str, id: &str, wait: Duration) -> EsResult<Option<J>> {
    let Some(addr) = n.node_addr(node) else { return Ok(None) };
    let body = json!({"id": id, "wait": wait.as_millis() as u64});
    n.post_timeout(&addr, "/_internal/task", &body, Some(wait + Duration::from_secs(30)))
        .map(Some)
}

/// Whether `wanted` names the node (its id; `_all`, `_local`, `*`).
fn is_wanted(n: &Node, wanted: Option<&str>, id: &str) -> bool {
    wanted.is_none_or(|w| {
        w.split(',').any(|x| match x {
            "_all" => true,
            "_local" => id == n.conf.id,
            x => util::named(x, id),
        })
    })
}

/// What [`crate::tasks::act_here`] says on each of the nodes that `wanted` names, by node with its address.
pub(crate) fn act_on_tasks(n: &Node, wanted: Option<&str>, what: &J) -> EsResult<Vec<(String, String, EsResult<J>)>> {
    let s = n.sm.get();
    let nodes: Vec<(&String, &NodeInfo)> = s
        .nodes
        .iter()
        .filter(|(id, x)| x.alive && is_wanted(n, wanted, id))
        .collect();
    let ask = |(id, x): (&String, &NodeInfo)| {
        let said = match *id == n.conf.id {
            true => crate::tasks::act_here(&n.server, what),
            false => n.post_timeout(&x.addr, "/_internal/tasks/act", what, Some(Duration::from_secs(30))),
        };
        Ok((id.clone(), x.addr.clone(), said))
    };
    beside(nodes, "the tasks of a node were not reached", ask)
        .into_iter()
        .collect()
}

/// The tasks that run on the nodes that `wanted` names, by node with its address.
pub(crate) fn tasks_of_nodes(
    n: &Node,
    wanted: Option<&str>,
    actions: Option<&str>,
    detailed: bool,
) -> EsResult<Vec<(String, String, serde_json::Map<String, J>)>> {
    let s = n.sm.get();
    let nodes: Vec<(&String, &NodeInfo)> = s
        .nodes
        .iter()
        .filter(|(id, x)| x.alive && is_wanted(n, wanted, id))
        .collect();
    let body = json!({"actions": actions, "detailed": detailed});
    let ask = |(id, x): (&String, &NodeInfo)| {
        let tasks = match *id == n.conf.id {
            true => crate::tasks::here(&n.server, actions, detailed)?,
            // (one that does not answer, or is of an older version, has none to tell)
            false => match n.post_timeout(&x.addr, "/_internal/tasks", &body, Some(Duration::from_secs(5))) {
                Ok(J::Object(t)) => t,
                _ => Default::default(),
            },
        };
        Ok((id.clone(), x.addr.clone(), tasks))
    };
    beside(nodes, "the tasks of a node were not listed", ask)
        .into_iter()
        .collect()
}

fn close_ctxs(n: &Node, shards: &[RShard]) -> usize {
    let close = |(node, id): &(String, String)| {
        let addr = n.node_addr(node);
        Ok(addr.is_some_and(|a| {
            let r = n.post(&a, "/_internal/ctx/close", &json!({"id": id}));
            r.is_ok_and(|v| v["freed"] == true)
        }))
    };
    let all = beside(
        shards.iter().filter_map(|rs| rs.ctx.as_ref()).collect(),
        "a context was not closed",
        close,
    );
    all.into_iter().filter(|r| matches!(r, Ok(true))).count()
}

fn close_pit(n: &Node, req: &Request) -> EsResult<Response> {
    let b = crate::api::body_json(req)?;
    let id = b["id"].as_str().ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: no pit ids specified;",
        )
    })?;
    let (shards, _) = decode_pit(id)?;
    let freed = close_ctxs(n, &shards);
    // (one over no index at all holds nothing, and is closed as often as one likes)
    let ok_ = freed > 0 || shards.is_empty();
    Ok(Response::json(
        if ok_ { 200 } else { 404 },
        serde_json::to_vec(&json!({"succeeded": ok_, "num_freed": u32::from(freed > 0)})).unwrap_or_default(),
    ))
}

/// Closes a point in time of the caller that nobody needs any more, without waiting for it.
pub(crate) fn drop_pit(n: &Node, id: &str) {
    if let Ok((shards, _)) = decode_pit(id) {
        drop(Pinned { node: n, shards });
    }
}

/// The position after `last` for the scroll id (`null` — no hit returned yet).
fn encode_cursor(last: Option<&Cand>) -> J {
    last.and_then(|c| bincode::serialize(&search::Cursor::of(c)).ok())
        .map_or(J::Null, |b| J::String(hex(&b)))
}

/// The error of Elasticsearch for a scroll id that is not one of a cluster (`cdbS`, sealed) and that it could
/// not read either; one of a cluster that does not open (another caller's, made up) stays unknown: 404.
fn unreadable_scroll(id: &str) -> Option<EsError> {
    if id.starts_with("cdbS") {
        return None;
    }
    crate::api::scroll_id_unreadable(id)
}

fn decode_scroll(id: &str) -> EsResult<J> {
    let raw = crate::scope::unseal(id)
        .and_then(|i| i.strip_prefix("cdbS"))
        .ok_or_else(|| {
            EsError::new(
                404,
                "search_context_missing_exception",
                format!("No search context found for id [{id}]"),
            )
        })?;
    crate::jsonin::from_slice(&unhex(raw))
        .map_err(|_| EsError::new(400, "illegal_argument_exception", "invalid scroll id"))
}

fn scroll(n: &Node, req: &Request, path_id: Option<&str>) -> EsResult<Response> {
    let t0 = Instant::now();
    let (body_ids, keep) = crate::api::scroll_body(req, false)?;
    let raw = body_ids
        .into_iter()
        .next()
        .or(path_id.map(String::from))
        .or(req.param("scroll_id").map(String::from))
        .ok_or_else(|| {
            EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: scrollId is missing;",
            )
        })?;
    let keep = keep.or(req.param("scroll").map(String::from));
    let keep = keep.map(|k| util::parse_keep_alive(&k)).transpose()?;
    let st = decode_scroll(&raw).map_err(|e| unreadable_scroll(&raw).unwrap_or(e))?;
    still_read(n, &decode_rs(&st["ctx"]))?;
    let shards = decode_rs(&st["ctx"]);
    let mut body = st["body"].clone();
    let mut params: Vec<(String, String)> = serde_json::from_value(st["params"].clone()).unwrap_or_default();
    // (a node of 1.6 that made the id did not put the total into it)
    let counted = !st["total"].is_null();
    if counted {
        params.retain(|(k, _)| k != "rest_total_hits_as_int" && k != "track_total_hits");
    }
    if let Some(o) = body.as_object_mut() {
        o.remove("aggs");
        o.remove("aggregations");
        o.remove("from");
        if counted {
            o.insert("track_total_hits".into(), false.into());
        } else if !o.contains_key("track_total_hits") {
            o.insert("track_total_hits".into(), json!(10000));
        }
    }
    let mut sreq = SearchReq::parse(&body, &params)?;
    // the scroll id is client-held state: what it asks for is checked like a fresh request
    {
        let cat = n.server.cat();
        let window = shards
            .iter()
            .filter_map(|s| cat.indices.get(&s.index))
            .filter_map(|i| i.settings.read().ok().map(|s| s.max_result_window))
            .min();
        crate::api::enforce_result_window(window.unwrap_or(10_000), &sreq, true)
            .map_err(|e| crate::api::window_error(e, shards.first().map_or("", |s| s.index.as_str())))?;
    }
    if let Some(c) = st["cursor"].as_str() {
        sreq.cursor = Some(bincode::deserialize(&unhex(c)).map_err(|_| EsError::illegal("invalid scroll id"))?);
    }
    let exec = Remote {
        node: n,
        shards,
        body: body.clone(),
        params,
        used: Mutex::new(HashMap::new()),
        // (the statistics of the DFS phase of the first page)
        dfs: Some(st["dfs"].clone()).filter(|d| !d.is_null()),
        keep: keep.map(|k| k.as_millis() as u64),
    };
    let (mut out, page) = exec.search(&sreq, true)?;
    if counted {
        crate::api::with_total(&mut out, &st["total"]);
    }
    if !st["inner"].is_null() {
        let inner: Vec<crate::join::InnerSpec> =
            serde_json::from_value(st["inner"].clone()).map_err(|_| EsError::illegal("invalid scroll id"))?;
        let within = st["within"].as_str().unwrap_or("_all");
        crate::join::fill_inner_hits(&n.server, within, &mut out, &inner)?;
    }
    let mut next = st;
    if let Some(last) = page.last() {
        next["cursor"] = encode_cursor(Some(last));
    }
    out["_scroll_id"] = J::String(crate::scope::seal(format!("cdbS{}", hex(next.to_string().as_bytes()))));
    ok(crate::api::with_took_first(out, t0))
}

/// Closes the scrolls of the caller on every node. (On one of 1.3.2 they stay until they expire.)
fn close_all_scrolls(n: &Node) -> usize {
    let what = json!({"scrolls": true, "owner": crate::scope::owner().as_deref()});
    let state = n.sm.get();
    let nodes = state.nodes.values().filter(|x| x.alive && x.data).map(|x| &x.addr);
    let close = |addr: &String| n.post(addr, "/_internal/ctx/close", &what);
    // (a scroll has contexts on several nodes)
    let closed: HashSet<String> = beside(nodes.collect(), "scrolls were not closed", close)
        .into_iter()
        .filter_map(|r| serde_json::from_value::<Vec<String>>(r.ok()?["closed"].take()).ok())
        .flatten()
        .collect();
    closed.len()
}

fn clear_scroll(n: &Node, req: &Request, path_id: Option<&str>) -> EsResult<Response> {
    let ids = crate::api::clear_scroll_ids(req, path_id)?;
    for id in &ids {
        if id != "_all" && decode_scroll(id).is_err() {
            if let Some(e) = unreadable_scroll(id) {
                return Err(e);
            }
        }
    }
    let mut freed = 0;
    if ids.iter().any(|id| id == "_all") {
        freed = close_all_scrolls(n);
    }
    for id in &ids {
        if let Ok(st) = decode_scroll(id) {
            if close_ctxs(n, &decode_rs(&st["ctx"])) > 0 {
                freed += 1;
            }
        }
    }
    let code = if freed == 0 && !ids.is_empty() { 404 } else { 200 };
    Ok(Response::json(
        code,
        serde_json::to_vec(&json!({"succeeded": true, "num_freed": freed})).unwrap_or_default(),
    ))
}

/// Changes the aliases of the state: `remove` holds `[alias, index]`, `set` `[alias, index, definition]`.
fn change_aliases_in(s: &mut CState, mut c: J) {
    let mut list = |k: &str| match take(&mut c, k) {
        J::Array(a) => a,
        _ => Vec::new(),
    };
    // (the document of the data stream that the index belongs to)
    for mut x in list("meta") {
        let body = x.get_mut(2).map_or(J::Null, J::take);
        if let (Some(section), Some(name)) = (x[0].as_str(), x[1].as_str()) {
            let of = s.meta.entry(section.to_string()).or_default();
            // (one more index for the stream as it is now: others may have gone from it meanwhile, or all of it)
            let body = match (x[3].as_str(), of.get(name)) {
                (None, _) => body,
                (Some(_), None) => continue,
                (Some(index), Some(now)) => crate::datastream::with_index(now, &body, index),
            };
            of.insert(name.to_string(), Arc::new(body));
        }
    }
    for x in list("rolled") {
        if let (Some(i), Some(target), Some(at)) = (x[0].as_str(), x[1].as_str(), x[2].as_u64()) {
            if s.indices.contains_key(i) {
                crate::datastream::record_rollover(&mut s.meta, i, target, at);
            }
        }
    }
    for x in list("remove") {
        if let (Some(a), Some(i)) = (x[0].as_str(), x[1].as_str()) {
            if let Some(m) = s.aliases.get_mut(a) {
                m.remove(i);
            }
        }
    }
    for mut x in list("set") {
        let m = serde_json::from_value(x.get_mut(2).map_or(J::Null, J::take));
        if let (Some(a), Some(i), Ok(m)) = (x[0].as_str(), x[1].as_str(), m) {
            // (the index may have been deleted meanwhile)
            if s.indices.contains_key(i) {
                s.aliases.entry(a.to_string()).or_default().insert(i.to_string(), m);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply_cmd(s: &mut CState, c: &J) -> J {
        super::apply_cmd(s, c.clone())
    }

    fn state_with_shard() -> CState {
        let mut s = CState::default();
        for (n, z) in [("a", "z1"), ("b", "z2"), ("c", "z3")] {
            s.nodes.insert(
                n.into(),
                NodeInfo {
                    incarnation: "i".into(),
                    addr: format!("{n}:1"),
                    zone: z.into(),
                    master: false,
                    data: true,
                    alive: true,
                    draining: false,
                    kv: String::new(),
                    memory: 0,
                    form: STATE_FORM,
                },
            );
        }
        s.indices.insert(
            "x".into(),
            Arc::new(IndexMeta {
                uuid: "u".into(),
                created: 0,
                body: json!({}),
                settings_updates: vec![],
                mapping: Mapping::default(),
                shards: 1,
                replicas: 1,
                routing: vec![Routing::default()],
                routed: true,
                analysis_version: crate::analysis::VERSION,
                analysis_files: Default::default(),
            }),
        );
        s
    }

    #[test]
    fn a_coordinator_that_is_gone_for_long_is_taken_out() {
        let mut s = state_with_shard();
        let mut of = |name: &str, data: bool, master: bool, alive: bool| {
            let info = NodeInfo {
                data,
                master,
                alive,
                ..s.nodes["a"].clone()
            };
            s.nodes.insert(name.into(), info);
        };
        of("gone", false, false, false);
        of("there", false, false, true);
        of("data", true, false, false);
        of("master", false, true, false);
        let since = Instant::now();
        let dead: HashMap<String, Instant> = ["gone", "there", "data", "master", "unknown"]
            .map(|n| (n.to_string(), since))
            .into();
        assert!(gone_for_good(&s, &dead, since + GONE / 2).is_empty());
        assert_eq!(gone_for_good(&s, &dead, since + GONE), ["gone"]);
        apply_cmd(&mut s, &json!({"op": "node_remove", "name": "gone"}));
        assert!(gone_for_good(&s, &dead, since + GONE).is_empty());
    }

    fn apply_all(s: &mut CState) {
        for (name, uuid, sh, old, r) in allocate(s) {
            apply_cmd(
                s,
                &json!({"op": "set_routing", "name": name, "uuid": uuid, "shard": sh, "routing": r, "expect": old}),
            );
        }
    }

    #[test]
    fn commands_know_the_index_and_the_document_they_mean() {
        let mut s = state_with_shard();
        let gone = |u: &str| json!({"op": "alias_changes", "set": [], "remove": [], "delete": [["x", u]]});
        apply_cmd(&mut s, &gone("another"));
        assert!(s.indices.contains_key("x"));
        let r = apply_cmd(&mut s, &json!({"op": "unknown_indices", "uuids": ["u", "v"]}));
        assert_eq!(r["unknown"], json!(["v"]));
        apply_cmd(&mut s, &gone("u"));
        assert!(!s.indices.contains_key("x"));
        // (names alone, from nodes of the version before)
        let mut s = state_with_shard();
        apply_cmd(&mut s, &json!({"op": "alias_changes", "delete": ["x"]}));
        assert!(!s.indices.contains_key("x"));

        let put = |body: i32, expect: J| json!({"op": "meta_put", "section": "a", "name": "n", "body": body, "expect": expect});
        assert_eq!(apply_cmd(&mut s, &put(1, J::Null)), true);
        assert_eq!(apply_cmd(&mut s, &put(2, J::Null)), false);
        assert_eq!(apply_cmd(&mut s, &put(2, json!(1))), true);
        let del = |expect: i32| json!({"op": "meta_delete", "section": "a", "name": "n", "expect": expect});
        assert_eq!(apply_cmd(&mut s, &del(1)), false);
        assert_eq!(apply_cmd(&mut s, &del(2)), true);
        assert!(is_own(&json!({"error": "exists", "uuid": "u"}), "u"));
        assert!(!is_own(&json!({"error": "exists", "uuid": "u"}), "v"));
    }

    /// An index that was deleted and made again is not the one that a change of a mapping or of settings meant.
    #[test]
    fn changes_know_the_index_they_were_made_for() {
        let mut s = state_with_shard();
        let mut other = IndexMeta::clone(&s.indices["x"]);
        other.uuid = "w".into();
        s.indices.insert("y".into(), Arc::new(other));
        let m = json!({"properties": {"a": {"type": "keyword"}}});
        let m = serde_json::to_value(Mapping::from_json(&m).unwrap()).unwrap();
        let merge = |u: &str| json!({"op": "mapping_merge", "name": "x", "uuid": u, "mapping": m, "all": true});
        let set = |u: &str, update: J| json!({"op": "settings_update", "names": ["y", "x"], "uuids": ["w", u], "update": update});
        let no = json!({"error": "no index", "index": "x"});
        assert_eq!(apply_cmd(&mut s, &merge("another")), no);
        assert_eq!(
            apply_cmd(&mut s, &set("another", json!({"index.number_of_replicas": 0}))),
            no
        );
        let gone = json!({"op": "mapping_merge", "name": "z", "uuid": "u", "mapping": m});
        assert_eq!(apply_cmd(&mut s, &gone)["index"], "z");
        for i in s.indices.values() {
            assert!(i.mapping.fields.is_empty() && i.settings_updates.is_empty() && i.replicas == 1);
        }
        assert_eq!(apply_cmd(&mut s, &merge("u")), true);
        assert_eq!(s.indices["x"].mapping.fields.len(), 1);

        // a change takes the place of those it covers, and the settings are what they would be with all of them
        let changes = [
            json!({"index": {"refresh_interval": "5s", "number_of_replicas": 0}}),
            json!({"settings": {"index.refresh_interval": "-1"}}),
            json!({"refresh_interval": null}),
            json!({"index.max_result_window": 7, "index.blocks.write": true}),
            json!({"index.blocks.*": null}),
            json!({"index.blocks.write": true}),
            json!({"index": {"refresh_interval": "2s"}}),
        ];
        let mut all = IndexMeta::clone(&s.indices["x"]);
        for c in &changes {
            assert_eq!(apply_cmd(&mut s, &set("u", c.clone())), true);
            all.settings_updates.push(c.clone());
            all.replicas = 0;
            let (now, whole) = (settings_for(&s.indices["x"]).unwrap(), settings_for(&all).unwrap());
            assert_eq!((&now.raw, &now.refresh_interval), (&whole.raw, &whole.refresh_interval));
            assert_eq!(
                (now.max_result_window, now.replicas),
                (whole.max_result_window, whole.replicas)
            );
        }
        assert_eq!(s.indices["x"].settings_updates.len(), 5);
        // (of a node that does not know that all masters do so)
        let old = json!({"op": "settings_update", "names": ["x"], "update": changes[6]});
        apply_cmd(&mut s, &old);
        assert_eq!(s.indices["x"].settings_updates.len(), 6);
    }

    /// A master that is away does not hold the others back for good, but one that was known to be old is old still.
    #[test]
    fn a_master_that_is_away_is_what_it_was() {
        let (a, b) = ("a:1".to_string(), "b:1".to_string());
        let mut said = HashMap::new();
        let now = STATE_FORM;
        let mut ask = |x: Option<u64>, y: Option<u64>| least_form(&[(&a, x), (&b, y)], &mut said);
        assert_eq!(ask(Some(now), None), (true, 1));
        assert_eq!(ask(Some(now), Some(0)), (false, 0));
        assert_eq!(ask(Some(now), None), (true, 0));
        assert_eq!(ask(Some(now), Some(now)), (false, now));
        assert_eq!(ask(None, Some(now)), (true, 1));
    }

    /// Every node has a copy of a shard that lost its primary: one of them becomes it, as a new copy of a new term.
    #[test]
    fn a_shard_whose_nodes_all_have_a_copy_gets_a_primary() {
        let mut s = state_with_shard();
        Arc::make_mut(s.indices.get_mut("x").unwrap()).replicas = 2;
        let on = ["a", "b", "c"].map(String::from);
        let was = Routing {
            primary: None,
            replicas: on.to_vec(),
            // (none has started: that one would have been promoted when the primary went)
            started: vec![],
            term: 4,
            published: true,
            alloc: on.iter().cloned().zip(1..).collect(),
        };
        Arc::make_mut(s.indices.get_mut("x").unwrap()).routing[0] = was.clone();
        let out = allocate(&s);
        let [(_, _, 0, old, new)] = &out[..] else {
            panic!("{out:?}")
        };
        assert_eq!(*old, was);
        let p = new.primary.clone().expect("a primary");
        assert_eq!((new.term, new.replicas.len(), new.is_started(&p)), (5, 2, false));
        assert!(!new.replicas.contains(&p));
        for n in &on {
            assert_eq!(new.alloc[n] != was.alloc[n], *n == p, "{n}: {new:?}");
        }
        assert_ne!(run_to_fixed_point(&mut s, 20), usize::MAX);
        assert_eq!(s.health(None).0, "green");
    }

    /// Scrolls and points in time do not take the places of the searches, and a scroll is closed by who opened it.
    #[test]
    fn held_contexts_leave_room_for_searches() {
        let s = crate::oracle::server();
        let (st, r) = s.call("PUT", "/i", vec![], &J::Null);
        assert_eq!(st, 200, "{r}");
        let i = s.cat().indices["i"].clone();
        let mut t = CtxTable::new();
        let mut n = 0;
        let mut put = |t: &mut CtxTable, of: Holder| {
            n += 1;
            let snap = i.shards[0].snapshot();
            t.insert(format!("c{n}"), i.clone(), 0, snap, Duration::from_secs(600), of)
        };
        let scroll = |id: &str, owner: &str| {
            Holder::Scroll(Scroll {
                id: id.into(),
                owner: Some(owner.into()),
            })
        };
        const HALF: usize = util::MAX_SHARD_CONTEXTS / 2;
        for k in 0..HALF {
            let of = match k % 4 {
                0 => scroll("s1", "u"),
                1 => scroll("s2", "u"),
                2 => scroll("s3", "w"),
                _ => Holder::PointInTime,
            };
            put(&mut t, of).unwrap();
        }
        assert!(
            put(&mut t, Holder::PointInTime).is_err(),
            "the half of the held ones is full"
        );
        for _ in 0..HALF {
            put(&mut t, Holder::Search).unwrap();
        }
        assert!(put(&mut t, Holder::Search).is_err(), "the table is full");
        assert!(t.close_scrolls(None).is_empty());
        let closed = t.close_scrolls(Some("u"));
        assert_eq!(closed, HashSet::from(["s1".into(), "s2".into()]));
        assert_eq!(t.map.len(), 2 * HALF - HALF / 2);
        put(&mut t, Holder::PointInTime).unwrap();
    }

    /// A state that comes whole shares with the one before what is the same.
    #[test]
    fn a_state_that_is_read_shares_what_has_not_changed() {
        let mut first = state_with_shard();
        first.indices.insert("y".into(), first.indices["x"].clone());
        let read = |s: &CState| crate::jsonin::from_str::<CState>(&serde_json::to_string(s).unwrap()).unwrap();
        let mut known = Digests::new();
        let mut a = read(&first);
        share(&mut a, &CState::default(), &mut known);
        let mut next = read(&first);
        // (a change for an index with a setting that it has no more)
        let other = json!({"op": "settings_update", "names": ["x"], "only": ["index.auto_expand_replicas", "0-1"],
            "update": {"index.number_of_replicas": 9}});
        apply_cmd(&mut next, &other);
        assert!(next.indices["x"].replicas != 9);
        let set = json!({"op": "settings_update", "names": ["x"], "update": {"index.max_result_window": 7}});
        apply_cmd(&mut next, &set);
        let mut b = read(&next);
        share(&mut b, &a, &mut known);
        assert!(Arc::ptr_eq(&a.indices["y"], &b.indices["y"]));
        assert!(!Arc::ptr_eq(&a.indices["x"], &b.indices["x"]));
        assert_eq!(b.indices["x"].settings_updates.len(), 1);
        let mut c = read(&next);
        share(&mut c, &b, &mut known);
        assert!(Arc::ptr_eq(&c.indices["x"], &b.indices["x"]));
        assert_eq!(
            serde_json::to_string(&c).unwrap(),
            serde_json::to_string(&next).unwrap()
        );
    }

    /// A node that has a state gets what has changed since, and makes of it the state there is; one that has another
    /// state of that version, or an older one than is known, gets the whole.
    #[test]
    fn a_node_gets_what_is_new_in_the_state() {
        let mut first = state_with_shard();
        let m =
            json!({"properties": {"a": {"type": "text", "fields": {"k": {"type": "keyword"}}}, "n": {"type": "long"}}});
        let mut im = IndexMeta::clone(&first.indices["x"]);
        im.mapping = Mapping::from_json(&m).unwrap();
        im.body = json!({"settings": {"index": {"number_of_shards": 1, "a": 1.5}}});
        for k in 0..300 {
            im.uuid = format!("u{k}");
            first.indices.insert(format!("x{k}"), Arc::new(im.clone()));
        }
        first.version = 7;
        let sm = Sm::new();
        sm.set(first);
        let text = |s: &CState| serde_json::to_string(s).unwrap();
        let read = |s: &str| crate::jsonin::from_str::<CState>(s).unwrap();
        // (as another node reads it)
        let mut known = Digests::new();
        let mut there = read(&text(&sm.get()));
        share(&mut there, &CState::default(), &mut known);

        let m = json!({"properties": {"b": {"type": "keyword"}}});
        let m = serde_json::to_value(Mapping::from_json(&m).unwrap()).unwrap();
        sm.apply(json!({"op": "mapping_merge", "name": "x5", "uuid": "u5", "mapping": m, "all": true}));
        sm.apply(json!({"op": "alias_changes", "set": [], "remove": [], "delete": [["x6", "u6"]]}));
        let sent = |since: u64| serde_json::to_string(&sm.changed_since(since).expect("known")).unwrap();
        let new = sent(7);
        assert!(new.len() * 50 < text(&sm.get()).len(), "{} bytes", new.len());
        let onto = |new: &str, s: &CState, known: &mut Digests| {
            let new: Newer = crate::jsonin::from_str(new).unwrap();
            new.onto(s, known)
        };
        let now = onto(&new, &there, &mut known).expect("the state");
        assert_eq!(text(&now), text(&sm.get()));
        assert!(Arc::ptr_eq(&now.indices["x4"], &there.indices["x4"]));
        assert!(now.indices["x5"].mapping.fields.contains_key("b") && !now.indices.contains_key("x6"));
        // the next one
        sm.apply(json!({"op": "alias_changes", "set": [], "remove": [], "delete": [["x7", "u7"]]}));
        let now = onto(&sent(9), &now, &mut known).expect("the state");
        assert_eq!(text(&now), text(&sm.get()));
        // another state of the same version is not built upon
        let mut other = CState::clone(&now);
        sm.apply(json!({"op": "alias_changes", "set": [], "remove": [], "delete": [["x8", "u8"]]}));
        other.indices.remove("x9");
        assert!(onto(&sent(10), &other, &mut known.clone()).is_none());
        assert!(onto(&sent(10), &now, &mut known).is_some());
        assert!(onto(&sent(9), &now, &mut known).is_none());
        // and of what was before the node began nothing is known
        assert!(sm.changed_since(6).is_none() && sm.changed_since(0).is_none() && sm.changed_since(12).is_none());
        sm.set(now);
        assert!(sm.changed_since(9).is_none());
    }

    /// Two changes at the same time do not give an alias two indices to write to.
    #[test]
    fn an_alias_writes_to_one_index() {
        let mut s = state_with_shard();
        let mut other = IndexMeta::clone(&s.indices["x"]);
        other.uuid = "w".into();
        s.indices.insert("y".into(), Arc::new(other));
        let set = |i: &str, w: bool| json!(["a", i, {"is_write": w, "filter": null}]);
        let c = |set: J| json!({"op": "alias_changes", "writers": true, "set": set, "remove": [], "delete": []});
        assert_eq!(apply_cmd(&mut s, &c(json!([set("x", true)]))), json!(true));
        let two = json!({"error": "writers", "alias": "a", "indices": ["x", "y"]});
        assert_eq!(apply_cmd(&mut s, &c(json!([set("y", true)]))), two);
        assert_eq!(s.aliases["a"].len(), 1);
        assert_eq!(
            apply_cmd(&mut s, &c(json!([set("y", true), set("x", false)]))),
            json!(true)
        );
        assert_eq!(crate::index::writers(&s.aliases["a"]), ["y"]);
    }

    /// The state that is shown has no secrets.
    #[test]
    fn the_keys_of_services_are_not_shown() {
        let mut s = CState::default();
        for section in ["inference_endpoints", "security_users", "transforms", "scripts"] {
            let of = s.meta.entry(section.into()).or_default();
            of.insert("n".into(), Arc::new(json!({"secret": {"api_key": "K"}})));
        }
        let v = shown_state(&s);
        let shown: Vec<&String> = v["meta"].as_object().unwrap().keys().collect();
        assert_eq!(shown, ["scripts"]);
    }

    /// Whole documents of known fields are ready before it is their turn; those that bring a field, are refused, or are
    /// made of what is stored wait for it, and so does what was written already.
    #[test]
    fn whole_documents_are_made_ready_before_the_lock() {
        let dir = std::env::temp_dir().join(format!("ryntar-ready-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let storage = Arc::new(rdb_format::storage::LocalFs::new(&dir).unwrap());
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let m = Mapping::from_json(&json!({"properties": {"k": {"type": "keyword"}, "n": {"type": "long"}}})).unwrap();
        let set = Settings::parse(&json!({"index": {"number_of_shards": 1}}), "r".into(), 0).unwrap();
        let index = Index::new(
            "r",
            set,
            m,
            storage,
            rdb_format::cache::BlockCache::new(16 << 20, budget),
        )
        .unwrap();
        let op = |action: &str, src: &str| ShardOp {
            action: action.into(),
            id: "1".into(),
            src: src.into(),
            retry: 0,
            cas: None,
            routing: None,
        };
        let ops = [
            op("index", r#"{"k": "done"}"#),
            op("index", r#"{"k": "a", "n": 1}"#),
            op("create", r#"{"k": ["b", "c"]}"#),
            op("index", r#"{"k": "a", "new": 1}"#),
            op("index", r#"{"n": "no number"}"#),
            op("index", r#"{"n": "#),
            op("update", r#"{"doc": {"k": "a"}}"#),
            op("delete", ""),
            op("index", r#"{"n": 2}"#),
        ];
        let ready = ready_docs(&index, &ops, 1, crate::mapping::fix_columns);
        let which: Vec<usize> = (0..ready.len()).filter(|i| ready[*i].is_some()).collect();
        assert_eq!((ready.len(), which), (ops.len(), vec![1, 2, 8]));
        assert_eq!(&*ready[2].as_ref().unwrap().0, ops[2].src.as_bytes());
        assert!(!index.mapping().fields.contains_key("new"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An alias does not get the name of an index that came between the look at the catalog and the command.
    #[test]
    fn an_alias_and_an_index_do_not_share_a_name() {
        let mut s = state_with_shard();
        let mut other = IndexMeta::clone(&s.indices["x"]);
        other.uuid = "w".into();
        s.indices.insert("y".into(), Arc::new(other));
        let set = |a: &str| json!([a, "x", AliasMeta::default()]);
        let c = |a: &str, gone: J| json!({"op": "alias_changes", "unique": true, "set": [set("free"), set(a)], "remove": [], "delete": gone});
        assert_eq!(
            apply_cmd(&mut s, &c("y", json!([]))),
            json!({"error": "taken", "alias": "y"})
        );
        assert!(s.aliases.is_empty());
        let stream = json!({"op": "meta_put", "section": crate::datastream::SECTION, "name": "ds", "body": {}});
        apply_cmd(&mut s, &stream);
        assert_eq!(apply_cmd(&mut s, &c("ds", json!([])))["error"], "taken");
        // (the index goes with the same command, as `remove_index` of `_aliases` asks)
        assert_eq!(apply_cmd(&mut s, &c("y", json!([["y", "w"]]))), true);
        assert!(s.aliases["y"].contains_key("x") && !s.indices.contains_key("y"));
    }

    #[test]
    fn analysis_files_travel_with_the_index_and_are_not_shown() {
        let mut s = state_with_shard();
        let (name, uuid) = s
            .indices
            .iter()
            .map(|(n, i)| (n.clone(), i.uuid.clone()))
            .next()
            .unwrap();
        let files = crate::analysis_files::Files::made_of(&[("syn.txt", "a, b\n")]);
        let op = |uuid: &str| json!({"op": "analysis_files", "name": name, "uuid": uuid, "files": files});
        // (an index made again under the same name has files of its own)
        apply_cmd(&mut s, &op("another"));
        assert!(s.indices[&name].analysis_files.is_empty());
        apply_cmd(&mut s, &op(&uuid));
        let stored: CState = serde_json::from_value(serde_json::to_value(&s).unwrap()).unwrap();
        assert!(stored.indices[&name].analysis_files == files);
        let settings = settings_for(&stored.indices[&name]).unwrap();
        assert_eq!(settings.analysis_files.get("syn.txt"), Some("a, b\n"));
        assert_eq!(settings.analysis_version, crate::analysis::VERSION);
        assert!(shown_state(&s)["indices"][&name].get("analysis_files").is_none());
        // the state of an earlier version has neither
        let mut old = serde_json::to_value(&s).unwrap();
        let im = old["indices"][&name].as_object_mut().unwrap();
        im.remove("analysis_files");
        im.remove("analysis_version");
        let old: CState = serde_json::from_value(old).unwrap();
        assert_eq!(old.indices[&name].analysis_version, 0);
    }

    #[test]
    fn stale_set_routing_is_dropped() {
        let mut s = state_with_shard();
        apply_all(&mut s);
        let r = s.indices["x"].routing[0].clone();
        let p = r.primary.clone().unwrap();
        let rep = r.replicas[0].clone();
        for n in [&p, &rep] {
            let aid = s.indices["x"].routing[0].alloc[n];
            apply_cmd(
                &mut s,
                &json!({"op": "shard_started", "name": "x", "uuid": "u", "shard": 0, "node": n, "alloc": aid}),
            );
        }
        // the leader computes a decision from this state …
        let stale = allocate(&s);
        let snapshot = s.indices["x"].routing[0].clone();
        // … meanwhile the replica fails
        apply_cmd(
            &mut s,
            &json!({"op": "shard_failed", "name": "x", "shard": 0, "node": rep, "term": snapshot.term}),
        );
        assert!(!s.indices["x"].routing[0].replicas.contains(&rep));
        // a decision computed before the failure must not resurrect the failed replica
        let fake = Routing {
            replicas: vec![rep.clone()],
            started: vec![p.clone(), rep.clone()],
            ..snapshot.clone()
        };
        let res = apply_cmd(
            &mut s,
            &json!({"op": "set_routing", "name": "x", "uuid": "u", "shard": 0, "routing": fake, "expect": snapshot}),
        );
        assert_eq!(res, J::Bool(false));
        assert!(!s.indices["x"].routing[0].is_started(&rep));
        drop(stale);
    }

    #[test]
    fn reassigned_copy_needs_new_allocation_id() {
        let mut s = state_with_shard();
        apply_all(&mut s);
        let r = s.indices["x"].routing[0].clone();
        let rep = r.replicas[0].clone();
        let old_aid = r.alloc[&rep];
        // replica fails, the allocator assigns a replica again (possibly on the same node) with a new id
        apply_cmd(
            &mut s,
            &json!({"op": "shard_failed", "name": "x", "shard": 0, "node": rep}),
        );
        s.version += 1;
        apply_all(&mut s);
        let r2 = s.indices["x"].routing[0].clone();
        assert_eq!(r2.replicas.len(), 1);
        let new_rep = r2.replicas[0].clone();
        assert_ne!(r2.alloc[&new_rep], old_aid);
        // a late "started" from the old copy is ignored
        apply_cmd(
            &mut s,
            &json!({"op": "shard_started", "name": "x", "uuid": "u", "shard": 0, "node": new_rep, "alloc": old_aid}),
        );
        assert!(!s.indices["x"].routing[0].is_started(&new_rep));
        let aid = r2.alloc[&new_rep];
        apply_cmd(
            &mut s,
            &json!({"op": "shard_started", "name": "x", "uuid": "u", "shard": 0, "node": new_rep, "alloc": aid}),
        );
        assert!(s.indices["x"].routing[0].is_started(&new_rep));
    }

    fn run_to_fixed_point(s: &mut CState, rounds: usize) -> usize {
        let mut changes = 0;
        for _ in 0..rounds {
            let out = allocate(s);
            if out.is_empty() {
                return changes;
            }
            for (name, uuid, sh, old, r) in out {
                changes += 1;
                apply_cmd(
                    s,
                    &json!({"op": "set_routing", "name": name, "uuid": uuid, "shard": sh, "routing": r, "expect": old}),
                );
            }
            s.version += 1;
            for (name, im) in s.indices.clone() {
                let r = &im.routing[0];
                for n in r.copies() {
                    let aid = r.alloc.get(&n).copied().unwrap_or(0);
                    apply_cmd(
                        s,
                        &json!({"op": "shard_started", "name": name, "uuid": im.uuid, "shard": 0, "node": n, "alloc": aid}),
                    );
                }
            }
        }
        usize::MAX
    }

    /// The only copies of shards are spread over the nodes as others are, by a copy that takes over the role: a shard is
    /// never without a started primary, and no more are on their way than it takes.
    #[test]
    fn shards_without_replicas_are_spread_over_the_nodes() {
        let mut s = state_with_shard();
        let mut im = IndexMeta::clone(&s.indices["x"]);
        s.indices.clear();
        im.replicas = 0;
        im.routing = vec![Routing {
            primary: Some("a".into()),
            started: vec!["a".into()],
            term: 1,
            published: true,
            alloc: BTreeMap::from([("a".to_string(), 1)]),
            ..Routing::default()
        }];
        for k in 0..30 {
            im.uuid = format!("u{k}");
            s.indices.insert(format!("x{k}"), Arc::new(im.clone()));
        }
        // (the new copies are being made: nothing more is begun meanwhile)
        let mut on_their_way = s.clone();
        apply_all(&mut on_their_way);
        let extra = on_their_way
            .indices
            .values()
            .filter(|i| i.routing[0].copies().len() == 2);
        assert_eq!(extra.count(), 20);
        assert!(on_their_way
            .indices
            .values()
            .all(|i| i.routing[0].primary.as_deref() == Some("a")));
        on_their_way.version += 1;
        assert_eq!(allocate(&on_their_way).len(), 0);

        let moved = run_to_fixed_point(&mut s, 20);
        assert_eq!(moved, 40);
        let mut per: BTreeMap<String, usize> = BTreeMap::new();
        for im in s.indices.values() {
            let r = &im.routing[0];
            let p = r.primary.clone().expect("a primary");
            assert!(r.is_started(&p) && r.replicas.is_empty(), "{r:?}");
            assert_eq!(r.term, if p == "a" { 1 } else { 2 });
            *per.entry(p).or_default() += 1;
        }
        assert_eq!(per.values().copied().collect::<Vec<_>>(), [10, 10, 10]);
    }

    #[test]
    fn rebalancing_to_returned_node_converges() {
        let mut s = state_with_shard();
        for k in 0..5 {
            let mut im = IndexMeta::clone(&s.indices["x"]);
            im.uuid = format!("u{k}");
            s.indices.insert(format!("x{k}"), Arc::new(im));
        }
        s.nodes.get_mut("c").unwrap().alive = false;
        assert_ne!(run_to_fixed_point(&mut s, 50), usize::MAX);
        // node c returns empty: some replicas move to it, then the allocator must settle
        s.nodes.get_mut("c").unwrap().alive = true;
        let n = run_to_fixed_point(&mut s, 100);
        assert_ne!(n, usize::MAX, "allocator did not settle after the node returned");
        let on_c = s
            .indices
            .values()
            .filter(|im| im.routing[0].copies().contains(&"c".to_string()))
            .count();
        assert!(on_c >= 3, "rebalancing moved only {on_c} copies to the returned node");
        for im in s.indices.values() {
            assert_eq!(im.routing[0].copies().len(), 2);
        }
    }

    /// Replicas asked for later count against the limit of shards as those of a new index do; a command of a node that
    /// does not know the check is applied by all masters as it always was.
    #[test]
    fn more_replicas_count_against_the_shard_limit() {
        let mut s = state_with_shard();
        let was = s.indices["x"].replicas;
        let update = json!({"index": {"number_of_replicas": 2_000_000_000}});
        let limited = json!({"op": "settings_update", "names": ["x"], "update": update});
        assert_eq!(apply_cmd(&mut s, &limited)["error"], "shard_limit");
        assert_eq!(s.indices["x"].replicas, was);
        assert!(s.indices["x"].settings_updates.is_empty());
        let fewer =
            json!({"op": "settings_update", "names": ["x", "gone"], "update": {"index.number_of_replicas": "0"}});
        let before = s.version;
        assert_eq!(apply_cmd(&mut s, &fewer), J::Bool(true));
        assert!(s.version > before, "the nodes do not see it");
        assert_eq!(s.indices["x"].replicas, 0);
        let old = json!({"op": "settings_update", "name": "x", "update": update});
        assert_eq!(apply_cmd(&mut s, &old), J::Bool(true));
        assert_eq!(s.indices["x"].replicas, 2_000_000_000);
    }

    /// A restore over a closed index that is refused leaves that index and its aliases; one that is done does not count
    /// the copies of the index that goes.
    #[test]
    fn a_refused_index_leaves_the_one_it_would_replace() {
        let mut s = state_with_shard();
        assert_eq!(
            apply_cmd(&mut s, &json!({"op": "set_aliases", "aliases": {"then": {"x": {}}}}))["error"],
            J::Null
        );
        assert!(s.aliases.contains_key("then"));
        let meta = |uuid: &str, replicas: u32| {
            let mut m = IndexMeta::clone(&s.indices["x"]);
            (m.uuid, m.replicas) = (uuid.into(), replicas);
            serde_json::to_value(&m).unwrap()
        };
        let over = |meta: J| json!({"op": "create_index", "name": "x", "instead": "u", "unique": true, "meta": meta});
        let (many, most, all) = (
            meta("v", 2_000_000),
            meta("v", 3),
            meta("w", 3 * MAX_SHARDS_PER_NODE as u32 - 1),
        );
        let mut taken = over(most.clone());
        taken["aliases"] = json!({"set": [["x", "x", {}]]});
        for (c, why) in [
            (over(many), "shard_limit"),
            (taken, "taken"),
            (over(json!({"uuid": 7})), ""),
        ] {
            let r = apply_cmd(&mut s, &c);
            assert!(r["error"].as_str().is_some_and(|e| e.contains(why)), "{r}");
            assert_eq!(s.indices["x"].uuid, "u", "{r}");
            assert!(s.aliases.contains_key("then"), "{r}");
        }
        assert_eq!(apply_cmd(&mut s, &over(most)), J::Bool(true));
        assert!(s.indices["x"].uuid == "v" && !s.aliases.contains_key("then"));
        // (as many copies as there may be, with those of the old one gone)
        let mut c = over(all);
        c["instead"] = "v".into();
        assert_eq!(apply_cmd(&mut s, &c), J::Bool(true));
    }

    /// The names of views are looked at with those of indices, aliases and data streams, where the state is changed.
    #[test]
    fn a_view_shares_its_name_with_nothing() {
        let mut s = state_with_shard();
        let view = |name: &str| json!({"op": "meta_put", "section": "esql_views", "name": name, "body": {"query": "ROW a = 1"}, "unique": true});
        assert_eq!(apply_cmd(&mut s, &view("x"))["what"], "concrete index");
        assert_eq!(apply_cmd(&mut s, &view("v")), J::Bool(true));
        assert_eq!(apply_cmd(&mut s, &view("v")), J::Bool(true));
        let meta = serde_json::to_value(&*s.indices["x"]).unwrap();
        let make = |name: &str, aliases: J| json!({"op": "create_index", "name": name, "unique": true, "views": true, "meta": meta, "aliases": aliases});
        assert_eq!(apply_cmd(&mut s, &make("v", J::Null))["view"], "v");
        let alias = json!({"set": [["v", "y", {}]]});
        assert_eq!(apply_cmd(&mut s, &make("y", alias.clone()))["alias"], "v");
        let mut changes = json!({"op": "alias_changes", "unique": true, "views": true, "remove": [], "delete": []});
        changes["set"] = json!([["v", "x", {}]]);
        assert_eq!(apply_cmd(&mut s, &changes)["error"], "taken");
        assert!(!s.indices.contains_key("y") && !s.aliases.contains_key("v"));
        // (masters of an older version do not look at them, so none does while there may be one)
        changes["views"] = J::Null;
        assert_eq!(apply_cmd(&mut s, &changes), J::Bool(true));
        assert_eq!(apply_cmd(&mut s, &view("v"))["what"], "alias");
        // (and there are as many of them as there may be; one that is there may be changed)
        let limited = |name: &str| {
            let mut c = view(name);
            c["most"] = json!(2);
            c
        };
        let mut s = state_with_shard();
        for (name, want) in [
            ("a", J::Bool(true)),
            ("b", J::Bool(true)),
            ("c", json!({"error": "full"})),
            ("a", J::Bool(true)),
        ] {
            assert_eq!(apply_cmd(&mut s, &limited(name)), want, "{name}");
        }
    }

    /// A mapping that can not be read changes nothing.
    #[test]
    fn a_mapping_is_changed_whole_or_not_at_all() {
        let mut s = state_with_shard();
        let mapping =
            serde_json::to_value(Mapping::from_json(&json!({"properties": {"a": {"type": "long"}}})).unwrap()).unwrap();
        let mut c = json!({"op": "mapping_merge", "name": "x", "mapping": mapping, "replace": 7});
        let before = serde_json::to_value(&s.indices["x"].mapping).unwrap();
        assert!(apply_cmd(&mut s, &c)["error"].is_string());
        assert_eq!(serde_json::to_value(&s.indices["x"].mapping).unwrap(), before);
        c.as_object_mut().unwrap().remove("replace");
        assert_eq!(apply_cmd(&mut s, &c), J::Bool(true));
        assert_ne!(serde_json::to_value(&s.indices["x"].mapping).unwrap(), before);
    }

    /// A node that is away and never told that it knows closed indices may come back as it was.
    #[test]
    fn copies_of_a_closed_index_stay_off_old_nodes() {
        let mut s = state_with_shard();
        for n in s.nodes.values_mut() {
            n.form = 3;
        }
        s.nodes.get_mut("a").unwrap().form = STATE_FORM;
        let shut = json!({"op": "settings_update", "names": ["x"], "update": {crate::mapping::CLOSED: true}});
        assert_eq!(apply_cmd(&mut s, &shut), J::Bool(true));
        assert!(is_closed(&s.indices["x"]));
        for _ in 0..4 {
            for (name, _, sh, _, to) in allocate(&s) {
                index_mut(&mut s, &name).unwrap().routing[sh as usize] = to;
            }
        }
        assert_eq!(s.indices["x"].routing[0].copies(), ["a"]);
    }

    /// Closed indices are not balanced onto a node that does not know them, however little that one has.
    #[test]
    fn a_closed_index_is_not_balanced_onto_an_old_node() {
        let mut s = state_with_shard();
        for (id, n) in s.nodes.iter_mut() {
            n.form = if id == "b" { 3 } else { STATE_FORM };
        }
        let one = s.indices["x"].clone();
        for k in 0..4 {
            let mut im = IndexMeta::clone(&one);
            im.uuid = format!("u{k}");
            let on = ["a", "c"].map(String::from);
            im.routing[0] = Routing {
                primary: Some(on[0].clone()),
                replicas: vec![on[1].clone()],
                started: on.to_vec(),
                term: 1,
                published: true,
                alloc: on.iter().cloned().zip(1..).collect(),
            };
            s.indices.insert(format!("x{k}"), Arc::new(im));
        }
        s.indices.remove("x");
        let to_b = |s: &CState| allocate(s).iter().any(|x| x.4.has("b"));
        assert!(to_b(&s), "an open one is moved there");
        let names: Vec<&String> = s.indices.keys().collect();
        let shut = json!({"op": "settings_update", "names": names, "update": {crate::mapping::CLOSED: true}});
        assert_eq!(apply_cmd(&mut s, &shut), J::Bool(true));
        assert!(!to_b(&s));
    }

    /// A copy that started while its shard had no primary lacks the journal: it is no copy to promote.
    #[test]
    fn a_copy_that_started_without_a_primary_is_made_anew() {
        let mut s = state_with_shard();
        let was = Routing {
            primary: None,
            replicas: vec!["b".into()],
            started: vec!["b".into()],
            term: 4,
            published: true,
            alloc: [("b".to_string(), 7)].into(),
        };
        Arc::make_mut(s.indices.get_mut("x").unwrap()).routing[0] = was;
        let mut new = allocate(&s).remove(0).4;
        let p = new.primary.clone().expect("a primary");
        assert!(p != "b" && !new.is_started("b") && new.alloc["b"] != 7, "{new:?}");
        remove_copy(&mut new, &p);
        assert_eq!(new.primary, None);
    }

    /// A failure that is told twice is that of the copy there was, not of the one the node got since.
    #[test]
    fn a_failure_is_that_of_one_copy() {
        let mut s = state_with_shard();
        apply_all(&mut s);
        let r = s.indices["x"].routing[0].clone();
        let rep = r.replicas[0].clone();
        let failed = json!({"op": "shard_failed", "name": "x", "uuid": "u", "shard": 0, "node": rep,
            "term": r.term, "alloc": r.alloc[&rep]});
        assert_eq!(apply_cmd(&mut s, &failed), J::Bool(true));
        assert!(!s.indices["x"].routing[0].has(&rep));
        let again = Routing {
            alloc: r.alloc.iter().map(|(n, a)| (n.clone(), a + 100)).collect(),
            ..r.clone()
        };
        Arc::make_mut(s.indices.get_mut("x").unwrap()).routing[0] = again.clone();
        // (the primary is there, and that copy is gone: this is no word of another primary)
        assert_eq!(apply_cmd(&mut s, &failed), J::Bool(true));
        assert_eq!(s.indices["x"].routing[0], again);
        // what goes on sending operations looks at the same number
        let gone: Gone = [(rep.clone(), r.alloc[&rep])].into();
        assert!(still_to_send(&r, &gone).is_empty());
        assert_eq!(still_to_send(&again, &gone), [&rep]);
    }

    /// The routing of many shards is a few commands, and the health of one index is that of this index.
    #[test]
    fn many_shards_are_placed_with_few_commands() {
        let mut s = state_with_shard();
        let one = s.indices["x"].clone();
        for k in 0..450 {
            let mut im = IndexMeta::clone(&one);
            im.uuid = format!("u{k}");
            s.indices.insert(format!("x{k}"), Arc::new(im));
        }
        let changes = allocate(&s);
        assert_eq!(changes.len(), 451);
        assert_eq!(routing_commands(changes.clone(), false).len(), 451);
        let parts = routing_commands(changes, true);
        assert_eq!(parts.len(), 3);
        for part in parts {
            assert_eq!(apply_cmd(&mut s, &json!({"op": "many", "cmds": part})), J::Bool(true));
        }
        assert!(s.indices.values().all(|i| i.routing[0].primary.is_some()));
        let named = ["x7".to_string(), "none".to_string()];
        assert_eq!(s.those(Some(&named)).count(), 1);
        assert_eq!(s.those(None).count(), 451);
        assert_eq!(s.health(Some(&named)).3, 2);
    }

    /// An alias may take the name of the index that goes with it, not that of one made with the name since; and the
    /// nodes that have gone do not add to the shards there may be.
    #[test]
    fn what_goes_is_one_index_and_what_is_away_holds_nothing() {
        let s = state_with_shard();
        let c = |uuid: &str, same: bool| json!({"set": [["x", "other", {}]], "delete": [["x", uuid]], "same": same});
        let taken = |c: J| alias_taken(&s, &c, &c["delete"]);
        assert_eq!(taken(c("u", true)), None);
        assert_eq!(taken(c("before", true)), Some("x".into()));
        // (as the masters of the version before do it)
        assert_eq!(taken(c("before", false)), None);
        let mut s = s;
        let data = s.nodes.values().filter(|n| n.data).count() as u64;
        assert!(over_shard_limit(&s, data * MAX_SHARDS_PER_NODE - 2, 0, true).is_none());
        let away = s.nodes.values_mut().find(|n| n.data).unwrap();
        away.alive = false;
        assert!(over_shard_limit(&s, data * MAX_SHARDS_PER_NODE - 2, 0, false).is_none());
        assert!(over_shard_limit(&s, data * MAX_SHARDS_PER_NODE - 2, 0, true).is_some());
    }

    /// The operations of a primary are read from both versions of the message.
    #[test]
    fn operations_come_in_both_forms() {
        let ops = bincode::serialize(&Vec::<ReplicaOp>::new()).unwrap();
        let of = |headers: Vec<(String, String)>, body: Vec<u8>| {
            let req = Request {
                method: "POST".into(),
                path: "/_internal/shard/replicate".into(),
                query: vec![],
                headers,
                body,
            };
            sent_ops(&req).map(|(b, ops)| (b["term"].as_u64(), ops.len()))
        };
        let head = vec![(OPS_HEAD.to_string(), r#"{"term":3}"#.to_string())];
        assert_eq!(of(head.clone(), ops.clone()).unwrap(), (Some(3), 0));
        let old = format!(r#"{{"term":3,"ops":"{}"}}"#, hex(&ops));
        assert_eq!(of(vec![], old.into_bytes()).unwrap(), (Some(3), 0));
        assert!(of(head, vec![1]).is_err());
    }

    /// An answer says that a change is acknowledged only if all nodes have it.
    #[test]
    fn what_came_late_is_not_acknowledged() {
        let answer = |late: bool| {
            let r = acknowledging(|| {
                LATE.set(late);
                ok(json!({"acknowledged": true, "index": "x"}))
            });
            crate::jsonin::from_slice::<J>(&r.unwrap().body).unwrap()["acknowledged"].clone()
        };
        assert_eq!((answer(true), answer(false)), (J::Bool(false), J::Bool(true)));
        LATE.set(false);
    }

    /// A change of several indices is one command: an index that is gone meanwhile does not hold back the others.
    #[test]
    fn many_changes_in_one_command() {
        let mut s = state_with_shard();
        let merge = |name: &str, field: &str| {
            let m = json!({"properties": {field: {"type": "keyword"}}});
            let m = serde_json::to_value(Mapping::from_json(&m).unwrap()).unwrap();
            json!({"op": "mapping_merge", "name": name, "mapping": m})
        };
        let many = json!({"op": "many", "cmds": [merge("gone", "a"), merge("x", "b")]});
        assert_eq!(apply_cmd(&mut s, &many), json!({"error": "no index", "index": "gone"}));
        assert!(serde_json::to_string(&s.indices["x"].mapping)
            .unwrap()
            .contains("\"b\""));
    }

    /// Lets every copy start and the leader decide until nothing changes.
    fn settle(s: &mut CState) {
        for _ in 0..50 {
            let out = allocate(s);
            let mut done = out.is_empty();
            for c in routing_commands(out, false).into_iter().flatten() {
                assert_eq!(apply_cmd(s, &c), J::Bool(true));
            }
            for (name, im) in s.indices.clone() {
                for n in im.routing[0].copies() {
                    let alloc = im.routing[0].alloc[&n];
                    let c = json!({"op": "shard_started", "name": name, "uuid": im.uuid, "shard": 0, "node": n, "alloc": alloc});
                    done &= im.routing[0].is_started(&n);
                    apply_cmd(s, &c);
                }
            }
            if done {
                return;
            }
        }
        panic!("it never ends: {:?}", s.indices["x"].routing);
    }

    /// As `_cluster/reroute` has the copy on `from` move to `to`.
    fn move_to(s: &CState, from: &str, to: &str) -> J {
        let (was, new) = (&s.indices["x"].routing[0], (s.version + 1) << 20);
        let mut r = was.clone();
        r.replicas.push(to.into());
        r.alloc.insert(to.into(), new);
        let nodes: Vec<&String> = s.nodes.keys().collect();
        let copy = json!({"node": to, "alloc": new, "from": from, "from_alloc": was.alloc[from]});
        json!({"op": "reroute", "shards": [{"name": "x", "uuid": "u", "shard": 0, "expect": was, "routing": r}],
            "notes": {"u/0": {"nodes": nodes, "copies": [copy]}}})
    }

    /// A copy that a request moves goes only when the new one has started, the role goes with it, and the balancer leaves it
    /// there until a node comes that was not there.
    #[test]
    fn a_copy_moves_as_it_was_asked_and_stays() {
        let mut s = state_with_shard();
        settle(&mut s);
        let r = s.indices["x"].routing[0].clone();
        let (p, rep) = (r.primary.clone().unwrap(), r.replicas[0].clone());
        let free = ["a", "b", "c"].into_iter().find(|n| *n != p && *n != rep).unwrap();
        let c = move_to(&s, &p, free);
        assert_eq!(apply_cmd(&mut s, &c), J::Bool(true));
        assert_eq!(
            apply_cmd(&mut s, &c),
            J::Bool(false),
            "the routing is another one by now"
        );
        // (on the way, nothing else is decided for it)
        assert!(allocate(&s).is_empty(), "{:?}", allocate(&s));
        settle(&mut s);
        let now = s.indices["x"].routing[0].clone();
        assert_eq!(
            (now.primary.as_deref(), &now.replicas),
            (Some(free), &vec![rep.clone()])
        );
        assert_eq!(now.term, r.term + 1);
        // other shards fill the node: the copy stays
        for k in 0..4 {
            let mut im = IndexMeta::clone(&s.indices["x"]);
            im.uuid = format!("u{k}");
            im.replicas = 0;
            im.routing[0] = Routing {
                primary: Some(free.into()),
                started: vec![free.into()],
                term: 1,
                alloc: [(free.to_string(), 1)].into(),
                ..Default::default()
            };
            s.indices.insert(format!("y{k}"), Arc::new(im));
        }
        let most = |s: &CState| s.indices["x"].routing[0].has(free);
        settle(&mut s);
        assert!(most(&s));
        // a node that is new takes its share of all
        let mut info = s.nodes["a"].clone();
        info.zone = "z4".into();
        s.nodes.insert("d".into(), info);
        let asked = |s: &CState| Placed::of(s, "u", 0, &s.indices["x"].routing[0], s.nodes.keys());
        assert!(asked(&s).stay.is_empty());
        s.nodes.remove("d");
        assert_eq!(asked(&s).stay, [free]);
        // one that is emptied keeps nothing
        s.nodes.get_mut(free).unwrap().draining = true;
        settle(&mut s);
        assert!(!most(&s));
    }

    /// A move ends with the copy it makes, or with the one it is of: what is left is a shard as any other.
    #[test]
    fn a_move_that_is_broken_off_leaves_what_there_was() {
        let mut s = state_with_shard();
        settle(&mut s);
        let r = s.indices["x"].routing[0].clone();
        let (p, rep) = (r.primary.clone().unwrap(), r.replicas[0].clone());
        let free = ["a", "b", "c"].into_iter().find(|n| *n != p && *n != rep).unwrap();
        let c = move_to(&s, &p, free);
        for gone in [free, p.as_str()] {
            let mut s = s.clone();
            apply_cmd(&mut s, &c);
            s.nodes.get_mut(gone).unwrap().alive = false;
            settle(&mut s);
            let now = &s.indices["x"].routing[0];
            assert!(now.copies().len() == 2 && !now.has(gone), "{gone}: {now:?}");
        }
        // (of the copies that are gone nothing is kept, by the next request at the latest)
        apply_cmd(&mut s, &c);
        assert_eq!(s.meta[crate::reroute::NOTES].len(), 1);
        remove_index(&mut s, "x");
        apply_cmd(&mut s, &json!({"op": "reroute", "shards": [], "notes": {}}));
        assert!(!s.meta.contains_key(crate::reroute::NOTES));
    }

    #[test]
    fn allocator_converges_without_churn() {
        // 3 data nodes, 6 single-shard indices with 1 replica; run the allocator to a fixed point,
        // starting copies as they get assigned: it must stop changing the routing
        let mut s = state_with_shard();
        for k in 0..5 {
            let mut im = IndexMeta::clone(&s.indices["x"]);
            im.uuid = format!("u{k}");
            s.indices.insert(format!("x{k}"), Arc::new(im));
        }
        let mut changes = 0;
        for round in 0..50 {
            let out = allocate(&s);
            if out.is_empty() {
                assert!(round > 0);
                break;
            }
            for (name, uuid, sh, old, r) in out {
                changes += 1;
                apply_cmd(
                    &mut s,
                    &json!({"op": "set_routing", "name": name, "uuid": uuid, "shard": sh, "routing": r, "expect": old}),
                );
            }
            s.version += 1;
            for (name, im) in s.indices.clone() {
                let r = &im.routing[0];
                for n in r.copies() {
                    let aid = r.alloc.get(&n).copied().unwrap_or(0);
                    apply_cmd(
                        &mut s,
                        &json!({"op": "shard_started", "name": name, "uuid": im.uuid, "shard": 0, "node": n, "alloc": aid}),
                    );
                }
            }
        }
        assert!(
            allocate(&s).is_empty(),
            "allocator still changing after 50 rounds ({changes} changes)"
        );
        for im in s.indices.values() {
            assert_eq!(im.routing[0].copies().len(), 2);
        }
    }
}
