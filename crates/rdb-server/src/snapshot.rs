//! Snapshots: the `_snapshot` API as in Elasticsearch, on a single node and in a cluster. The repository is an
//! object store (`fs`, `gcs` or `s3`); what it holds and how several servers share it is described in
//! `snaprepo.rs`, the restore is in `snaprestore.rs`. The format is ryntar's own, not Elasticsearch's.
//!
//! A snapshot is taken in two steps. First every shard is *captured* ([`capture`]): its segments at one moment,
//! which nothing can change or delete from then on. On a single node they are held by reference
//! (`Index::capture_shard`; nothing is refreshed); in a cluster the shard is published and its manifest copied
//! into a pin the collector of the node's object store respects. Then the segment files are copied
//! ([`upload`]), while writes, merges and deletes go on. Segments are immutable, so one that a finished snapshot
//! already has is not copied again.
//!
//! `max_snapshots` in the repository settings (an extension) keeps the last N snapshots.
use crate::api::{body_json, ok, Server};
use crate::btree::{BTreeMap, BTreeSet};
use crate::cluster::{IndexMeta, Node};
use crate::embed::nap;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{Index, Manifest, SegFile, SegState};
use crate::objstore::{self, CrcReader, ObjectStore};
pub use crate::snaprepo::validate_seg_file;
use crate::snaprepo::{self as repo, blob_name, concurrent, in_progress, is_stale, Claim, Doc, Identity, Store};
use crate::util;
use rdb_common::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use serde_json::{json, Map, Value as J};
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Files copied side by side by one snapshot or restore.
pub(crate) const COPIERS: usize = 4;
/// One read of a copied file.
const CHUNK: usize = 1 << 20;
/// Default `max_snapshot_bytes_per_sec`, as in Elasticsearch.
const DEFAULT_RATE: u64 = 40 << 20;
/// Section of the named documents of a single node that holds the repositories (in a cluster: `CState::repos`).
const REPOS: &str = "repositories";
/// Section of the cluster state that names the snapshots being made, so that every node refuses to delete their
/// indices.
const RUNNING: &str = "snapshots_running";
/// A pin of a shard in the node's object store that was not refreshed for this long belongs to a dead node.
const PIN_STALE_MS: u64 = repo::STALE_MS;

#[path = "snapanalyze.rs"]
pub(crate) mod analysis;
#[path = "snapclone.rs"]
mod clone;
#[path = "snapverify.rs"]
pub(crate) mod integrity;

// ------------------------------------------------------------------ errors

pub(crate) fn repo_exc(r: &str, msg: impl std::fmt::Display) -> EsError {
    EsError::new(500, "repository_exception", format!("[{r}] {msg}"))
}

fn repo_missing(r: &str) -> EsError {
    EsError::new(404, "repository_missing_exception", format!("[{r}] missing"))
}

pub(crate) fn snap_missing(r: &str, s: &str) -> EsError {
    EsError::new(404, "snapshot_missing_exception", format!("[{r}:{s}] is missing"))
}

fn snap_exc(r: &str, s: &str, uuid: &str, msg: impl std::fmt::Display) -> EsError {
    EsError::new(500, "snapshot_exception", format!("[default:{r}:{s}/{uuid}] {msg}"))
}

fn invalid_name(r: &str, s: &str, why: &str) -> EsError {
    EsError::new(
        400,
        "invalid_snapshot_name_exception",
        format!("[{r}:{s}] Invalid snapshot name [{s}], {why}"),
    )
}

/// The name belongs to a snapshot that exists (or is being made).
fn name_in_use(r: &str, s: &str, why: &str) -> EsError {
    let mut e = invalid_name(r, s, why);
    e.typ = "snapshot_name_already_in_use_exception".into();
    e
}

fn request_invalid(why: &str) -> EsError {
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: 1: {why};"),
    )
}

fn caused_by(mut e: EsError, cause: &EsError) -> EsError {
    e.extra.push(("caused_by".into(), J::Object(cause.cause())));
    e
}

/// The error of a repository that cannot be made. (Elasticsearch names the innermost of its own exceptions as the
/// root cause; `illegal_argument_exception` is one of Java.)
fn not_created(name: &str, cause: EsError) -> EsError {
    let mut e = caused_by(repo_exc(name, "failed to create repository"), &cause);
    if cause.typ != "illegal_argument_exception" {
        e.inner = Some(Box::new(cause));
        e.wrap = true;
    }
    e
}

/// Snapshot name rules of Elasticsearch; they also keep the name a single safe path component.
pub(crate) fn valid_snapshot_name(repo: &str, snap: &str) -> EsResult<()> {
    let why = if snap.is_empty() {
        "cannot be empty"
    } else if snap.len() > 255 {
        "must not be longer than 255 bytes"
    } else if snap.chars().any(|c| c.is_whitespace()) {
        "must not contain whitespace"
    } else if snap.contains(',') {
        "must not contain ','"
    } else if snap.contains('#') {
        "must not contain '#'"
    } else if snap.starts_with('_') {
        "must not start with '_'"
    } else if snap.chars().any(|c| c.is_uppercase()) {
        "must be lowercase"
    } else if snap.chars().any(|c| c.is_control() || "\\/*?\"<>|".contains(c)) || snap == "." || snap == ".." {
        "must not contain the following characters [' ','\"','*',',','/','<','>','?','\\','|']"
    } else {
        return Ok(());
    };
    Err(invalid_name(repo, snap, why))
}

/// Characters Elasticsearch refuses in the names of files, indices and repositories, and how it prints them.
pub(crate) const INVALID_FILENAME_CHARS: [char; 10] = [' ', '"', '*', ',', '/', '<', '>', '?', '\\', '|'];
pub(crate) const INVALID_FILENAME_TEXT: &str = "[' ','\"','*',',','/','<','>','?','\\','|']";

fn valid_repo_name(repo: &str) -> EsResult<()> {
    if repo.is_empty() {
        return Err(repo_exc(repo, "cannot be empty"));
    }
    if repo.contains('#') {
        return Err(repo_exc(repo, "must not contain '#'"));
    }
    if repo.contains(INVALID_FILENAME_CHARS) {
        return Err(repo_exc(
            repo,
            format!("must not contain the following characters {INVALID_FILENAME_TEXT}"),
        ));
    }
    // (Elasticsearch takes these names)
    if repo.len() > 255 || repo.starts_with('_') || repo.contains(|c: char| c.is_whitespace() || c.is_control()) {
        return Err(EsError::new(
            400,
            "repository_exception",
            format!("[{repo}] Invalid repository name"),
        ));
    }
    Ok(())
}

// ------------------------------------------------------------------ request values

/// A boolean of a URL parameter or a body, as Elasticsearch reads it.
pub(crate) fn boolean(v: &str) -> EsResult<bool> {
    match v {
        "" | "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(EsError::illegal(format!(
            "Failed to parse value [{v}] as only [true] or [false] are allowed."
        ))),
    }
}

pub(crate) fn param_bool(req: &Request, name: &str, default: bool) -> EsResult<bool> {
    req.param(name).map_or(Ok(default), boolean)
}

pub(crate) fn body_bool(b: &J, name: &str, default: bool) -> EsResult<bool> {
    match &b[name] {
        J::Null => Ok(default),
        J::Bool(x) => Ok(*x),
        J::String(s) => boolean(s),
        _ => Err(EsError::illegal(format!("Could not convert [{name}] to boolean"))),
    }
}

/// `indices` of a create or restore body, split at commas. `None` — not given.
pub(crate) fn body_indices(b: &J) -> EsResult<Option<Vec<String>>> {
    let malformed = || EsError::illegal("malformed indices section, should be an array of strings");
    let list: Vec<&str> = match &b["indices"] {
        J::Null => return Ok(None),
        J::String(s) => s.split(',').collect(),
        J::Array(a) => a
            .iter()
            .map(|x| x.as_str().ok_or_else(malformed))
            .collect::<EsResult<_>>()?,
        _ => return Err(malformed()),
    };
    let list: Vec<String> = list
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    Ok((!list.is_empty() && list != ["_all"]).then_some(list))
}

pub(crate) fn check_feature_states(b: &J) -> EsResult<()> {
    let none = match &b["feature_states"] {
        J::Null => true,
        J::Array(a) => a.iter().all(|x| x == "none"),
        _ => false,
    };
    if none {
        Ok(())
    } else {
        Err(EsError::unsupported(
            "[feature_states] (this server has no feature states)",
        ))
    }
}

// ------------------------------------------------------------------ state of the server

#[derive(Clone, Copy, PartialEq)]
enum Stage {
    Init,
    Started,
    Done,
    Failed,
}

impl Stage {
    fn name(self) -> &'static str {
        match self {
            Stage::Init => "INIT",
            Stage::Started => "STARTED",
            Stage::Done => "DONE",
            Stage::Failed => "FAILURE",
        }
    }
}

/// Counters of one shard of a snapshot.
#[derive(Clone)]
struct ShardStat {
    index: String,
    shard: u32,
    stage: Stage,
    files: u64,
    bytes: u64,
    inc_files: u64,
    inc_bytes: u64,
    start: u64,
    end: u64,
}

/// A snapshot this process is making.
struct Running {
    repo: String,
    snap: String,
    uuid: String,
    start: u64,
    partial: bool,
    global: bool,
    /// (name, uuid) of the indices
    indices: Vec<(String, String)>,
    abort: AtomicBool,
    /// its description is being written: from some moment on it is done for whoever reads it
    ending: AtomicBool,
    shards: Mutex<Vec<ShardStat>>,
    done: (Mutex<bool>, Condvar),
}

impl Running {
    /// What the others are told of it.
    fn note(&self) -> J {
        let uuids: Vec<&String> = self.indices.iter().map(|x| &x.1).collect();
        json!({"repository": self.repo, "snapshot": self.snap, "uuid": self.uuid, "indices": uuids,
               "partial": self.partial})
    }
}

/// The part of the server this module keeps.
#[derive(Default)]
pub struct State {
    me: OnceLock<Weak<Server>>,
    id: OnceLock<Identity>,
    running: Mutex<Vec<Arc<Running>>>,
    /// repository and target indices of the restores under way
    pub(crate) restores: Mutex<Vec<crate::snaprestore::Restoring>>,
    /// repositories a deletion could not collect because a snapshot was being made
    uncollected: Mutex<HashSet<String>>,
    limiters: Mutex<HashMap<String, Arc<Limiter>>>,
    /// objects with kv keys in the store of the cluster, and when this node first saw them (`sweep_cluster`)
    pub(crate) kv_seen: Mutex<HashMap<String, Instant>>,
    /// raised when the server stops: what is being copied is given up
    pub(crate) stop: OnceLock<Arc<AtomicBool>>,
    /// the retention of the lifecycle policies goes on
    pub(crate) retaining: AtomicBool,
    /// repositories whose own file could not be read when they were used last
    damaged: Mutex<BTreeSet<String>>,
    /// threads of [`in_background`]
    threads: AtomicUsize,
}

/// Whether a task with this action of a repository can be cancelled.
pub(crate) fn is_cancellable(action: &str) -> bool {
    action == integrity::ACTION || action == analysis::ACTION
}

/// Whether the server is being shut down.
pub(crate) fn closing(srv: &Server) -> bool {
    srv.snaps.stop.get().is_some_and(|s| s.load(Ordering::Relaxed))
}

/// Snapshots, restores and deletions that run on threads of their own.
pub(crate) fn in_flight(srv: &Server) -> usize {
    srv.snaps.threads.load(Ordering::SeqCst)
}

fn locked<T>(m: &Mutex<T>) -> rdb_common::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Who this process is in the files of a repository. The first part lives as long as the data directory, so that
/// a restarted server recognises what it left behind.
pub(crate) fn identity(srv: &Server) -> Identity {
    let of_run = srv
        .snaps
        .id
        .get_or_init(|| {
            const FILE: &str = "server.id";
            let known = match srv.storage.read_all(FILE) {
                Ok(b) => String::from_utf8(b).ok().filter(|s| !s.is_empty()),
                Err(rdb_common::Error::NotFound(_)) => None,
                Err(e) => {
                    // (it may be read again after the next start: nothing is written over it)
                    rdb_common::log!(rdb_common::log::Module::Storage, rdb_common::log::Level::Warn, "server id not read, this run has one of its own"; error = e.to_string().as_str());
                    Some(util::uuid())
                }
            };
            let server = known.unwrap_or_else(|| {
                let id = util::uuid();
                if let Err(e) = srv.storage.put_atomic(FILE, id.as_bytes()) {
                    // (the id then changes with every restart, and snapshots look like another server's)
                    rdb_common::log!(rdb_common::log::Module::Storage, rdb_common::log::Level::Warn, "server id not saved"; error = e.to_string().as_str());
                }
                id
            });
            let run = srv.node.get().map_or_else(util::uuid, |n| n.incarnation().to_string());
            Identity {
                server,
                run,
                stop: None,
            }
        })
        .clone();
    Identity {
        stop: srv.snaps.stop.get().cloned(),
        ..of_run
    }
}

/// Runs `f` on a thread of its own; without a shared server (tests) at once, on this one.
pub(crate) fn in_background(srv: &Server, f: impl FnOnce(&Server) + Send + 'static) -> EsResult<()> {
    match srv.snaps.me.get().and_then(Weak::upgrade) {
        Some(s) => {
            struct Counted(Arc<Server>);
            impl Drop for Counted {
                fn drop(&mut self) {
                    self.0.snaps.threads.fetch_sub(1, Ordering::SeqCst);
                }
            }
            s.snaps.threads.fetch_add(1, Ordering::SeqCst);
            let s = Counted(s);
            rdb_common::thread::Builder::new()
                .name("snapshot".into())
                .spawn(move || {
                    let s = s;
                    f(&s.0)
                })
                .map_err(|e| EsError::new(500, "exception", format!("cannot start a thread: {e}")))?;
        }
        None => f(srv),
    }
    Ok(())
}

/// Called once the server is ready: makes background work possible, until `stop` is raised.
pub fn start(srv: &Arc<Server>, stop: Arc<AtomicBool>) {
    let _ = srv.snaps.stop.set(stop);
    let _ = srv.snaps.me.set(Arc::downgrade(srv));
}

/// Cleans up what an earlier run of this server left in the repositories and (in a cluster, as long as the server
/// runs) what dead nodes left in the object store.
pub fn janitor(srv: &Server, stop: &AtomicBool) {
    if nap(Duration::from_secs(5), stop) {
        return;
    }
    if let Err(e) = crate::embed::unpanicked(|| remove_own_dead(srv, stop)) {
        warn("cleaning up after the last run failed", &e);
    }
    crate::resize::sweep(srv);
    while srv.node.get().is_some() {
        if let Err(e) = crate::embed::unpanicked(|| crate::snaprestore::sweep_cluster(srv)) {
            warn("cleaning up broken-off restores failed", &e);
        }
        if nap(Duration::from_secs(600), stop) {
            return;
        }
    }
}

pub(crate) fn warn(what: &str, e: &EsError) {
    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, what; error = e.reason.as_str());
}

/// Removes the markers and locks that an earlier run of this server left in the repositories, without waiting
/// the quarter of an hour other servers wait. A copy of the data directory has the same identity, so the file
/// must also stand still for three heartbeats.
fn remove_own_dead(srv: &Server, stop: &AtomicBool) -> EsResult<()> {
    let me = identity(srv);
    let mut seen: Vec<(String, Store, String, Vec<u8>)> = Vec::new();
    for name in repos(srv).into_keys() {
        // (a repository that cannot be reached now is left to the time limit)
        let Ok((st, def)) = open(srv, &name) else { continue };
        if readonly(&def) {
            continue;
        }
        let mut keys = st.list_replaced("snap-").unwrap_or_default();
        keys.push(repo::GC_LOCK.into());
        for k in keys {
            // (one that does not fit into the memory is left to the time limit as well)
            let own = crate::api::guarded_reading(|| {
                let of = st.get(&k)?.and_then(|b| Doc::new(b).ok());
                Ok(of.filter(|d| {
                    let v = &d.head;
                    in_progress(v) && v["server"] == me.server.as_str() && v["run"] != me.run.as_str()
                }))
            });
            if let Ok(Some(d)) = own {
                seen.push((name.clone(), st.clone(), k, d.into_text()));
            }
        }
    }
    if seen.is_empty() {
        return Ok(());
    }
    if nap(repo::HEARTBEAT * 3 + repo::HEARTBEAT / 2, stop) {
        return Ok(());
    }
    let mut collect = BTreeMap::new();
    for (name, st, key, bytes) in seen {
        let removed = repo::remove_dead(&*st, &key, &bytes).unwrap_or_else(|e| {
            // (the other repositories do not wait for this one)
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "what an earlier run left in a snapshot repository could not be removed"; repository = &name, error = &e.reason);
            false
        });
        if removed {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "removed what an earlier run left in a snapshot repository"; repository = name.as_str(), file = key.as_str());
            collect.insert(name, st);
        }
    }
    for (name, st) in collect {
        collect_now(srv, &name, &st);
    }
    Ok(())
}

// ------------------------------------------------------------------ repositories

fn repos(srv: &Server) -> BTreeMap<String, J> {
    match srv.node.get() {
        Some(n) => n.sm.get().repos.clone(),
        None => (srv.meta(REPOS).into_iter()).map(|(n, d)| (n, (*d).clone())).collect(),
    }
}

/// The repositories in the order they were registered in, which is how Elasticsearch lists them.
fn ordered(srv: &Server) -> Vec<(String, J)> {
    let mut all: Vec<(String, J)> = repos(srv).into_iter().collect();
    all.sort_by_key(|(_, d)| d["order"].as_u64().unwrap_or(0));
    all
}

fn save_repo(srv: &Server, name: &str, def: Option<J>) -> EsResult<()> {
    match (srv.node.get(), def) {
        (Some(n), Some(d)) => n
            .propose_sync(json!({"op": "repo_put", "name": name, "body": d}))
            .map(|_| ()),
        (Some(n), None) => n.propose_sync(json!({"op": "repo_delete", "name": name})).map(|_| ()),
        (None, Some(d)) => {
            srv.meta_put(REPOS, name, d)?;
            srv.save_catalog()
        }
        (None, None) => {
            srv.meta_delete(REPOS, name)?;
            srv.save_catalog()
        }
    }
}

/// The store of a registered repository and its definition; the repository policy (`path.repo`, allowed
/// endpoints) is enforced here too.
pub(crate) fn open(srv: &Server, name: &str) -> EsResult<(Store, J)> {
    let def = repos(srv).remove(name).ok_or_else(|| repo_missing(name))?;
    let st = objstore::open_repo(def["type"].as_str().unwrap_or(""), &def["settings"]).map_err(|mut e| {
        e.reason = format!("[{name}] {}", e.reason);
        e
    })?;
    Ok((st, def))
}

fn text_of(def: &J, key: &str) -> Option<String> {
    match &def["settings"][key] {
        J::Null => None,
        J::String(s) => Some(s.clone()),
        x => Some(x.to_string()),
    }
}

pub(crate) fn readonly(def: &J) -> bool {
    text_of(def, "readonly").as_deref() == Some("true")
}

/// A size of a repository setting, with the units of Elasticsearch.
fn size(v: &str) -> Option<u64> {
    match v.trim() {
        "0" => Some(0),
        v => crate::datastream::byte_size(v),
    }
}

/// [`size`], as a repository stored by a version before 1.4.0 may have it as well: without a unit.
pub(crate) fn stored_size(v: &str) -> Option<u64> {
    size(v).or_else(|| rdb_common::config::parse_size(v))
}

/// Bytes per second of a repository setting; `None` — no limit.
pub(crate) fn rate(def: &J, key: &str, default: Option<u64>) -> Option<u64> {
    match text_of(def, key) {
        None => default,
        Some(s) => stored_size(&s).filter(|n| *n > 0),
    }
}

pub(crate) fn limiter(srv: &Server, key: String, rate: Option<u64>) -> Arc<Limiter> {
    let l = locked(&srv.snaps.limiters)
        .entry(key)
        .or_insert_with(|| {
            Arc::new(Limiter {
                rate: AtomicU64::new(0),
                next: Mutex::new(Instant::now()),
            })
        })
        .clone();
    if l.rate.swap(rate.unwrap_or(0), Ordering::Relaxed) != rate.unwrap_or(0) {
        *locked(&l.next) = Instant::now();
    }
    l
}

/// Repository settings as Elasticsearch keeps and returns them: dotted names, every value a string.
fn flat_settings(prefix: &str, v: &J, out: &mut BTreeMap<String, J>) {
    match v {
        J::Object(o) => {
            for (k, x) in o {
                let key = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flat_settings(&key, x, out);
            }
        }
        J::Null => {}
        J::String(_) | J::Array(_) => {
            out.insert(prefix.into(), v.clone());
        }
        other => {
            out.insert(prefix.into(), J::String(other.to_string()));
        }
    }
}

fn parse_repo(name: &str, b: &J) -> EsResult<J> {
    let kind = match &b["type"] {
        J::String(s) => s.clone(),
        _ => return Err(request_invalid("type is missing")),
    };
    if !matches!(b["settings"], J::Null | J::Object(_)) {
        return Err(EsError::illegal(
            "Malformed settings section, should include an inner object",
        ));
    }
    let mut settings = BTreeMap::new();
    flat_settings("", &b["settings"], &mut settings);
    for k in settings.keys() {
        let last = k.rsplit('.').next().unwrap_or(k);
        // (the value is not repeated: errors end up in logs)
        if matches!(
            last,
            "access_key" | "secret_key" | "session_token" | "password" | "credentials_file"
        ) {
            return Err(EsError::illegal(format!(
                "[{name}] setting [{k}] must not be in the repository settings, where every client of the cluster can read it: give the credentials to the server, see RYNTAR_S3_CLIENT_* in docs/security.md"
            )));
        }
        if k == "chunk_size" || k == "max_number_of_snapshots" {
            return Err(EsError::unsupported(format!("repository setting [{k}]")));
        }
    }
    Ok(json!({"type": kind, "settings": settings}))
}

/// The values of the settings every type of repository has.
fn check_values(def: &J) -> EsResult<()> {
    for k in ["max_snapshot_bytes_per_sec", "max_restore_bytes_per_sec", "buffer_size"] {
        if let Some(v) = text_of(def, k) {
            if size(&v).is_none() && v != "-1" {
                let why = format!(
                    "failed to parse setting [{k}] with value [{v}] as a size in bytes: unit is missing or unrecognized"
                );
                let cause = EsError::new(400, "parse_exception", why.as_str());
                return Err(caused_by(EsError::illegal(why), &cause));
            }
        }
    }
    if text_of(def, "max_snapshots").is_some_and(|v| v.parse::<usize>().is_err()) {
        return Err(EsError::illegal("[max_snapshots] must be a whole number"));
    }
    for k in ["compress", "readonly"] {
        match text_of(def, k).as_deref() {
            // (only a parameter of a URL may say yes by being there)
            Some("") => {
                return Err(EsError::illegal(
                    "Failed to parse value [] as only [true] or [false] are allowed.",
                ))
            }
            Some(v) => drop(boolean(v)?),
            None => {}
        }
    }
    Ok(())
}

/// Refuses to change a repository that a snapshot or a restore is using.
fn check_unused(srv: &Server, name: &str) -> EsResult<()> {
    let restored = || match srv.node.get() {
        Some(n) => crate::snaprestore::restored_elsewhere(n, &|r, _| r == name).map(|l| !l.is_empty()),
        None => Ok(false),
    };
    let used = locked(&srv.snaps.restores).iter().any(|r| r.repo == name)
        || being_made(srv, |r| r["repository"] == name).next().is_some()
        || restored()?;
    if used {
        return Err(EsError::new(
            409,
            "repository_conflict_exception",
            format!(
                "[{name}] trying to modify or unregister repository that is currently used (snapshot is in progress)"
            ),
        ));
    }
    Ok(())
}

fn put_repo(srv: &Server, req: &Request, name: &str) -> EsResult<Response> {
    let mut def = parse_repo(name, &body_json(req)?)?;
    valid_repo_name(name)?;
    let verify = param_bool(req, "verify", true)?;
    // the definition is checked against the policy before it gets into the state
    let kind = def["type"].as_str().unwrap_or("");
    if !objstore::REPO_TYPES.contains(&kind) {
        return Err(repo_exc(
            name,
            format!("repository type [{kind}] does not exist for project [default]"),
        ));
    }
    check_values(&def).map_err(|e| not_created(name, e))?;
    let st = objstore::open_repo(kind, &def["settings"]).map_err(|mut e| {
        e.reason = format!("[{name}] {}", e.reason);
        not_created(name, e)
    })?;
    let all = repos(srv);
    let last = all.values().filter_map(|d| d["order"].as_u64()).max();
    let old = all.get(name);
    def["order"] = match old {
        Some(o) => o["order"].clone(),
        None => json!(last.unwrap_or(0) + 1),
    };
    let same = old.is_some_and(|o| o["type"] == def["type"] && o["settings"] == def["settings"]);
    if !same {
        check_unused(srv, name)?;
        // (a repository that cannot be read now shows its uuid later)
        if let Ok(Some(u)) = repo::repo_uuid(&*st) {
            def["uuid"] = json!(u);
        }
        save_repo(srv, name, Some(def.clone()))?;
    }
    if verify {
        verify_repo(srv, name, &st, &def)?;
    }
    ok(json!({"acknowledged": true}))
}

/// The nodes that can use the repository, or the error of the first that cannot.
fn verify_repo(srv: &Server, name: &str, st: &Store, def: &J) -> EsResult<J> {
    let failed = |why: &EsError| {
        let path = text_of(def, "base_path").unwrap_or_default();
        let e = EsError::new(
            500,
            "repository_verification_exception",
            format!("[{name}] path [{path}] is not accessible on master node"),
        );
        caused_by(e, why)
    };
    let me = crate::obs::node_id();
    if readonly(def) {
        st.list("snap-").map_err(|e| failed(&e))?;
        return Ok(json!({me: {"name": srv.conf.node_name}}));
    }
    let seed = util::uuid();
    let res = repo::verify(&**st, &seed).map_err(|e| failed(&e)).and_then(|()| {
        let mut nodes = Map::new();
        nodes.insert(me.to_string(), json!({"name": srv.conf.node_name}));
        if let Some(n) = srv.node.get() {
            let body = json!({"type": def["type"], "settings": def["settings"], "seed": seed});
            for (id, res) in n.ask_peers("/_internal/snapshot/verify", &body) {
                if let Err(e) = res {
                    return Err(EsError::new(
                        500,
                        "repository_verification_exception",
                        format!("[{name}] [[{id}, '{}: {}']]", e.typ, e.reason),
                    ));
                }
                nodes.insert(id.clone(), json!({"name": id}));
            }
        }
        Ok(J::Object(nodes))
    });
    let _ = repo::end_verify(&**st, &seed);
    res
}

/// `/_internal/snapshot/verify`: whether this node sees the file another one wrote into the repository.
pub fn verify_here(b: &J) -> EsResult<J> {
    let st = objstore::open_repo(b["type"].as_str().unwrap_or(""), &b["settings"])?;
    let seed = b["seed"].as_str().unwrap_or("");
    let name = format!("tests-{seed}/master.dat");
    if st.get(&name)?.as_deref() != Some(seed.as_bytes()) {
        return Err(EsError::new(
            500,
            "repository_verification_exception",
            format!(
                "a file written by another node is not there: the store location of [{}] must be shared by all nodes",
                st.describe()
            ),
        ));
    }
    Ok(json!({}))
}

/// The repositories an expression names, in order.
fn match_repos(srv: &Server, expr: &str) -> EsResult<Vec<String>> {
    let all: Vec<String> = ordered(srv).into_iter().map(|x| x.0).collect();
    if expr == "_all" || expr == "*" {
        return Ok(all);
    }
    let (mut want, mut not, mut missing) = (Vec::new(), Vec::new(), Vec::new());
    let mut wild = false;
    for p in expr.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        match p.strip_prefix('-') {
            Some(x) if wild && !x.is_empty() => {
                not.push(x);
                continue;
            }
            _ if p.contains('*') => wild = true,
            _ if !all.iter().any(|n| n == p) => missing.push(p),
            _ => {}
        }
        want.push(p);
    }
    if !missing.is_empty() {
        return Err(repo_missing(&missing.join(", ")));
    }
    let mut out: Vec<String> = Vec::new();
    for p in want {
        for n in all.iter().filter(|n| util::named(p, n)) {
            if !out.contains(n) && !not.iter().any(|x| util::named(x, n)) {
                out.push(n.clone());
            }
        }
    }
    Ok(out)
}

fn get_repos(srv: &Server, req: &Request, expr: &str) -> EsResult<Response> {
    let mut all = repos(srv);
    let mut out = Map::new();
    for n in match_repos(srv, expr)? {
        if let Some(def) = all.remove(&n) {
            // (definitions stored by earlier versions are shown the same way)
            let mut settings = BTreeMap::new();
            flat_settings("", &def["settings"], &mut settings);
            let mut o = Map::new();
            o.insert("type".into(), def["type"].clone());
            if def["uuid"].is_string() {
                o.insert("uuid".into(), def["uuid"].clone());
            }
            let settings = if req.flag("flat_settings") {
                json!(settings)
            } else {
                crate::mapping::nest_settings(&settings)
            };
            o.insert("settings".into(), settings);
            out.insert(n, J::Object(o));
        }
    }
    ok(J::Object(out))
}

fn delete_repos(srv: &Server, expr: &str) -> EsResult<Response> {
    // (one pattern, not a list)
    let names: Vec<String> = repos(srv).into_keys().filter(|n| util::named(expr, n)).collect();
    if names.is_empty() && expr != "*" {
        return Err(repo_missing(expr));
    }
    for n in &names {
        check_unused(srv, n)?;
    }
    for n in &names {
        save_repo(srv, n, None)?;
    }
    ok(json!({"acknowledged": true}))
}

fn cleanup(srv: &Server, name: &str) -> EsResult<Response> {
    let (st, def) = open(srv, name)?;
    check_writable(name, &def)?;
    let c = repo::delete_snapshots(&st, name, &[], &identity(srv), &|_| Ok(HashSet::new()))?;
    if c.skipped {
        return Err(EsError::new(
            503,
            "concurrent_snapshot_execution_exception",
            format!(
                "[{name}] cannot cleanup the repository: a snapshot is in progress, or a snapshot file cannot be read"
            ),
        ));
    }
    let swept = st.sweep_abandoned(Duration::from_secs(24 * 3600))?;
    ok(json!({"results": {"deleted_bytes": c.bytes, "deleted_blobs": c.blobs + swept}}))
}

fn check_writable(name: &str, def: &J) -> EsResult<()> {
    if readonly(def) {
        return Err(EsError::illegal(format!("[{name}] repository is readonly")));
    }
    Ok(())
}

// ------------------------------------------------------------------ routes

pub fn route(srv: &Server, req: &Request, parts: &[&str]) -> Option<EsResult<Response>> {
    let done = route_to(srv, req, parts)?;
    if let ["_snapshot", name, ..] = parts {
        // (a check of a repository answers also where it finds damage)
        let checks = matches!(parts, [_, _, "_verify_integrity" | "_analyze"]);
        let writes = matches!(req.method.as_str(), "PUT" | "POST") && !checks;
        note(srv, name, writes, &done);
    }
    Some(done)
}

fn route_to(srv: &Server, req: &Request, parts: &[&str]) -> Option<EsResult<Response>> {
    Some(match (req.method.as_str(), parts) {
        ("GET", ["_snapshot"]) => get_repos(srv, req, "_all"),
        ("GET", ["_snapshot", "_status"]) => status(srv, req, None, None),
        ("GET", ["_snapshot", repo]) => get_repos(srv, req, repo),
        ("PUT" | "POST", ["_snapshot", repo]) => put_repo(srv, req, repo),
        ("DELETE", ["_snapshot", repo]) => delete_repos(srv, repo),
        ("POST", ["_snapshot", repo, "_verify"]) => open(srv, repo)
            .and_then(|(st, def)| verify_repo(srv, repo, &st, &def))
            .and_then(|nodes| ok(json!({ "nodes": nodes }))),
        ("POST", ["_snapshot", repo, "_cleanup"]) => cleanup(srv, repo),
        ("POST", ["_snapshot", repo, "_analyze"]) => analysis::analyze(srv, req, repo),
        ("POST", ["_snapshot", repo, "_verify_integrity"]) => integrity::verify(srv, req, repo),
        ("GET", ["_snapshot", repo, "_status"]) => status(srv, req, Some(repo), None),
        ("GET", ["_snapshot", repo, snap]) => list(srv, req, repo, snap),
        ("PUT" | "POST", ["_snapshot", repo, snap]) => create(srv, req, repo, snap),
        ("DELETE", ["_snapshot", repo, snap]) => delete(srv, req, repo, snap),
        ("GET", ["_snapshot", repo, snap, "_status"]) => status(srv, req, Some(repo), Some(snap)),
        ("POST", ["_snapshot", repo, snap, "_restore"]) => crate::snaprestore::restore(srv, req, repo, snap),
        (_, ["_snapshot", _, _, "_mount"]) => Err(EsError::unsupported("searchable snapshots (_mount)")),
        ("PUT", ["_snapshot", repo, snap, "_clone", to]) => clone::clone(srv, req, repo, snap, to),
        (_, ["_slm", ..]) => return crate::slm::route(srv, req, parts),
        _ => return None,
    })
}

// ------------------------------------------------------------------ copying

/// Spreads the reads of a repository's copies over time.
pub(crate) struct Limiter {
    /// bytes per second, 0 — no limit
    rate: AtomicU64,
    next: Mutex<Instant>,
}

impl Limiter {
    fn chunk(&self) -> usize {
        match self.rate.load(Ordering::Relaxed) {
            0 => CHUNK,
            r => (r / 8).clamp(4096, CHUNK as u64) as usize,
        }
    }
    /// Waits until `n` more bytes may be read, or `stop`.
    fn take(&self, n: usize, stop: &dyn Fn() -> bool) {
        let r = self.rate.load(Ordering::Relaxed);
        if r == 0 {
            return;
        }
        let now = Instant::now();
        let start = {
            let mut next = locked(&self.next);
            let start = (*next).max(now);
            *next = start + Duration::from_secs_f64(n as f64 / r as f64);
            start
        };
        while !stop() {
            let left = start.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            std::thread::sleep(left.min(Duration::from_millis(100)));
        }
    }
}

/// What a copy obeys.
pub(crate) struct Pace<'a> {
    pub limiter: &'a Limiter,
    pub stop: &'a (dyn Fn() -> bool + Sync),
}

struct Paced<'a, 'b> {
    r: Box<dyn Read + Send + 'b>,
    pace: &'a Pace<'a>,
    /// the source failed (not the destination)
    broken: &'a AtomicBool,
}

impl Read for Paced<'_, '_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if (self.pace.stop)() {
            return Err(std::io::Error::other("aborted"));
        }
        let want = buf.len().min(self.pace.limiter.chunk());
        match self.r.read(&mut buf[..want]) {
            Ok(n) => {
                self.pace.limiter.take(n, self.pace.stop);
                Ok(n)
            }
            Err(e) => {
                self.broken.store(true, Ordering::Relaxed);
                Err(e)
            }
        }
    }
}

pub(crate) enum CopyFail {
    Source(EsError),
    Dest(EsError),
}

/// Copies what `source` opens into an object, with retries; returns (length, crc32). Memory: one buffer.
pub(crate) fn copy<'s>(
    source: &dyn Fn() -> EsResult<(u64, Box<dyn Read + Send + 's>)>,
    dst: &dyn ObjectStore,
    name: &str,
    pace: &Pace,
) -> Result<(u64, u32), CopyFail> {
    let mut last = None;
    for n in 0..5u32 {
        if n > 0 {
            std::thread::sleep(Duration::from_millis(if cfg!(test) { 1 } else { 200 } << n));
        }
        if (pace.stop)() {
            break;
        }
        let (len, r) = match source() {
            Ok(x) => x,
            Err(e) => {
                last = Some(CopyFail::Source(e));
                continue;
            }
        };
        let broken = AtomicBool::new(false);
        let mut cr = CrcReader {
            inner: std::io::BufReader::with_capacity(
                CHUNK,
                Paced {
                    r,
                    pace,
                    broken: &broken,
                },
            ),
            hasher: crc32fast::Hasher::new(),
            len: 0,
        };
        match dst.put_stream(name, &mut cr, len) {
            Ok(()) if cr.len == len => return Ok((len, cr.hasher.finalize())),
            Ok(()) => {
                last = Some(CopyFail::Source(EsError::new(
                    500,
                    "storage_exception",
                    format!("short copy of {name}: {} of {len} bytes", cr.len),
                )))
            }
            Err(e) if broken.load(Ordering::Relaxed) => last = Some(CopyFail::Source(e)),
            Err(e) => last = Some(CopyFail::Dest(e)),
        }
    }
    Err(last.unwrap_or_else(|| CopyFail::Dest(EsError::new(500, "exception", "aborted"))))
}

/// Reserves the buffers of the copy threads in the memory budget; with little room there are fewer threads.
pub(crate) fn copiers(srv: &Server, dst: &dyn ObjectStore) -> EsResult<(usize, rdb_common::mem::Reservation)> {
    let each = dst.buffer_bytes() + CHUNK + objstore::OPEN_BUFFER;
    // (fewer with little memory: each holds an upload part)
    let mut n = COPIERS.min(crate::memgov::sizes().merges);
    loop {
        match srv.budget.reserve(rdb_common::mem::Pool::Ingest, n * each) {
            Ok(r) => return Ok((n, r)),
            Err(e) if n == 1 => return Err(EsError::from(e)),
            Err(_) => n /= 2,
        }
    }
}

// ------------------------------------------------------------------ capture

enum Source {
    /// segments of this process, whose files stay while they are held
    Local(Arc<Index>, Vec<SegState>),
    /// segments in the node's object store, kept there by a pin
    Shared(Vec<SegFile>),
    /// the shard has no started primary copy
    Missing(String),
}

struct ShardCopy {
    seq: u64,
    src: Source,
}

struct IndexCopy {
    name: String,
    meta: Defined,
    aliases: J,
    shards: Vec<ShardCopy>,
}

/// The definition of an index as a snapshot stores it. The mapping, which can be large, is not a copy.
enum Defined {
    /// as the cluster state has it
    Cluster(Arc<IndexMeta>),
    /// the mapping is beside the rest, where that of `meta` is empty
    Local {
        meta: Box<IndexMeta>,
        mapping: Arc<crate::mapping::Mapping>,
    },
}

impl Defined {
    fn uuid(&self) -> &str {
        match self {
            Defined::Cluster(m) => &m.uuid,
            Defined::Local { meta, .. } => &meta.uuid,
        }
    }
}

impl serde::Serialize for Defined {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let (meta, mapping) = match self {
            Defined::Cluster(m) => return m.serialize(s),
            Defined::Local { meta, mapping } => (&**meta, &**mapping),
        };
        meta.serialize_with(mapping, s)
    }
}

/// The definition of a local index in the form the cluster state has (what a snapshot stores in both modes).
fn local_meta(i: &Index) -> EsResult<Defined> {
    let s = i
        .settings
        .read()
        .map_err(|_| EsError::new(500, "exception", "settings lock"))?
        .clone();
    let meta = IndexMeta {
        uuid: i.uuid.clone(),
        created: s.creation.parse().unwrap_or(0),
        body: json!({"settings": s.raw}),
        settings_updates: vec![],
        mapping: Default::default(),
        shards: i.shard_count(),
        replicas: s.replicas,
        routing: vec![],
        routed: s.routed,
        analysis_version: s.analysis_version,
        analysis_files: s.analysis_files.clone(),
    };
    Ok(Defined::Local {
        meta: Box::new(meta),
        mapping: i.mapping(),
    })
}

fn pin_name(uuid: &str, shard: u32, snap: &str) -> String {
    // (the collector of every version keeps what an object named `.../manifest-*` lists; the last part of the
    // path keeps it apart from the manifests of the shard itself)
    format!("idx/{uuid}/{shard}/pin/manifest-{snap}.json")
}

/// Whether the collector may drop a pin: its node stopped refreshing it.
pub(crate) fn dead_pin(name: &str, v: &Manifest) -> bool {
    name.contains("/pin/") && (util::now_ms() as u64).saturating_sub(v.heartbeat_ms.unwrap_or(0)) > PIN_STALE_MS
}

/// The pins of a snapshot, refreshed by a thread of their own and removed at the end.
pub(crate) struct Pins {
    st: Store,
    names: Arc<Mutex<Vec<(String, Arc<Manifest>)>>>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    /// they were not refreshed for so long that they may be taken for dead
    lost: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// Writes the pins anew; whether all of them were written.
fn refresh(st: &dyn ObjectStore, pins: &[(String, Arc<Manifest>)]) -> bool {
    let mut all = true;
    for (name, v) in pins {
        let mut v = Manifest::clone(v);
        v.heartbeat_ms = Some(util::now_ms() as u64);
        let Ok(b) = serde_json::to_vec(&v) else { continue };
        if let Err(e) = st.put(name, &b) {
            warn("a pin of a snapshot was not refreshed", &e);
            all = false;
        }
    }
    all
}

impl Pins {
    pub(crate) fn new(st: Store) -> EsResult<Pins> {
        let names: Arc<Mutex<Vec<(String, Arc<Manifest>)>>> = Arc::default();
        let stop: Arc<(Mutex<bool>, Condvar)> = Arc::default();
        let lost: Arc<AtomicBool> = Arc::default();
        let (st2, n2, s2, l2) = (st.clone(), names.clone(), stop.clone(), lost.clone());
        let thread = rdb_common::thread::Builder::new()
            .name("snapshot-pins".into())
            .spawn(move || {
                let mut g = locked(&s2.0);
                let mut done = util::now_ms() as u64;
                while !*g {
                    let (h, t) =
                        s2.1.wait_timeout(g, Duration::from_millis(PIN_STALE_MS / 4))
                            .unwrap_or_else(|p| p.into_inner());
                    g = h;
                    if t.timed_out() && !*g {
                        let (pins, now) = (locked(&n2).clone(), util::now_ms() as u64);
                        // (the next time would be too late)
                        if now.saturating_sub(done) > PIN_STALE_MS / 4 * 3 {
                            l2.store(true, Ordering::SeqCst);
                        }
                        if refresh(&*st2, &pins) {
                            done = now;
                        }
                    }
                }
            })
            .map_err(|e| EsError::new(500, "exception", format!("cannot start a thread: {e}")))?;
        Ok(Pins {
            st,
            names,
            stop,
            lost,
            thread: Some(thread),
        })
    }

    /// An error when the files of the shards may have been collected meanwhile.
    pub(crate) fn check(&self) -> EsResult<()> {
        match self.lost.load(Ordering::SeqCst) {
            false => Ok(()),
            true => Err(EsError::new(
                503,
                "snapshot_exception",
                "the object store could not be written for so long that files of the snapshot may be gone",
            )),
        }
    }

    /// Pins the latest manifest of a shard: its segments stay in the object store while the pin does.
    /// `since`: the manifest its primary has just published; an older one, or none, is not taken for the shard.
    pub(crate) fn pin(&self, uuid: &str, shard: u32, snap: &str, since: Option<&str>) -> EsResult<(u64, Vec<SegFile>)> {
        let prefix = format!("idx/{uuid}/{shard}/manifest-");
        for _ in 0..20 {
            let last = self.st.list(&prefix)?.pop();
            if last.as_deref() < since {
                return Err(EsError::new(
                    503,
                    "snapshot_exception",
                    format!(
                        "the manifest that shard [{shard}] of [{uuid}] has just published is not in the object store"
                    ),
                ));
            }
            let Some(last) = last else {
                return Ok((0, Vec::new()));
            };
            let Some(b) = self.st.get(&last)? else { continue };
            let bad = |e: String| EsError::new(500, "snapshot_exception", format!("unreadable manifest {last}: {e}"));
            let mut v: Manifest = crate::jsonin::from_slice(&b).map_err(|e| bad(e.to_string()))?;
            v.heartbeat_ms = Some(util::now_ms() as u64);
            let v = Arc::new(v);
            let name = pin_name(uuid, shard, snap);
            self.st
                .put(&name, &serde_json::to_vec(&*v).map_err(|e| bad(e.to_string()))?)?;
            locked(&self.names).push((name, v.clone()));
            // the manifest is still there: a collection that did not see the pin saw the manifest
            if self.st.head(&last)?.is_some() {
                return Ok((v.seq, v.segs.clone()));
            }
        }
        Err(EsError::new(
            503,
            "snapshot_exception",
            format!("the manifests of shard [{shard}] of [{uuid}] change too fast"),
        ))
    }
}

impl Drop for Pins {
    fn drop(&mut self) {
        *locked(&self.stop.0) = true;
        self.stop.1.notify_all();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        let names = std::mem::take(&mut *locked(&self.names));
        crate::memgov::step(|| {
            for (n, _) in names {
                let _ = self.st.delete(&n);
            }
        })
    }
}

/// The indices a create request names, and the data streams among the names. As in Elasticsearch hidden indices
/// belong to a wildcard unless `expand_wildcards` says otherwise.
/// Names and patterns of the indices of a snapshot: each is compared with all names there are.
const MOST_PATTERNS: usize = 65_536;

fn resolve_indices(srv: &Server, b: &J) -> EsResult<(Vec<Arc<Index>>, Vec<String>)> {
    let ignore = body_bool(b, "ignore_unavailable", false)?;
    let allow_none = body_bool(b, "allow_no_indices", true)?;
    let (mut open, mut closed, mut hidden) = (true, true, true);
    let states: Vec<String> = match &b["expand_wildcards"] {
        J::Null => vec![],
        J::String(s) => s.split(',').map(|s| s.trim().to_string()).collect(),
        J::Array(a) if a.iter().all(J::is_string) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        _ => {
            return Err(EsError::illegal(
                "[expand_wildcards] must be a string or an array of strings",
            ))
        }
    };
    if !states.is_empty() {
        (open, closed, hidden) = (false, false, false);
        for s in &states {
            match s.as_str() {
                "all" => (open, closed, hidden) = (true, true, true),
                "open" => open = true,
                "hidden" => hidden = true,
                "closed" => closed = true,
                "none" => (open, closed, hidden) = (false, false, false),
                _ => return Err(EsError::illegal(format!("No valid expand wildcard value [{s}]"))),
            }
        }
    }
    let streams = crate::datastream::all(srv);
    // (what follows is work for each pattern: the catalog is not held meanwhile)
    let (indices, aliases) = {
        let cat = srv.cat();
        let names = cat.aliases.iter().map(|(a, m)| {
            let hidden = m.values().any(|x| x.is_hidden(a));
            (a.clone(), (hidden, m.keys().cloned().collect::<Vec<_>>()))
        });
        let names = names.collect::<BTreeMap<_, _>>();
        let mut indices = cat.indices.clone();
        // (the index of a query that runs is gone in a moment, and a snapshot that has it holds it back)
        indices.retain(|n, _| !crate::percolate::is_live(n));
        (indices, names)
    };

    let pats = body_indices(b)?.unwrap_or_else(|| vec!["*".into()]);
    let mut picked: BTreeMap<String, Arc<Index>> = BTreeMap::new();
    let mut ds: crate::btree::BTreeSet<String> = Default::default();
    let mut wild = false;
    let backing = |name: &str| -> Vec<Arc<Index>> {
        crate::datastream::indices_of(&streams[name])
            .iter()
            .filter_map(|n| indices.get(n).cloned())
            .collect()
    };
    // (one that is there twice changes nothing until one of the other kind comes between)
    let (mut seen, mut without) = (HashSet::new(), false);
    let mut looked = 0;
    for (at, p) in pats.iter().enumerate() {
        let minus = at > 0 && p.starts_with('-');
        if minus != std::mem::replace(&mut without, minus) {
            seen.clear();
        }
        if !seen.insert(p.as_str()) {
            continue;
        }
        looked += 1;
        if looked > MOST_PATTERNS {
            return Err(EsError::illegal(format!(
                "a snapshot takes at most [{MOST_PATTERNS}] names and patterns of indices"
            )));
        }
        if let Some(x) = p.strip_prefix('-').filter(|_| at > 0) {
            picked.retain(|n, _| !util::named(x, n));
            for d in ds.iter().filter(|d| util::named(x, d)).cloned().collect::<Vec<_>>() {
                ds.remove(&d);
                for i in backing(&d) {
                    picked.remove(&i.name);
                }
            }
            continue;
        }
        if p.contains('*') {
            wild = true;
            if !open && !closed {
                continue;
            }
            let state = |i: &Index| if i.is_closed() { closed } else { open };
            for (n, i) in &indices {
                if util::named(p, n) && (hidden || !i.is_hidden()) && state(i) {
                    picked.insert(n.clone(), i.clone());
                }
            }
            for (a, (secret, m)) in &aliases {
                if (hidden || !secret) && util::named(p, a) {
                    for i in m.iter().filter_map(|n| indices.get(n)).filter(|i| state(i)) {
                        picked.insert(i.name.clone(), i.clone());
                    }
                }
            }
            for d in streams.keys().filter(|d| util::named(p, d)) {
                ds.insert(d.clone());
                picked.extend(backing(d).into_iter().filter(|i| state(i)).map(|i| (i.name.clone(), i)));
            }
            continue;
        }
        let name = crate::dmname::resolve(p)?;
        if let Some(i) = indices.get(&name) {
            picked.insert(name, i.clone());
        } else if streams.contains_key(&name) {
            picked.extend(backing(&name).into_iter().map(|i| (i.name.clone(), i)));
            ds.insert(name);
        } else if let Some((_, m)) = aliases.get(&name) {
            for i in m.iter().filter_map(|n| indices.get(n)) {
                picked.insert(i.name.clone(), i.clone());
            }
        } else if !ignore {
            return Err(EsError::index_not_found(&name));
        }
    }
    if picked.is_empty() && !allow_none && wild {
        return Err(EsError::index_not_found(&pats.join(",")));
    }
    Ok((picked.into_values().collect(), ds.into_iter().collect()))
}

/// Captures every shard of the indices at one moment of its own (as in Elasticsearch, the moments of two shards
/// differ), then their definitions: a mapping read after the segments has every field they use.
fn capture(srv: &Server, run: &Running, list: &[Arc<Index>], pins: Option<&Pins>) -> EsResult<Vec<IndexCopy>> {
    let mut out = Vec::new();
    let cluster = srv.node.get();
    if let Some(n) = cluster {
        missing_primaries(n, run)?;
    }
    let missing = |why: String| ShardCopy {
        seq: 0,
        src: Source::Missing(why),
    };
    // (one shard that cannot be had is no reason to leave the others; want of memory and the end of the server are)
    let may_miss = |e: &EsError| run.partial && e.status != 429 && !closing(srv);
    // (an index deleted meanwhile, which only `partial` allows, is left out)
    for i in list {
        let mut shards = Vec::new();
        match (cluster, pins) {
            (Some(n), Some(pins)) => {
                // the current state of the primaries goes to the object store first
                let sent = crate::memgov::apart(|| crate::cluster::publish_shards(n, i, None));
                for (sh, sent) in sent.into_iter().enumerate() {
                    let sh = sh as u32;
                    let sent = match has_primary(n, &i.name, sh) {
                        true => sent,
                        false => Err("primary shard is not allocated".to_string()),
                    };
                    let since = match sent {
                        Ok(manifest) => manifest,
                        // (what the store has of it is older than what was acknowledged)
                        Err(why) if run.partial => {
                            shards.push(missing(why));
                            continue;
                        }
                        Err(why) => {
                            let why = format!("[{}][{sh}] {why}", i.name);
                            return Err(snap_exc(&run.repo, &run.snap, &run.uuid, why));
                        }
                    };
                    let pinned = pins.pin(&i.uuid, sh, &run.uuid, since.as_deref());
                    let pinned = pinned.and_then(|(seq, segs)| {
                        for f in &segs {
                            f.files
                                .iter()
                                .try_for_each(|(ext, ..)| validate_seg_file(&f.base, ext))?;
                        }
                        let src = Source::Shared(segs);
                        Ok(ShardCopy { seq, src })
                    });
                    shards.push(match pinned {
                        Err(e) if may_miss(&e) => missing(e.reason),
                        r => r?,
                    });
                }
            }
            _ => {
                // (what an index that could not be opened has in memory is not what it holds)
                let whole = i.check_whole();
                for sh in 0..i.shard_count() {
                    if let Err(e) = &whole {
                        if !run.partial {
                            return Err(snap_exc(&run.repo, &run.snap, &run.uuid, e.reason.clone()));
                        }
                        shards.push(missing(e.reason.clone()));
                        continue;
                    }
                    let taken = i.capture_shard(sh).map(|(segs, seq)| ShardCopy {
                        seq,
                        src: Source::Local(i.clone(), segs),
                    });
                    shards.push(match taken {
                        Err(e) if may_miss(&e) => missing(e.reason),
                        r => r?,
                    });
                }
            }
        }
        let there = match cluster {
            Some(n) => match n.sm.get().indices.get(&i.name) {
                Some(im) if im.uuid == i.uuid => Some(Defined::Cluster(im.clone())),
                _ => None,
            },
            None => match srv.cat().indices.get(&i.name) {
                Some(x) if x.uuid == i.uuid => Some(local_meta(i)?),
                _ => None,
            },
        };
        let meta = match there {
            Some(m) => m,
            // (as in Elasticsearch: the others are what the snapshot is of)
            None if run.partial => continue,
            None => {
                return Err(snap_exc(
                    &run.repo,
                    &run.snap,
                    &run.uuid,
                    format!("index [{}] was deleted while the snapshot started", i.name),
                ))
            }
        };
        let aliases: BTreeMap<String, J> = srv
            .cat()
            .aliases
            .iter()
            .filter_map(|(a, m)| m.get(&i.name).map(|x| (a.clone(), json!(x))))
            .collect();
        out.push(IndexCopy {
            name: i.name.clone(),
            meta,
            aliases: json!(aliases),
            shards,
        });
    }
    Ok(out)
}

pub(crate) fn has_primary(n: &Node, index: &str, shard: u32) -> bool {
    n.sm.get()
        .indices
        .get(index)
        .and_then(|im| im.routing.get(shard as usize))
        .is_some_and(|r| r.primary.as_ref().is_some_and(|p| r.is_started(p)))
}

/// Without `partial` every primary copy must be started.
fn missing_primaries(n: &Node, run: &Running) -> EsResult<()> {
    if run.partial {
        return Ok(());
    }
    let s = n.sm.get();
    let missing: Vec<&str> = run
        .indices
        .iter()
        .map(|(name, _)| name.as_str())
        .filter(|i| {
            s.indices
                .get(*i)
                .is_some_and(|im| (0..im.routing.len() as u32).any(|sh| !has_primary(n, i, sh)))
        })
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(snap_exc(
        &run.repo,
        &run.snap,
        &run.uuid,
        format!("Indices don't have primary shards [{}]", missing.join(", ")),
    ))
}

// ------------------------------------------------------------------ upload

/// The part of a segment's name that does not depend on the index and the snapshot: `<shard>/seg-<id>`.
fn seg_rest(base: &str) -> &str {
    base.split_once('/').map_or(base, |x| x.1)
}

/// The uuid of the index a segment in a repository came from.
fn seg_origin(base: &str) -> &str {
    let first = base.split('/').next().unwrap_or(base);
    first.split('~').next().unwrap_or(first)
}

/// A segment of a finished snapshot.
struct KnownSeg {
    seg: SegFile,
    /// uuids of the indices that had it under this [`seg_rest`]: the one it came from, and those restored from it that
    /// were in a snapshot since
    of: Vec<String>,
}

/// Segments of the finished snapshots, by [`seg_rest`]: the copies that can be used again.
type Known = HashMap<String, Vec<KnownSeg>>;

fn known_segments(st: &dyn ObjectStore, wanted: &HashSet<String>) -> EsResult<Known> {
    let per_doc = repo::read_docs(st, |v| {
        #[derive(serde::Deserialize)]
        struct Named {
            meta: Uuid,
        }
        #[derive(serde::Deserialize)]
        struct Uuid {
            uuid: String,
        }
        let mut out: Vec<(Option<String>, SegFile)> = Vec::new();
        // (a description that does not parse as a whole is not relied upon)
        repo::referenced(&v, &mut HashSet::new())?;
        for (_, index) in v.indices() {
            let uuid = util::read_deep::<Named>(index).ok().map(|n| n.meta.uuid);
            for f in Doc::shards(index)?.into_iter().flat_map(|s| s.segs) {
                if wanted.contains(seg_rest(&f.base)) {
                    let seg = SegFile {
                        id: f.id,
                        base: f.base,
                        files: f.files,
                        deletes: None,
                    };
                    out.push((uuid.clone(), seg));
                }
            }
        }
        Some(out)
    })?;
    let mut known = Known::new();
    for (uuid, seg) in per_doc.into_iter().flatten() {
        let list = known.entry(seg_rest(&seg.base).to_string()).or_default();
        let at = list.iter().position(|x| x.seg.base == seg.base).unwrap_or_else(|| {
            let of = vec![seg_origin(&seg.base).to_string()];
            list.push(KnownSeg { seg, of });
            list.len() - 1
        });
        if let Some(u) = uuid.filter(|u| !list[at].of.contains(u)) {
            list[at].of.push(u);
        }
    }
    Ok(known)
}

/// A file of a local segment. Files are replaced by renames (a text index rebuilt in a newer form), never
/// changed, so an open handle reads one version; the size is read around the opening to belong to it.
pub(crate) fn open_local(i: &Index, path: &str) -> EsResult<(u64, Box<dyn Read + Send>)> {
    struct Local {
        file: Arc<dyn rdb_format::storage::ReadAt>,
        pos: u64,
        size: u64,
    }
    impl Read for Local {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            // (each piece is made anew beside `buf`)
            let n = (buf.len().min(128 << 10) as u64).min(self.size - self.pos) as usize;
            if n == 0 {
                return Ok(0);
            }
            let d = self
                .file
                .read_at(self.pos, n)
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            buf[..d.len()].copy_from_slice(&d);
            self.pos += d.len() as u64;
            Ok(d.len())
        }
    }
    let st = i.storage();
    for _ in 0..10 {
        let size = st.size(path)?;
        let Some(file) = st.open_read(path)? else {
            return Ok((size, Box::new(std::io::Cursor::new(st.read_all(path)?))));
        };
        if st.size(path)? == size {
            return Ok((size, Box::new(Local { file, pos: 0, size })));
        }
    }
    Err(EsError::new(
        500,
        "storage_exception",
        format!("[{path}] keeps changing"),
    ))
}

struct Uploader<'a> {
    st: &'a dyn ObjectStore,
    node_store: Option<&'a dyn ObjectStore>,
    known: &'a Known,
    /// uuid of the snapshot: part of the name of every new blob
    tag: &'a str,
    pace: Pace<'a>,
}

impl Uploader<'_> {
    /// Makes sure the repository has the segment; returns its entry of the description and what was copied.
    fn segment(&self, index: Option<&Index>, want: &SegFile) -> Result<(SegFile, u64, u64), CopyFail> {
        let variants = self.known.get(seg_rest(&want.base)).map(Vec::as_slice).unwrap_or(&[]);
        let found = match index {
            None => variants
                .iter()
                .map(|v| &v.seg)
                .find(|v| v.files.len() == want.files.len() && want.files.iter().all(|f| v.files.contains(f))),
            Some(i) => {
                let same_sizes = |v: &&KnownSeg| {
                    let v = &v.seg;
                    v.files.len() == want.files.len()
                        && want
                            .files
                            .iter()
                            .all(|(e, s, _)| v.files.iter().any(|(ve, vs, _)| ve == e && vs == s))
                };
                // the id of a segment is given out once in the life of an index (after a restart the ids go on from
                // the time of the start in ms * 1024, so one that was copied but never published does not come
                // again unless the clock went back to that very millisecond), also where a snapshot of the index names
                // the copy of another one; otherwise the segment of another index (this one was restored, or that
                // one was) is compared by content
                let own = seg_origin(&want.base);
                let named = |v: &&KnownSeg| v.of.iter().any(|u| u == own);
                match variants.iter().filter(same_sizes).find(named) {
                    Some(v) => Some(&v.seg),
                    None => {
                        let mut same = None;
                        for v in variants.iter().filter(same_sizes) {
                            if self.same_content(i, want, &v.seg)? {
                                same = Some(&v.seg);
                                break;
                            }
                        }
                        same
                    }
                }
            }
        };
        if let Some(v) = found {
            let out = SegFile {
                id: want.id,
                base: v.base.clone(),
                files: v.files.clone(),
                deletes: want.deletes.clone(),
            };
            return Ok((out, 0, 0));
        }
        let base = format!("{}~{}/{}", seg_origin(&want.base), self.tag, seg_rest(&want.base));
        let (mut files, mut bytes) = (Vec::new(), 0);
        for (ext, size, crc) in &want.files {
            let path = format!("{}.{ext}", want.base);
            let (len, c) = copy(
                &|| match (index, self.node_store) {
                    (Some(i), _) => open_local(i, &path),
                    (None, Some(ns)) => ns
                        .open(&format!("idx/{path}"))?
                        .map(|(l, r)| (l, r as Box<dyn Read + Send>))
                        .ok_or_else(|| {
                            EsError::new(500, "snapshot_exception", format!("segment file missing: {path}"))
                        }),
                    (None, None) => Err(EsError::new(500, "exception", "no object store")),
                },
                self.st,
                &blob_name(&base, ext),
                &self.pace,
            )?;
            // (a file of this process without a noted sum has 0 for it)
            if (index.is_none() || *crc != 0) && (len, c) != (*size, *crc) {
                rdb_common::metrics::METRICS.checksum_failures_total.inc();
                return Err(CopyFail::Source(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("checksum mismatch for [{path}]"),
                )));
            }
            files.push((ext.clone(), len, c));
            bytes += len;
        }
        let n = files.len() as u64;
        let out = SegFile {
            id: want.id,
            base,
            files,
            deletes: want.deletes.clone(),
        };
        Ok((out, n, bytes))
    }

    fn same_content(&self, i: &Index, want: &SegFile, v: &SegFile) -> Result<bool, CopyFail> {
        let noted = |ext: &str| want.files.iter().find(|f| f.0 == ext && f.2 != 0).map(|f| (f.1, f.2));
        for (ext, size, crc) in &v.files {
            if let Some(was) = noted(ext) {
                if was != (*size, *crc) {
                    return Ok(false);
                }
                continue;
            }
            let (len, r) = open_local(i, &format!("{}.{ext}", want.base)).map_err(CopyFail::Source)?;
            let broken = AtomicBool::new(false);
            let mut cr = CrcReader {
                inner: Paced {
                    r,
                    pace: &self.pace,
                    broken: &broken,
                },
                hasher: crc32fast::Hasher::new(),
                len: 0,
            };
            let mut buf = vec![0u8; CHUNK];
            loop {
                match cr.read(&mut buf) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(e) => return Err(CopyFail::Source(EsError::new(500, "storage_exception", e.to_string()))),
                }
            }
            if len != *size || cr.len != *size || cr.hasher.finalize() != *crc {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The segments of a shard as the description names them, before the copy.
fn wanted_segments(src: &Source) -> EsResult<Vec<SegFile>> {
    match src {
        Source::Missing(_) => Ok(vec![]),
        Source::Shared(segs) => Ok(segs.clone()),
        Source::Local(i, segs) => local_segments(i, segs),
    }
}

/// The segments of a shard of this process, with the files they are made of. A file without a noted sum has 0 for it.
pub(crate) fn local_segments(i: &Index, segs: &[SegState]) -> EsResult<Vec<SegFile>> {
    segs.iter()
        .map(|s| {
            let deletes = match &s.deletes {
                Some(d) => {
                    let mut b = Vec::new();
                    d.serialize_into(&mut b)
                        .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                    Some(b)
                }
                None => None,
            };
            let files = s
                .seg
                .carried_suffixes()?
                .into_iter()
                .map(|x| {
                    let here = i.storage().size(&format!("{}.{x}", s.seg.base))?;
                    let (len, crc) = s.seg.sum_of(&x).unwrap_or((here, 0));
                    Ok((x, len, crc))
                })
                .collect::<EsResult<_>>()?;
            Ok(SegFile {
                id: s.seg.id,
                base: s.seg.base.clone(),
                files,
                deletes,
            })
        })
        .collect()
}

/// What a snapshot stores of the rest of the cluster state.
fn global_state(srv: &Server) -> J {
    let mut g = Map::new();
    g.insert("templates".into(), json!(srv.templates()));
    for s in crate::snaprestore::GLOBAL_SECTIONS {
        g.insert(s.into(), json!(srv.meta(s)));
    }
    if let Some(p) = srv.meta("cluster_settings").remove("persistent") {
        g.insert("persistent_settings".into(), (*p).clone());
    }
    J::Object(g)
}

/// A finished snapshot. It is written from here, without a tree of values of its indices in between.
#[derive(serde::Serialize)]
struct Finished {
    #[serde(flatten)]
    head: J,
    #[serde(serialize_with = "by_name")]
    payload: Vec<(String, StoredIndex)>,
}

fn by_name<S: serde::Serializer>(l: &[(String, StoredIndex)], s: S) -> Result<S::Ok, S::Error> {
    s.collect_map(l.iter().map(|(n, i)| (n, i)))
}

#[derive(serde::Serialize)]
struct StoredIndex {
    meta: Defined,
    shards: Vec<StoredShard>,
    aliases: J,
}

/// Segments with their deleted rows as base64: a list of numbers takes three times the room.
fn compact<S: serde::Serializer>(segs: &[SegFile], s: S) -> Result<S::Ok, S::Error> {
    #[derive(serde::Serialize)]
    struct Seg<'a> {
        id: u64,
        base: &'a str,
        files: &'a [(String, u64, u32)],
        deletes: Option<String>,
    }
    use base64::Engine;
    let text = |b: &Vec<u8>| base64::engine::general_purpose::STANDARD.encode(b);
    s.collect_seq(segs.iter().map(|f| Seg {
        id: f.id,
        base: &f.base,
        files: &f.files,
        deletes: f.deletes.as_ref().map(text),
    }))
}

#[derive(serde::Serialize)]
struct StoredShard {
    seq: u64,
    #[serde(serialize_with = "compact")]
    segs: Vec<SegFile>,
    stats: J,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    failed: bool,
}

/// Copies the captured shards into the repository and returns the finished description.
#[allow(clippy::too_many_arguments)]
fn upload(
    srv: &Server,
    st: &Store,
    def: &J,
    run: &Running,
    claim: &Claim,
    copies: Vec<IndexCopy>,
    mut doc: J,
) -> EsResult<Finished> {
    let stop = || run.abort.load(Ordering::Relaxed) || closing(srv) || claim.aborted() || claim.check().is_err();
    let mut wanted: Vec<Vec<EsResult<Vec<SegFile>>>> = Vec::new();
    for c in &copies {
        wanted.push(c.shards.iter().map(|s| wanted_segments(&s.src)).collect());
    }
    // (shard, segment) in the order of the indices; the counters of a shard are at the same place in `run`
    struct Unit<'a> {
        stat: usize,
        index: Option<&'a Index>,
        seg: &'a SegFile,
        at: usize,
    }
    let mut units: Vec<Unit> = Vec::new();
    let mut results: Vec<Mutex<(Vec<Option<SegFile>>, Option<String>)>> = Vec::new();
    let mut left: Vec<AtomicUsize> = Vec::new();
    for (c, w) in copies.iter().zip(&wanted) {
        for (s, segs) in c.shards.iter().zip(w) {
            let stat = results.len();
            let mut err = None;
            let mut n = 0;
            match (segs, &s.src) {
                (_, Source::Missing(why)) => err = Some(why.clone()),
                (Err(e), _) => err = Some(e.reason.clone()),
                (Ok(segs), src) => {
                    n = segs.len();
                    for (at, seg) in segs.iter().enumerate() {
                        let index = match src {
                            Source::Local(i, _) => Some(&**i),
                            _ => None,
                        };
                        units.push(Unit { stat, index, seg, at });
                    }
                }
            }
            let mut g = locked(&run.shards);
            g[stat].stage = match (&err, n) {
                (Some(_), _) => Stage::Failed,
                (None, 0) => Stage::Done,
                _ => Stage::Init,
            };
            drop(g);
            results.push(Mutex::new((vec![None; n], err)));
            left.push(AtomicUsize::new(n));
        }
    }
    let names: HashSet<String> = units.iter().map(|u| seg_rest(&u.seg.base).to_string()).collect();
    let known = if names.is_empty() {
        Known::new()
    } else {
        known_segments(&**st, &names)?
    };
    let limit = limiter(
        srv,
        format!("snapshot/{}", run.repo),
        rate(def, "max_snapshot_bytes_per_sec", Some(DEFAULT_RATE)),
    );
    let node_store = srv.node.get().map(|n| n.store.clone());
    let up = Uploader {
        st: &**st,
        node_store: node_store.as_deref(),
        known: &known,
        tag: &run.uuid,
        pace: Pace {
            limiter: &limit,
            stop: &stop,
        },
    };
    let (threads, _memory) = copiers(srv, &**st)?;
    let next = AtomicUsize::new(0);
    let fatal: Mutex<Option<EsError>> = Mutex::new(None);
    let (files_copied, files_reused, bytes_copied) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    let work = || {
        while let Some(u) = units.get(next.fetch_add(1, Ordering::Relaxed)) {
            if stop() || locked(&fatal).is_some() {
                return;
            }
            // (a copy waits while memory is short, as a merge does)
            crate::memgov::settle();
            {
                let mut g = locked(&run.shards);
                if g[u.stat].stage == Stage::Failed {
                    continue;
                }
                if g[u.stat].stage == Stage::Init {
                    g[u.stat].stage = Stage::Started;
                    g[u.stat].start = util::now_ms() as u64;
                }
            }
            match up.segment(u.index, u.seg) {
                Ok((f, files, bytes)) => {
                    files_copied.fetch_add(files, Ordering::Relaxed);
                    files_reused.fetch_add(f.files.len() as u64 - files, Ordering::Relaxed);
                    bytes_copied.fetch_add(bytes, Ordering::Relaxed);
                    let mut g = locked(&run.shards);
                    let s = &mut g[u.stat];
                    s.files += f.files.len() as u64;
                    s.bytes += f.files.iter().map(|x| x.1).sum::<u64>();
                    s.inc_files += files;
                    s.inc_bytes += bytes;
                    if left[u.stat].fetch_sub(1, Ordering::SeqCst) == 1 && s.stage != Stage::Failed {
                        s.stage = Stage::Done;
                        s.end = util::now_ms() as u64;
                    }
                    drop(g);
                    locked(&results[u.stat]).0[u.at] = Some(f);
                }
                Err(CopyFail::Source(e)) if !stop() => {
                    warn("a shard could not be copied into the snapshot", &e);
                    let mut g = locked(&run.shards);
                    g[u.stat].stage = Stage::Failed;
                    g[u.stat].end = util::now_ms() as u64;
                    drop(g);
                    locked(&results[u.stat]).1.get_or_insert(e.reason);
                }
                Err(CopyFail::Source(e) | CopyFail::Dest(e)) => {
                    locked(&fatal).get_or_insert(e);
                    return;
                }
            }
        }
    };
    rdb_common::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(work);
        }
    });
    if run.abort.load(Ordering::SeqCst) || claim.aborted() {
        return Err(snap_exc(
            &run.repo,
            &run.snap,
            &run.uuid,
            "Snapshot was aborted by deletion",
        ));
    }
    if closing(srv) {
        return Err(snap_exc(
            &run.repo,
            &run.snap,
            &run.uuid,
            "the server is being shut down",
        ));
    }
    claim.check()?;
    if let Some(e) = fatal.into_inner().unwrap_or_else(|p| p.into_inner()) {
        return Err(snap_exc(&run.repo, &run.snap, &run.uuid, e.reason));
    }

    let stats = locked(&run.shards).clone();
    let mut payload = Vec::new();
    let mut failures = Vec::new();
    let node = crate::obs::node_id();
    let mut results = results.into_iter().zip(&stats);
    for c in copies {
        let mut shards = Vec::new();
        for (sh, s) in c.shards.iter().enumerate() {
            let Some((r, stat)) = results.next() else { break };
            let (segs, err) = r.into_inner().unwrap_or_else(|p| p.into_inner());
            let stats = json!({
                "files": stat.files, "bytes": stat.bytes, "inc_files": stat.inc_files, "inc_bytes": stat.inc_bytes,
                "start": stat.start, "end": stat.end});
            let failed = err.is_some();
            if let Some(why) = err {
                failures.push(json!({
                    "index": c.name, "index_uuid": c.meta.uuid(), "shard_id": sh, "reason": why,
                    "node_id": node, "status": "INTERNAL_SERVER_ERROR"}));
            }
            shards.push(StoredShard {
                seq: s.seq,
                segs: match failed {
                    true => Vec::new(),
                    false => segs.into_iter().flatten().collect(),
                },
                stats,
                failed,
            });
        }
        payload.push((
            c.name,
            StoredIndex {
                meta: c.meta,
                shards,
                aliases: c.aliases,
            },
        ));
    }
    let total = stats.len();
    let failed = failures.len();
    let end = util::now_ms() as u64;
    let state = match failed {
        0 => "SUCCESS",
        n if n == total => "FAILED",
        _ => "PARTIAL",
    };
    doc["state"] = json!(state);
    if state == "FAILED" {
        doc["reason"] = json!("Indices don't have primary shards or their files cannot be read");
    }
    doc["end_time_in_millis"] = json!(end);
    doc["duration_in_millis"] = json!(end.saturating_sub(run.start));
    doc["failures"] = json!(failures);
    doc["shards"] = json!({"total": total, "failed": failed, "successful": total - failed});
    doc["stats"] = json!({"files_copied": files_copied.into_inner(), "files_reused": files_reused.into_inner(),
                          "bytes_copied": bytes_copied.into_inner()});
    Ok(Finished { head: doc, payload })
}

// ------------------------------------------------------------------ create

/// Snapshots being made by other nodes of the cluster.
fn running_elsewhere(srv: &Server) -> Vec<J> {
    let Some(n) = srv.node.get() else { return vec![] };
    let s = n.sm.get();
    let mine = n.incarnation();
    s.meta
        .get(RUNNING)
        .into_iter()
        .flat_map(|m| m.iter())
        .filter(|(_, r)| {
            // (a node that died or was started again does not make it any more)
            r["run"] != mine && s.nodes.values().any(|x| x.alive && r["run"] == x.incarnation.as_str())
        })
        .map(|(uuid, r)| {
            let mut r = (**r).clone();
            r["uuid"] = json!(uuid);
            r
        })
        .collect()
}

/// Those of the snapshots registered here and elsewhere that are `of` interest and are made still. One is registered until
/// a moment after its description is written, and whoever reads there that it is done may go on: to delete its indices,
/// for one. So the repository tells of each that stands in the way, unless it is known not to be that far.
fn being_made(srv: &Server, of: impl Fn(&J) -> bool) -> impl Iterator<Item = J> + '_ {
    let note = |r: &Arc<Running>| {
        let mut note = r.note();
        note["copies"] = json!(!r.ending.load(Ordering::SeqCst));
        note
    };
    let mut all: Vec<J> = locked(&srv.snaps.running).iter().map(note).collect();
    all.extend(running_elsewhere(srv));
    all.retain(of);
    all.into_iter().filter(|r| {
        let name = |k: &str| r[k].as_str().unwrap_or_default();
        let read = || repo::read_doc(&*open(srv, name("repository"))?.0, name("snapshot"));
        let done = |v: &J| v["uuid"] == r["uuid"] && !in_progress(v);
        r["copies"] == true || !matches!(read(), Ok(Some(Ok(doc))) if done(&doc.head))
    })
}

/// Refuses to delete indices that a running snapshot (without `partial`) copies, as Elasticsearch does.
pub fn check_not_in_snapshot(srv: &Server, list: &[Arc<Index>]) -> EsResult<()> {
    let list: Vec<_> = list.iter().map(|i| (i.name.as_str(), i.uuid.as_str())).collect();
    check_none_in_snapshot(srv, &list)
}

/// The same for names with the ids of their indices.
pub fn check_none_in_snapshot(srv: &Server, list: &[(&str, &str)]) -> EsResult<()> {
    let asked: HashSet<&str> = list.iter().map(|x| x.1).collect();
    let of = |r: &J| -> Vec<String> {
        let all = r["indices"].as_array().into_iter().flatten().filter_map(|x| x.as_str());
        all.filter(|u| asked.contains(u)).map(String::from).collect()
    };
    let busy = being_made(srv, |r| r["partial"] != true && !of(r).is_empty());
    let busy: HashSet<String> = busy.flat_map(|r| of(&r)).collect();
    let hit: Vec<String> = list
        .iter()
        .filter(|(_, uuid)| busy.contains(*uuid))
        .map(|(name, uuid)| format!("[{name}/{uuid}]"))
        .collect();
    if hit.is_empty() {
        return Ok(());
    }
    Err(EsError::new(
        400,
        "snapshot_in_progress_exception",
        format!(
            "Cannot delete indices that are being snapshotted: [{}]. Try again after snapshot finishes or cancel the currently running snapshot.",
            hit.join(", ")
        ),
    ))
}

/// Registers a running snapshot; taken back on drop.
struct Registered<'a> {
    srv: &'a Server,
    run: Arc<Running>,
    /// the registration went over to another thread
    moved: bool,
}

impl<'a> Registered<'a> {
    fn new(srv: &'a Server, run: Arc<Running>) -> EsResult<Self> {
        locked(&srv.snaps.running).push(run.clone());
        let r = Registered { srv, run, moved: false };
        if let Some(n) = srv.node.get() {
            // what nodes that are gone left here
            let s = n.sm.get();
            for (k, v) in s.meta.get(RUNNING).into_iter().flatten() {
                if !s.nodes.values().any(|x| v["run"] == x.incarnation.as_str()) {
                    crate::memgov::apart(|| srv.meta_delete(RUNNING, k))?;
                }
            }
            let mut note = r.run.note();
            note["run"] = json!(n.incarnation());
            crate::memgov::apart(|| srv.meta_put(RUNNING, &r.run.uuid, note))?;
        }
        Ok(r)
    }
}

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        if self.moved {
            return;
        }
        crate::memgov::step(|| {
            if self.srv.node.get().is_some() {
                let _ = self.srv.meta_delete(RUNNING, &self.run.uuid);
            }
            locked(&self.srv.snaps.running).retain(|r| !Arc::ptr_eq(r, &self.run));
            *locked(&self.run.done.0) = true;
            self.run.done.1.notify_all();
        })
    }
}

/// Snapshots a node makes at once: each has threads and holds on to the segments of its moment.
const MOST_RUNNING: usize = 100;

/// What a snapshot that a policy makes has in its description, beside what its request gives: by it, and by nothing a
/// request can say, the retention of the policy knows its own snapshots ([`made_by_policies`]).
pub(crate) struct ByPolicy<'a> {
    pub policy: &'a str,
    /// [`crate::slmrun::owner`]
    pub owner: &'a str,
    /// the id of the snapshot, which is known before it is begun
    pub uuid: &'a str,
}

fn in_use(rname: &str, snap: &str, busy: bool) -> EsError {
    let why = if busy {
        "is already in-progress"
    } else {
        "already exists"
    };
    name_in_use(rname, snap, &format!("snapshot with the same name {why}"))
}

/// Whether the name of a new snapshot is free. (Checked again when it is claimed.)
fn check_free(st: &Store, rname: &str, snap: &str) -> EsResult<()> {
    match repo::read_doc(&**st, snap)? {
        Some(Ok(v)) if in_progress(&v.head) && is_stale(&v.head) => Ok(()),
        Some(Ok(v)) => Err(in_use(rname, snap, in_progress(&v.head))),
        Some(Err(_)) => Err(in_use(rname, snap, false)),
        None => Ok(()),
    }
}

fn check_running(srv: &Server, rname: &str, snap: &str) -> EsResult<()> {
    let running = locked(&srv.snaps.running).len();
    if running >= MOST_RUNNING {
        let why = format!("Cannot start another operation, already running [{running}] operations and the current limit for concurrent snapshot operations is set to [{MOST_RUNNING}]");
        return Err(concurrent(rname, snap, &why));
    }
    Ok(())
}

/// What a snapshot does in the repository once its name is claimed and it is registered: from here on no file is deleted,
/// and the repository is the one that was asked for (`def`).
fn settle_repo(srv: &Server, st: &Store, def: &J, rname: &str, snap: &str) -> EsResult<()> {
    repo::wait_no_gc(&**st, rname, snap, &identity(srv))?;
    let ruuid = repo::ensure_repo_uuid(&**st)?;
    // (since the snapshot is registered nobody changes the repository, but somebody may have before)
    let mut now = repos(srv).remove(rname).ok_or_else(|| repo_missing(rname))?;
    if (&now["type"], &now["settings"]) != (&def["type"], &def["settings"]) {
        return Err(concurrent(
            rname,
            snap,
            "the repository was changed while the snapshot started",
        ));
    }
    if now["uuid"] != ruuid.as_str() {
        now["uuid"] = json!(ruuid);
        crate::memgov::apart(|| save_repo(srv, rname, Some(now)))?;
    }
    Ok(())
}

fn create(srv: &Server, req: &Request, rname: &str, snap: &str) -> EsResult<Response> {
    let wait = param_bool(req, "wait_for_completion", false)?;
    match make(srv, &body_json(req)?, rname, snap, wait, None)? {
        Some(done) => ok(json!({"snapshot": render(&done, None, &View::default())?})),
        None => ok(json!({"accepted": true})),
    }
}

/// Makes a snapshot as the body `b` of a request says; its description, if it is waited for (`wait`).
pub(crate) fn make(
    srv: &Server,
    b: &J,
    rname: &str,
    snap: &str,
    wait: bool,
    by: Option<&ByPolicy>,
) -> EsResult<Option<J>> {
    if !matches!(b, J::Null | J::Object(_)) {
        return Err(EsError::illegal("the request body must be an object"));
    }
    let partial = body_bool(b, "partial", false)?;
    let global = body_bool(b, "include_global_state", true)?;
    if !matches!(b["metadata"], J::Null | J::Object(_)) {
        return Err(EsError::illegal("malformed metadata, should be an object"));
    }
    let size = if b["metadata"].is_null() {
        0
    } else {
        b["metadata"].to_string().len()
    };
    if size > 1024 {
        return Err(request_invalid(&format!(
            "metadata must be smaller than 1024 bytes, but was [{size}]"
        )));
    }
    let (st, def) = open(srv, rname)?;
    let snap = &crate::dmname::resolve(snap)?;
    valid_snapshot_name(rname, snap)?;
    if readonly(&def) {
        return Err(EsError::illegal(format!(
            "[{rname}] cannot create snapshot in a readonly repository"
        )));
    }
    check_free(&st, rname, snap)?;
    check_feature_states(b)?;
    check_running(srv, rname, snap)?;
    let (list, streams) = resolve_indices(srv, b)?;

    let uuid = by.map_or_else(util::uuid, |by| by.uuid.to_string());
    let start = util::now_ms() as u64;
    let names: Vec<&String> = list.iter().map(|i| &i.name).collect();
    let mut doc = json!({
        "snapshot": snap, "uuid": uuid, "repository": rname,
        "version_id": crate::VERSION_ID.parse::<u64>().unwrap_or(0), "version": crate::SNAPSHOT_VERSION,
        "indices": names, "data_streams": streams, "include_global_state": global,
        // (a server that does not read such files says so before it copies them)
        "segment_format": rdb_format::segment::FORMAT_VERSION,
        "state": "IN_PROGRESS", "start_time_in_millis": start, "failures": [],
        "shards": {"total": list.iter().map(|i| i.shard_count()).sum::<u32>(), "failed": 0, "successful": 0},
    });
    if !b["metadata"].is_null() {
        doc["metadata"] = b["metadata"].clone();
    }
    if let Some(by) = by {
        doc["slm"] = json!({"policy": by.policy, "owner": by.owner});
    }
    // claim the name: from here on nobody else can create it, or delete a file this snapshot uses. (Until the description
    // is written all of it may be ended: the claim, the registration and the pins are given back)
    let Some(claim) = Claim::acquire(&st, &repo::snap_key(snap), doc.clone(), &identity(srv), true)? else {
        let busy = matches!(repo::read_doc(&*st, snap)?, Some(Ok(v)) if in_progress(&v.head));
        return Err(in_use(rname, snap, busy));
    };
    let run = Arc::new(Running {
        repo: rname.into(),
        snap: snap.into(),
        uuid,
        start,
        partial,
        global,
        indices: list.iter().map(|i| (i.name.clone(), i.uuid.clone())).collect(),
        abort: AtomicBool::new(false),
        shards: Mutex::new(
            list.iter()
                .flat_map(|i| {
                    (0..i.shard_count()).map(|shard| ShardStat {
                        index: i.name.clone(),
                        shard,
                        stage: Stage::Init,
                        files: 0,
                        bytes: 0,
                        inc_files: 0,
                        inc_bytes: 0,
                        start: 0,
                        end: 0,
                    })
                })
                .collect(),
        ),
        ending: AtomicBool::new(false),
        done: Default::default(),
    });
    let mut reg = Registered::new(srv, run.clone())?;
    settle_repo(srv, &st, &def, rname, snap)?;
    if global {
        doc["global"] = global_state(srv);
    }
    // the keys of the kv module belong to the global state; taken at the same moment as the shards
    // (in a cluster each shard writes its own, right before the snapshot is finished)
    let kv = match srv.kv.get() {
        Some(k) if global && srv.node.get().is_none() => Some(k.dump().map_err(crate::kvglue::no_capture)?),
        _ => None,
    };
    if !streams.is_empty() {
        let all = crate::datastream::all(srv);
        let defs: Map<String, J> = streams
            .iter()
            .filter_map(|s| Some((s.clone(), (**all.get(s)?).clone())))
            .collect();
        doc["streams"] = J::Object(defs);
    }
    // the moment of the snapshot is before the answer, whether or not the client waits for the end
    let pins = srv.node.get().map(|n| Pins::new(n.store.clone())).transpose()?;
    let copies = capture(srv, &run, &list, pins.as_ref())?;
    if copies.len() < list.len() {
        let taken: HashSet<&str> = copies.iter().map(|c| c.name.as_str()).collect();
        locked(&run.shards).retain(|s| taken.contains(s.index.as_str()));
        doc["indices"] = json!(copies.iter().map(|c| &c.name).collect::<Vec<_>>());
    }
    drop(list);
    if wait {
        let res = crate::memgov::guarded(|| {
            finish(
                srv,
                &st,
                &def,
                &run,
                claim,
                Taken {
                    copies,
                    kv,
                    pins: pins.as_ref(),
                },
                doc,
            )
        });
        drop(pins);
        drop(reg);
        after(srv, rname, &st, &def, res.is_ok());
        let done = res?;
        crate::memgov::commit();
        return Ok(Some(done));
    }
    crate::memgov::commit();
    reg.moved = true;
    drop(reg);
    let rname = rname.to_string();
    let run2 = run.clone();
    let job = move |srv: &Server| {
        let reg = Registered {
            srv,
            run: run2.clone(),
            moved: false,
        };
        let res = crate::memgov::job(|| {
            finish(
                srv,
                &st,
                &def,
                &run2,
                claim,
                Taken {
                    copies,
                    kv,
                    pins: pins.as_ref(),
                },
                doc,
            )
        });
        drop(pins);
        drop(reg);
        if let Err(e) = &res {
            warn("a snapshot failed", e);
        }
        after(srv, &rname, &st, &def, res.is_ok());
    };
    if let Err(e) = in_background(srv, job) {
        drop(Registered { srv, run, moved: false });
        return Err(e);
    }
    Ok(None)
}

/// What a snapshot took at its moment: the copies of the shards and the keys of the kv module.
struct Taken<'a> {
    copies: Vec<IndexCopy>,
    kv: Option<rdb_kv::Dump>,
    pins: Option<&'a Pins>,
}

/// The copy and the write that makes the snapshot; its description without the indices. On an error the marker is
/// removed.
fn finish(srv: &Server, st: &Store, def: &J, run: &Running, claim: Claim, taken: Taken<'_>, doc: J) -> EsResult<J> {
    if let Some(n) = srv.node.get().filter(|_| doc["global"].is_object() && !run.partial) {
        // (before the copy: without the keys there will be no snapshot)
        crate::kvglue::wait_shards(n)?;
    }
    // (the keys first: until they are written, what is changed or deleted meanwhile stays in memory)
    let mut keys = None;
    if let (Some(d), Some(kv), true) = (taken.kv, srv.kv.get(), doc["global"].is_object()) {
        let blob = repo::kv_name(&run.uuid, 0);
        let stop = || run.abort.load(Ordering::Relaxed) || closing(srv) || claim.aborted() || claim.check().is_err();
        let limit = limiter(
            srv,
            format!("snapshot/{}", run.repo),
            rate(def, "max_snapshot_bytes_per_sec", Some(DEFAULT_RATE)),
        );
        let pace = Pace {
            limiter: &limit,
            stop: &stop,
        };
        let (n, len, crc) = put_kv(st, kv, &blob, &d, Some(&pace))?;
        keys = Some(json!({"blob": blob, "keys": n, "size_in_bytes": len, "crc32": crc}));
    }
    let done = upload(srv, st, def, run, &claim, taken.copies, doc);
    if let (Err(_), Some(k)) = (&done, &keys) {
        let _ = st.delete(k["blob"].as_str().unwrap_or_default());
    }
    let mut done = done?;
    let info = &mut done.head;
    if info["global"].is_object() {
        if let Some(k) = keys {
            info["global"]["kv"] = k;
        }
        if let Some(n) = srv.node.get() {
            let kv = crate::kvglue::dump_shards(n, st, &run.uuid, run.partial)?;
            let missing = kv["missing"].as_array().cloned().unwrap_or_default();
            if !missing.is_empty() {
                if info["state"] == "SUCCESS" {
                    info["state"] = json!("PARTIAL");
                }
                if let Some(f) = info["failures"].as_array_mut() {
                    f.extend(missing.iter().map(|m| {
                        json!({"index": "kv", "index_uuid": "kv", "shard_id": m["shard"], "reason": m["reason"],
                               "node_id": crate::obs::node_id(), "status": "SERVICE_UNAVAILABLE"})
                    }));
                }
            }
            info["global"]["kv"] = kv;
        }
    }
    let mut blobs = HashSet::new();
    repo::kv_blobs(info, &mut blobs);
    for f in (done.payload.iter()).flat_map(|(_, i)| i.shards.iter().flat_map(|s| &s.segs)) {
        blobs.extend(f.files.iter().map(|x| repo::blob_name(&f.base, &x.0)));
    }
    // (without the memory for its text there is no snapshot)
    let text = crate::api::guarded_reading(|| {
        serde_json::to_vec(&done).map_err(|e| EsError::new(500, "exception", format!("the description: {e}")))
    })?;
    let info = done.head;
    drop(done.payload);
    crate::memgov::reserve(text.len());
    taken.pins.map_or(Ok(()), Pins::check)?;
    run.ending.store(true, Ordering::SeqCst);
    crate::memgov::step(|| claim.finish(&text, &blobs)).map_err(|e| {
        snap_exc(
            &run.repo,
            &run.snap,
            &run.uuid,
            format!("failed to update snapshot in repository: {}", e.reason),
        )
    })?;
    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "snapshot created";
        repository = run.repo.as_str(), snapshot = run.snap.as_str(), state = info["state"].as_str().unwrap_or(""),
        files_copied = info["stats"]["files_copied"].as_u64().unwrap_or(0),
        files_reused = info["stats"]["files_reused"].as_u64().unwrap_or(0),
        bytes_copied = info["stats"]["bytes_copied"].as_u64().unwrap_or(0));
    Ok(info)
}

/// A file in the temporary directory, removed when dropped.
pub(crate) struct TempFile(pub std::path::PathBuf);

impl TempFile {
    /// In the data directory of the kv module (the root file system of a container may be read-only).
    pub(crate) fn new(kv: &rdb_kv::Kv, what: &str) -> TempFile {
        TempFile(kv.temp_path(what))
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Writes the keys of a kv module as one object: the commands that make them again; their number, its size and
/// its CRC-32. `pace`: as the other files of the snapshot, or at full speed.
pub(crate) fn put_kv(
    st: &Store,
    kv: &rdb_kv::Kv,
    name: &str,
    d: &rdb_kv::Dump,
    pace: Option<&Pace<'_>>,
) -> EsResult<(usize, u64, u32)> {
    let fail = |e: std::io::Error| EsError::new(500, "snapshot_exception", format!("writing the kv keys failed: {e}"));
    let tmp = TempFile::new(kv, "kv-snapshot");
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&tmp.0)
        .map_err(fail)?;
    let len = {
        let mut w = std::io::BufWriter::new(&mut f);
        let n = d.write_to(&mut w).map_err(fail)?;
        std::io::Write::flush(&mut w).map_err(fail)?;
        n
    };
    drop(f);
    let from = || {
        let f = std::fs::File::open(&tmp.0).map_err(fail)?;
        Ok((len, Box::new(f) as Box<dyn Read + Send>))
    };
    let (_, crc) = match pace {
        Some(pace) => copy(&from, &**st, name, pace).map_err(|(CopyFail::Source(e) | CopyFail::Dest(e))| e)?,
        None => copy_all(&from, st, name)?,
    };
    Ok((d.keys(), len, crc))
}

/// [`copy`] at full speed: (length, crc32).
pub(crate) fn copy_all(
    source: &dyn Fn() -> EsResult<(u64, Box<dyn Read + Send>)>,
    dst: &Store,
    name: &str,
) -> EsResult<(u64, u32)> {
    let limiter = Limiter {
        rate: AtomicU64::new(0),
        next: Mutex::new(Instant::now()),
    };
    let pace = Pace {
        limiter: &limiter,
        stop: &objstore::too_late,
    };
    copy(source, &**dst, name, &pace).map_err(|(CopyFail::Source(e) | CopyFail::Dest(e))| e)
}

fn collect_now(srv: &Server, rname: &str, st: &Store) {
    match repo::delete_snapshots(st, rname, &[], &identity(srv), &|_| Ok(HashSet::new())) {
        Ok(c) if c.skipped => {
            locked(&srv.snaps.uncollected).insert(rname.into());
        }
        Ok(_) => {}
        Err(e) => {
            locked(&srv.snaps.uncollected).insert(rname.into());
            warn("collecting unused snapshot files failed", &e)
        }
    }
}

/// What follows a snapshot: the retention of `max_snapshots`, and the collection that an earlier deletion had to
/// leave, or that a failed snapshot needs. Trouble here does not fail a snapshot that is already durable.
fn after(srv: &Server, rname: &str, st: &Store, def: &J, created: bool) {
    let r = crate::memgov::job(|| {
        clear_away(srv, rname, st, def, created);
        Ok(())
    });
    if let Err(e) = r {
        // (at the next snapshot, when there may be more memory)
        locked(&srv.snaps.uncollected).insert(rname.into());
        warn("snapshot retention failed", &e);
    }
}

fn clear_away(srv: &Server, rname: &str, st: &Store, def: &J, created: bool) {
    let mut collect = locked(&srv.snaps.uncollected).remove(rname) || !created;
    let max = text_of(def, "max_snapshots").and_then(|x| x.parse::<usize>().ok());
    if let Some(max) = max.filter(|_| created) {
        let done = repo::read_docs(&**st, |v| {
            let v = v.head;
            (!in_progress(&v))
                .then(|| {
                    let uuid = v["uuid"].as_str().map(String::from);
                    Some((v["snapshot"].as_str()?.to_string(), v["state"] == "SUCCESS", uuid))
                })
                .flatten()
        });
        match done {
            Ok(done) => {
                // (only whole snapshots count: failed ones must not push out the good ones)
                let good: Vec<usize> = (0..done.len()).filter(|&i| done[i].1).collect();
                let keep = good.len().checked_sub(max.max(1)).map_or(0, |k| good[k]);
                let old: Vec<(String, Option<String>)> =
                    done[..keep].iter().map(|d| (d.0.clone(), d.2.clone())).collect();
                let old = &old[..];
                if !old.is_empty() {
                    collect = false;
                    // (one that is being restored goes after the next snapshot)
                    let stays = |_: &[&str]| being_restored(srv, rname, st);
                    match repo::delete_snapshots(st, rname, old, &identity(srv), &stays) {
                        Ok(c) if c.skipped => {
                            locked(&srv.snaps.uncollected).insert(rname.into());
                        }
                        Ok(_) => {}
                        Err(e) => {
                            // (with the files that an earlier deletion had to leave)
                            locked(&srv.snaps.uncollected).insert(rname.into());
                            warn("snapshot retention failed", &e)
                        }
                    }
                }
            }
            Err(e) => warn("snapshot retention failed", &e),
        }
    }
    if collect {
        collect_now(srv, rname, st);
    }
}

// ------------------------------------------------------------------ for the lifecycle policies

/// A finished snapshot that a policy made.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Made {
    pub name: String,
    pub uuid: String,
    pub policy: String,
    pub start: i64,
    /// whole, with every shard
    pub success: bool,
}

/// The snapshots in a repository that policies of this cluster (`owner`) made, from the oldest to the newest. Only what
/// the server itself wrote into the description counts: a snapshot somebody made with the name of a policy in its
/// `metadata`, and one of another cluster that has the same repository, is none of them.
pub(crate) fn made_by_policies(srv: &Server, rname: &str, owner: &str) -> EsResult<Vec<Made>> {
    let (st, _) = open(srv, rname)?;
    let mut all = repo::read_docs(&*st, |doc| made_by(&doc.head, owner))?;
    all.sort_by(|a, b| (a.start, &a.name).cmp(&(b.start, &b.name)));
    Ok(all)
}

fn made_by(v: &J, owner: &str) -> Option<Made> {
    let text = |v: &J| v.as_str().filter(|s| !s.is_empty()).map(String::from);
    let policy = text(&v["slm"]["policy"])?;
    let own = !owner.is_empty() && v["slm"]["owner"] == owner && v["metadata"]["policy"] == policy.as_str();
    if !own || in_progress(v) {
        return None;
    }
    Some(Made {
        name: text(&v["snapshot"])?,
        uuid: text(&v["uuid"])?,
        policy,
        start: v["start_time_in_millis"].as_i64()?,
        success: v["state"] == "SUCCESS",
    })
}

/// Deletes these very snapshots, and tells which of them are gone. One that is being restored stays.
pub(crate) fn remove(srv: &Server, rname: &str, snaps: &[&Made]) -> EsResult<HashSet<String>> {
    let (st, def) = open(srv, rname)?;
    check_writable(rname, &def)?;
    let list: Vec<(String, Option<String>)> = snaps.iter().map(|m| (m.name.clone(), Some(m.uuid.clone()))).collect();
    let stays = |_: &[&str]| being_restored(srv, rname, &st);
    if repo::delete_snapshots(&st, rname, &list, &identity(srv), &stays)?.skipped {
        locked(&srv.snaps.uncollected).insert(rname.into());
    }
    let mut gone = HashSet::new();
    for m in snaps {
        if !matches!(repo::read_doc(&*st, &m.name)?, Some(Ok(d)) if d.head["uuid"] == m.uuid.as_str()) {
            gone.insert(m.uuid.clone());
        }
    }
    Ok(gone)
}

/// What became of a snapshot.
pub(crate) enum Fate {
    /// it is being made still, as far as can be seen
    Made,
    /// its description
    Done(J),
    Nothing,
}

pub(crate) fn fate(srv: &Server, rname: &str, snap: &str, uuid: &str) -> EsResult<Fate> {
    if !repos(srv).contains_key(rname) {
        return Ok(Fate::Nothing);
    }
    Ok(match repo::read_doc(&*open(srv, rname)?.0, snap)? {
        Some(Ok(d)) if d.head["uuid"] == uuid && !in_progress(&d.head) => Fate::Done(d.head),
        Some(Ok(d)) if d.head["uuid"] == uuid && !is_stale(&d.head) => Fate::Made,
        _ => Fate::Nothing,
    })
}

/// Whether a whole snapshot holds this very index.
pub(crate) fn holds(srv: &Server, rname: &str, snap: &str, uuid: &str, i: &Index) -> EsResult<bool> {
    let doc = repo::read_doc(&*open(srv, rname)?.0, snap)?;
    let Some(Ok(doc)) = doc.filter(|d| matches!(d, Ok(d) if d.head["uuid"] == uuid && d.head["state"] == "SUCCESS"))
    else {
        return Ok(false);
    };
    let same = doc.indices().any(|(name, of)| {
        let of: J = crate::jsonin::from_slice(of).unwrap_or_default();
        name == i.name && of["meta"]["uuid"] == i.uuid.as_str()
    });
    Ok(same)
}

pub(crate) fn repo_names(srv: &Server) -> BTreeSet<String> {
    repos(srv).into_keys().collect()
}

/// The repositories this node cannot use, and why: `corrupted`, or `invalid` where its settings do not allow them.
pub(crate) fn unusable(srv: &Server) -> Vec<(String, &'static str)> {
    let damaged = locked(&srv.snaps.damaged).clone();
    let of = |name: String| match open(srv, &name) {
        Err(_) => Some((name, "invalid")),
        Ok(_) if damaged.contains(&name) => Some((name, "corrupted")),
        Ok(_) => None,
    };
    repo_names(srv).into_iter().filter_map(of).collect()
}

/// Keeps in mind whether the repository was found damaged. `whole`: what was done needs all of it.
pub(crate) fn note<T>(srv: &Server, name: &str, whole: bool, done: &EsResult<T>) {
    match done {
        Err(e) if e.reason.contains(repo::DAMAGED) => {
            locked(&srv.snaps.damaged).insert(name.to_string());
        }
        Ok(_) if whole => {
            locked(&srv.snaps.damaged).remove(name);
        }
        _ => {}
    }
}

pub(crate) fn has_repo(srv: &Server, name: &str) -> bool {
    repos(srv).contains_key(name)
}

// ------------------------------------------------------------------ list

/// What `GET` shows of a snapshot.
#[derive(Clone)]
struct View {
    verbose: bool,
    repository: bool,
    indices: bool,
    details: bool,
    human: bool,
}

impl Default for View {
    fn default() -> Self {
        View {
            verbose: true,
            repository: true,
            indices: true,
            details: false,
            human: false,
        }
    }
}

pub(crate) fn human_bytes(b: u64) -> String {
    let units = [("tb", 1u64 << 40), ("gb", 1 << 30), ("mb", 1 << 20), ("kb", 1 << 10)];
    for (u, s) in units {
        if b >= s {
            let t = format!("{:.1}", (b as f64 / s as f64 * 10.0).floor() / 10.0);
            return format!("{}{u}", t.strip_suffix(".0").unwrap_or(&t));
        }
    }
    format!("{b}b")
}

/// The head of a description as Elasticsearch prints it; `doc`: the whole, for the details of the indices.
fn render(v: &J, doc: Option<&Doc>, view: &View) -> EsResult<J> {
    let mut o = Map::new();
    let mut put = |k: &str, x: J| {
        o.insert(k.into(), x);
    };
    put("snapshot", v["snapshot"].clone());
    put("uuid", v["uuid"].clone());
    if view.repository {
        put("repository", v["repository"].clone());
    }
    if view.verbose {
        put("version_id", v["version_id"].clone());
        put("version", v["version"].clone());
    }
    if view.indices {
        put("indices", v["indices"].clone());
    }
    if view.details && !in_progress(v) {
        let mut d = Map::new();
        for (name, i) in doc.into_iter().flat_map(Doc::indices) {
            let shards = Doc::shards(i).ok_or_else(|| unread(v, name))?;
            let size: u64 = shards.iter().map(|s| s.size().1).sum();
            let segs = shards.iter().map(|s| s.segs.len()).max().unwrap_or(0);
            let mut x = Map::new();
            x.insert("shard_count".into(), json!(shards.len()));
            if view.human {
                x.insert("size".into(), json!(human_bytes(size)));
            }
            x.insert("size_in_bytes".into(), json!(size));
            x.insert("max_segments_per_shard".into(), json!(segs));
            d.insert(name.into(), J::Object(x));
        }
        put("index_details", J::Object(d));
    }
    put("data_streams", v["data_streams"].clone());
    if !view.verbose {
        put("state", v["state"].clone());
        return Ok(J::Object(o));
    }
    put("include_global_state", v["include_global_state"].clone());
    if !v["metadata"].is_null() {
        put("metadata", v["metadata"].clone());
    }
    put("state", v["state"].clone());
    if !v["reason"].is_null() {
        put("reason", v["reason"].clone());
    }
    let ms = |k: &str| v[k].as_u64().unwrap_or(0);
    let (start, end) = (ms("start_time_in_millis"), ms("end_time_in_millis"));
    put("start_time", json!(crate::util_fmt::date_string(start as i64)));
    put("start_time_in_millis", json!(start));
    put("end_time", json!(crate::util_fmt::date_string(end as i64)));
    put("end_time_in_millis", json!(end));
    let took = end.saturating_sub(start);
    if view.human {
        put("duration", json!(integrity::time_text(took * 1_000_000, 10)));
    }
    put("duration_in_millis", json!(took));
    put("failures", v["failures"].clone());
    put("shards", v["shards"].clone());
    put("feature_states", json!([]));
    Ok(J::Object(o))
}

/// A part of a description that is not what a server writes.
fn unread(v: &J, index: &str) -> EsError {
    let of = |k: &str| v[k].as_str().unwrap_or("_na_");
    let why = format!("the description of the index [{index}] cannot be read");
    snap_exc(of("repository"), of("snapshot"), of("uuid"), why)
}

/// Whether a name matches a list of names, wildcards and `-exclusions` (a dash first excludes from everything).
fn name_matches(pats: &[&str], name: &str) -> bool {
    let mut hit = false;
    for (i, p) in pats.iter().enumerate() {
        match p.strip_prefix('-') {
            Some(x) if i > 0 => hit = hit && !util::named(x, name),
            _ => hit = hit || *p == "_all" || util::named(p, name),
        }
    }
    hit
}

/// The descriptions an expression names, reduced by `f`, with what they are sorted by.
fn find<T: Send>(
    st: &dyn ObjectStore,
    rname: &str,
    expr: &str,
    ignore: bool,
    f: impl Fn(Doc) -> T + Sync,
) -> EsResult<Vec<T>> {
    let pats: Vec<&str> = expr.split(',').map(str::trim).filter(|p| !p.is_empty()).collect();
    let plain = |p: &&str| !p.contains('*') && !p.starts_with('-') && *p != "_all" && *p != "_current";
    // (a marker whose server died is no snapshot)
    let alive = |v: &J| !in_progress(v) || !is_stale(v);
    if pats.iter().all(plain) {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        for p in pats {
            if !seen.insert(p) {
                continue;
            }
            let doc = match valid_snapshot_name(rname, p) {
                Ok(()) => repo::read_doc(st, p)?,
                Err(_) => None,
            };
            match doc {
                Some(Ok(v)) if alive(&v.head) => out.push(f(v)),
                Some(Err(e)) => {
                    return Err(snap_exc(rname, p, "_na_", format!("failed to get snapshots: {e}")));
                }
                _ if ignore => {}
                _ => return Err(snap_missing(rname, p)),
            }
        }
        return Ok(out);
    }
    let names = Mutex::new(HashSet::new());
    let out = repo::read_docs(st, |v| {
        let name = v.head["snapshot"].as_str()?.to_string();
        let current = in_progress(&v.head) && pats.contains(&"_current");
        if !alive(&v.head) || !(current || name_matches(&pats, &name)) {
            return None;
        }
        locked(&names).insert(name);
        Some(f(v))
    })?;
    let names = names.into_inner().unwrap_or_else(|p| p.into_inner());
    if !ignore {
        if let Some(p) = pats.iter().find(|p| plain(p) && !names.contains(**p)) {
            return Err(snap_missing(rname, p));
        }
    }
    Ok(out)
}

#[derive(Clone, Copy, PartialEq)]
enum SortKey {
    StartTime,
    Name,
    Duration,
    Indices,
    Shards,
    FailedShards,
    Repository,
}

impl SortKey {
    fn parse(s: &str) -> EsResult<SortKey> {
        Ok(match s {
            "start_time" => SortKey::StartTime,
            "name" => SortKey::Name,
            "duration" => SortKey::Duration,
            "index_count" => SortKey::Indices,
            "shard_count" => SortKey::Shards,
            "failed_shard_count" => SortKey::FailedShards,
            "repository" => SortKey::Repository,
            _ => return Err(EsError::illegal(format!("unknown sort key [{s}]"))),
        })
    }
    fn of(self, v: &J) -> SortVal {
        let n = |x: &J| SortVal::N(x.as_i64().unwrap_or(0));
        match self {
            SortKey::StartTime => n(&v["start_time_in_millis"]),
            SortKey::Name => SortVal::S(v["snapshot"].as_str().unwrap_or("").into()),
            SortKey::Duration => {
                let (s, e) = (
                    v["start_time_in_millis"].as_i64().unwrap_or(0),
                    v["end_time_in_millis"].as_i64().unwrap_or(0),
                );
                SortVal::N((e - s).max(0))
            }
            SortKey::Indices => SortVal::N(v["indices"].as_array().map_or(0, |a| a.len() as i64)),
            SortKey::Shards => n(&v["shards"]["total"]),
            SortKey::FailedShards => n(&v["shards"]["failed"]),
            SortKey::Repository => SortVal::S(v["repository"].as_str().unwrap_or("").into()),
        }
    }
    fn parse_val(self, s: &str) -> EsResult<SortVal> {
        Ok(match self {
            SortKey::Name | SortKey::Repository => SortVal::S(s.into()),
            _ => SortVal::N(
                s.parse()
                    .map_err(|_| EsError::illegal(format!("failed to parse [{s}] as a sort value")))?,
            ),
        })
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum SortVal {
    N(i64),
    S(String),
}

impl std::fmt::Display for SortVal {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            SortVal::N(n) => write!(f, "{n}"),
            SortVal::S(s) => write!(f, "{s}"),
        }
    }
}

type Row = ((SortVal, String, String), J);

fn int_param(req: &Request, name: &str, default: i64) -> EsResult<i64> {
    match req.param(name) {
        None => Ok(default),
        Some(s) => s
            .parse()
            .map_err(|_| EsError::illegal(format!("Failed to parse int parameter [{name}] with value [{s}]"))),
    }
}

fn list(srv: &Server, req: &Request, rexpr: &str, expr: &str) -> EsResult<Response> {
    use base64::Engine;
    let b64 = base64::engine::general_purpose::URL_SAFE;
    let verbose = param_bool(req, "verbose", true)?;
    let view = View {
        verbose,
        repository: param_bool(req, "include_repository", true)?,
        indices: param_bool(req, "index_names", true)?,
        details: verbose && param_bool(req, "index_details", false)?,
        human: param_bool(req, "human", false)?,
    };
    let ignore = param_bool(req, "ignore_unavailable", false)?;
    let key = SortKey::parse(req.param("sort").unwrap_or("start_time"))?;
    let desc = match req.param("order") {
        None | Some("asc") => false,
        Some("desc") => true,
        Some(o) => {
            return Err(EsError::illegal(format!(
                "No enum constant org.elasticsearch.search.sort.SortOrder.{}",
                o.to_uppercase()
            )))
        }
    };
    let size = int_param(req, "size", -1)?;
    let offset = int_param(req, "offset", 0)?;
    let after = req.param("after");
    let from = req.param("from_sort_value");
    let policies: Option<Vec<&str>> = req.param("slm_policy_filter").map(|s| s.split(',').collect());
    let states: Option<Vec<String>> = match req.param("state") {
        None => None,
        Some(s) => {
            let l: Vec<String> = s.split(',').map(|x| x.trim().to_uppercase()).collect();
            if let Some(bad) = l
                .iter()
                .find(|x| !["IN_PROGRESS", "SUCCESS", "FAILED", "PARTIAL", "INCOMPATIBLE"].contains(&x.as_str()))
            {
                return Err(EsError::illegal(format!(
                    "No enum constant org.elasticsearch.snapshots.SnapshotState.{bad}"
                )));
            }
            Some(l)
        }
    };
    if size == 0 || size < -1 {
        return Err(request_invalid("size must be -1 or greater than 0"));
    }
    if offset < 0 {
        return Err(request_invalid("offset must be non-negative"));
    }
    if !verbose {
        let bad = [
            (
                key != SortKey::StartTime,
                "can't use non-default sort with verbose=false",
            ),
            (size > 0, "can't use size limit with verbose=false"),
            (offset > 0, "can't use offset with verbose=false"),
            (after.is_some(), "can't use after with verbose=false"),
            (from.is_some(), "can't use from_sort_value with verbose=false"),
            (desc, "can't use non-default sort order with verbose=false"),
            (policies.is_some(), "can't use slm policy filter with verbose=false"),
            (states.is_some(), "can't use state with verbose=false"),
        ];
        if let Some((_, why)) = bad.iter().find(|x| x.0) {
            return Err(request_invalid(why));
        }
    } else if after.is_some() && offset > 0 {
        return Err(request_invalid("can't use after and offset simultaneously"));
    } else if after.is_some() && from.is_some() {
        return Err(request_invalid("can't use after and from_sort_value simultaneously"));
    }
    let after = match after {
        None => None,
        Some(a) => {
            let bad = || EsError::illegal(format!("invalid ?after parameter [{a}]"));
            let text = b64
                .decode(a)
                .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(a))
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
                .ok_or_else(bad)?;
            let mut p = text.splitn(3, ',');
            let (Some(v), Some(r), Some(s)) = (p.next(), p.next(), p.next()) else {
                return Err(bad());
            };
            Some((key.parse_val(v)?, s.to_string(), r.to_string()))
        }
    };
    let from = from.map(|f| key.parse_val(f)).transpose()?;

    let mut rows: Vec<Row> = Vec::new();
    for r in match_repos(srv, rexpr)? {
        let (st, _) = open(srv, &r)?;
        let found = find(&*st, &r, expr, ignore, |mut doc| {
            // the name the repository has here, not the one it had for the server that made the snapshot
            doc.head["repository"] = json!(r);
            let v = &doc.head;
            let policy = v["metadata"]["policy"].as_str().map(String::from);
            let state = v["state"].as_str().unwrap_or("").to_string();
            let k = (key.of(v), v["snapshot"].as_str().unwrap_or("").to_string(), r.clone());
            (policy, state, render(v, Some(&doc), &view).map(|shown| (k, shown)))
        })?;
        for (policy, state, row) in found {
            let row = row?;
            let by_policy = policies.as_ref().is_none_or(|p| match &policy {
                Some(x) => name_matches(p, x),
                None => p.contains(&"_none"),
            });
            if by_policy && states.as_ref().is_none_or(|s| s.contains(&state)) {
                rows.push(row);
            }
        }
    }
    if verbose {
        rows.sort_by(|a, b| if desc { b.0.cmp(&a.0) } else { a.0.cmp(&b.0) });
    } else {
        rows.sort_by(|a, b| (&a.0 .1, &a.0 .2).cmp(&(&b.0 .1, &b.0 .2)));
    }
    if let Some(f) = from {
        rows.retain(|r| if desc { r.0 .0 <= f } else { r.0 .0 >= f });
    }
    let total = rows.len();
    let skip = match &after {
        Some(a) => rows.iter().filter(|r| if desc { r.0 >= *a } else { r.0 <= *a }).count(),
        None => offset as usize,
    }
    .min(total);
    let take = if size > 0 { size as usize } else { usize::MAX }.min(total - skip);
    let remaining = total - skip - take;
    let next = (remaining > 0 && take > 0).then(|| {
        let k = &rows[skip + take - 1].0;
        b64.encode(format!("{},{},{}", k.0, k.2, k.1))
    });
    let page: Vec<J> = rows.drain(skip..skip + take).map(|r| r.1).collect();
    let mut out = Map::new();
    out.insert("snapshots".into(), J::Array(page));
    if let Some(n) = next {
        out.insert("next".into(), json!(n));
    }
    out.insert("total".into(), json!(total));
    out.insert("remaining".into(), json!(remaining));
    ok(J::Object(out))
}

/// Rows of `_cat/repositories`.
pub fn cat_repositories(srv: &Server) -> Vec<Vec<String>> {
    ordered(srv)
        .into_iter()
        .map(|(n, d)| vec![n, d["type"].as_str().unwrap_or("").to_string()])
        .collect()
}

/// Rows of `_cat/snapshots`.
pub fn cat_snapshots(srv: &Server, req: &Request, rexpr: &str) -> EsResult<Vec<Vec<crate::cat::Cell>>> {
    let ignore = param_bool(req, "ignore_unavailable", false)?;
    // (by the time of their start, whichever repository they are in)
    let mut rows = Vec::new();
    for r in match_repos(srv, rexpr)? {
        let found = open(srv, &r).and_then(|(st, _)| {
            find(&*st, &r, "_all", true, |v| {
                let v = v.head;
                let (s, e) = (
                    v["start_time_in_millis"].as_u64().unwrap_or(0),
                    v["end_time_in_millis"].as_u64().unwrap_or(0),
                );
                let clock = |ms: u64| crate::util_fmt::date_string(ms as i64)[11..19].to_string();
                let n = |k: &str| v["shards"][k].as_u64().unwrap_or(0).to_string();
                let now = util::now_ms() as u64;
                let end = if in_progress(&v) { now } else { e };
                let took = end.saturating_sub(s);
                let name = v["snapshot"].as_str().unwrap_or("").to_string();
                let texts = [
                    name.clone(),
                    r.clone(),
                    v["state"].as_str().unwrap_or("").to_string(),
                    (s / 1000).to_string(),
                    clock(s),
                    (e / 1000).to_string(),
                    clock(e),
                    v["indices"].as_array().map_or(0, Vec::len).to_string(),
                    n("successful"),
                    n("failed"),
                    n("total"),
                ];
                let mut row: Vec<crate::cat::Cell> = texts.into_iter().map(Into::into).collect();
                row.insert(7, crate::cat::took(took, crate::ilmrun::human(took)));
                ((s, name), row)
            })
        });
        match found {
            Ok(f) => rows.extend(f),
            // (want of memory says nothing of the repository)
            Err(e) if ignore && e.status != 429 => warn("a repository is left out of the list of snapshots", &e),
            Err(e) => return Err(e),
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows.into_iter().map(|(_, row)| row).collect())
}

// ------------------------------------------------------------------ status

#[derive(Clone, Default)]
struct Sums {
    files: u64,
    bytes: u64,
    inc_files: u64,
    inc_bytes: u64,
    start: u64,
    end: u64,
    stages: [u64; 4],
}

impl Sums {
    fn add(&mut self, s: &ShardStat) {
        self.files += s.files;
        self.bytes += s.bytes;
        self.inc_files += s.inc_files;
        self.inc_bytes += s.inc_bytes;
        if s.start > 0 && (self.start == 0 || s.start < self.start) {
            self.start = s.start;
        }
        self.end = self.end.max(s.end);
        self.stages[s.stage as usize] += 1;
    }
    fn stats(&self) -> J {
        let time = self.end.saturating_sub(self.start);
        json!({
            "incremental": {"file_count": self.inc_files, "size_in_bytes": self.inc_bytes},
            "total": {"file_count": self.files, "size_in_bytes": self.bytes},
            "start_time_in_millis": self.start, "time_in_millis": time})
    }
    fn shards(&self) -> J {
        let [init, started, done, failed] = self.stages;
        json!({"initializing": init, "started": started, "finalizing": 0, "done": done, "failed": failed,
               "total": init + started + done + failed})
    }
}

fn status_of(rname: &str, snap: &J, uuid: &J, state: &str, global: &J, shards: &[ShardStat]) -> J {
    let mut all = Sums::default();
    let mut indices: BTreeMap<&str, (Sums, Map<String, J>)> = BTreeMap::new();
    for s in shards {
        all.add(s);
        let i = indices.entry(&s.index).or_default();
        i.0.add(s);
        let mut one = Sums::default();
        one.add(s);
        i.1.insert(
            s.shard.to_string(),
            json!({"stage": s.stage.name(), "stats": one.stats()}),
        );
    }
    let indices: Map<String, J> = indices
        .into_iter()
        .map(|(n, (s, shards))| {
            (
                n.to_string(),
                json!({"shards_stats": s.shards(), "stats": s.stats(), "shards": shards}),
            )
        })
        .collect();
    json!({"snapshot": snap, "repository": rname, "uuid": uuid, "state": state, "include_global_state": global,
           "shards_stats": all.shards(), "stats": all.stats(), "indices": indices})
}

/// The counters of a snapshot from its description.
fn stats_of_doc(srv: &Server, doc: &Doc) -> EsResult<Vec<ShardStat>> {
    let v = &doc.head;
    let mut out = Vec::new();
    // (how far another node is with one is not known here, but what it is about is)
    if in_progress(v) {
        let cat = srv.cat();
        let names = v["indices"].as_array().into_iter().flatten().filter_map(|i| i.as_str());
        for i in names.filter_map(|n| cat.indices.get(n)) {
            out.extend((0..i.shard_count()).map(|shard| ShardStat {
                index: i.name.clone(),
                shard,
                stage: Stage::Started,
                files: 0,
                bytes: 0,
                inc_files: 0,
                inc_bytes: 0,
                start: v["start_time_in_millis"].as_u64().unwrap_or(0),
                end: 0,
            }));
        }
        return Ok(out);
    }
    for (name, i) in doc.indices() {
        let shards = Doc::shards(i).ok_or_else(|| unread(v, name))?;
        for (sh, s) in shards.iter().enumerate() {
            let (files, bytes) = s.size();
            out.push(ShardStat {
                index: name.into(),
                shard: sh as u32,
                stage: if s.failed { Stage::Failed } else { Stage::Done },
                files,
                bytes,
                inc_files: s.stats.inc_files.unwrap_or(files),
                inc_bytes: s.stats.inc_bytes.unwrap_or(bytes),
                start: (s.stats.start).unwrap_or(v["start_time_in_millis"].as_u64().unwrap_or(0)),
                end: (s.stats.end).unwrap_or(v["end_time_in_millis"].as_u64().unwrap_or(0)),
            });
        }
    }
    Ok(out)
}

fn status(srv: &Server, req: &Request, rexpr: Option<&str>, snaps: Option<&str>) -> EsResult<Response> {
    let ignore = param_bool(req, "ignore_unavailable", false)?;
    let running: Vec<Arc<Running>> = locked(&srv.snaps.running).clone();
    let live = |r: &str, name: &str| {
        running.iter().find(|x| x.repo == r && x.snap == name).map(|x| {
            let shards = locked(&x.shards).clone();
            status_of(r, &json!(x.snap), &json!(x.uuid), "STARTED", &json!(x.global), &shards)
        })
    };
    let mut out = Vec::new();
    for r in match_repos(srv, rexpr.unwrap_or("_all"))? {
        let of_doc = |doc: Doc| {
            let v = &doc.head;
            let name = v["snapshot"].as_str().unwrap_or("").to_string();
            // (one that is written to its end is no longer running)
            let live = live(&r, &name).filter(|_| in_progress(v));
            live.map(Ok).unwrap_or_else(|| {
                let state = match v["state"].as_str().unwrap_or("") {
                    "IN_PROGRESS" => "STARTED",
                    "PARTIAL" => "SUCCESS",
                    s => s,
                };
                Ok(status_of(
                    &r,
                    &v["snapshot"],
                    &v["uuid"],
                    state,
                    &v["include_global_state"],
                    &stats_of_doc(srv, &doc)?,
                ))
            })
        };
        let all = |found: Vec<EsResult<J>>| found.into_iter().collect::<EsResult<Vec<J>>>();
        match snaps {
            Some(s) => {
                let (st, _) = open(srv, &r)?;
                out.extend(all(find(&*st, &r, s, ignore, of_doc)?)?);
            }
            // without names: the running ones. Those of this server are known; the repository is asked only when
            // it is named, or other nodes may be making some
            None if rexpr.is_none() && srv.node.get().is_none() => {
                out.extend(running.iter().filter(|x| x.repo == r).filter_map(|x| live(&r, &x.snap)))
            }
            // (without its name only what is known to run in it: a repository may hold thousands of others)
            None if rexpr.is_none() => {
                out.extend(running.iter().filter(|x| x.repo == r).filter_map(|x| live(&r, &x.snap)));
                let others = running_elsewhere(srv);
                let of = others.iter().filter(|x| x["repository"] == r.as_str());
                let names: Vec<&str> = of.filter_map(|x| x["snapshot"].as_str()).collect();
                if !names.is_empty() {
                    let (st, _) = open(srv, &r)?;
                    out.extend(all(find(&*st, &r, &names.join(","), true, of_doc)?)?);
                }
            }
            None => {
                let (st, _) = open(srv, &r)?;
                out.extend(all(find(&*st, &r, "_current", true, of_doc)?)?);
            }
        }
    }
    ok(json!({ "snapshots": out }))
}

// ------------------------------------------------------------------ delete

/// Whether nobody needs what a deletion waits for.
fn is_over(srv: &Server) -> bool {
    closing(srv) || rdb_common::holders::is_over()
}

/// Waits until a snapshot of this server has ended; `false` — not within the time, or not while `over` was false.
fn wait_end(run: &Running, limit: Duration, over: &dyn Fn() -> bool) -> bool {
    let end = Instant::now() + limit;
    let mut g = locked(&run.done.0);
    while !*g {
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() || over() {
            return false;
        }
        let wait = left.min(Duration::from_millis(200));
        g = (run.done.1.wait_timeout(g, wait)).unwrap_or_else(|p| p.into_inner()).0;
    }
    true
}

/// The snapshots of the repository that are read by a restore now, on this node or another of the cluster. (It may be known
/// by another name as well.)
fn being_restored(srv: &Server, rname: &str, st: &Store) -> EsResult<HashSet<String>> {
    let uuid = repo::repo_uuid(&**st).ok().flatten();
    let of = |name: &str, id: Option<&str>| name == rname || id.is_some() && id == uuid.as_deref();
    let here = |r: &&crate::snaprestore::Restoring| of(&r.repo, r.repo_uuid.as_deref());
    let mut all: HashSet<String> = locked(&srv.snaps.restores)
        .iter()
        .filter(here)
        .map(|r| r.snap.clone())
        .collect();
    if let Some(n) = srv.node.get() {
        all.extend(crate::snaprestore::restored_elsewhere(n, &of)?);
    }
    Ok(all)
}

/// Snapshots that are being restored cannot be deleted.
fn not_restored(srv: &Server, rname: &str, st: &Store, snaps: &[&str]) -> EsResult<HashSet<String>> {
    let busy = being_restored(srv, rname, st)?;
    match snaps.iter().find(|s| busy.contains(**s)) {
        Some(s) => {
            let why = "cannot delete snapshot during a restore in progress";
            Err(concurrent(rname, s, why))
        }
        None => Ok(HashSet::new()),
    }
}

fn delete(srv: &Server, req: &Request, rname: &str, expr: &str) -> EsResult<Response> {
    let wait = param_bool(req, "wait_for_completion", true)?;
    let (st, def) = open(srv, rname)?;
    let pats: Vec<&str> = expr.split(',').map(str::trim).filter(|p| !p.is_empty()).collect();
    // (names from the keys, not from the contents: a description that cannot be read can still be deleted)
    let have: Vec<String> = st
        .list_replaced("snap-")?
        .iter()
        .filter_map(|n| Some(n.strip_prefix("snap-")?.strip_suffix(".json")?.to_string()))
        .collect();
    let mut names: Vec<String> = Vec::new();
    let mut known: HashSet<&String> = HashSet::new();
    for p in &pats {
        let hits: Vec<&String> = have.iter().filter(|n| util::named(p, n)).collect();
        if hits.is_empty() && !p.contains('*') {
            return Err(snap_missing(rname, p));
        }
        for h in hits {
            if known.insert(h) {
                names.push(h.clone());
            }
        }
    }
    if !names.is_empty() {
        check_writable(rname, &def)?;
    }
    // (before one that is being made is aborted)
    if !names.is_empty() {
        let all: Vec<&str> = names.iter().map(String::as_str).collect();
        not_restored(srv, rname, &st, &all)?;
    }
    // snapshots being made are aborted first
    let mut finished = Vec::new();
    let mut busy: Vec<Arc<Running>> = Vec::new();
    for n in &names {
        let mine = locked(&srv.snaps.running)
            .iter()
            .find(|r| r.repo == rname && r.snap == *n)
            .cloned();
        if let Some(r) = mine {
            r.abort.store(true, Ordering::SeqCst);
            busy.push(r);
            continue;
        }
        match repo::read_doc(&*st, n)? {
            Some(Ok(Doc { head: v, .. })) => {
                if in_progress(&v) && !is_stale(&v) {
                    abort_elsewhere(&|| is_over(srv), &st, rname, n, &v)?;
                }
                finished.push((n.clone(), v["uuid"].as_str().map(String::from)));
            }
            Some(Err(_)) => finished.push((n.clone(), None)),
            None => {}
        }
    }
    let rname2 = rname.to_string();
    let mut job = move |srv: &Server| -> EsResult<()> {
        for r in &busy {
            if !wait_end(r, Duration::from_secs(600), &|| is_over(srv)) {
                return Err(concurrent(&rname2, &r.snap, "the snapshot being aborted does not end"));
            }
            // (it was finished before it saw the abort)
            if matches!(repo::read_doc(&*st, &r.snap)?, Some(Ok(v)) if v.head["uuid"] == r.uuid.as_str()) {
                finished.push((r.snap.clone(), Some(r.uuid.clone())));
            }
        }
        if finished.is_empty() {
            return Ok(());
        }
        let stays = |s: &[&str]| not_restored(srv, &rname2, &st, s);
        let c = repo::delete_snapshots(&st, &rname2, &finished, &identity(srv), &stays)?;
        if c.skipped {
            locked(&srv.snaps.uncollected).insert(rname2.clone());
        }
        Ok(())
    };
    if wait {
        job(srv)?;
        crate::memgov::commit();
    } else {
        in_background(srv, move |srv| {
            if let Err(e) = crate::memgov::job(|| job(srv)) {
                warn("deleting snapshots failed", &e);
            }
        })?;
    }
    ok(json!({"acknowledged": true}))
}

/// Asks the server that makes a snapshot to abort it, and waits until it did. The maker removes the request, unless
/// it ended before the request was written: then it is removed here.
fn abort_elsewhere(over: &dyn Fn() -> bool, st: &Store, rname: &str, snap: &str, v: &J) -> EsResult<()> {
    crate::memgov::step(|| abort_and_wait(over, st, rname, snap, v))
}

fn abort_and_wait(over: &dyn Fn() -> bool, st: &Store, rname: &str, snap: &str, v: &J) -> EsResult<()> {
    let uuid = v["uuid"].as_str().unwrap_or("");
    let key = format!("abort-{uuid}");
    if uuid.is_empty() || objstore::validate_name(&key).is_err() {
        return Err(concurrent(
            rname,
            snap,
            "cannot delete a snapshot that is being created",
        ));
    }
    st.put(
        &key,
        json!({"heartbeat_ms": util::now_ms() as u64}).to_string().as_bytes(),
    )?;
    let end = Instant::now() + repo::HEARTBEAT * 6;
    while Instant::now() < end && !over() {
        std::thread::sleep(repo::HEARTBEAT / 10);
        match repo::read_doc(&**st, snap)? {
            Some(Ok(v)) if in_progress(&v.head) && v.head["uuid"] == uuid => {}
            _ => return st.delete(&key),
        }
    }
    Err(concurrent(
        rname,
        snap,
        "the server that is making the snapshot did not abort it",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_makes_so_many_snapshots_at_once() {
        use crate::snaptests::{bulk, fs, server, Dir, Reg};
        let (dir, at) = (Dir::new("many"), Dir::new("many-repo"));
        let s = server(&dir.0);
        bulk(&s, "a", 0..3, "x");
        let reg = Reg::new(fs(&at.0));
        crate::snaptests::good(&s, "PUT", "/_snapshot/r", reg.def());
        let one = |n: usize| {
            Arc::new(Running {
                repo: "q".into(),
                snap: n.to_string(),
                uuid: n.to_string(),
                start: 0,
                partial: true,
                global: false,
                indices: vec![],
                abort: AtomicBool::new(false),
                ending: AtomicBool::new(false),
                shards: Mutex::default(),
                done: Default::default(),
            })
        };
        *locked(&s.snaps.running) = (0..MOST_RUNNING).map(one).collect();
        let (status, v) = s.call("PUT", "/_snapshot/r/s", vec![], &J::Null);
        assert_eq!(
            (status, v["error"]["type"].as_str()),
            (503, Some("concurrent_snapshot_execution_exception")),
            "{v}"
        );
        locked(&s.snaps.running).clear();
        let wait = vec![("wait_for_completion".to_string(), "true".to_string())];
        assert_eq!(s.call("PUT", "/_snapshot/r/s", wait, &J::Null).0, 200);
    }

    /// Pins that could not be written for a while may have been collected with what they name.
    #[test]
    fn pins_that_were_not_refreshed_end_the_snapshot() {
        let (dir, _) = (crate::snaptests::Dir::new("pins"), ());
        let pins = Pins::new(crate::snaptests::fs(&dir.0)).unwrap();
        pins.check().unwrap();
        pins.lost.store(true, Ordering::SeqCst);
        assert_eq!(pins.check().unwrap_err().status, 503);
        let all = [("x/pin/1".to_string(), Arc::new(Manifest::default()))];
        assert!(refresh(&*pins.st, &all));
        // (a name that is a directory cannot be written)
        std::fs::create_dir_all(dir.0.join("y/pin/2/z")).unwrap();
        let all = [("y/pin/2".to_string(), Arc::new(Manifest::default()))];
        assert!(!refresh(&*pins.st, &all));
    }

    /// A snapshot is registered until a moment after its description is written: whoever read that it is done deletes its
    /// indices, and its repository.
    #[test]
    fn a_snapshot_that_is_written_to_its_end_holds_nothing() {
        use crate::snaptests::{bulk, fs, good, Reg};
        let (dir, at) = (
            crate::snaptests::Dir::new("ended"),
            crate::snaptests::Dir::new("ended-repo"),
        );
        let s = crate::snaptests::server(&dir.0);
        let reg = Reg::new(fs(&at.0));
        good(&s, "PUT", "/_snapshot/r", reg.def());
        bulk(&s, "a", 0..10, "one");
        let made = good(
            &s,
            "PUT",
            "/_snapshot/r/one?wait_for_completion=true",
            json!({"indices": "a"}),
        );
        let index = s.cat().indices["a"].clone();
        let run = |uuid: &str, ending: bool| {
            let run = Running {
                repo: "r".into(),
                snap: "one".into(),
                uuid: uuid.into(),
                start: 0,
                partial: false,
                global: false,
                indices: vec![("a".into(), index.uuid.clone())],
                abort: AtomicBool::new(false),
                ending: AtomicBool::new(ending),
                shards: Mutex::default(),
                done: Default::default(),
            };
            *locked(&s.snaps.running) = vec![Arc::new(run)];
            let list = [index.clone()];
            (check_not_in_snapshot(&s, &list).is_ok(), check_unused(&s, "r").is_ok())
        };
        let uuid = made["snapshot"]["uuid"].as_str().unwrap();
        assert_eq!(run(uuid, true), (true, true));
        // (one that copies still, and one whose description is not there yet: what is there is of another)
        assert_eq!(run(uuid, false), (false, false));
        assert_eq!(run("another", true), (false, false));
    }

    #[test]
    fn a_size_of_a_repository_has_a_unit() {
        for (text, new, stored) in [
            ("40mb", Some(40 << 20), Some(40 << 20)),
            ("0", Some(0), Some(0)),
            ("1000", None, Some(1000)),
            ("40 cows", None, None),
        ] {
            assert_eq!((size(text), stored_size(text)), (new, stored), "{text}");
        }
    }

    /// A store in which a step of the maker and a step of whoever aborts it meet in a chosen order.
    struct Meeting {
        inner: Store,
        maker: Mutex<Option<Claim>>,
        /// written just before the marker is deleted
        request: Option<String>,
    }

    impl ObjectStore for Meeting {
        fn put(&self, n: &str, d: &[u8]) -> EsResult<()> {
            if n.starts_with("abort-") {
                // the maker ends between the look at its marker and the request
                drop(locked(&self.maker).take());
            }
            self.inner.put(n, d)
        }
        fn get(&self, n: &str) -> EsResult<Option<Vec<u8>>> {
            self.inner.get(n)
        }
        fn list(&self, p: &str) -> EsResult<Vec<String>> {
            self.inner.list(p)
        }
        fn delete(&self, n: &str) -> EsResult<()> {
            if let Some(r) = self.request.as_ref().filter(|_| n.starts_with("snap-")) {
                self.inner.put(r, b"{}")?;
            }
            self.inner.delete(n)
        }
        fn describe(&self) -> String {
            String::new()
        }
        fn put_if_absent(&self, n: &str, d: &[u8]) -> EsResult<bool> {
            self.inner.put_if_absent(n, d)
        }
        fn head(&self, n: &str) -> EsResult<Option<u64>> {
            self.inner.head(n)
        }
    }

    #[test]
    fn a_request_to_abort_never_outlives_the_snapshot() {
        let d = std::env::temp_dir().join(format!("snap-{}", util::new_id()));
        let inner: Store = Arc::new(objstore::FsStore::new(&d).unwrap());
        let v = json!({"state": "IN_PROGRESS", "uuid": util::uuid()});
        let claim = |st: &Store| {
            Claim::acquire(st, "snap-s.json", v.clone(), &Identity::default(), true)
                .unwrap()
                .unwrap()
        };
        let request = format!("abort-{}", v["uuid"].as_str().unwrap());

        // the maker is gone when the request is written
        let st: Store = Arc::new(Meeting {
            inner: inner.clone(),
            maker: Mutex::new(Some(claim(&inner))),
            request: None,
        });
        abort_elsewhere(&|| false, &st, "r", "s", &v).unwrap();
        assert_eq!(inner.list("").unwrap(), Vec::<String>::new());

        // the request is written while the maker ends, and its writer does not come back
        let st: Store = Arc::new(Meeting {
            inner: inner.clone(),
            maker: Mutex::new(None),
            request: Some(request),
        });
        drop(claim(&st));
        assert_eq!(inner.list("").unwrap(), Vec::<String>::new());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn snapshot_names_follow_es_rules() {
        for bad in ["", "A", "a b", "a,b", "a#b", "_a", "a/b", "..", "a\\b", "a*"] {
            let e = valid_snapshot_name("r", bad).unwrap_err();
            assert_eq!(e.typ, "invalid_snapshot_name_exception", "{bad:?}");
        }
        valid_snapshot_name("r", "nightly-2026.12.01").unwrap();
    }

    #[test]
    fn segment_names_in_a_repository() {
        assert_eq!(seg_rest("u~s/3/seg-9"), "3/seg-9");
        assert_eq!(seg_origin("u~s/3/seg-9"), "u");
        assert_eq!(seg_origin("u/3/seg-9"), "u");
        validate_seg_file("u~s/3/seg-9", "seg").unwrap();
    }

    #[test]
    fn the_limiter_keeps_the_rate() {
        let l = Limiter {
            rate: AtomicU64::new(1 << 20),
            next: Mutex::new(Instant::now()),
        };
        let t = Instant::now();
        for _ in 0..4 {
            l.take(64 << 10, &|| false);
        }
        // the first goes at once, the next three wait for 1/16 s each
        assert!(t.elapsed() >= Duration::from_millis(180), "{:?}", t.elapsed());
    }

    #[test]
    fn credentials_are_refused_in_repository_settings() {
        for s in [
            json!({"bucket": "b", "access_key": "AKIA-TEST"}),
            json!({"bucket": "b", "secret_key": "AKIA-TEST"}),
            json!({"bucket": "b", "client": {"default": {"secret_key": "AKIA-TEST"}}}),
            json!({"bucket": "b", "s3.client.default.session_token": "AKIA-TEST"}),
        ] {
            let e = parse_repo("r", &json!({"type": "s3", "settings": s})).unwrap_err();
            assert_eq!(e.status, 400);
            assert!(
                e.reason.contains("must not be in the repository settings"),
                "{}",
                e.reason
            );
            assert!(!e.reason.contains("AKIA-TEST"));
        }
    }

    /// After a failover the store may have an older manifest than the one the shard was published with.
    #[test]
    fn a_manifest_older_than_the_published_one_is_not_pinned() {
        let d = std::env::temp_dir().join(format!("pin-{}", crate::util::new_id()));
        let st: Store = Arc::new(crate::objstore::FsStore::new(&d).unwrap());
        let name = |gen: u32| format!("idx/u/0/manifest-{:010}-{gen:016}.json", 1);
        let m = Manifest {
            next: None,
            term: Some(1),
            gen: Some(1),
            seq: 7,
            segs: Vec::new(),
            heartbeat_ms: None,
        };
        let pins = Pins::new(st.clone()).unwrap();
        assert!(pins.pin("u", 0, "s", Some(&name(1))).is_err(), "there is none");
        assert!(matches!(pins.pin("u", 0, "s", None), Ok((0, _))));
        st.put(&name(1), &serde_json::to_vec(&m).unwrap()).unwrap();
        assert!(matches!(pins.pin("u", 0, "s", Some(&name(1))), Ok((7, _))));
        assert!(pins.pin("u", 0, "s", Some(&name(2))).is_err());
        drop(pins);
        std::fs::remove_dir_all(&d).unwrap();
    }
}
