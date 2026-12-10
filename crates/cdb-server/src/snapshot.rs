//! Snapshots (ADR-0026): the `_snapshot` API as in ES. The repository is an object store (fs or gcs).
//! Segments are immutable, so a segment blob is copied into the repository once and reused
//! by later snapshots (incrementality); deleting a snapshot deletes only unreferenced blobs.
//! `max_snapshots` in the repository settings — keep the last N.
//!
//! Repository concurrency protocol (works across coordinators, needs only create-if-absent from the store):
//! * a snapshot name is claimed by creating `snap-<name>.json` in state `IN_PROGRESS` with `put_if_absent`
//!   — two creations of the same name cannot both succeed; the file is replaced by the final document at the end;
//! * blob garbage collection runs under `gc.lock` (also `put_if_absent`);
//! * a creator writes its marker and *then* checks the lock; the collector takes the lock and *then* reads the
//!   snapshot files — whatever the interleaving, at least one of them sees the other and backs off, so a blob
//!   that an in-progress snapshot is about to reference is never collected;
//! * markers and the lock carry a heartbeat; holders refresh it, a crashed holder's file becomes stale and is replaced;
//! * the collector fails closed: an unreadable or in-progress snapshot file means "no blob is deleted".
use crate::cluster::{IndexMeta, Node, Routing};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{AliasMeta, SegFile};
use crate::objstore::{self, ObjectStore};
use crate::util;
use serde_json::{json, Value as J};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Holders of a marker / the gc lock refresh the heartbeat this often…
const HEARTBEAT: Duration = Duration::from_secs(60);
/// …and a file whose heartbeat is older than this belongs to a crashed holder.
const STALE_MS: u64 = 15 * 60 * 1000;
/// How long a snapshot creation waits for a running blob collection to finish.
const GC_WAIT: Duration = Duration::from_secs(30);
const GC_LOCK: &str = "gc.lock";
/// Bounds for metadata read from a repository (it is external data and may be corrupt or forged).
const MAX_SHARDS: u32 = 1024;
const MAX_REPLICAS: u32 = 64;
const MAX_SEGS_PER_SHARD: usize = 100_000;
const MAX_FILES_PER_SEG: usize = 4096;

fn ok(v: J) -> EsResult<Response> {
    Ok(Response::json(200, serde_json::to_vec(&v).unwrap_or_default()))
}

fn repo_missing(r: &str) -> EsError {
    let mut e = EsError::new(404, "repository_missing_exception", format!("[{r}] missing"));
    e.extra = vec![];
    e
}

fn snap_missing(r: &str, s: &str) -> EsError {
    EsError::new(404, "snapshot_missing_exception", format!("[{r}:{s}] is missing"))
}

fn concurrent(r: &str, s: &str, why: &str) -> EsError {
    EsError::new(
        503,
        "concurrent_snapshot_execution_exception",
        format!("[{r}:{s}] {why}"),
    )
}

fn restore_err(msg: impl Into<String>) -> EsError {
    EsError::new(500, "snapshot_restore_exception", msg)
}

fn snap_key(snap: &str) -> String {
    format!("snap-{snap}.json")
}

/// Snapshot name rules of Elasticsearch; they also keep the name a single safe path component.
fn valid_snapshot_name(repo: &str, snap: &str) -> EsResult<()> {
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
        "must not contain the following characters [\\, /, *, ?, \", <, >, |]"
    } else {
        return Ok(());
    };
    Err(EsError::new(
        400,
        "invalid_snapshot_name_exception",
        format!("[{repo}:{snap}] Invalid snapshot name [{snap}], {why}"),
    ))
}

fn valid_repo_name(repo: &str) -> EsResult<()> {
    let bad = repo.is_empty()
        || repo.len() > 255
        || repo.starts_with('_')
        || repo
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || ",#\\/*?\"<>|".contains(c));
    if bad {
        return Err(EsError::new(
            400,
            "repository_exception",
            format!("[{repo}] Invalid repository name"),
        ));
    }
    Ok(())
}

/// Repository storage from its settings; the repository policy (`path.repo`, allowed GCS endpoints) is enforced here.
fn repo_store(n: &Node, repo: &str) -> EsResult<(Arc<dyn ObjectStore>, J)> {
    let s = n.sm.get();
    let r = s.repos.get(repo).cloned().ok_or_else(|| repo_missing(repo))?;
    let st = objstore::open_repo(r["type"].as_str().unwrap_or(""), &r["settings"]).map_err(|mut e| {
        e.reason = format!("[{repo}] {}", e.reason);
        e
    })?;
    Ok((st, r))
}

pub fn route(n: &Arc<Node>, req: &Request, parts: &[&str]) -> Option<EsResult<Response>> {
    let m = req.method.as_str();
    let b: J = serde_json::from_slice(&req.body).unwrap_or(J::Null);
    Some(match (m, parts) {
        ("PUT" | "POST", ["_snapshot", repo]) => put_repo(n, repo, &b),
        ("GET", ["_snapshot"]) | ("GET", ["_snapshot", "_all"]) => get_repos(n, None),
        ("GET", ["_snapshot", repo]) => get_repos(n, Some(repo)),
        ("DELETE", ["_snapshot", repo]) => n
            .propose_sync(json!({"op": "repo_delete", "name": repo}))
            .and_then(|_| ok(json!({"acknowledged": true}))),
        ("PUT" | "POST", ["_snapshot", repo, snap]) => create(n, repo, snap, &b),
        ("GET", ["_snapshot", repo, snap]) => list(n, repo, snap),
        ("DELETE", ["_snapshot", repo, snap]) => delete(n, repo, snap),
        ("POST", ["_snapshot", repo, snap, "_restore"]) => restore(n, repo, snap, &b),
        _ => return None,
    })
}

fn put_repo(n: &Node, repo: &str, b: &J) -> EsResult<Response> {
    valid_repo_name(repo)?;
    // the definition is validated against the policy before it gets into the cluster state
    objstore::validate_repo(b["type"].as_str().unwrap_or(""), &b["settings"]).map_err(|mut e| {
        e.reason = format!("[{repo}] {}", e.reason);
        e
    })?;
    n.propose_sync(json!({"op": "repo_put", "name": repo, "body": b}))?;
    // availability check, like verify in ES
    let (st, _) = repo_store(n, repo)?;
    st.put("tests-verify", b"ok").map_err(|e| {
        EsError::new(
            500,
            "repository_verification_exception",
            format!("[{repo}] {}", e.reason),
        )
    })?;
    ok(json!({"acknowledged": true}))
}

fn get_repos(n: &Node, only: Option<&&str>) -> EsResult<Response> {
    let s = n.sm.get();
    let mut out = serde_json::Map::new();
    for (k, v) in &s.repos {
        if only.is_some_and(|o| !o.split(',').any(|p| util::wildcard(p, k))) {
            continue;
        }
        out.insert(k.clone(), v.clone());
    }
    if out.is_empty() {
        if let Some(o) = only {
            return Err(repo_missing(o));
        }
    }
    ok(J::Object(out))
}

fn blob_name(base: &str, ext: &str) -> String {
    format!("blobs/{}.{ext}", base.replace('/', "_"))
}

/// Segment file names as they appear in manifests and snapshot payloads. They end up in object names of
/// both the repository and the node's store, so they are validated wherever such metadata is read.
pub fn validate_seg_file(base: &str, ext: &str) -> EsResult<()> {
    if ext.is_empty() || ext.len() > 16 || !ext.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(EsError::illegal(format!(
            "invalid segment file suffix [{}]",
            ext.escape_debug()
        )));
    }
    objstore::validate_name(&format!("idx/{base}.{ext}"))
}

fn heartbeat_of(v: &J) -> u64 {
    v["heartbeat_ms"]
        .as_u64()
        .or_else(|| v["start_time_in_millis"].as_u64())
        .unwrap_or(0)
}

fn is_stale(v: &J) -> bool {
    (util::now_ms() as u64).saturating_sub(heartbeat_of(v)) > STALE_MS
}

fn in_progress(v: &J) -> bool {
    v["state"].as_str() == Some("IN_PROGRESS")
}

/// A repository file this holder owns while it works (a snapshot marker or the gc lock): the heartbeat is
/// refreshed from the work loop, the file is removed on drop unless ownership was handed over with `keep`.
struct Held<'a> {
    st: &'a dyn ObjectStore,
    key: String,
    doc: J,
    last: Instant,
    keep: bool,
}

impl<'a> Held<'a> {
    /// Claims `key` with create-if-absent. A stale file of a crashed holder is replaced; a live one → None.
    fn acquire(st: &'a dyn ObjectStore, key: &str, mut doc: J) -> EsResult<Option<Self>> {
        doc["heartbeat_ms"] = json!(util::now_ms() as u64);
        for _ in 0..2 {
            if st.put_if_absent(key, doc.to_string().as_bytes())? {
                return Ok(Some(Held {
                    st,
                    key: key.to_string(),
                    doc,
                    last: Instant::now(),
                    keep: false,
                }));
            }
            let stale = match st.get(key)? {
                // an unparseable file here is a torn write of a holder that died
                Some(b) => serde_json::from_slice::<J>(&b).map_or(true, |v| in_progress(&v) && is_stale(&v)),
                None => true,
            };
            if !stale {
                return Ok(None);
            }
            st.delete(key)?;
        }
        Ok(None)
    }

    fn beat(&mut self) {
        if self.last.elapsed() >= HEARTBEAT {
            self.doc["heartbeat_ms"] = json!(util::now_ms() as u64);
            // best effort: a missed beat only matters after STALE_MS of consecutive failures
            let _ = self.st.put(&self.key, self.doc.to_string().as_bytes());
            self.last = Instant::now();
        }
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        if !self.keep {
            let _ = self.st.delete(&self.key);
        }
    }
}

/// Snapshot documents of the repository, oldest first. Unreadable files are skipped (listing must keep working).
fn read_snaps(st: &dyn ObjectStore) -> EsResult<Vec<J>> {
    let mut out = Vec::new();
    for name in st.list("snap-")? {
        if let Some(b) = st.get(&name)? {
            match serde_json::from_slice::<J>(&b) {
                Ok(v) => out.push(v),
                Err(e) => {
                    cdb_common::log!(cdb_common::log::Module::Core, cdb_common::log::Level::Warn, "unreadable snapshot file"; file = name.as_str(), error = e.to_string().as_str())
                }
            }
        }
    }
    out.sort_by_key(|v| v["start_time_in_millis"].as_u64().unwrap_or(0));
    Ok(out)
}

/// Blobs referenced by a snapshot document; None — the document is not a well-formed finished snapshot.
fn referenced(v: &J, used: &mut HashSet<String>) -> Option<()> {
    if v["state"].as_str().is_some_and(|s| s != "SUCCESS") {
        return None;
    }
    for idx in v["payload"].as_object()?.values() {
        for sh in idx["shards"].as_array()? {
            for f in sh["segs"].as_array()? {
                let base = f["base"].as_str()?;
                for x in f["files"].as_array()? {
                    used.insert(blob_name(base, x[0].as_str()?));
                }
            }
        }
    }
    Some(())
}

/// Waits (bounded) until no live blob collection holds the repository; a stale lock is removed.
fn wait_no_gc(st: &dyn ObjectStore, hb: &mut Held, repo: &str, snap: &str) -> EsResult<()> {
    let end = Instant::now() + GC_WAIT;
    loop {
        match st.get(GC_LOCK)? {
            None => return Ok(()),
            Some(b) => {
                if serde_json::from_slice::<J>(&b).map_or(true, |v| is_stale(&v)) {
                    st.delete(GC_LOCK)?;
                    return Ok(());
                }
            }
        }
        if Instant::now() >= end {
            return Err(concurrent(
                repo,
                snap,
                "cannot snapshot while a snapshot deletion is in-progress",
            ));
        }
        hb.beat();
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn create(n: &Node, repo: &str, snap: &str, b: &J) -> EsResult<Response> {
    valid_snapshot_name(repo, snap)?;
    let (st, r) = repo_store(n, repo)?;
    let st: &dyn ObjectStore = &*st;
    let start = util::now_ms() as u64;
    let uuid = util::uuid();
    let include_global_state = b["include_global_state"].as_bool().unwrap_or(true);
    // claim the name: from here on nobody else can create or collect around this snapshot
    let marker = json!({
        "snapshot": snap, "uuid": uuid, "repository": repo, "version_id": 9_050_799, "version": "9.5.7",
        "indices": [], "data_streams": [], "include_global_state": include_global_state,
        "state": "IN_PROGRESS", "start_time_in_millis": start,
        "failures": [], "shards": {"total": 0, "failed": 0, "successful": 0}
    });
    let Some(mut hb) = Held::acquire(st, &snap_key(snap), marker)? else {
        return Err(EsError::new(
            400,
            "invalid_snapshot_name_exception",
            format!("[{repo}:{snap}] Invalid snapshot name [{snap}], snapshot with the same name already exists"),
        ));
    };
    wait_no_gc(st, &mut hb, repo, snap)?;
    let expr = match &b["indices"] {
        J::String(s) => s.clone(),
        J::Array(a) => a.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(","),
        _ => "_all".into(),
    };
    let list = n.server.cat().resolve(&expr, true)?;
    // first publish the current state of all primary copies
    let names: Vec<String> = list.iter().map(|i| i.name.clone()).collect();
    if !names.is_empty() {
        let fake = Request {
            method: "POST".into(),
            path: format!("/{}/_refresh", names.join(",")),
            query: vec![],
            headers: vec![],
            body: vec![],
        };
        n.server.handle_checked(&fake)?;
    }
    let s = n.sm.get();
    let (mut copied, mut reused, mut bytes) = (0u64, 0u64, 0u64);
    let mut indices = BTreeMap::new();
    for name in &names {
        let Some(im) = s.indices.get(name) else { continue };
        let mut shards = Vec::new();
        for sh in 0..im.shards {
            let man = latest_manifest(&*n.store, &im.uuid, sh)?.unwrap_or(json!({"seq": 0, "segs": []}));
            let segs: Vec<SegFile> = serde_json::from_value(man["segs"].clone()).map_err(|e| {
                EsError::new(
                    500,
                    "snapshot_exception",
                    format!("[{name}][{sh}] unreadable manifest: {e}"),
                )
            })?;
            for f in &segs {
                for (ext, size, crc) in &f.files {
                    validate_seg_file(&f.base, ext)?;
                    hb.beat();
                    let bn = blob_name(&f.base, ext);
                    // a blob of the right size is complete: blobs are written atomically and never modified
                    if st.head(&bn)? == Some(*size) {
                        reused += 1;
                        continue;
                    }
                    // as a stream: coordinator memory does not depend on segment size; crc is checked while copying
                    let (len, c) = objstore::copy_object(&*n.store, &format!("idx/{}.{ext}", f.base), st, &bn)?
                        .ok_or_else(|| {
                            EsError::new(500, "snapshot_exception", format!("segment blob missing: {}", f.base))
                        })?;
                    if c != *crc || len != *size {
                        let _ = st.delete(&bn);
                        return Err(EsError::new(
                            500,
                            "snapshot_exception",
                            format!("checksum mismatch: {}", f.base),
                        ));
                    }
                    copied += 1;
                    bytes += len;
                }
            }
            shards.push(json!({"seq": man["seq"].as_u64().unwrap_or(0), "segs": segs}));
        }
        let aliases: BTreeMap<String, J> = s
            .aliases
            .iter()
            .filter_map(|(a, m)| {
                m.get(name)
                    .map(|meta| (a.clone(), serde_json::to_value(meta).unwrap_or(J::Null)))
            })
            .collect();
        indices.insert(name.clone(), json!({"meta": im, "shards": shards, "aliases": aliases}));
    }
    let end = util::now_ms() as u64;
    let total_shards: usize = indices
        .values()
        .map(|v| v["shards"].as_array().map_or(0, |a| a.len()))
        .sum();
    let info = json!({
        "snapshot": snap, "uuid": uuid, "repository": repo, "version_id": 9_050_799, "version": "9.5.7",
        "indices": names, "data_streams": [], "include_global_state": include_global_state,
        "state": "SUCCESS", "start_time_in_millis": start, "end_time_in_millis": end, "duration_in_millis": end - start,
        "failures": [], "shards": {"total": total_shards, "failed": 0, "successful": total_shards},
        "stats": {"files_copied": copied, "files_reused": reused, "bytes_copied": bytes},
        "payload": indices
    });
    // the final document replaces the marker; if this write fails the marker is removed by the guard
    st.put(&snap_key(snap), info.to_string().as_bytes())?;
    hb.keep = true;
    drop(hb);
    cdb_common::log!(cdb_common::log::Module::Core, cdb_common::log::Level::Info, "snapshot created"; snapshot = snap, files_copied = copied, files_reused = reused);
    // keep the last N finished snapshots; retention trouble must not fail a snapshot that is already durable
    if let Some(max) = r["settings"]["max_snapshots"]
        .as_u64()
        .or_else(|| r["settings"]["max_snapshots"].as_str().and_then(|x| x.parse().ok()))
    {
        let done: Vec<J> = read_snaps(st)?.into_iter().filter(|v| !in_progress(v)).collect();
        for old in done.iter().take(done.len().saturating_sub(max.max(1) as usize)) {
            if let Some(name) = old["snapshot"].as_str() {
                if let Err(e) = delete_inner(st, repo, name) {
                    cdb_common::log!(cdb_common::log::Module::Core, cdb_common::log::Level::Warn, "snapshot retention failed"; snapshot = name, error = e.reason.as_str());
                }
            }
        }
    }
    ok(json!({"snapshot": public(&info)}))
}

fn latest_manifest(store: &dyn ObjectStore, uuid: &str, shard: u32) -> EsResult<Option<J>> {
    let names = store.list(&format!("idx/{uuid}/{shard}/manifest-"))?;
    match names.last() {
        Some(l) => match store.get(l)? {
            Some(b) => serde_json::from_slice(&b)
                .map(Some)
                .map_err(|e| EsError::new(500, "snapshot_exception", format!("unreadable manifest {l}: {e}"))),
            None => Ok(None),
        },
        None => Ok(None),
    }
}

fn public(v: &J) -> J {
    let mut o = v.clone();
    if let Some(m) = o.as_object_mut() {
        m.remove("payload");
        m.remove("stats");
        m.remove("heartbeat_ms");
    }
    o
}

fn list(n: &Node, repo: &str, snap: &str) -> EsResult<Response> {
    let (st, _) = repo_store(n, repo)?;
    let all = read_snaps(&*st)?;
    let pick: Vec<J> = all
        .iter()
        .filter(|v| {
            snap.split(',')
                .any(|p| p == "_all" || util::wildcard(p, v["snapshot"].as_str().unwrap_or("")))
        })
        .map(public)
        .collect();
    if pick.is_empty() && !snap.contains('*') && snap != "_all" {
        return Err(snap_missing(repo, snap));
    }
    let total = pick.len();
    ok(json!({"snapshots": pick, "total": total, "remaining": 0}))
}

/// Deletes blobs that no snapshot references. Must be called under the gc lock. Fails closed: if any
/// snapshot file cannot be read or parsed, or a snapshot is being created, nothing is deleted.
fn collect_blobs(st: &dyn ObjectStore, lock: &mut Held) -> EsResult<()> {
    let mut used = HashSet::new();
    for name in st.list("snap-")? {
        // the file may have been deleted between list and get; every other failure aborts the collection
        let Some(b) = st.get(&name)? else { continue };
        let doc = serde_json::from_slice::<J>(&b).ok();
        // the marker of a creator that crashed: it references nothing and would block collection forever
        if doc.as_ref().is_some_and(|v| in_progress(v) && is_stale(v)) {
            st.delete(&name)?;
            continue;
        }
        let complete = doc.and_then(|v| referenced(&v, &mut used));
        if complete.is_none() {
            cdb_common::log!(cdb_common::log::Module::Core, cdb_common::log::Level::Warn, "blob collection skipped: snapshot file is in progress or unreadable"; file = name.as_str());
            return Ok(());
        }
    }
    for b in st.list("blobs/")? {
        if !used.contains(&b) {
            lock.beat();
            st.delete(&b)?;
        }
    }
    Ok(())
}

fn delete_inner(st: &dyn ObjectStore, repo: &str, snap: &str) -> EsResult<()> {
    let Some(mut lock) = Held::acquire(st, GC_LOCK, json!({"state": "IN_PROGRESS", "snapshot": snap}))? else {
        return Err(concurrent(repo, snap, "another snapshot deletion is in progress"));
    };
    st.delete(&snap_key(snap))?;
    collect_blobs(st, &mut lock)
}

fn delete(n: &Node, repo: &str, snap: &str) -> EsResult<Response> {
    let (st, _) = repo_store(n, repo)?;
    if valid_snapshot_name(repo, snap).is_err() {
        return Err(snap_missing(repo, snap));
    }
    let raw = st.get(&snap_key(snap))?.ok_or_else(|| snap_missing(repo, snap))?;
    // an unreadable document may still be deleted (its blobs stay until every remaining file is readable)
    if serde_json::from_slice::<J>(&raw).is_ok_and(|v| in_progress(&v) && !is_stale(&v)) {
        return Err(concurrent(repo, snap, "cannot delete a snapshot that is being created"));
    }
    delete_inner(&*st, repo, snap)?;
    ok(json!({"acknowledged": true}))
}

/// One index of a restore, fully validated before anything is written.
struct RestoreIndex {
    target: String,
    meta: IndexMeta,
    /// per shard: (sequence number, segments)
    shards: Vec<(u64, Vec<SegFile>)>,
    aliases: Vec<(String, AliasMeta)>,
    /// restored segment base (under the new index uuid) -> segment base recorded in the snapshot
    sources: HashMap<String, String>,
}

/// Parses and validates one index of a snapshot payload. The payload is repository content — external,
/// possibly corrupt or forged — so every count is bounded and every name is checked here.
fn plan_index(target: &str, v: &J) -> EsResult<RestoreIndex> {
    let bad = |why: String| restore_err(format!("[{target}] invalid snapshot metadata: {why}"));
    crate::api::valid_index_name(target)?;
    // bounds are checked on the raw JSON first: nothing is allocated from untrusted counts
    let n_shards = v["meta"]["shards"].as_u64().unwrap_or(0);
    if n_shards == 0 || n_shards > MAX_SHARDS as u64 {
        return Err(bad(format!(
            "number of shards [{}] must be in 1..={MAX_SHARDS}",
            v["meta"]["shards"]
        )));
    }
    if v["meta"]["replicas"].as_u64().is_some_and(|r| r > MAX_REPLICAS as u64) {
        return Err(bad(format!(
            "number of replicas [{}] exceeds {MAX_REPLICAS}",
            v["meta"]["replicas"]
        )));
    }
    let raw_shards = v["shards"]
        .as_array()
        .ok_or_else(|| bad("shards is not an array".into()))?;
    if raw_shards.len() as u64 != n_shards {
        return Err(bad(format!("{} shard entries for {n_shards} shards", raw_shards.len())));
    }
    let mut meta: IndexMeta = serde_json::from_value(v["meta"].clone()).map_err(|e| bad(e.to_string()))?;
    meta.uuid = util::uuid();
    meta.routing = vec![Routing::default(); meta.shards as usize];
    if let Some(o) = meta.body.as_object_mut() {
        o.remove("aliases");
    }
    let mut shards = Vec::with_capacity(raw_shards.len());
    let mut sources = HashMap::new();
    for (sh, man) in raw_shards.iter().enumerate() {
        let seq = man["seq"]
            .as_u64()
            .ok_or_else(|| bad(format!("shard {sh}: seq is not a number")))?;
        if man["segs"].as_array().is_none_or(|a| a.len() > MAX_SEGS_PER_SHARD) {
            return Err(bad(format!("shard {sh}: segs is missing or too long")));
        }
        let mut segs: Vec<SegFile> =
            serde_json::from_value(man["segs"].clone()).map_err(|e| bad(format!("shard {sh}: {e}")))?;
        for f in &mut segs {
            if f.files.is_empty() || f.files.len() > MAX_FILES_PER_SEG {
                return Err(bad(format!(
                    "shard {sh}: segment [{}] has {} files",
                    f.base.escape_debug(),
                    f.files.len()
                )));
            }
            for (ext, _, _) in &f.files {
                validate_seg_file(&f.base, ext).map_err(|e| bad(format!("shard {sh}: {}", e.reason)))?;
            }
            // the restored index gets its own copies of every segment file, under its new uuid: objects of a
            // live index (the snapshot's source, or any other) are never shared, overwritten or deleted
            let rest = f
                .base
                .split_once('/')
                .map(|(_, r)| r.to_string())
                .unwrap_or_else(|| f.base.clone());
            let new_base = format!("{}/{rest}", meta.uuid);
            for (ext, _, _) in &f.files {
                validate_seg_file(&new_base, ext).map_err(|e| bad(format!("shard {sh}: {}", e.reason)))?;
            }
            if let Some(prev) = sources.insert(new_base.clone(), f.base.clone()) {
                if prev != f.base {
                    return Err(bad(format!("shard {sh}: segments [{prev}] and [{}] collide", f.base)));
                }
            }
            f.base = new_base;
        }
        shards.push((seq, segs));
    }
    let mut aliases = Vec::new();
    for (a, m) in v["aliases"].as_object().into_iter().flatten() {
        crate::api::valid_index_name(a).map_err(|_| bad(format!("invalid alias name [{}]", a.escape_debug())))?;
        let m = serde_json::from_value(m.clone()).map_err(|e| bad(format!("alias [{a}]: {e}")))?;
        aliases.push((a.clone(), m));
    }
    Ok(RestoreIndex {
        target: target.to_string(),
        meta,
        shards,
        aliases,
        sources,
    })
}

/// Objects and indices created by a restore so far; everything is rolled back unless `commit` is reached.
struct Staged<'a> {
    n: &'a Node,
    objects: Vec<String>,
    indices: Vec<String>,
    done: bool,
}

impl Drop for Staged<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        for t in self.indices.drain(..) {
            let _ = self.n.propose_sync(json!({"op": "delete_index", "name": t}));
        }
        for o in self.objects.drain(..) {
            let _ = self.n.store.delete(&o);
        }
    }
}

fn restore(n: &Node, repo: &str, snap: &str, b: &J) -> EsResult<Response> {
    let (st, _) = repo_store(n, repo)?;
    if valid_snapshot_name(repo, snap).is_err() {
        return Err(snap_missing(repo, snap));
    }
    let raw = st.get(&snap_key(snap))?.ok_or_else(|| snap_missing(repo, snap))?;
    let info: J = serde_json::from_slice(&raw).map_err(|e| EsError::new(500, "snapshot_exception", e.to_string()))?;
    if info["state"].as_str().is_some_and(|s| s != "SUCCESS") {
        return Err(restore_err(format!(
            "[{repo}:{snap}] unsupported snapshot state [{}]",
            info["state"].as_str().unwrap_or("")
        )));
    }
    let pats: Vec<String> = match &b["indices"] {
        J::String(s) => s.split(',').map(String::from).collect(),
        J::Array(a) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        _ => vec!["*".into()],
    };
    let rename = b["rename_pattern"].as_str().map(|p| {
        (
            p.to_string(),
            b["rename_replacement"].as_str().unwrap_or("").to_string(),
        )
    });
    let include_aliases = b["include_aliases"].as_bool().unwrap_or(true);
    let empty = serde_json::Map::new();
    let payload = info["payload"].as_object().unwrap_or(&empty);

    // ---- phase 1: validate everything; nothing is written yet
    let mut plan: Vec<RestoreIndex> = Vec::new();
    {
        let s = n.sm.get();
        let mut targets = HashSet::new();
        for (name, v) in payload {
            let inc = pats
                .iter()
                .filter(|p| !p.starts_with('-'))
                .any(|p| util::wildcard(p, name))
                && !pats
                    .iter()
                    .filter_map(|p| p.strip_prefix('-'))
                    .any(|p| util::wildcard(p, name));
            if !inc {
                continue;
            }
            let target = match &rename {
                Some((p, r)) => rename_index(name, p, r),
                None => name.clone(),
            };
            if s.indices.contains_key(&target) {
                return Err(restore_err(format!("[{repo}:{snap}/{}] cannot restore index [{target}] because an open index with same name already exists in the cluster. Either close or delete the existing index or restore the index under a different name by providing a rename pattern and replacement name", info["uuid"].as_str().unwrap_or(""))));
            }
            if s.aliases.contains_key(&target) {
                return Err(restore_err(format!(
                    "[{repo}:{snap}] cannot restore index [{target}] because an alias with the same name already exists"
                )));
            }
            if !targets.insert(target.clone()) {
                return Err(restore_err(format!(
                    "[{repo}:{snap}] indices [{name}] and another index are both renamed to [{target}]"
                )));
            }
            plan.push(plan_index(&target, v)?);
        }
        if include_aliases {
            for a in plan.iter().flat_map(|p| p.aliases.iter().map(|(a, _)| a)) {
                if s.indices.contains_key(a) || targets.contains(a) {
                    return Err(restore_err(format!(
                        "[{repo}:{snap}] cannot restore alias [{a}] because an index with the same name exists"
                    )));
                }
            }
        }
    }
    // every blob must be present in the repository with the recorded size before the first byte is copied
    let mut files: HashMap<String, (String, u64, u32)> = HashMap::new();
    for p in &plan {
        for f in p.shards.iter().flat_map(|(_, segs)| segs) {
            let src = p.sources.get(&f.base).unwrap_or(&f.base);
            for (ext, size, crc) in &f.files {
                let blob = blob_name(src, ext);
                let prev = files.insert(format!("idx/{}.{ext}", f.base), (blob.clone(), *size, *crc));
                if prev.is_some_and(|p| p != (blob.clone(), *size, *crc)) {
                    return Err(restore_err(format!(
                        "[{repo}:{snap}] conflicting metadata for blob {blob}"
                    )));
                }
            }
        }
    }
    for (blob, size, _) in files.values() {
        match st.head(blob)? {
            Some(have) if have == *size => {}
            Some(have) => {
                return Err(restore_err(format!(
                    "[{repo}:{snap}] blob {blob} has {have} bytes, the snapshot recorded {size}"
                )))
            }
            None => return Err(restore_err(format!("[{repo}:{snap}] missing blob {blob}"))),
        }
    }

    // ---- phase 2: stage segment files and manifests; an index becomes visible only in phase 3
    let mut staged = Staged {
        n,
        objects: Vec::new(),
        indices: Vec::new(),
        done: false,
    };
    for (dst, (blob, size, crc)) in &files {
        // every dst lives under a fresh index uuid, so nothing there belongs to another index
        staged.objects.push(dst.clone());
        let (len, c) = objstore::copy_object(&*st, blob, &*n.store, dst)?
            .ok_or_else(|| restore_err(format!("[{repo}:{snap}] missing blob {blob}")))?;
        if c != *crc || len != *size {
            return Err(restore_err(format!(
                "[{repo}:{snap}] checksum mismatch for blob {blob}"
            )));
        }
    }
    for p in &plan {
        for (sh, (seq, segs)) in p.shards.iter().enumerate() {
            let manifest = json!({"term": 0, "gen": 0, "seq": seq, "segs": segs});
            let name = format!("idx/{}/{sh}/manifest-{:010}-{:016}.json", p.meta.uuid, 0, 0);
            staged.objects.push(name.clone());
            n.store.put(&name, manifest.to_string().as_bytes())?;
        }
    }

    // ---- phase 3: publish; a failure rolls back the indices created so far and all staged objects
    for p in &plan {
        staged.indices.push(p.target.clone());
        n.propose_sync(json!({"op": "create_index", "name": p.target, "meta": p.meta}))?;
    }
    if include_aliases && plan.iter().any(|p| !p.aliases.is_empty()) {
        let mut s = n.sm.get().aliases.clone();
        for p in &plan {
            for (a, m) in &p.aliases {
                s.entry(a.clone()).or_default().insert(p.target.clone(), m.clone());
            }
        }
        n.propose_sync(json!({"op": "set_aliases", "aliases": s}))?;
    }
    staged.done = true;
    let restored: Vec<String> = plan.iter().map(|p| p.target.clone()).collect();
    // wait_for_completion: wait for the primary copies to start
    if b.get("wait_for_completion").and_then(|x| x.as_bool()).unwrap_or(true) {
        let end = Instant::now() + Duration::from_secs(600);
        while Instant::now() < end {
            let s = n.sm.get();
            if restored.iter().all(|t| {
                s.indices.get(t).is_some_and(|im| {
                    im.routing
                        .iter()
                        .all(|r| r.primary.as_ref().is_some_and(|p| r.started.contains(p)))
                })
            }) {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let shards: usize = plan.iter().map(|p| p.shards.len()).sum();
    ok(
        json!({"snapshot": {"snapshot": snap, "indices": restored, "shards": {"total": shards, "failed": 0, "successful": shards}}}),
    )
}

/// rename_pattern — a Java regular expression; `(.+)` and `$1` are supported, otherwise — substring replacement.
fn rename_index(name: &str, pattern: &str, repl: &str) -> String {
    if pattern == "(.+)" {
        return repl.replace("$1", name);
    }
    if let Some(prefix) = pattern.strip_suffix("(.+)") {
        if let Some(rest) = name.strip_prefix(prefix) {
            return repl.replace("$1", rest);
        }
        return name.to_string();
    }
    name.replace(pattern, repl)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::objstore::FsStore;

    fn store() -> (FsStore, std::path::PathBuf) {
        let d = std::env::temp_dir().join(format!("snap-{}", util::new_id()));
        (FsStore::new(&d).unwrap(), d)
    }

    fn snap_doc(name: &str, base: &str) -> J {
        json!({"snapshot": name, "state": "SUCCESS", "start_time_in_millis": 1,
               "payload": {"i": {"shards": [{"seq": 1, "segs": [{"id": 1, "base": base, "files": [["seg", 3, 7]], "deletes": null}]}]}}})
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
    fn a_snapshot_name_is_claimed_exactly_once() {
        let (st, d) = store();
        let st = Arc::new(st);
        let wins: usize = std::thread::scope(|s| {
            let hs: Vec<_> = (0..8)
                .map(|_| {
                    let st = st.clone();
                    s.spawn(move || {
                        let h = Held::acquire(&*st, "snap-x.json", json!({"state": "IN_PROGRESS"})).unwrap();
                        h.map(|mut h| h.keep = true).is_some()
                    })
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap() as usize).sum()
        });
        assert_eq!(wins, 1);
        // a finished snapshot is never replaced, however old it is
        st.put("snap-done.json", snap_doc("done", "u/0/seg-1").to_string().as_bytes())
            .unwrap();
        assert!(Held::acquire(&*st, "snap-done.json", json!({"state": "IN_PROGRESS"}))
            .unwrap()
            .is_none());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn stale_marker_is_replaced_and_guard_removes_its_file() {
        let (st, d) = store();
        st.put(
            "snap-x.json",
            json!({"state": "IN_PROGRESS", "heartbeat_ms": 1})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        let h = Held::acquire(&st, "snap-x.json", json!({"state": "IN_PROGRESS"}))
            .unwrap()
            .expect("stale marker replaced");
        // a live marker blocks a second claim
        assert!(Held::acquire(&st, "snap-x.json", json!({"state": "IN_PROGRESS"}))
            .unwrap()
            .is_none());
        drop(h);
        assert_eq!(st.head("snap-x.json").unwrap(), None);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn collection_deletes_only_unreferenced_blobs() {
        let (st, d) = store();
        st.put("snap-a.json", snap_doc("a", "u/0/seg-1").to_string().as_bytes())
            .unwrap();
        st.put(&blob_name("u/0/seg-1", "seg"), b"abc").unwrap();
        st.put(&blob_name("u/0/seg-2", "seg"), b"old").unwrap();
        delete_inner(&st, "r", "missing").unwrap();
        assert_eq!(st.list("blobs/").unwrap(), vec![blob_name("u/0/seg-1", "seg")]);
        assert_eq!(st.head(GC_LOCK).unwrap(), None, "the lock is released");
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn collection_fails_closed_on_corrupt_or_in_progress_snapshots() {
        for other in [
            "{ not json".to_string(),
            json!({"state": "IN_PROGRESS", "heartbeat_ms": util::now_ms() as u64}).to_string(),
            json!({"snapshot": "b", "state": "SUCCESS", "payload": {"i": {"shards": "oops"}}}).to_string(),
        ] {
            let (st, d) = store();
            st.put("snap-a.json", snap_doc("a", "u/0/seg-1").to_string().as_bytes())
                .unwrap();
            st.put("snap-b.json", other.as_bytes()).unwrap();
            st.put(&blob_name("u/0/seg-1", "seg"), b"abc").unwrap();
            st.put(&blob_name("u/0/seg-9", "seg"), b"zzz").unwrap();
            delete_inner(&st, "r", "a").unwrap();
            assert_eq!(st.head("snap-a.json").unwrap(), None);
            assert_eq!(st.list("blobs/").unwrap().len(), 2, "no blob may be deleted: {other}");
            let _ = std::fs::remove_dir_all(d);
        }
    }

    #[test]
    fn collection_removes_markers_of_crashed_creators() {
        let (st, d) = store();
        st.put(
            "snap-dead.json",
            json!({"state": "IN_PROGRESS", "heartbeat_ms": 1})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        st.put(&blob_name("u/0/seg-9", "seg"), b"zzz").unwrap();
        delete_inner(&st, "r", "whatever").unwrap();
        assert!(st.list("").unwrap().is_empty());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn a_running_collection_blocks_a_second_one_and_a_stale_lock_does_not() {
        let (st, d) = store();
        let live = Held::acquire(&st, GC_LOCK, json!({"state": "IN_PROGRESS"}))
            .unwrap()
            .unwrap();
        assert_eq!(
            delete_inner(&st, "r", "a").unwrap_err().typ,
            "concurrent_snapshot_execution_exception"
        );
        drop(live);
        st.put(
            GC_LOCK,
            json!({"state": "IN_PROGRESS", "heartbeat_ms": 1})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        delete_inner(&st, "r", "a").unwrap();
        let _ = std::fs::remove_dir_all(d);
    }

    fn index_payload(shards: u64, shard_entries: usize, base: &str, ext: &str) -> J {
        let meta = IndexMeta {
            uuid: "u".into(),
            created: 0,
            body: json!({}),
            settings_updates: vec![],
            mapping: Default::default(),
            shards: 1,
            replicas: 0,
            routing: vec![],
            routed: true,
        };
        let mut meta = serde_json::to_value(meta).unwrap();
        meta["shards"] = json!(shards);
        let shard = json!({"seq": 5, "segs": [{"id": 1, "base": base, "files": [[ext, 3, 7]], "deletes": null}]});
        json!({"meta": meta, "shards": vec![shard; shard_entries], "aliases": {}})
    }

    #[test]
    fn restore_plan_gives_the_restored_index_its_own_segment_objects() {
        let p = plan_index("restored", &index_payload(1, 1, "u/0/seg-00000001", "seg")).unwrap();
        let base = &p.shards[0].1[0].base;
        assert_eq!(base, &format!("{}/0/seg-00000001", p.meta.uuid));
        assert_ne!(p.meta.uuid, "u");
        assert_eq!(p.sources.get(base).map(String::as_str), Some("u/0/seg-00000001"));
    }

    #[test]
    fn restore_plan_accepts_a_well_formed_index() {
        let p = plan_index("restored", &index_payload(2, 2, "u/0/seg-00000001", "seg")).unwrap();
        assert_eq!(p.shards.len(), 2);
        assert_eq!(p.meta.routing.len(), 2);
        assert_ne!(p.meta.uuid, "u", "a restored index gets a fresh uuid");
    }

    #[test]
    fn restore_plan_rejects_forged_metadata_before_any_write() {
        let cases = [
            ("ok", index_payload(4_000_000_000, 1, "u/0/seg-1", "seg")),
            ("ok", index_payload(0, 0, "u/0/seg-1", "seg")),
            ("ok", index_payload(2, 1, "u/0/seg-1", "seg")),
            ("ok", index_payload(1, 1, "../../etc/cron.d/x", "seg")),
            ("ok", index_payload(1, 1, "/abs/seg-1", "seg")),
            ("ok", index_payload(1, 1, "u/0/seg-1", "se/g")),
            ("ok", index_payload(1, 1, "u/0/seg-1", "")),
            ("Bad/Name", index_payload(1, 1, "u/0/seg-1", "seg")),
        ];
        for (target, v) in cases {
            assert!(plan_index(target, &v).is_err(), "{target} {v}");
        }
        let mut v = index_payload(1, 1, "u/0/seg-1", "seg");
        v["shards"][0]["seq"] = json!("x");
        assert!(plan_index("ok", &v).is_err());
        let mut v = index_payload(1, 1, "u/0/seg-1", "seg");
        v["meta"]["replicas"] = json!(100_000);
        assert!(plan_index("ok", &v).is_err());
    }
}
