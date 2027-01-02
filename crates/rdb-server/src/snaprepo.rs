//! The contents of a snapshot repository and the protocol of its users. A repository is an object store
//! (`objstore`) that several servers may use at once, and that no server locks as a whole.
//!
//! Objects:
//! * `snap-<name>.json` — a snapshot. While it is made: a marker in state `IN_PROGRESS` with a heartbeat. When it
//!   is finished: the whole description, with name, size and CRC-32 of every file (`payload`).
//! * `blobs/<uuid>~<snapshot uuid>_<shard>_seg-<id>.<suffix>` — a segment file. The name has the uuid of the
//!   snapshot that uploaded it, so a blob is written by one creator, once, and never replaced. (Version 1 wrote
//!   names without `~...`; they are read the same way.)
//! * `gc.lock`, `takeover-*`, `abort-<snapshot uuid>`, `repository.json` (the uuid of the repository).
//!
//! Protocol (it needs create-if-absent, and that a write is seen by every later read and listing):
//! 1. A name is claimed by creating its marker with `put_if_absent`: two creations cannot both succeed.
//! 2. The creator puts its marker, *then* waits until there is no `gc.lock`, *then* reads the finished snapshots
//!    to see which blobs it can use again. Only blobs of finished snapshots are used again: what a creator that
//!    died left behind is garbage for good.
//! 3. The blobs of the snapshot are durable before its description replaces the marker: that one atomic write is
//!    what makes the snapshot. A creator that dies before it leaves a marker and garbage, nothing else.
//! 4. A deletion takes `gc.lock`, removes the descriptions, lists the blobs, and *then* reads the remaining
//!    descriptions. A blob is deleted when none of them names it. If there is a live marker or a description that
//!    cannot be read, nothing is deleted: the next collection does it. Whatever the interleaving of 2 and 4,
//!    either the collector sees the marker or the creator does not see the deleted snapshot.
//!    Markers are replaced all the time, and a plain listing of a directory can miss a file that is replaced while
//!    it is read: descriptions and markers are listed with [`ObjectStore::list_replaced`].
//! 5. Markers and the lock carry a heartbeat. A file whose heartbeat is older than [`STALE_MS`] belongs to a dead
//!    server and is removed by whoever wins `takeover-<hash of the file>`. A live holder checks that the file is
//!    still its own, and gives up when it could not write its heartbeat for [`FENCE`], long before that.
//!
//! So the clocks of the servers must agree to within minutes, and a server must not be frozen for a quarter of
//! an hour between its last check and the write that follows it ([`Claim::finish`] checks again afterwards).
use crate::api::guarded_reading;
use crate::error::{EsError, EsResult};
use crate::objstore::ObjectStore;
use crate::util;
use rdb_common::sync::{Arc, Condvar, Mutex};
use serde_json::{json, Value as J};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub type Store = Arc<dyn ObjectStore>;

/// Holders of a marker or the lock write their heartbeat this often…
pub const HEARTBEAT: Duration = Duration::from_millis(if cfg!(test) { 50 } else { 10_000 });
/// …give up when none succeeded for so long…
const FENCE: Duration = Duration::from_secs(5 * 60);
/// So long is waited for a server to abort a snapshot: it looks for the request with each heartbeat. (Not shorter in
/// tests, as the heartbeat is: a busy machine is no faster there.)
pub const ABORTED_IN: Duration = Duration::from_secs(60);
/// …and are taken for dead by others after this.
pub const STALE_MS: u64 = 15 * 60 * 1000;
/// The same for the snapshots that version 1.0.0 makes.
const OLD_STALE_MS: u64 = 24 * 3600 * 1000;
/// How long a snapshot creation waits for a running blob collection to finish.
/// (Elasticsearch lets it wait in a queue for as long as it takes. One of a large repository takes minutes; the end is
/// for a request that nobody waits for any more.)
const GC_WAIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 600 });
pub const GC_LOCK: &str = "gc.lock";
pub(crate) const REPO_FILE: &str = "repository.json";
/// Requests to the object store that are made side by side.
const READERS: usize = 8;

/// `f` of every item, in order, [`READERS`] at a time; the first error ends it. `f` may be ended where the caller may.
fn side_by_side<T: Sync, R: Send>(items: &[T], f: impl Fn(&T) -> EsResult<R> + Sync) -> EsResult<Vec<R>> {
    let may_end = crate::memgov::is_stoppable();
    let failed = AtomicBool::new(false);
    let all = rdb_common::thread::at_most(READERS, items.iter().collect(), |x| {
        if failed.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let r = crate::memgov::guarded(|| match may_end {
            true => crate::memgov::stoppable(|| f(x)),
            false => f(x),
        });
        failed.fetch_or(r.is_err(), Ordering::Relaxed);
        r.map(Some)
    });
    let all = all
        .into_iter()
        .map(|r| r.unwrap_or_else(|_| Err(EsError::new(500, "exception", "a request to the repository panicked"))));
    // (an item that was left out has an error before or after it)
    let all: Vec<Option<R>> = all.collect::<EsResult<_>>()?;
    Ok(all.into_iter().flatten().collect())
}

/// Who holds a marker: the data directory it belongs to, and the run of the process.
#[derive(Clone, Default)]
pub struct Identity {
    pub server: String,
    pub run: String,
    /// raised when the server stops
    pub stop: Option<Arc<AtomicBool>>,
}

impl Identity {
    /// Whether nobody needs what is waited for: the server stops, or the client is gone.
    fn is_over(&self) -> bool {
        self.stop.as_ref().is_some_and(|s| s.load(Ordering::Relaxed)) || rdb_common::holders::is_over()
    }
}

/// A moment, by both clocks: the steady one stands still while the machine sleeps, and the others go by the time of day.
#[derive(Clone, Copy)]
struct Since(Instant, u64);

impl Since {
    fn now() -> Since {
        Since(Instant::now(), util::now_ms() as u64)
    }

    fn elapsed(&self) -> Duration {
        let of_day = (util::now_ms() as u64).saturating_sub(self.1);
        self.0.elapsed().max(Duration::from_millis(of_day))
    }
}

pub fn snap_key(snap: &str) -> String {
    format!("snap-{snap}.json")
}

pub fn blob_name(base: &str, ext: &str) -> String {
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
    crate::objstore::validate_name(&format!("idx/{base}.{ext}"))
}

pub fn concurrent(r: &str, s: &str, why: &str) -> EsError {
    EsError::new(
        503,
        "concurrent_snapshot_execution_exception",
        format!("[{r}:{s}] {why}"),
    )
}

fn heartbeat_of(v: &J) -> u64 {
    v["heartbeat_ms"]
        .as_u64()
        .or_else(|| v["start_time_in_millis"].as_u64())
        .unwrap_or(0)
}

pub fn is_stale(v: &J) -> bool {
    // Version 1.0.0 writes the heartbeat of a snapshot's marker (it has no `run`) only between two files: while a
    // large one is copied over a slow line the marker stands still, and its files must not be collected.
    let old = v["run"].is_null() && v["snapshot"].is_string() && v["start_time_in_millis"].is_u64();
    let limit = if old { OLD_STALE_MS } else { STALE_MS };
    (util::now_ms() as u64).saturating_sub(heartbeat_of(v)) > limit
}

pub fn in_progress(v: &J) -> bool {
    v["state"].as_str() == Some("IN_PROGRESS")
}

// ------------------------------------------------------------------ markers and the lock

struct ClaimInner {
    st: Store,
    key: String,
    uuid: String,
    doc: Mutex<J>,
    last_ok: Mutex<Since>,
    lost: AtomicBool,
    /// another server asked for the snapshot to be aborted (`abort-<uuid>`)
    abort: AtomicBool,
    watch_abort: bool,
    stop: (Mutex<bool>, Condvar),
}

/// A repository file this process owns while it works (a snapshot marker or the gc lock). A thread of its own
/// writes the heartbeat, so a long upload does not delay it. The file is removed on drop unless [`Claim::finish`]
/// replaced it.
pub struct Claim {
    i: Arc<ClaimInner>,
    beat: Option<std::thread::JoinHandle<()>>,
    done: bool,
}

/// Removes the file of a dead holder, whose contents are `seen`. `false` — someone else does it, or the file is
/// not that one any more.
pub fn remove_dead(st: &dyn ObjectStore, key: &str, seen: &[u8]) -> EsResult<bool> {
    use sha2::Digest;
    let id = crate::s3::hex(&sha2::Sha256::digest(seen)[..12]);
    let mut won = None;
    for n in 0..1000 {
        let name = format!("takeover-{id}-{n}.json");
        // (`put_if_absent` knows its own object by what it holds)
        let mine = json!({"heartbeat_ms": util::now_ms() as u64, "uuid": util::uuid()});
        if st.put_if_absent(&name, mine.to_string().as_bytes())? {
            won = Some(name);
            break;
        }
        // (whoever won before may have died as well)
        let old = st.get(&name)?.and_then(|b| crate::jsonin::from_slice::<J>(&b).ok());
        if old.is_some_and(|v| !is_stale(&v)) {
            return Ok(false);
        }
    }
    let done = match st.get(key) {
        Ok(now) if now.as_deref() == Some(seen) => st.delete(key).map(|()| true),
        Ok(_) => Ok(false),
        Err(e) => Err(e),
    };
    if done.is_err() {
        // (or nobody could try again until it is old)
        if let Some(name) = won {
            let _ = st.delete(&name);
        }
    }
    done
}

impl Claim {
    /// Claims `key` with create-if-absent. The file of a dead holder is replaced; a live one (or a finished
    /// snapshot) → `None`. `doc` needs a `uuid` of its own.
    pub fn acquire(st: &Store, key: &str, doc: J, me: &Identity, watch_abort: bool) -> EsResult<Option<Claim>> {
        // (a file without its claim would stay; with it, whatever ends the work removes it)
        crate::memgov::step(|| Self::acquire_now(st, key, doc, me, watch_abort))
    }

    fn acquire_now(st: &Store, key: &str, mut doc: J, me: &Identity, watch_abort: bool) -> EsResult<Option<Claim>> {
        doc["server"] = json!(me.server);
        doc["run"] = json!(me.run);
        for _ in 0..3 {
            let t = Since::now();
            doc["heartbeat_ms"] = json!(util::now_ms() as u64);
            let text = doc.to_string();
            let made = st.put_if_absent(key, text.as_bytes());
            // (it may be there all the same, with nobody who would remove it before it is taken for dead)
            if made.is_err() && matches!(st.get(key), Ok(Some(b)) if b == text.as_bytes()) {
                let _ = st.delete(key);
            }
            if made? {
                let i = Arc::new(ClaimInner {
                    st: st.clone(),
                    key: key.to_string(),
                    uuid: doc["uuid"].as_str().unwrap_or("").to_string(),
                    doc: Mutex::new(doc),
                    last_ok: Mutex::new(t),
                    lost: AtomicBool::new(false),
                    abort: AtomicBool::new(false),
                    watch_abort,
                    stop: (Mutex::new(false), Condvar::new()),
                });
                let j = i.clone();
                let mut claim = Claim {
                    i,
                    beat: None,
                    done: false,
                };
                claim.beat = Some(
                    rdb_common::thread::Builder::new()
                        .name("snapshot-beat".into())
                        .spawn(move || j.run())
                        .map_err(|e| EsError::new(500, "exception", format!("cannot start a thread: {e}")))?,
                );
                return Ok(Some(claim));
            }
            let Some(b) = st.get(key)? else { continue };
            let dead = match Doc::new(b.clone()) {
                Ok(v) => in_progress(&v.head) && is_stale(&v.head),
                // writes are atomic: a description that cannot be read is damaged, and not ours to remove
                Err(_) => key == GC_LOCK,
            };
            if !dead || !remove_dead(&**st, key, &b)? {
                return Ok(None);
            }
        }
        Ok(None)
    }

    /// Leaves the file as if its holder had died: the sweep finishes the work later.
    pub fn abandon(mut self) {
        self.halt();
        self.done = true;
    }

    /// An error when the file is not ours any more, or may not be.
    pub fn check(&self) -> EsResult<()> {
        let silent = self.i.last_ok.lock().unwrap_or_else(|p| p.into_inner()).elapsed();
        if self.i.lost.load(Ordering::SeqCst) || silent > FENCE {
            return Err(EsError::new(
                500,
                "repository_exception",
                format!(
                    "[{}] was taken over by another server, or the repository could not be written for {} s",
                    self.i.key,
                    silent.as_secs()
                ),
            ));
        }
        Ok(())
    }

    /// Whether another server asked for the snapshot to be aborted.
    pub fn aborted(&self) -> bool {
        self.i.abort.load(Ordering::SeqCst)
    }

    /// Changes the marker and writes it now.
    #[cfg(test)]
    pub fn update(&self, f: impl FnOnce(&mut J)) -> EsResult<()> {
        f(&mut self.i.doc.lock().unwrap_or_else(|p| p.into_inner()));
        self.i.beat()
    }

    fn halt(&mut self) {
        *self.i.stop.0.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.i.stop.1.notify_all();
        if let Some(t) = self.beat.take() {
            let _ = t.join();
        }
    }

    /// Replaces the marker by the text of the description of the finished snapshot. `blobs`: the blobs it names, looked for
    /// once more when the write was so late that the marker may have been taken for dead.
    pub fn finish(mut self, text: &[u8], blobs: &HashSet<String>) -> EsResult<()> {
        self.halt();
        self.i.beat()?;
        self.check()?;
        let t = Since::now();
        crate::objstore::in_time(FENCE, || self.i.st.put(&self.i.key, text))?;
        if t.elapsed() > FENCE {
            let mut have: HashSet<String> = self.i.st.list("blobs/")?.into_iter().collect();
            have.extend(self.i.st.list("kv/")?);
            if !blobs.is_subset(&have) {
                // (dropping the claim removes the description)
                return Err(EsError::new(
                    500,
                    "repository_exception",
                    "files of the snapshot were deleted by another server while this one was suspended",
                ));
            }
        }
        self.done = true;
        Ok(())
    }
}

impl ClaimInner {
    fn run(&self) {
        let mut stopped = self.stop.0.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            stopped = self
                .stop
                .1
                .wait_timeout(stopped, HEARTBEAT)
                .unwrap_or_else(|p| p.into_inner())
                .0;
            if *stopped || self.lost.load(Ordering::SeqCst) {
                return;
            }
            drop(stopped);
            // (a failure is counted by `last_ok` standing still)
            let _ = self.beat();
            if self.watch_abort && matches!(self.st.head(&format!("abort-{}", self.uuid)), Ok(Some(_))) {
                self.abort.store(true, Ordering::SeqCst);
            }
            stopped = self.stop.0.lock().unwrap_or_else(|p| p.into_inner());
        }
    }

    fn mine(&self) -> EsResult<bool> {
        Ok(self
            .st
            .get(&self.key)?
            .and_then(|b| Doc::new(b).ok())
            .is_some_and(|v| v.head["uuid"].as_str() == Some(self.uuid.as_str())))
    }

    fn beat(&self) -> EsResult<()> {
        // (held over the writes: an update must not be overwritten by an older state)
        let mut doc = self.doc.lock().unwrap_or_else(|p| p.into_inner());
        let t = Since::now();
        if !self.mine()? {
            self.lost.store(true, Ordering::SeqCst);
            return Ok(());
        }
        doc["heartbeat_ms"] = json!(util::now_ms() as u64);
        crate::objstore::in_time(FENCE, || self.st.put(&self.key, doc.to_string().as_bytes()))?;
        // (a write that took so long may have replaced the marker of a server that took this one for dead)
        if t.elapsed() > FENCE {
            self.lost.store(true, Ordering::SeqCst);
            return Ok(());
        }
        *self.last_ok.lock().unwrap_or_else(|p| p.into_inner()) = t;
        Ok(())
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        crate::memgov::step(|| self.give_back())
    }
}

impl Claim {
    fn give_back(&mut self) {
        self.halt();
        if !self.done && matches!(self.i.mine(), Ok(true)) {
            let _ = self.i.st.delete(&self.i.key);
        }
        // (after the marker: a request written while it was there is seen here, and whoever writes one later finds
        // no marker and removes the request)
        if self.i.watch_abort {
            let name = format!("abort-{}", self.i.uuid);
            if self.aborted() || matches!(self.i.st.head(&name), Ok(Some(_))) {
                let _ = self.i.st.delete(&name);
            }
        }
    }
}

/// Waits (bounded) until no live blob collection holds the repository; the lock of a dead one is removed.
pub fn wait_no_gc(st: &dyn ObjectStore, repo: &str, snap: &str, me: &Identity) -> EsResult<()> {
    let why = "cannot snapshot while a snapshot deletion is in-progress";
    wait_lock(st, me, &|_| true, &|| concurrent(repo, snap, why))
}

/// Waits (bounded) until no live deletion of the snapshot runs. (One of others keeps the files of this one.)
pub fn wait_not_deleted(st: &dyn ObjectStore, repo: &str, snap: &str, me: &Identity) -> EsResult<()> {
    let why = "cannot restore a snapshot while a snapshot deletion is in-progress";
    // (a server of a version before 1.4.0 does not say which it deletes)
    let is_of = |v: &J| v["snapshots"].as_array().is_none_or(|a| a.iter().any(|s| s == snap));
    wait_lock(st, me, &is_of, &|| concurrent(repo, snap, why))
}

/// `counts`: whether to wait for the deletion that this lock is of.
fn wait_lock(
    st: &dyn ObjectStore,
    me: &Identity,
    counts: &dyn Fn(&J) -> bool,
    late: &dyn Fn() -> EsError,
) -> EsResult<()> {
    let end = Instant::now() + GC_WAIT;
    loop {
        match st.get(GC_LOCK)? {
            None => return Ok(()),
            Some(b) => {
                let lock = crate::jsonin::from_slice::<J>(&b).ok();
                if lock.as_ref().is_some_and(|v| !counts(v)) {
                    return Ok(());
                }
                if lock.is_none_or(|v| is_stale(&v)) && remove_dead(st, GC_LOCK, &b)? {
                    return Ok(());
                }
            }
        }
        if Instant::now() >= end || me.is_over() {
            return Err(late());
        }
        std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 200 }));
    }
}

// ------------------------------------------------------------------ descriptions

/// A description as it is in the repository. What it says of the indices stays text until somebody asks for a part of it:
/// as a tree of values the mappings and the deleted rows of an index take ten to twenty times as much.
pub struct Doc {
    text: Vec<u8>,
    /// everything but `payload`
    pub head: J,
    /// where the text of each index is; `None`: not a map of names
    indices: Option<Vec<(String, std::ops::Range<usize>)>>,
}

/// A segment as a description names it, without its deleted rows.
#[derive(serde::Deserialize)]
pub struct SegRef {
    pub id: u64,
    pub base: String,
    pub files: Vec<(String, u64, u32)>,
}

/// The counters of a shard. (Version 1 has none.)
#[derive(serde::Deserialize, Default)]
pub struct ShardCounts {
    pub inc_files: Option<u64>,
    pub inc_bytes: Option<u64>,
    pub start: Option<u64>,
    pub end: Option<u64>,
}

/// What a description says of the files of a shard.
#[derive(serde::Deserialize)]
pub struct ShardRefs {
    #[serde(default)]
    pub failed: bool,
    #[serde(default)]
    pub stats: ShardCounts,
    pub segs: Vec<SegRef>,
}

impl ShardRefs {
    /// Number and size of the files.
    pub fn size(&self) -> (u64, u64) {
        let files = self.segs.iter().flat_map(|s| &s.files);
        files.fold((0, 0), |(n, b), f| (n + 1, b + f.1))
    }
}

/// A map with the values as text.
pub(crate) struct Raw<'a>(pub Vec<(String, &'a serde_json::value::RawValue)>);
impl<'de: 'a, 'a> serde::Deserialize<'de> for Raw<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Raw<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut m: A) -> Result<Raw<'de>, A::Error> {
                let mut out = Vec::new();
                while let Some(e) = m.next_entry()? {
                    out.push(e);
                }
                Ok(Raw(out))
            }
        }
        d.deserialize_map(V)
    }
}

impl Doc {
    pub fn new(text: Vec<u8>) -> Result<Doc, String> {
        use serde_json::value::RawValue;
        let place = |v: &RawValue| {
            let from = v.get().as_ptr() as usize - text.as_ptr() as usize;
            from..from + v.get().len()
        };
        let Raw(all) = crate::jsonin::borrowed(&text).map_err(|e| e.to_string())?;
        let mut head = serde_json::Map::new();
        let mut indices = None;
        for (k, v) in all {
            if k == "payload" {
                let of = crate::jsonin::borrowed::<Raw>(v.get().as_bytes()).ok().map(|r| r.0);
                // (a name that is there twice: the file is not one of ours)
                indices = of
                    .filter(|l| l.iter().map(|x| x.0.as_str()).collect::<HashSet<_>>().len() == l.len())
                    .map(|l| l.iter().map(|(n, v)| (n.clone(), place(v))).collect());
            } else {
                head.insert(k, util::read_deep(v.get().as_bytes()).map_err(|e| e.to_string())?);
            }
        }
        Ok(Doc {
            text,
            head: J::Object(head),
            indices,
        })
    }

    /// Whether it is, as far as it says itself, the description of a finished snapshot, with a list of indices.
    pub(crate) fn is_whole(&self) -> bool {
        let state = self.head["state"].as_str();
        self.indices.is_some() && state.is_none_or(|s| matches!(s, "SUCCESS" | "PARTIAL" | "FAILED"))
    }

    pub fn into_text(self) -> Vec<u8> {
        self.text
    }

    /// The indices by name, each as text for [`util::read_deep`].
    pub fn indices(&self) -> impl Iterator<Item = (&str, &[u8])> {
        let list = self.indices.as_deref().unwrap_or(&[]);
        list.iter().map(|(n, r)| (n.as_str(), &self.text[r.clone()]))
    }

    /// The files of the shards of an index, from its text.
    pub fn shards(index: &[u8]) -> Option<Vec<ShardRefs>> {
        #[derive(serde::Deserialize)]
        struct Index {
            shards: Vec<ShardRefs>,
        }
        util::read_deep::<Index>(index).ok().map(|i| i.shards)
    }
}

/// One description: `None` — there is none; `Err` inside — it cannot be parsed. (A description that does not fit into
/// the memory is an error, whoever asks for it.)
pub fn read_doc(st: &dyn ObjectStore, snap: &str) -> EsResult<Option<Result<Doc, String>>> {
    guarded_reading(|| Ok(st.get(&snap_key(snap))?.map(Doc::new)))
}

/// Applies `f` to every description and marker of the repository (a few at a time: they can be large) and
/// returns the results, oldest first. Unreadable files are skipped: listing must keep working. `f` only reads: it may
/// end at any allocation.
pub fn read_docs<T: Send>(st: &dyn ObjectStore, f: impl Fn(Doc) -> Option<T> + Sync) -> EsResult<Vec<T>> {
    guarded_reading(|| read_each(st, f))
}

fn read_each<T: Send>(st: &dyn ObjectStore, f: impl Fn(Doc) -> Option<T> + Sync) -> EsResult<Vec<T>> {
    let names = st.list_replaced("snap-")?;
    let read = |name: &String| {
        let Some(b) = st.get(name)? else { return Ok(None) };
        Ok(match Doc::new(b) {
            Ok(v) => {
                let key = (
                    v.head["start_time_in_millis"].as_u64().unwrap_or(0),
                    v.head["snapshot"].as_str().unwrap_or("").to_string(),
                );
                f(v).map(|t| (key, t))
            }
            Err(e) => {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "unreadable snapshot file"; file = name.as_str(), error = e.as_str());
                None
            }
        })
    };
    let mut v: Vec<_> = side_by_side(&names, read)?.into_iter().flatten().collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(v.into_iter().map(|x| x.1).collect())
}

/// Blobs named by a snapshot description; `None` — it is not a well-formed finished snapshot.
pub fn referenced(v: &Doc, used: &mut HashSet<String>) -> Option<()> {
    if v.head["state"]
        .as_str()
        .is_some_and(|s| !matches!(s, "SUCCESS" | "PARTIAL" | "FAILED"))
    {
        return None;
    }
    kv_blobs(&v.head, used);
    v.indices.as_ref()?;
    for (_, index) in v.indices() {
        for f in Doc::shards(index)?.iter().flat_map(|s| &s.segs) {
            used.extend(f.files.iter().map(|x| blob_name(&f.base, &x.0)));
        }
    }
    Some(())
}

/// The blobs with the keys of the kv module.
pub fn kv_blobs(head: &J, used: &mut HashSet<String>) {
    let kv = &head["global"]["kv"];
    // (one blob, or one of each shard of a cluster)
    let shards = kv["shards"].as_array().into_iter().flatten();
    let kv = kv["blob"]
        .as_str()
        .into_iter()
        .chain(shards.filter_map(|s| s["blob"].as_str()));
    used.extend(kv.map(String::from));
}

/// The object with the keys of kv shard `shard` in the snapshot `uuid`. Not among `blobs/`: servers before 1.3 delete
/// there what they do not find in the segments of a snapshot.
pub fn kv_name(uuid: &str, shard: usize) -> String {
    format!("kv/{uuid}-{shard}.resp")
}

/// What a collection did.
#[derive(Debug, Default, PartialEq)]
pub struct Collected {
    pub blobs: u64,
    pub bytes: u64,
    /// nothing was deleted because a snapshot is being made or a description cannot be read
    pub skipped: bool,
}

/// Deletes blobs that no snapshot names. Must be called under the gc lock. Fails closed: if any description
/// cannot be read, or a snapshot is being created, nothing is deleted.
fn collect_blobs(st: &dyn ObjectStore, lock: &Claim) -> EsResult<Collected> {
    // the blobs first, the descriptions after: a blob of this list is named by a description read below, or
    // belongs to a creator whose marker is seen below, or is garbage nobody will ever use again
    let mut blobs = st.list_sized("blobs/")?;
    blobs.extend(st.list_sized("kv/")?);
    let skipped = Collected {
        skipped: true,
        ..Default::default()
    };
    // (snapshots share most of their files: the names are kept once, not once for each)
    let used = rdb_common::sync::Mutex::new(HashSet::new());
    /// What a file says: nothing (it is gone), the marker of a creator that died, the blobs of a snapshot (or that it
    /// cannot be read).
    enum Said {
        Gone,
        Dead(Vec<u8>),
        Uses(bool),
    }
    let names = st.list_replaced("snap-")?;
    // the file may have been deleted between list and get; every other failure aborts the collection
    let said = side_by_side(&names, |name| {
        guarded_reading(|| {
            let Some(b) = st.get(name)? else { return Ok(Said::Gone) };
            let Ok(doc) = Doc::new(b) else {
                return Ok(Said::Uses(false));
            };
            if in_progress(&doc.head) && is_stale(&doc.head) {
                return Ok(Said::Dead(doc.text));
            }
            let mut of = HashSet::new();
            let read = referenced(&doc, &mut of).is_some();
            if read {
                used.lock().unwrap_or_else(|p| p.into_inner()).extend(of);
            }
            Ok(Said::Uses(read))
        })
    })?;
    for (name, said) in names.iter().zip(said) {
        let read = match said {
            Said::Gone => continue,
            // it references nothing and would block collection forever
            Said::Dead(b) if remove_dead(st, name, &b)? => continue,
            Said::Dead(_) => false,
            Said::Uses(read) => read,
        };
        if !read {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "blob collection skipped: a snapshot is in progress or unreadable"; file = name.as_str());
            return Ok(skipped);
        }
    }
    let used = used.into_inner().unwrap_or_else(|p| p.into_inner());
    blobs.retain(|(b, _)| !used.contains(b));
    side_by_side(&blobs, |(b, _)| {
        lock.check()?;
        st.delete(b)
    })?;
    let out = Collected {
        blobs: blobs.len() as u64,
        bytes: blobs.iter().map(|b| b.1).sum(),
        skipped: false,
    };
    // the leftovers of take-overs and aborts
    for prefix in ["takeover-", "abort-"] {
        for n in st.list(prefix)? {
            let old = st.get(&n)?.is_none_or(|b| {
                crate::jsonin::from_slice::<J>(&b).map_or(true, |v| {
                    (util::now_ms() as u64).saturating_sub(heartbeat_of(&v)) > 4 * STALE_MS
                })
            });
            if old {
                st.delete(&n)?;
            }
        }
    }
    Ok(out)
}

/// Removes the descriptions of `snaps` and the files only they used. The names are removed one after another,
/// then the blobs: a crash leaves the other snapshots whole, and at most garbage.
/// A snapshot is a name and the uuid that was seen under it: one made with the name since stays. No uuid: its
/// description could not be read.
/// `stays`: those of the snapshots that must stay, because they are being restored. It is asked under the lock: a restore
/// says first that it is there, then waits for the lock and looks whether the snapshot still is ([`wait_not_deleted`]).
/// So one of the two sees the other, whoever is first. An error: nothing is deleted.
pub fn delete_snapshots(
    st: &Store,
    repo: &str,
    snaps: &[(String, Option<String>)],
    me: &Identity,
    stays: &dyn Fn(&[&str]) -> EsResult<HashSet<String>>,
) -> EsResult<Collected> {
    let label = snaps.first().map_or("_cleanup", |s| s.0.as_str());
    let names: Vec<&str> = snaps.iter().map(|s| s.0.as_str()).collect();
    let doc = json!({"state": "IN_PROGRESS", "snapshot": label, "snapshots": names, "uuid": util::uuid()});
    // (two deletions follow each other, as in Elasticsearch, instead of one of them failing)
    let end = Instant::now() + GC_WAIT;
    let lock = loop {
        if let Some(l) = Claim::acquire(st, GC_LOCK, doc.clone(), me, false)? {
            break l;
        }
        if Instant::now() >= end || me.is_over() {
            return Err(concurrent(repo, label, "another snapshot deletion is in progress"));
        }
        std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 200 }));
    };
    // (all are read before the first is deleted: reading may be refused. Nobody replaces one while the lock is held but
    // who made it anew after it was deleted elsewhere)
    let stay = match names.is_empty() {
        true => HashSet::new(),
        false => stays(&names)?,
    };
    let mut there = Vec::new();
    for (s, uuid) in snaps {
        let (now, marker) = match read_doc(&**st, s)? {
            None => continue,
            Some(Ok(v)) => {
                let uuid = v.head["uuid"].as_str().map(String::from);
                (uuid, in_progress(&v.head).then(|| v.into_text()))
            }
            Some(Err(_)) => (None, None),
        };
        if now == *uuid && !stay.contains(s) {
            there.push((snap_key(s), marker));
        }
    }
    crate::memgov::step(|| {
        there.iter().try_for_each(|(key, marker)| {
            lock.check()?;
            match marker {
                // (that of a dead creator may be replaced at any time: who makes a snapshot does not hold the lock)
                Some(text) => remove_dead(&**st, key, text).map(drop),
                None => st.delete(key),
            }
        })
    })?;
    match crate::memgov::guarded(|| collect_blobs(&**st, &lock)) {
        // (the snapshots are gone; what only they used is left to a time with more memory)
        Err(e) if e.status == 429 => Ok(Collected {
            skipped: true,
            ..Default::default()
        }),
        Err(e) if !there.is_empty() => {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn,
                "the snapshot is deleted, its files are left to the next deletion"; error = e.reason.as_str());
            Ok(Collected {
                skipped: true,
                ..Default::default()
            })
        }
        r => r,
    }
}

// ------------------------------------------------------------------ the repository itself

/// In the error about a repository whose own file cannot be read.
pub const DAMAGED: &str = "of the repository is damaged";

/// The uuid of the repository, if a snapshot was ever made in it.
pub fn repo_uuid(st: &dyn ObjectStore) -> EsResult<Option<String>> {
    let Some(b) = st.get(REPO_FILE)? else { return Ok(None) };
    let v = crate::jsonin::from_slice::<J>(&b).ok();
    match v.and_then(|v| v["uuid"].as_str().map(String::from)) {
        Some(u) => Ok(Some(u)),
        // (to take it for a new one would give it another uuid each time)
        None => Err(EsError::new(
            500,
            "repository_exception",
            format!("[{REPO_FILE}] {DAMAGED}: it holds no uuid"),
        )),
    }
}

/// [`repo_uuid`], given to the repository when it has none.
pub fn ensure_repo_uuid(st: &dyn ObjectStore) -> EsResult<String> {
    if let Some(u) = repo_uuid(st)? {
        return Ok(u);
    }
    let u = util::uuid();
    if crate::memgov::step(|| st.put_if_absent(REPO_FILE, json!({"uuid": u}).to_string().as_bytes()))? {
        return Ok(u);
    }
    Ok(repo_uuid(st)?.unwrap_or(u))
}

/// Checks that the storage does what the protocol needs: it writes, reads back, lists, refuses to create what
/// exists, and deletes. Leaves `tests-<seed>/master.dat` behind for `check_peer`, until [`end_verify`].
pub fn verify(st: &dyn ObjectStore, seed: &str) -> EsResult<()> {
    let name = format!("tests-{seed}/master.dat");
    let fail = |why: &str| Err(EsError::new(500, "repository_exception", why.to_string()));
    crate::memgov::commit();
    if !st.put_if_absent(&name, seed.as_bytes())? {
        return fail("a new object was reported to exist");
    }
    if st.get(&name)?.as_deref() != Some(seed.as_bytes()) {
        return fail("an object just written could not be read back");
    }
    if st.put_if_absent(&name, b"x")? || st.get(&name)?.as_deref() != Some(seed.as_bytes()) {
        return fail(
            "the storage does not support conditional writes (creating an object only if it does not exist), which keep two servers from damaging a repository",
        );
    }
    if !st.list(&format!("tests-{seed}/"))?.contains(&name) {
        return fail("an object just written is missing in the listing");
    }
    Ok(())
}

pub fn end_verify(st: &dyn ObjectStore, seed: &str) -> EsResult<()> {
    st.delete(&format!("tests-{seed}/master.dat"))?;
    st.tidy(&format!("tests-{seed}"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::objstore::FsStore;

    fn store() -> (Store, std::path::PathBuf) {
        let d = std::env::temp_dir().join(format!("snap-{}", util::new_id()));
        (Arc::new(FsStore::new(&d).unwrap()), d)
    }

    fn marker() -> J {
        json!({"state": "IN_PROGRESS", "uuid": util::uuid()})
    }

    fn acquire(st: &Store, key: &str) -> Option<Claim> {
        Claim::acquire(st, key, marker(), &Identity::default(), true).unwrap()
    }

    fn delete(st: &Store, snap: &str) -> EsResult<Collected> {
        let uuid = read_doc(&**st, snap)?.and_then(|d| d.ok()?.head["uuid"].as_str().map(String::from));
        delete_snapshots(st, "r", &[(snap.to_string(), uuid)], &Identity::default(), &|_| {
            Ok(HashSet::new())
        })
    }

    fn snap_doc(name: &str, base: &str) -> J {
        json!({"snapshot": name, "state": "SUCCESS", "start_time_in_millis": 1,
               "payload": {"i": {"shards": [{"seq": 1, "segs": [{"id": 1, "base": base, "files": [["seg", 3, 7]], "deletes": null}]}]}}})
    }

    #[test]
    fn a_description_keeps_its_indices_as_text() {
        let mut v = snap_doc("s", "u/0/seg-1");
        v["payload"]["i"]["shards"][0]["segs"][0]["deletes"] = json!([1, 2, 255]);
        v["payload"]["odd"] = json!({"shards": 1});
        let doc = Doc::new(v.to_string().into_bytes()).unwrap();
        assert_eq!(doc.head["snapshot"], "s");
        assert!(doc.head["payload"].is_null());
        let of: Vec<(&str, &[u8])> = doc.indices().collect();
        assert_eq!((of[0].0, of[1].0, of.len()), ("i", "odd", 2));
        assert_eq!(crate::jsonin::from_slice::<J>(of[0].1).unwrap(), v["payload"]["i"]);
        assert_eq!(Doc::shards(of[0].1).unwrap()[0].size(), (1, 3));
        assert!(Doc::shards(of[1].1).is_none() && referenced(&doc, &mut HashSet::new()).is_none());
        for bad in [
            r#"{"payload": 1}"#,
            r#"{"payload": {"i": {"shards": []}, "i": {"shards": []}}}"#,
        ] {
            let doc = Doc::new(bad.into()).unwrap();
            assert!(referenced(&doc, &mut HashSet::new()).is_none());
        }
        assert!(Doc::new(b"[1]".to_vec()).is_err() && Doc::new(b"{ torn".to_vec()).is_err());
    }

    #[test]
    fn markers_of_the_first_release_get_more_time() {
        let hour = |h: u64| util::now_ms() as u64 - h * 3600 * 1000;
        let v1 =
            |h| json!({"snapshot": "s", "state": "IN_PROGRESS", "start_time_in_millis": 1, "heartbeat_ms": hour(h)});
        assert!(!is_stale(&v1(2)) && is_stale(&v1(25)));
        // its collection lock is refreshed with every file it deletes, and ours by a thread
        assert!(is_stale(
            &json!({"snapshot": "s", "state": "IN_PROGRESS", "heartbeat_ms": hour(1)})
        ));
        let mut own = v1(1);
        own["run"] = json!("r");
        assert!(is_stale(&own));
    }

    #[test]
    fn a_snapshot_name_is_claimed_exactly_once() {
        let (st, d) = store();
        let wins: Vec<Claim> = rdb_common::thread::scope(|s| {
            let hs: Vec<_> = (0..8).map(|_| s.spawn(|| acquire(&st, "snap-x.json"))).collect();
            hs.into_iter().filter_map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(wins.len(), 1);
        // a finished snapshot is never replaced, however old it is, nor is a damaged one
        st.put("snap-done.json", snap_doc("done", "u/0/seg-1").to_string().as_bytes())
            .unwrap();
        assert!(acquire(&st, "snap-done.json").is_none());
        st.put("snap-bad.json", b"{ torn").unwrap();
        assert!(acquire(&st, "snap-bad.json").is_none());
        drop(wins);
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
        let h = acquire(&st, "snap-x.json").expect("stale marker replaced");
        // a live marker blocks a second claim
        assert!(acquire(&st, "snap-x.json").is_none());
        drop(h);
        assert_eq!(st.head("snap-x.json").unwrap(), None);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn many_servers_take_over_one_dead_marker_once() {
        for _ in 0..20 {
            let (st, d) = store();
            st.put(
                "snap-x.json",
                json!({"state": "IN_PROGRESS", "heartbeat_ms": 1})
                    .to_string()
                    .as_bytes(),
            )
            .unwrap();
            let wins: Vec<Claim> = rdb_common::thread::scope(|s| {
                let hs: Vec<_> = (0..6).map(|_| s.spawn(|| acquire(&st, "snap-x.json"))).collect();
                hs.into_iter().filter_map(|h| h.join().unwrap()).collect()
            });
            assert!(wins.len() <= 1, "{}", wins.len());
            for w in &wins {
                w.update(|_| {}).unwrap();
                w.check().unwrap();
            }
            drop(wins);
            let _ = std::fs::remove_dir_all(d);
        }
    }

    /// A store whose next deletion fails, or that does something before it reads an object.
    struct Odd {
        inner: Store,
        broken: AtomicBool,
        before_get: Box<dyn Fn(&dyn ObjectStore, &str) + Send + Sync>,
    }

    impl ObjectStore for Odd {
        fn put(&self, n: &str, d: &[u8]) -> EsResult<()> {
            self.inner.put(n, d)
        }
        fn get(&self, n: &str) -> EsResult<Option<Vec<u8>>> {
            (self.before_get)(&*self.inner, n);
            self.inner.get(n)
        }
        fn list(&self, p: &str) -> EsResult<Vec<String>> {
            self.inner.list(p)
        }
        fn delete(&self, n: &str) -> EsResult<()> {
            match self.broken.swap(false, Ordering::SeqCst) {
                true => Err(EsError::new(503, "storage_exception", "not now")),
                false => self.inner.delete(n),
            }
        }
        fn describe(&self) -> String {
            "odd".into()
        }
        fn put_if_absent(&self, n: &str, d: &[u8]) -> EsResult<bool> {
            self.inner.put_if_absent(n, d)
        }
        fn head(&self, n: &str) -> EsResult<Option<u64>> {
            self.inner.head(n)
        }
    }

    #[test]
    fn a_dead_marker_is_removed_at_the_second_try() {
        let (inner, d) = store();
        let old = json!({"state": "IN_PROGRESS", "heartbeat_ms": 1}).to_string();
        inner.put("snap-x.json", old.as_bytes()).unwrap();
        let st = Odd {
            inner: inner.clone(),
            broken: AtomicBool::new(true),
            before_get: Box::new(|_, _| {}),
        };
        assert!(remove_dead(&st, "snap-x.json", old.as_bytes()).is_err());
        assert!(remove_dead(&st, "snap-x.json", old.as_bytes()).unwrap());
        assert_eq!(inner.head("snap-x.json").unwrap(), None);
        let _ = std::fs::remove_dir_all(d);
    }

    /// The marker of a dead creator is replaced by that of a new one while it is being deleted.
    #[test]
    fn a_deletion_leaves_the_marker_of_a_new_snapshot() {
        let (inner, d) = store();
        let of = |uuid: &str, at: u64| {
            json!({"state": "IN_PROGRESS", "snapshot": "x", "uuid": uuid, "run": "r", "heartbeat_ms": at}).to_string()
        };
        inner.put("snap-x.json", of("old", 1).as_bytes()).unwrap();
        let reads = std::sync::atomic::AtomicU32::new(0);
        let new = of("new", util::now_ms() as u64);
        let put = new.clone();
        let st: Store = Arc::new(Odd {
            inner: inner.clone(),
            broken: AtomicBool::new(false),
            before_get: Box::new(move |st, n| {
                // (it was read once by then, for its uuid)
                if n == "snap-x.json" && reads.fetch_add(1, Ordering::SeqCst) == 1 {
                    st.put(n, put.as_bytes()).unwrap();
                }
            }),
        });
        let snaps = [("x".to_string(), Some("old".to_string()))];
        delete_snapshots(&st, "r", &snaps, &Identity::default(), &|_| Ok(HashSet::new())).unwrap();
        assert_eq!(inner.get("snap-x.json").unwrap().as_deref(), Some(new.as_bytes()));
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn a_damaged_repository_gets_no_new_uuid() {
        let (st, d) = store();
        let u = ensure_repo_uuid(&*st).unwrap();
        assert_eq!(ensure_repo_uuid(&*st).unwrap(), u);
        for damaged in ["{", "{}", r#"{"uuid":5}"#] {
            st.put(REPO_FILE, damaged.as_bytes()).unwrap();
            assert_eq!(ensure_repo_uuid(&*st).unwrap_err().typ, "repository_exception");
        }
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn nobody_waits_for_the_lock_of_a_server_that_stops() {
        let (st, d) = store();
        let _lock = acquire(&st, GC_LOCK).unwrap();
        let me = Identity {
            stop: Some(Arc::new(AtomicBool::new(true))),
            ..Default::default()
        };
        let t = Instant::now();
        assert!(wait_no_gc(&*st, "r", "s", &me).is_err());
        assert!(wait_not_deleted(&*st, "r", "s", &me).is_err());
        assert!(delete_snapshots(&st, "r", &[], &me, &|_| Ok(HashSet::new())).is_err());
        assert!(t.elapsed() < GC_WAIT, "{:?}", t.elapsed());
        drop(_lock);
        let _ = std::fs::remove_dir_all(d);
    }

    /// (the steady clock stands still while the machine sleeps)
    #[test]
    fn silence_is_counted_through_a_sleep() {
        let (st, d) = store();
        let a = acquire(&st, "snap-x.json").unwrap();
        a.check().unwrap();
        let asleep = Since(Instant::now(), util::now_ms() as u64 - FENCE.as_millis() as u64 - 1000);
        assert!(asleep.elapsed() > FENCE && Since::now().elapsed() < FENCE);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn a_holder_whose_marker_was_taken_cannot_finish() {
        let (st, d) = store();
        let a = acquire(&st, "snap-x.json").unwrap();
        let other = json!({"state": "IN_PROGRESS", "uuid": "other", "heartbeat_ms": util::now_ms() as u64});
        st.put("snap-x.json", other.to_string().as_bytes()).unwrap();
        assert!(a
            .finish(snap_doc("x", "u/0/seg-1").to_string().as_bytes(), &HashSet::new())
            .is_err());
        // nor does it remove the file of the new holder
        let v: J = crate::jsonin::from_slice(&st.get("snap-x.json").unwrap().unwrap()).unwrap();
        assert_eq!(v["uuid"], "other");
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn the_heartbeat_runs_by_itself_and_sees_an_abort() {
        let (st, d) = store();
        let a = acquire(&st, "snap-x.json").unwrap();
        let beat = |st: &Store| {
            let v: J = crate::jsonin::from_slice(&st.get("snap-x.json").unwrap().unwrap()).unwrap();
            (
                v["heartbeat_ms"].as_u64().unwrap(),
                v["uuid"].as_str().unwrap().to_string(),
            )
        };
        let (t0, uuid) = beat(&st);
        st.put(&format!("abort-{uuid}"), b"{}").unwrap();
        let end = Instant::now() + Duration::from_secs(10);
        while (beat(&st).0 == t0 || !a.aborted()) && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(beat(&st).0 > t0 && a.aborted());
        drop(a);
        assert!(st.list("").unwrap().is_empty());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn collection_deletes_only_unreferenced_blobs() {
        let (st, d) = store();
        st.put("snap-a.json", snap_doc("a", "u/0/seg-1").to_string().as_bytes())
            .unwrap();
        st.put(&blob_name("u/0/seg-1", "seg"), b"abc").unwrap();
        st.put(&blob_name("u/0/seg-2", "seg"), b"old").unwrap();
        let c = delete(&st, "missing").unwrap();
        assert_eq!((c.blobs, c.bytes, c.skipped), (1, 3, false));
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
            assert!(delete(&st, "a").unwrap().skipped);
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
        delete(&st, "whatever").unwrap();
        assert!(st.list("snap-").unwrap().is_empty() && st.list("blobs/").unwrap().is_empty());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn a_running_collection_blocks_a_second_one_and_a_stale_lock_does_not() {
        let (st, d) = store();
        let live = acquire(&st, GC_LOCK).unwrap();
        assert_eq!(
            delete(&st, "a").unwrap_err().typ,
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
        delete(&st, "a").unwrap();
        let _ = std::fs::remove_dir_all(d);
    }

    /// A store whose `put_if_absent` does it, as asked or not, and answers with `.1`.
    struct Plain(FsStore, EsResult<bool>);

    impl ObjectStore for Plain {
        fn put(&self, n: &str, d: &[u8]) -> EsResult<()> {
            self.0.put(n, d)
        }
        fn get(&self, n: &str) -> EsResult<Option<Vec<u8>>> {
            self.0.get(n)
        }
        fn list(&self, p: &str) -> EsResult<Vec<String>> {
            self.0.list(p)
        }
        fn delete(&self, n: &str) -> EsResult<()> {
            self.0.delete(n)
        }
        fn describe(&self) -> String {
            String::new()
        }
        fn put_if_absent(&self, n: &str, d: &[u8]) -> EsResult<bool> {
            self.0.put(n, d)?;
            self.1.clone()
        }
        fn head(&self, n: &str) -> EsResult<Option<u64>> {
            self.0.head(n)
        }
    }

    #[test]
    fn a_claim_without_an_answer_leaves_no_file() {
        let (plain, d) = store();
        let lost: Store = Arc::new(Plain(
            FsStore::new(&d).unwrap(),
            Err(EsError::new(503, "storage_exception", "no answer")),
        ));
        assert!(Claim::acquire(&lost, GC_LOCK, marker(), &Identity::default(), false).is_err());
        assert!(acquire(&plain, GC_LOCK).is_some());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn verification_needs_conditional_writes() {
        let (st, d) = store();
        verify(&*st, "a").unwrap();
        end_verify(&*st, "a").unwrap();
        assert!(st.list("").unwrap().is_empty());
        let e = verify(&Plain(FsStore::new(&d).unwrap(), Ok(true)), "b").unwrap_err();
        assert!(e.reason.contains("conditional writes"), "{}", e.reason);
        assert_eq!(ensure_repo_uuid(&*st).unwrap(), ensure_repo_uuid(&*st).unwrap());
        let _ = std::fs::remove_dir_all(d);
    }
}
