//! The kv module (`rdb-kv`, the Redis protocol) inside the server: its users are the server's, its memory is
//! carved out of the server's limit, its data lives in `<data dir>/kv`; hashes under a declared prefix are
//! documents of a search index, and a stream can feed an index (a sink); `/_kv` and `/_queue` reach it over HTTP.
use crate::auth::{self, Role};
use crate::embed::Core;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::settings::{Config, Error, KvConfig, Memory};
use crate::snaprepo::Store;
use crate::util::object;
use rdb_common::log::{Level, Module};
use rdb_common::sync::{Arc, Mutex, Weak};
use rdb_kv::ctx::HashChange;
use rdb_kv::resp::Reply;
use serde_json::{json, Value as J};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// The keys of the kv module cannot be captured for a snapshot.
pub(crate) fn no_capture(why: String) -> EsError {
    EsError::new(429, "circuit_breaking_exception", format!("the keys of kv: {why}"))
}

/// Gives the kv module its memory. With `maxmemory` set, it comes off the server's limit and, in proportion, off
/// the parts of it that were set. Without, the module and the search share the limit: see [`balance`].
pub fn carve_memory(cfg: &mut Config) -> Result<(), Error> {
    let Some(k) = cfg.kv.clone() else { return Ok(()) };
    let full = Memory::of(cfg)?.limit;
    let Some(kv) = k.maxmemory else {
        // shared: the keys may take all but the floor of the search, the caches of the search give way to them
        // (`balance`); memory_limit stays whole
        let floor = search_floor(full);
        if floor + (64 << 20) > full {
            return Err(Error::Config(format!(
                "memory_limit ({full} bytes) is too small for the kv module next to the search"
            )));
        }
        SHARED.store(full, Ordering::Relaxed);
        if let Some(k) = cfg.kv.as_mut() {
            k.maxmemory = Some(full - floor);
        }
        return Ok(());
    };
    SHARED.store(0, Ordering::Relaxed);
    if kv.saturating_add(64 << 20) > full {
        return Err(Error::Config(format!(
            "kv maxmemory ({kv} bytes) leaves less than 64MB of memory_limit ({full} bytes)"
        )));
    }
    let rest = full - kv;
    let scale = |v: Option<usize>| v.map(|x| (x as u128 * rest as u128 / full as u128) as usize);
    cfg.memory_limit = Some(rest);
    cfg.block_cache_size = scale(cfg.block_cache_size);
    cfg.query_memory = scale(cfg.query_memory);
    cfg.ingest_memory = scale(cfg.ingest_memory);
    if let Some(k) = cfg.kv.as_mut() {
        k.maxmemory = Some(kv);
    }
    Ok(())
}

/// memory_limit when the kv module and the search share it (no `--kv-maxmemory`), else 0.
static SHARED: AtomicUsize = AtomicUsize::new(0);

/// What the search keeps of a shared memory_limit whatever the keys hold: 18%, at least 64MB.
pub fn search_floor(full: usize) -> usize {
    (full / 100 * 18).max(64 << 20)
}

/// The share of a shared memory_limit the search may hold while the keys hold `kv_used`: the rest, never less
/// than the floor.
pub fn search_room(full: usize, kv_used: usize) -> usize {
    full.saturating_sub(kv_used).max(search_floor(full))
}

/// Shared memory: every 200 ms the caches of the search are fitted into what the keys leave. Their caps follow
/// the room in proportion (the structure cache 45% of it, as of a whole limit), and what they hold above it is
/// evicted, the block cache first.
fn balance(kv: Arc<rdb_kv::Kv>, core: Weak<Core>, full: usize, stop: Arc<AtomicBool>) {
    let structs_cap = crate::index::STRUCTS.cap.load(Ordering::Relaxed);
    while !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(200));
        let Some(core) = core.upgrade() else { return };
        let room = search_room(full, kv.used_memory());
        let cap = (structs_cap as u128 * room as u128 / full as u128) as usize;
        crate::index::STRUCTS.cap.store(cap, Ordering::Relaxed);
        // (the caches of the search: 60% of their room, as of a whole limit: structures 45, blocks 15)
        let caches = room / 100 * 60;
        let cache = &core.api().cache;
        let held = cache.bytes() + crate::index::STRUCTS.stats().1;
        if held > caches {
            let n = cache.shrink(held - caches);
            if n < held - caches {
                crate::index::STRUCTS.shrink(held - caches - n);
            }
        }
    }
}

/// The running module.
pub struct Running {
    server: Option<rdb_kv::Server>,
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl Running {
    pub fn addr(&self) -> std::net::SocketAddr {
        self.server
            .as_ref()
            .map(|s| s.addr)
            .unwrap_or_else(|| ([0, 0, 0, 0], 0).into())
    }

    pub fn stop(mut self) {
        // (clients first: the threads that would take the writes from this node end)
        if let Some(s) = self.server.take() {
            s.stop();
        }
        self.stop.store(true, Ordering::Relaxed);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

/// Changes the entry `key` of the kv module, which is made from the state `s`, if it is still what it is there; whether
/// it was changed. The leader that read `s` may have stood still since, and another one has chosen another primary:
/// written over that, the old one would be the primary again, and what the new one had accepted would be lost.
fn change(node: &crate::cluster::Node, s: &crate::cluster::CState, key: &str, to: Option<J>) -> bool {
    let seen = s.meta.get("kv").and_then(|m| m.get(key));
    node.server
        .meta_replace("kv", key, seen.map(|e| &**e), to)
        .unwrap_or(false)
}

/// In `always` a write is acknowledged once a replica has it. A primary without one goes on alone, but the state says so
/// first (`alone`): a replica that comes back, or was still taking the keys, is behind then, and does not take its place
/// before it was waited for ([`COME_BACK`]). Else what was acknowledged meanwhile would be gone.
fn tell_alone(kv: &rdb_kv::Kv, node: &crate::cluster::Node, s: &crate::cluster::CState, key: &str) {
    if kv.cfg.min_replicas == 0 || kv.is_leaving() {
        return;
    }
    let Some(entry) = s.meta.get("kv").and_then(|m| m.get(key)) else {
        return;
    };
    let mut e = (**entry).clone();
    let said = e["alone"] == json!(true);
    if kv.repl.ready() == 0 {
        // (said or not: the state of this node may be an old one, the masters have the word)
        if !kv.alone.load(Ordering::SeqCst) {
            e["alone"] = json!(true);
            if change(node, s, key, Some(e)) {
                kv.alone.store(true, Ordering::SeqCst);
                rdb_common::log!(Module::Core, Level::Warn, "kv: this primary has no replica: no other node takes its place before it was waited for"; seconds = COME_BACK.as_secs());
            }
        }
    } else if said {
        // (from here on a write waits for a replica. Those acknowledged before this are all up to the end)
        kv.alone.store(false, Ordering::SeqCst);
        if kv.repl.wait(kv.repl.end(), 1, Some(Duration::from_secs(1))) > 0 {
            if let Some(o) = e.as_object_mut() {
                o.remove("alone");
            }
            change(node, s, key, Some(e));
        }
    }
}

/// Before this node leaves the cluster: it takes no more writes, and waits until a replica has the last of them. The
/// state then says that its shard may go to another node at once. A node that just left could still take writes for
/// the rest of its lease, while the next primary took others. A replica that is still taking the keys is waited for until
/// `end`, with writes going on.
pub(crate) fn leave(kv: &rdb_kv::Kv, node: &crate::cluster::Node, end: Instant) {
    const LAST: Duration = Duration::from_secs(5);
    let follows = || kv.repl.replica.load(Ordering::Relaxed);
    let has_others = || {
        let s = node.sm.get();
        let (count, members) = layout(&s);
        let shard = |n: &str| members.get(n).copied();
        let mut nodes = s.nodes.iter().filter(|(_, n)| n.alive && !n.kv.is_empty());
        nodes.any(|(name, _)| *name != node.conf.id && (count == 1 || shard(name) == shard(&node.conf.id)))
    };
    while !follows() && kv.repl.ready() == 0 && Instant::now() + LAST < end && has_others() {
        std::thread::sleep(Duration::from_millis(100));
    }
    kv.give_up_lease();
    if follows() {
        return;
    }
    // (writes that had passed the check)
    std::thread::sleep(Duration::from_millis(100));
    let until = end;
    let end = kv.repl.end();
    let has = || kv.repl.replicas().iter().map(|r| r.1).max();
    // (as long as one gets nearer to the end: one that hangs is not worth a shard without a primary)
    let followed = loop {
        let before = has();
        if kv.repl.wait(end, 1, Some(LAST)) > 0 {
            break true;
        }
        if has() <= before || Instant::now() + LAST > until {
            break false;
        }
    };
    if !followed {
        rdb_common::log!(
            Module::Core,
            Level::Warn,
            "kv: this node leaves before a replica has its last records"
        );
    }
    let s = node.sm.get();
    let (count, members) = layout(&s);
    let shard = members.get(&node.conf.id).copied().unwrap_or(0);
    let key = primary_key(count, shard);
    let entry = s.meta.get("kv").and_then(|m| m.get(&key)).map(|e| (**e).clone());
    if let Some(mut e) = entry.filter(|e| e["node"] == json!(node.conf.id)) {
        // (a node behind this takes the shard only when this one does not come back)
        e["off"] = json!(end);
        if let Some(o) = e.as_object_mut() {
            // (the offset says it better)
            o.remove("alone");
        }
        if followed {
            e["left"] = json!(true);
        }
        change(node, &s, &key, Some(e));
    }
}

/// The user nodes of a cluster replicate with.
const CLUSTER_USER: &str = "_ryntar_cluster";

/// Its password: made from the cluster secret, which does not go over the kv port. That port has no TLS, and whoever
/// saw the secret there could act as a node on the port that has it.
fn kv_password(secret: &str) -> String {
    use sha2::Digest;
    let mut h = sha2::Sha256::new();
    h.update(b"ryntar kv replication\0");
    h.update(secret.as_bytes());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// What this node logs in with at the kv ports of the others. Without TLS the secret is in clear on every port, and
/// nodes of a version before 1.3.1 know nothing else.
fn cluster_login(secret: String, tls: bool) -> (String, String) {
    let pass = if tls { kv_password(&secret) } else { secret };
    (CLUSTER_USER.to_string(), pass)
}

fn auth_fn(secret: Option<String>) -> Option<Arc<rdb_kv::AuthFn>> {
    if !auth::clients_enabled() {
        return None;
    }
    let known: Vec<String> = secret.into_iter().flat_map(|s| [kv_password(&s), s]).collect();
    Some(Arc::new(move |user: &str, pass: &str| {
        if user == CLUSTER_USER {
            let hit = |s: &String| crate::auth::ct_eq(s.as_bytes(), pass.as_bytes());
            return known.iter().any(hit).then_some(true);
        }
        // (who may not read over HTTP may not here: one with rights on some indices only, or one who only watches)
        auth::verify(user, pass)
            .filter(|r| *r >= Role::Read)
            .map(|r| r >= Role::Write)
    }))
}

/// Hash changes go to a thread that indexes them in batches (a command does not wait for the index). The queue holds
/// each key once, however often it changed; its fields are read when it is indexed. It has a limit ([`Pending::most`]):
/// beyond it only the time is noted, and the hashes, and the documents without one, are looked for later.
#[derive(Default)]
struct Pending {
    /// an index was declared here by another node: every hash is looked at
    declared: AtomicBool,
    /// hashes changed since [`UP_TO`] was written last
    changed: AtomicBool,
    q: Mutex<Queue>,
    more: rdb_common::sync::Condvar,
}

#[derive(Default)]
struct Queue {
    order: std::collections::VecDeque<Arc<Change>>,
    known: std::collections::HashSet<Arc<Change>>,
    /// Changes of keys whose slots are on their way here: tried again when the slots changed, the others need not wait
    /// for them.
    moving: std::collections::HashSet<Change>,
    /// about what the changes take
    bytes: usize,
    /// when the first one came that was not taken in, in ms: the look for them begins there, however long the queue was
    /// full
    behind: Option<u64>,
    /// the indices that take nothing now, and what they wait with
    shut: std::collections::HashMap<Arc<str>, Shut>,
    /// what the changes in `shut` take, a part of `bytes`
    shut_bytes: usize,
}

/// An index that is closed, blocked for writes or away: its changes stand in nobody's way, and one of them is tried now
/// and then.
struct Shut {
    waiting: std::collections::HashSet<Change>,
    /// As [`Queue::behind`], of this index.
    behind: Option<u64>,
    /// Its documents are to be looked through.
    look: bool,
    next: Instant,
    pause: Duration,
}

/// Where changes come from.
#[derive(Clone, Copy)]
enum Origin {
    /// Commands. `all`: the prefixes of all indices tell their documents.
    Commands { all: bool },
    /// They were tried.
    Again,
    /// A look at the hashes that changed since this time, in ms.
    Walk(u64),
}

/// A change in the queue: told from others by its index and its key.
struct Change(HashChange);

impl Change {
    fn bytes(&self) -> usize {
        self.0.key.capacity() + 160
    }

    /// Whether [`stale_docs`] would find the document of this one: it knows the documents of an index by the prefix.
    fn is_found(&self) -> bool {
        let key = std::str::from_utf8(&self.0.key);
        !self.0.gone || key.is_ok_and(|k| !k.contains(char::REPLACEMENT_CHARACTER))
    }
}

impl PartialEq for Change {
    fn eq(&self, o: &Change) -> bool {
        self.0.key == o.0.key && self.0.index == o.0.index
    }
}

impl Eq for Change {}

impl std::hash::Hash for Change {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        (&self.0.index, &self.0.key).hash(h);
    }
}

impl Pending {
    /// How many bytes of changes may wait.
    fn most() -> usize {
        match crate::memgov::GOV.ceiling() {
            0 => 64 << 20,
            c => (c / 32).clamp(1 << 20, 64 << 20),
        }
    }

    fn add(&self, changes: Vec<HashChange>, from: Origin) {
        // (without the memory for them they are looked for later, like those that are too many)
        let bytes = 3 * changes.iter().map(|c| c.key.capacity() + 160).sum::<usize>();
        let most = match crate::memgov::left() > bytes {
            true => Pending::most(),
            false => 0,
        };
        crate::memgov::granted(bytes);
        let now = crate::util::now_ms() as u64;
        // (the time a look for it has to begin at, if it can be found later)
        let later = |c: &Change| match from {
            Origin::Commands { all } => (!c.0.gone || all && c.is_found()).then_some(now),
            Origin::Again => None,
            Origin::Walk(since) => Some(since),
        };
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        let q = &mut *q;
        for c in changes.into_iter().map(Change) {
            if let Some(shut) = q.shut.get_mut(&c.0.index) {
                if q.shut_bytes >= most / 2 && !shut.waiting.contains(&c) {
                    if let Some(t) = later(&c) {
                        shut.behind = Some(shut.behind.map_or(t, |b| b.min(t)));
                        continue;
                    }
                }
                q.put_aside(c);
                continue;
            }
            let c = Arc::new(c);
            if q.known.contains(&c) {
                continue;
            }
            // (those of indices that are shut leave half of the room to the others)
            let full = q.bytes - q.shut_bytes >= most - q.shut_bytes.min(most / 2);
            if full && matches!(from, Origin::Commands { .. }) {
                if let Some(t) = later(&c) {
                    q.behind.get_or_insert(t);
                    continue;
                }
            }
            q.bytes += c.bytes();
            q.order.push_back(c.clone());
            q.known.insert(c);
        }
        self.more.notify_one();
    }

    /// The index takes nothing now: these changes wait with it, and all that come. `look`: its documents are to be looked
    /// through once it does.
    fn shut(&self, index: &Arc<str>, changes: Vec<HashChange>, look: bool) {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        let shut = q.shut.entry(index.clone()).or_insert_with(|| Shut {
            waiting: Default::default(),
            behind: None,
            look: false,
            next: Instant::now() + PAUSE,
            pause: PAUSE,
        });
        shut.look |= look;
        changes.into_iter().for_each(|c| q.put_aside(Change(c)));
    }

    fn is_shut(&self, index: &str) -> bool {
        self.q
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .shut
            .contains_key(index)
    }

    /// The shut indices it is time to try.
    fn due(&self) -> Vec<Arc<str>> {
        let q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        let due = q.shut.iter().filter(|(_, s)| s.next <= now);
        due.map(|(n, _)| n.clone()).collect()
    }

    /// One of the changes that wait with a shut index, to try it with.
    fn one_of(&self, index: &str) -> Option<HashChange> {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        let waiting = &mut q.shut.get_mut(index)?.waiting;
        let key = waiting.iter().next()?.0.clone();
        let c = waiting.take(&Change(key))?;
        q.bytes -= c.bytes();
        q.shut_bytes -= c.bytes();
        Some(c.0)
    }

    /// It is shut still.
    fn stays_shut(&self, index: &str) {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = q.shut.get_mut(index) {
            s.pause = (s.pause * 2).min(10 * PAUSE);
            s.next = Instant::now() + s.pause;
        }
    }

    /// It takes changes again: what waited with it is in the queue. Since when its hashes are to be looked for, and
    /// whether its documents are.
    fn open(&self, index: &str) -> (Option<u64>, bool) {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        let Some(s) = q.shut.remove(index) else {
            return (None, false);
        };
        for c in s.waiting.into_iter().map(Arc::new) {
            let bytes = c.bytes();
            q.shut_bytes -= bytes;
            match q.known.insert(c.clone()) {
                true => q.order.push_back(c),
                false => q.bytes -= bytes,
            }
        }
        (s.behind, s.look || s.behind.is_some())
    }

    /// The indices that do not have all that changed; None: it may be any of them.
    fn late(&self) -> Option<Vec<Arc<str>>> {
        let q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        let rest = q.order.is_empty() && q.moving.is_empty() && q.behind.is_none();
        rest.then(|| q.shut.keys().cloned().collect())
    }

    /// Changes of keys whose slots are on their way here.
    fn add_moving(&self, changes: Vec<HashChange>) {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        for c in changes.into_iter().map(Change) {
            let bytes = c.bytes();
            if q.moving.insert(c) {
                q.bytes += bytes;
            }
        }
    }

    /// The slots changed: those that waited for that are changes like others again.
    fn moved(&self) {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        for c in std::mem::take(&mut q.moving) {
            let c = Arc::new(c);
            match q.known.insert(c.clone()) {
                true => q.order.push_back(c),
                false => q.bytes -= c.bytes(),
            }
        }
    }

    /// Whether there are so many that no more may come: those that nothing would find later.
    fn is_crowded(&self) -> bool {
        self.q.lock().unwrap_or_else(|p| p.into_inner()).bytes > 2 * Pending::most()
    }

    /// No change waits, or is still to be looked for.
    fn is_done(&self) -> bool {
        self.late().is_some_and(|l| l.is_empty())
    }

    fn is_idle(&self) -> bool {
        self.q.lock().unwrap_or_else(|p| p.into_inner()).order.is_empty()
    }

    /// Since when changes were not taken in, once none waits: from now on they are.
    fn was_behind(&self) -> Option<u64> {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        match q.order.is_empty() {
            true => q.behind.take(),
            false => None,
        }
    }

    /// Up to `n` changes, the oldest first; waits a little for one. Those of indices that are shut go to the others that
    /// wait with them.
    fn take(&self, n: usize) -> Vec<HashChange> {
        let q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        let (mut q, _) = self
            .more
            .wait_timeout_while(q, Duration::from_millis(200), |q| q.order.is_empty())
            .unwrap_or_else(|p| p.into_inner());
        let mut part = Vec::new();
        while part.len() < n {
            let Some(c) = q.order.pop_front() else { break };
            q.known.remove(&c);
            q.bytes -= c.bytes();
            let Some(c) = Arc::into_inner(c) else { continue };
            match q.shut.contains_key(&c.0.index) {
                true => q.put_aside(c),
                false => part.push(c.0),
            }
        }
        if q.order.is_empty() {
            (q.order, q.known) = Default::default();
        }
        part
    }
}

impl Queue {
    /// Puts a change where its index, which is shut, waits.
    fn put_aside(&mut self, c: Change) {
        let bytes = c.bytes();
        if self.shut.get_mut(&c.0.index).is_some_and(|s| s.waiting.insert(c)) {
            self.bytes += bytes;
            self.shut_bytes += bytes;
        }
    }
}

struct Indexer(Arc<Pending>, Weak<rdb_kv::Kv>);

impl rdb_kv::Hooks for Indexer {
    fn hashes(&self, changes: Vec<HashChange>) -> bool {
        let kv = self.1.upgrade();
        let all = kv.is_some_and(|kv| kv.indices().iter().all(|(_, p)| !p.is_empty()));
        self.0.changed.store(true, Ordering::Relaxed);
        self.0.add(changes, Origin::Commands { all });
        self.0.is_crowded()
    }
}

/// The status and the body of a request to this server.
fn ask(core: &Core, method: &str, path: &str, query: &[(&str, &str)], body: Vec<u8>) -> (u16, J) {
    let kind = if path == "/_bulk" {
        "application/x-ndjson"
    } else {
        "application/json"
    };
    let req = Request {
        method: method.into(),
        path: path.into(),
        query: query.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        headers: vec![("content-type".into(), kind.into())],
        body,
    };
    let r = core.execute(&req);
    let tree = crate::api::guarded_reading(|| Ok(crate::jsonin::from_slice(&r.body).map_err(|e| e.to_string())));
    match tree {
        Ok(Ok(v)) => (r.status, v),
        Ok(Err(e)) => (r.status.max(500), json!(e)),
        // (it is done, but nobody can tell how: whoever asked does it again)
        Err(e) => (e.status, json!(e.reason)),
    }
}

/// The answer, or the status and the text of the error.
fn bulk(core: &Core, body: Vec<u8>) -> Result<J, (u16, String)> {
    match ask(core, "POST", "/_bulk", &[], body) {
        (0..=299, v) => Ok(v),
        (st, v) => Err((st, v.to_string())),
    }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// [`text`] of bytes nobody else needs.
fn own(b: Vec<u8>) -> String {
    String::from_utf8(b).unwrap_or_else(|e| text(e.as_bytes()))
}

/// About the bytes one `_bulk` request of this module may have.
const BATCH: usize = 8 << 20;

/// The bulk lines of the first hash changes, and how many those are: each key as it is now, whatever the change was. An
/// error when there is no memory for them: a hash is held some times over while its line is made.
fn hash_lines(kv: &rdb_kv::Kv, changes: &[HashChange]) -> EsResult<(Vec<u8>, usize)> {
    crate::api::guarded_reading(|| {
        let mut out = Vec::new();
        let line = |out: &mut Vec<u8>, v: &J| {
            let _ = serde_json::to_writer(&mut *out, v);
            out.push(b'\n');
        };
        for (i, c) in changes.iter().enumerate() {
            // (the answer has an item for each)
            if out.len() >= BATCH || i >= 1000 {
                return Ok((out, i));
            }
            let meta = json!({"_index": *c.index, "_id": text(&c.key)});
            let at = out.len();
            line(&mut out, &json!({"index": meta}));
            // (written from the hash itself: it may be most of the memory. Two names that are no UTF-8 can become one)
            let mut names = std::collections::HashSet::new();
            let mut sep = b'{';
            let there = kv.hash_fields(&c.key, |k, v| {
                let k = String::from_utf8_lossy(k);
                if matches!(k, std::borrow::Cow::Owned(_)) && !names.insert(k.to_string()) {
                    return;
                }
                out.push(std::mem::replace(&mut sep, b','));
                let _ = serde_json::to_writer(&mut out, &k);
                out.push(b':');
                let _ = serde_json::to_writer(&mut out, &String::from_utf8_lossy(v));
            });
            if there {
                out.extend_from_slice(b"}\n");
            } else {
                out.truncate(at);
                line(&mut out, &json!({"delete": meta}));
            }
        }
        Ok((out, changes.len()))
    })
}

/// The body of a request as a tree; `null`: it is none.
fn body_tree(req: &Request) -> EsResult<J> {
    crate::api::guarded_reading(|| Ok(crate::util::read_deep(&req.body).unwrap_or(J::Null)))
}

/// The type of the error of a request that takes more memory than there is, unlike one that found the server short of it.
const TOO_MUCH: &str = "circuit_breaking_exception";

/// Held from reading hashes until they are indexed: `_bulk` knows no order of its own, and one that read a hash
/// earlier must not write it later.
static INDEXING: rdb_common::sync::Turn = rdb_common::sync::Turn::new();

/// Hashes that an index will never take: how many, and why it does not take the first of them.
#[derive(Default)]
struct Refused {
    n: usize,
    why: Vec<String>,
}

impl Refused {
    fn push(&mut self, c: &HashChange, why: impl FnOnce() -> String) {
        self.n += 1;
        if self.why.len() < 10 {
            let why = why();
            let why = crate::util::shortened(&why);
            self.why.push(format!("{}/{}: {why}", c.index, text(&c.key)));
        }
    }

    fn append(&mut self, o: Refused) {
        self.n += o.n;
        let more = 10usize.saturating_sub(self.why.len());
        self.why.extend(o.why.into_iter().take(more));
    }
}

/// Whether an item was refused because of the state its index is in, which ends: a write block, or it is closed or away.
fn is_shut(status: u64, error: &J) -> bool {
    status == 503
        || matches!(
            error["type"].as_str(),
            Some("cluster_block_exception" | "index_closed_exception")
        )
}

/// What became of hash changes that are not in the index.
#[derive(Default)]
struct NotIndexed {
    /// To try again: the server is busy.
    again: Vec<HashChange>,
    /// Their index takes nothing now.
    shut: Vec<HashChange>,
    /// Their slots are on the way here.
    moving: Vec<HashChange>,
    /// Another shard has their slots now. What was copied there is indexed there, but a key that was deleted before that
    /// was not copied: the shard has to be told.
    elsewhere: Vec<HashChange>,
    /// The index will never take them.
    refused: Refused,
}

impl NotIndexed {
    /// Puts them where they wait; how many are tried again after a pause.
    fn keep(self, kv: &Arc<rdb_kv::Kv>, p: &Pending) -> usize {
        let mut again = self.again;
        if !self.elsewhere.is_empty() {
            again.extend(kv.pass_on(self.elsewhere));
        }
        p.add_moving(self.moving);
        let mut shut: std::collections::HashMap<Arc<str>, Vec<HashChange>> = Default::default();
        for c in self.shut {
            shut.entry(c.index.clone()).or_default().push(c);
        }
        for (index, changes) in shut {
            p.shut(&index, changes, false);
        }
        let n = again.len();
        p.add(again, Origin::Again);
        n
    }
}

/// Indexes hash changes; those that are not in the index then.
fn index_hashes(core: &Core, kv: &rdb_kv::Kv, changes: Vec<HashChange>) -> NotIndexed {
    let _one = INDEXING.wait();
    let mut out = NotIndexed::default();
    // (a node that is no primary any more leaves its changes to the one that is; an index may be gone meanwhile)
    if kv.repl.replica.load(Ordering::Relaxed) {
        return out;
    }
    let declared: std::collections::HashSet<Arc<str>> = kv.indices().into_iter().map(|(n, _)| n).collect();
    let mut mine = Vec::new();
    for c in changes.into_iter().filter(|c| declared.contains(&c.index)) {
        match kv.place(&c.key) {
            rdb_kv::Place::Here => mine.push(c),
            rdb_kv::Place::Elsewhere => out.elsewhere.push(c),
            rdb_kv::Place::Unknown => out.moving.push(c),
        }
    }
    let (again, shut, refused) = (&mut out.again, &mut out.shut, &mut out.refused);
    // documents of hashes that their index takes no more
    let mut old: Vec<HashChange> = Vec::new();
    let mut parts = vec![mine];
    // (so many requests are made smaller: a server that has no memory at all is not asked for each hash)
    let mut halves = 16;
    // large hashes there was no memory for: the others go on without them, and before them the next time
    let mut held: Vec<HashChange> = Vec::new();
    while let Some(mut part) = parts.pop() {
        if part.is_empty() {
            continue;
        }
        let (lines, n) = match hash_lines(kv, &part) {
            Ok(x) => x,
            Err(_) if part.len() > 1 && halves > 0 => {
                halves -= 1;
                let rest = part.split_off(part.len() / 2);
                parts.push(rest);
                parts.push(part);
                continue;
            }
            Err(e) => {
                rdb_common::log!(Module::Ingest, Level::Warn, "kv: indexing hashes failed, it is tried again"; error = e.reason.as_str(), first = text(&part[0].key).as_str());
                again.append(&mut part);
                continue;
            }
        };
        // (large hashes go in more than one request)
        if n < part.len() {
            parts.push(part.split_off(n));
        }
        let r = match bulk(core, lines) {
            Ok(r) => r,
            // (one bad action, or too many bytes, and the whole request is refused: the others go without it)
            Err((400..=428 | 430..=499, e)) => {
                if part.len() > 1 {
                    let rest = part.split_off(part.len() / 2);
                    parts.push(rest);
                    parts.push(part);
                } else {
                    refused.push(&part[0], || e);
                }
                continue;
            }
            // (too much at once: the halves may fit)
            Err((429, e)) if part.len() > 1 && halves > 0 && e.contains(TOO_MUCH) => {
                halves -= 1;
                let rest = part.split_off(part.len() / 2);
                parts.push(rest);
                parts.push(part);
                continue;
            }
            Err((_, e)) => {
                rdb_common::log!(Module::Ingest, Level::Warn, "kv: indexing hashes failed, it is tried again"; error = e.as_str());
                if part.len() == 1 && held.len() < 2 && !parts.is_empty() {
                    held.append(&mut part);
                    continue;
                }
                again.append(&mut part);
                // (memory is short whatever is asked for, and that took half a minute to find out: the rest waits, too)
                again.extend(parts.drain(..).flatten());
                continue;
            }
        };
        if r["errors"].as_bool() != Some(true) {
            continue;
        }
        for (c, item) in part.into_iter().zip(r["items"].as_array().into_iter().flatten()) {
            let item = item.as_object().and_then(|o| o.values().next()).unwrap_or(&J::Null);
            match item["status"].as_u64().unwrap_or(500) {
                // (404: nothing to delete)
                0..=299 | 404 if item["error"].is_null() => {}
                st if is_shut(st, &item["error"]) => shut.push(c),
                429 | 500.. => again.push(c),
                _ => {
                    refused.push(&c, || item["error"].to_string());
                    // (what the hash was before is not what it is)
                    if !c.gone {
                        old.push(c);
                    }
                }
            }
        }
    }
    again.append(&mut held);
    for part in old.chunks(1000) {
        let mut lines = Vec::new();
        for c in part {
            let delete = json!({"delete": {"_index": *c.index, "_id": text(&c.key)}});
            lines.extend(delete.to_string().into_bytes());
            lines.push(b'\n');
        }
        // (404: there was none)
        let stays = |i: &J| !i["delete"]["error"].is_null();
        let done = bulk(core, lines).map_err(|(_, e)| e).and_then(|r| {
            let failed = r["items"].as_array().into_iter().flatten().find(|i| stays(i));
            failed.map_or(Ok(()), |i| Err(i["delete"]["error"].to_string()))
        });
        if let Err(e) = done {
            rdb_common::log!(Module::Ingest, Level::Warn, "kv: the documents of hashes that an index refused stay as they were"; error = e.as_str());
        }
    }
    out
}

/// How far [`stale_docs`] came.
#[derive(Debug, PartialEq)]
enum Seen {
    All,
    Part,
    /// The index takes nothing now.
    Shut,
}

/// Documents of a declared index whose hashes are gone: deletes that a crash, or the loss of the primary, kept
/// from the index. Given to `each` in parts, until that says no.
fn stale_docs(
    core: &Core,
    kv: &rdb_kv::Kv,
    (index, prefix): (&Arc<str>, &[u8]),
    over: &dyn Fn() -> bool,
    each: &mut dyn FnMut(Vec<HashChange>) -> bool,
) -> Seen {
    // (nothing tells its documents from those that others wrote)
    if prefix.is_empty() {
        return Seen::All;
    }
    let mut seen = Seen::All;
    let first = json!({"size": 1000, "_source": false, "sort": ["_doc"]});
    let (mut st, mut v) = ask(
        core,
        "POST",
        &format!("/{}/_search", crate::util::url_encode(index)),
        &[("scroll", "5m")],
        serde_json::to_vec(&first).unwrap_or_default(),
    );
    let mut last = J::Null;
    loop {
        if st >= 300 {
            if is_shut(st.into(), &v["error"]) {
                seen = Seen::Shut;
            } else if v["error"]["type"] != "index_not_found_exception" {
                // (no such index: nothing was indexed yet)
                seen = Seen::Part;
            }
            break;
        }
        last = v["_scroll_id"].clone();
        if v["_shards"]["failed"].as_u64().unwrap_or(0) > 0 {
            seen = Seen::Part;
        }
        let hits = v["hits"]["hits"].as_array().cloned().unwrap_or_default();
        if hits.is_empty() {
            break;
        }
        if over() {
            seen = Seen::Part;
            break;
        }
        let gone = hits.iter().filter_map(|h| h["_id"].as_str()).filter(|id| {
            let k = id.as_bytes();
            // (a key that is not UTF-8 has another text as its id: it is not known here)
            k.starts_with(prefix) && !id.contains(char::REPLACEMENT_CHARACTER) && kv.holds(k) && !kv.has_hash(k)
        });
        let gone: Vec<HashChange> = gone
            .map(|id| HashChange {
                index: index.clone(),
                key: id.as_bytes().to_vec(),
                gone: true,
            })
            .collect();
        if !gone.is_empty() && !each(gone) {
            seen = Seen::Shut;
            break;
        }
        let next = json!({"scroll": "5m", "scroll_id": v["_scroll_id"]});
        (st, v) = ask(
            core,
            "POST",
            "/_search/scroll",
            &[],
            serde_json::to_vec(&next).unwrap_or_default(),
        );
    }
    if let Some(id) = last.as_str() {
        let b = serde_json::to_vec(&json!({ "scroll_id": id })).unwrap_or_default();
        ask(core, "DELETE", "/_search/scroll", &[], b);
    }
    seen
}

/// The mark of a data directory whose hashes were all indexed when it was closed.
const INDEXED: &str = "indexed";

/// What the store knows of its hashes: all that changed before this time (ms) are in the index. The replicas have it, too:
/// the next primary begins there with what the queue of this one had.
const UP_TO: &str = "indexed:upto";
/// The same of one index, before its name: written for the others while one of them takes nothing, which keeps the time of
/// all where it is.
const UP_TO_OF: &str = "indexed:upto:";
/// How often it is written while hashes change.
const UP_TO_EVERY: Duration = Duration::from_secs(60);
/// A change is in the queue a moment after the time it has.
const UP_TO_SLACK: u64 = 10_000;

/// The time of [`UP_TO`], or of [`UP_TO_OF`] if that is later; 0: nobody wrote one, so any hash may be missing.
fn up_to(kv: &rdb_kv::Kv, index: &str) -> u64 {
    let at = |k: &str| {
        let v = kv.meta_of(k).into_iter().find(|(rest, _)| rest.is_empty());
        v.and_then(|(_, v)| std::str::from_utf8(&v).ok()?.parse().ok())
            .unwrap_or(0)
    };
    at(UP_TO).max(at(&format!("{UP_TO_OF}{index}")))
}

/// Deletes the times of single indices that `is_old` names.
fn forget_up_to(kv: &rdb_kv::Kv, is_old: impl Fn(&str) -> bool) {
    for (index, _) in kv.meta_of(UP_TO_OF).iter().filter(|(i, _)| is_old(i)) {
        kv.del_meta(&format!("{UP_TO_OF}{index}"));
    }
}

/// Notes that all indices but the `late` ones have what changed before `ms`.
fn note_up_to(kv: &rdb_kv::Kv, late: &[Arc<str>], ms: u64) {
    let v = ms.to_string();
    if late.is_empty() {
        kv.set_meta(UP_TO, v.as_bytes());
        return forget_up_to(kv, |_| true);
    }
    let there: std::collections::HashSet<Arc<str>> = kv.indices().into_iter().map(|(n, _)| n).collect();
    forget_up_to(kv, |i| !there.contains(i));
    for index in there.iter().filter(|i| !late.contains(i)) {
        kv.set_meta(&format!("{UP_TO_OF}{index}"), v.as_bytes());
    }
}

/// A look at all hashes, for those an index may lack: of which version on for each index, and the place that is reached.
struct Walk {
    since: std::collections::HashMap<Arc<str>, u64>,
    at: usize,
}

/// Puts a look at the hashes of these indices after the one that goes on.
fn walk_on(walks: &mut Vec<Walk>, of: impl IntoIterator<Item = (Arc<str>, u64)>) {
    if walks.last().is_none_or(|w| w.at > 0) {
        let since = Default::default();
        walks.push(Walk { since, at: 0 });
    }
    let Some(w) = walks.last_mut() else { return };
    for (index, since) in of {
        w.since.entry(index).and_modify(|s| *s = since.min(*s)).or_insert(since);
    }
}

/// Tries an index that took nothing; when it does again, whatever waited with it is a change like others. Since when its
/// hashes are to be looked for, and whether its documents are; None: it is shut still.
fn try_shut(core: &Core, kv: &Arc<rdb_kv::Kv>, p: &Pending, index: &str) -> Option<(Option<u64>, bool)> {
    loop {
        let Some(one) = p.one_of(index) else {
            let path = format!("/{}/_search", crate::util::url_encode(index));
            let (st, v) = ask(core, "POST", &path, &[("size", "0")], Vec::new());
            if st >= 300 && is_shut(st.into(), &v["error"]) {
                p.stays_shut(index);
                return None;
            }
            return Some(p.open(index));
        };
        let mut left = index_hashes(core, kv, vec![one]);
        left.shut.append(&mut left.again);
        // (one that is not for this shard tells nothing of the index)
        let (shut, other) = (
            !left.shut.is_empty(),
            !left.moving.is_empty() || !left.elsewhere.is_empty(),
        );
        left.keep(kv, p);
        if shut {
            p.stays_shut(index);
            return None;
        }
        if !other {
            return Some(p.open(index));
        }
    }
}

/// Before hashes that were not taken are sent again.
const PAUSE: Duration = Duration::from_millis(500);

fn indexer(core: Weak<Core>, kv: Arc<rdb_kv::Kv>, p: Arc<Pending>, stop: Arc<AtomicBool>) {
    let mark = kv.cfg.dir.as_ref().map(|d| d.join(INDEXED));
    // (after a crash nobody knows what was still to be indexed: every hash goes again, those that are in are refused
    // by their version)
    // (the mark has to be gone from the disk before the first change: one that came back after a power cut would say that
    // nothing was left to do)
    let clean = mark.as_ref().is_none_or(|m| {
        let dir = m.parent().unwrap_or(std::path::Path::new("."));
        std::fs::remove_file(m).is_ok() && std::fs::File::open(dir).and_then(|d| d.sync_all()).is_ok()
    });
    let before = |ms: u64| ms.saturating_sub(600_000) * 1000;
    let all = |since: u64| kv.indices().into_iter().map(move |(n, _)| (n, since));
    // (the hashes to send again: a part each time nothing else waits)
    let mut walks: Vec<Walk> = Vec::new();
    if !clean && !kv.repl.replica.load(Ordering::Relaxed) {
        walk_on(&mut walks, all(0));
    }
    // (when to look for documents without a hash, of one index or of all; after a change of the primary once more a
    // little later: what the former one had sent may still arrive)
    let mut look: Vec<(Instant, Option<Arc<str>>)> = Vec::new();
    if !clean {
        look.push((Instant::now(), None));
    }
    let mut replica = kv.repl.replica.load(Ordering::Relaxed);
    let mut until: Option<std::time::Instant> = None;
    let mut lost = 0u64;
    let mut pause = PAUSE;
    let mut slots = kv.slots_version();
    let mut looked = std::time::Instant::now();
    let mut noted: Option<std::time::Instant> = None;
    // (the time of all indices is not written yet: one of them took nothing)
    let mut owed = false;
    loop {
        if stop.load(Ordering::Relaxed) {
            // (what is left gets a few seconds)
            let t = *until.get_or_insert_with(|| std::time::Instant::now() + Duration::from_secs(5));
            if std::time::Instant::now() > t {
                return;
            }
        }
        // (a new primary: the last changes of the former one may not have reached the index. Versions are times)
        let was = std::mem::replace(&mut replica, kv.repl.replica.load(Ordering::Relaxed));
        if was && !replica {
            // (however long its index took nothing)
            let now = crate::util::now_ms() as u64;
            let names = kv.indices().into_iter().map(|(n, _)| n);
            walks.clear();
            walk_on(
                &mut walks,
                names.map(|n| {
                    let from = before(up_to(&kv, &n).min(now));
                    (n, from)
                }),
            );
            let now = Instant::now();
            look = vec![(now, None), (now + Duration::from_secs(30), None)];
        }
        if !replica {
            for index in p.due() {
                let Some(core) = core.upgrade() else { return };
                if let Some((behind, looks)) = try_shut(&core, &kv, &p, &index) {
                    walk_on(&mut walks, behind.map(|t| (index.clone(), before(t))));
                    if looks {
                        let now = Instant::now();
                        look.push((now, Some(index.clone())));
                        look.push((now + Duration::from_secs(30), Some(index)));
                    }
                }
            }
        }
        let due = look.iter().position(|l| l.0 <= Instant::now()).filter(|_| !replica);
        if let Some((_, one)) = due.map(|i| look.remove(i)) {
            let Some(core) = core.upgrade() else { return };
            let over = || stop.load(Ordering::Relaxed) || kv.repl.replica.load(Ordering::Relaxed);
            let indices = kv.indices().into_iter();
            for (index, prefix) in indices.filter(|(n, _)| one.as_ref().is_none_or(|o| o == n)) {
                // (it is looked through once it takes changes)
                if p.is_shut(&index) {
                    p.shut(&index, Vec::new(), true);
                    continue;
                }
                walk_on(&mut walks, [(index.clone(), before(crate::util::now_ms() as u64))]);
                // (this thread is no request: what it reads is refused like that of one, and read again later. There may
                // be as many as documents: they go as they are found)
                let mut each = |gone| {
                    index_hashes(&core, &kv, gone).keep(&kv, &p);
                    !p.is_shut(&index)
                };
                let seen = || Ok(stale_docs(&core, &kv, (&index, &prefix), &over, &mut each));
                match crate::api::guarded_reading(seen).unwrap_or(Seen::Part) {
                    Seen::All => {}
                    // (one that was broken off has not seen all, and must not pass for done at the end)
                    Seen::Part => look.push((Instant::now() + Duration::from_secs(10), Some(index))),
                    Seen::Shut => p.shut(&index, Vec::new(), true),
                }
            }
        }
        if !replica && p.declared.swap(false, Ordering::Relaxed) {
            forget_up_to(&kv, |_| true);
            walks.clear();
            walk_on(&mut walks, all(0));
        }
        // (one index that cannot be looked through does not hold the others)
        let rests = !replica && walks.is_empty() && look.iter().all(|l| l.1.is_some());
        // (more changed than the queue holds: one look at all of them after the other, however many come meanwhile)
        if rests {
            if let Some(first) = p.was_behind() {
                walk_on(&mut walks, all(before(first)));
                let now = Instant::now();
                look.push((now, None));
                look.push((now + Duration::from_secs(30), None));
                continue;
            }
        }
        if let Some(w) = walks.first_mut().filter(|_| p.is_idle()) {
            match crate::api::guarded_reading(|| Ok(kv.hashes(&|n| w.since.get(n).copied(), w.at))) {
                Ok(part) => {
                    let from = w.since.values().min().map_or(0, |v| v / 1000);
                    match part.next {
                        Some(at) => w.at = at,
                        None => drop(walks.remove(0)),
                    }
                    p.add(part.found, Origin::Walk(from));
                }
                Err(_) => std::thread::sleep(PAUSE),
            }
        }
        // (also now and then: a copy that was given up changes nothing)
        if slots != kv.slots_version() || looked.elapsed() > Duration::from_secs(30) {
            slots = kv.slots_version();
            looked = std::time::Instant::now();
            p.moved();
        }
        if rests && walks.is_empty() && noted.is_none_or(|t| t.elapsed() > UP_TO_EVERY) {
            let now = crate::util::now_ms() as u64;
            // (in this order: a change that comes meanwhile is noted the next time)
            let changed = noted.is_none() || p.changed.swap(false, Ordering::Relaxed);
            let late = p.late().map(|mut l| {
                l.extend(look.iter().filter_map(|l| l.1.clone()));
                l
            });
            let whole = late.as_ref().is_some_and(|l| l.is_empty());
            if (changed || owed && whole) && !kv.indices().is_empty() && kv.no_writes().is_none() {
                if let Some(late) = late {
                    note_up_to(&kv, &late, now.saturating_sub(UP_TO_SLACK));
                    owed = !whole;
                    noted = Some(std::time::Instant::now());
                } else {
                    p.changed.store(true, Ordering::Relaxed);
                }
            }
        }
        let batch = p.take(1000);
        kv.crowded.store(p.is_crowded(), Ordering::Relaxed);
        if batch.is_empty() {
            if !walks.is_empty() {
                continue;
            }
            if stop.load(Ordering::Relaxed) {
                if let Some(m) = mark.filter(|_| !replica && look.is_empty() && p.is_done()) {
                    let _ = std::fs::write(m, b"");
                }
                return;
            }
            continue;
        }
        let Some(core) = core.upgrade() else { return };
        let n = batch.len();
        let left = index_hashes(&core, &kv, batch);
        drop(core);
        let refused = &left.refused;
        if let Some(e) = refused.why.first() {
            lost += refused.n as u64;
            rdb_common::log!(Module::Ingest, Level::Warn, "kv: the index refuses hashes"; hashes = refused.n as u64, since_start = lost, first = e.chars().take(300).collect::<String>().as_str());
        }
        let again = left.keep(&kv, &p);
        if again > 0 {
            // (nothing went in: what fills the memory each time must not do so all the time)
            pause = if again < n { PAUSE } else { (pause * 2).min(20 * PAUSE) };
            let end = std::time::Instant::now() + pause;
            while std::time::Instant::now() < end && !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// A sink: entries of a stream become documents of an index; the consumer group is the cursor, an entry is
/// acknowledged once its document is in.
#[derive(Clone, Debug, PartialEq)]
pub struct Sink {
    pub name: String,
    pub stream: String,
    pub index: String,
    /// The ids of its documents have the name of the stream before that of the entry: another sink writes to the same
    /// index, and entries of two streams may have the same id.
    pub named: bool,
}

impl Sink {
    fn of(name: String, j: &J) -> Option<Sink> {
        Some(Sink {
            name,
            stream: j["stream"].as_str()?.to_string(),
            index: j["index"].as_str()?.to_string(),
            named: j["ids"] == "stream",
        })
    }

    fn declaration(&self) -> J {
        let mut j = json!({"stream": self.stream, "index": self.index});
        if self.named {
            j["ids"] = json!("stream");
        }
        j
    }

    fn id_of(&self, entry: &[u8]) -> String {
        match self.named {
            false => text(entry),
            // (an id has at most 512 bytes)
            true if self.stream.len() > 400 => format!(
                "{:016x}:{}",
                rdb_kv::cmd::dump::crc64(0, self.stream.as_bytes()),
                text(entry)
            ),
            true => format!("{}:{}", self.stream, text(entry)),
        }
    }
}

/// Where entries go that the index refuses for good (a field of the wrong type): with the name of the sink, the
/// id and the error before their fields. In the slot of the stream.
fn failed_stream(s: &Sink) -> String {
    use rdb_kv::cluster::slot;
    let name = if s.stream.contains('{') {
        format!("{}:failed:{}", s.stream, s.name)
    } else {
        format!("{{{}}}:failed:{}", s.stream, s.name)
    };
    let there = slot(s.stream.as_bytes());
    if slot(name.as_bytes()) == there {
        return name;
    }
    // (braces that are no hash tag, `a{b` or `a}b`: a tag of the same slot goes before the name)
    let tag = (0u32..).find(|n| slot(n.to_string().as_bytes()) == there);
    format!("{{{}}}:{}:failed:{}", tag.unwrap_or(0), s.stream, s.name)
}

fn sink_group(s: &Sink) -> String {
    format!("ryntar-sink-{}", s.name)
}

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

/// The document of a stream entry: its fields, or the JSON object of a single field `doc`.
fn entry_doc(fields: &[Reply]) -> J {
    let pairs: Vec<(String, String)> = fields
        .chunks(2)
        .filter_map(|p| match (&p[0], p.get(1)) {
            (Reply::Bulk(k), Some(Reply::Bulk(v))) => Some((text(k), text(v))),
            _ => None,
        })
        .collect();
    if pairs.len() == 1 && pairs[0].0 == "doc" {
        if let Ok(v @ J::Object(_)) = crate::jsonin::from_str::<J>(&pairs[0].1) {
            return v;
        }
    }
    J::Object(pairs.into_iter().map(|(k, v)| (k, J::String(v))).collect())
}

/// Moves what the sink's group has to the index: pending entries first (a crash between the index and the
/// acknowledgement sends them again, under the same ids), then new ones, about `bytes` at once. Returns how many went.
fn sink_step(kv: &Arc<rdb_kv::Kv>, core: &Core, s: &Sink, pending: bool, bytes: usize) -> Result<usize, String> {
    let g = sink_group(s);
    let id = if pending { "0" } else { ">" };
    let read = [
        "XREADGROUP",
        "GROUP",
        &g,
        "sink",
        "COUNT",
        "500",
        "STREAMS",
        &s.stream,
        id,
    ];
    let r = kv.call_part(read.map(b).to_vec(), bytes);
    let entries = match r {
        Reply::Array(v) => match v.into_iter().next() {
            Some(Reply::Array(kv)) if kv.len() == 2 => match kv.into_iter().nth(1) {
                Some(Reply::Array(e)) => e,
                _ => vec![],
            },
            _ => vec![],
        },
        Reply::Err(e) if e.starts_with("NOGROUP") => {
            let r = kv.call_here(vec![
                b("XGROUP"),
                b("CREATE"),
                b(&s.stream),
                b(&g),
                b("0"),
                b("MKSTREAM"),
            ]);
            return match r {
                Reply::Err(e) if !e.starts_with("BUSYGROUP") => Err(e),
                _ => Ok(0),
            };
        }
        Reply::Err(e) => return Err(e),
        _ => vec![],
    };
    if entries.is_empty() {
        return Ok(0);
    }
    // (one that is too long comes alone, or as the last: it is as much as there may be of all of them)
    let mut done = 0;
    let (long, part): (Vec<Reply>, Vec<Reply>) = entries.into_iter().partition(|e| e.mem() > longest_entry());
    for e in &long {
        let Reply::Array(p) = e else { continue };
        let Some(Reply::Bulk(id)) = p.first() else { continue };
        let error = json!({"type": "illegal_argument_exception", "reason": format!("an entry of {} bytes is longer than a document may be: it stays in the stream", e.mem())});
        set_aside(kv, s, id, &error, &[])?;
        acknowledge(kv, s, &g, vec![id.clone()])?;
        done += 1;
    }
    drop(long);
    Ok(done + sink_part(kv, core, s, &g, &part)?)
}

/// The longest entry that is made a document: no request may be longer (`http.max_content_length`), and it is in memory a
/// few times on its way.
fn longest_entry() -> usize {
    (100 << 20).min(crate::memgov::longest_doc())
}

/// The most bytes of fields that are kept with the error: the stream of those has a limit of entries, not of bytes.
const MOST_ASIDE: usize = 64 << 10;

/// Puts an entry that the index will never take into the stream of those, so that the entries after it go on. Of one with
/// long fields only the id and the error: it is in its own stream still.
fn set_aside(kv: &Arc<rdb_kv::Kv>, s: &Sink, id: &[u8], error: &J, fields: &[Reply]) -> Result<(), String> {
    let mut add = [
        "XADD",
        &failed_stream(s),
        "MAXLEN",
        "~",
        "10000",
        "*",
        "sink",
        &s.name,
        "id",
        &text(id),
        "error",
        &error.to_string(),
    ]
    .map(b)
    .to_vec();
    let short = fields.iter().map(Reply::mem).sum::<usize>() <= MOST_ASIDE;
    add.extend(fields.iter().filter(|_| short).filter_map(|f| match f {
        Reply::Bulk(v) => Some(v.clone()),
        _ => None,
    }));
    match kv.call_here(add) {
        Reply::Err(e) => Err(e),
        _ => Ok(()),
    }
}

fn acknowledge(kv: &Arc<rdb_kv::Kv>, s: &Sink, g: &str, mut ids: Vec<Vec<u8>>) -> Result<(), String> {
    let mut ack = vec![b("XACK"), b(&s.stream), b(g)];
    ack.append(&mut ids);
    match kv.call_here(ack) {
        Reply::Err(e) => Err(e),
        _ => Ok(()),
    }
}

/// Indexes entries of a stream and acknowledges them.
fn sink_part(kv: &Arc<rdb_kv::Kv>, core: &Core, s: &Sink, g: &str, entries: &[Reply]) -> Result<usize, String> {
    if entries.is_empty() {
        return Ok(0);
    }
    let (mut ids, mut sent, mut refused) = (Vec::new(), Vec::new(), 0);
    let made = crate::api::guarded_reading(|| {
        let mut body = Vec::new();
        for e in entries {
            let Reply::Array(p) = e else { continue };
            let (Some(Reply::Bulk(id)), Some(f)) = (p.first(), p.get(1)) else {
                continue;
            };
            ids.push(id.clone());
            // (an entry deleted from the stream while pending has no fields: nothing to index)
            if let Reply::Array(fields) = f {
                // (the entries of `body`, in its order)
                sent.push((id, fields));
                let _ = serde_json::to_writer(&mut body, &json!({"index": {"_index": s.index, "_id": s.id_of(id)}}));
                body.push(b'\n');
                let _ = serde_json::to_writer(&mut body, &entry_doc(fields));
                body.push(b'\n');
            }
        }
        Ok(body)
    });
    let body = match made {
        Ok(b) => b,
        Err(_) if entries.len() > 1 => {
            let (a, b) = entries.split_at(entries.len() / 2);
            return Ok(sink_part(kv, core, s, g, a)? + sink_part(kv, core, s, g, b)?);
        }
        Err(e) => return Err(e.reason),
    };
    if !body.is_empty() {
        let r = match bulk(core, body) {
            Ok(r) => r,
            // (too many bytes, or one bad line, and the whole request is refused: the others go without it)
            Err((400..=428 | 430..=499, _)) if entries.len() > 1 => {
                let (a, b) = entries.split_at(entries.len() / 2);
                return Ok(sink_part(kv, core, s, g, a)? + sink_part(kv, core, s, g, b)?);
            }
            Err((400..=428 | 430..=499, e)) => {
                json!({"errors": true, "items": [{"index": {"status": 400, "error": e}}]})
            }
            Err((_, e)) => return Err(e),
        };
        if r["errors"].as_bool() == Some(true) {
            let mut later = None;
            // (acknowledged one by one: what fails after it must not bring it here again)
            let aside = |id: &Vec<u8>, error: &J, fields: &[Reply]| {
                set_aside(kv, s, id, error, fields)?;
                acknowledge(kv, s, g, vec![id.clone()])
            };
            for ((id, fields), item) in sent.iter().zip(r["items"].as_array().into_iter().flatten()) {
                let item = &item["index"];
                match item["status"].as_u64().unwrap_or(500) {
                    0..=299 => {}
                    // (the index is busy or away: the entry stays pending and comes again)
                    st if matches!(st, 429 | 500..) || is_shut(st, &item["error"]) => {
                        later = Some(item["error"].to_string());
                        ids.retain(|x| x != *id);
                    }
                    // (it will never be taken: set aside, so that those after it go on)
                    _ => {
                        aside(id, &item["error"], fields)?;
                        refused += 1;
                        ids.retain(|x| x != *id);
                    }
                }
            }
            if let Some(e) = later {
                if !ids.is_empty() {
                    let _ = acknowledge(kv, s, g, ids);
                }
                return Err(format!("bulk had errors: {}", e.chars().take(300).collect::<String>()));
            }
        }
    }
    let n = ids.len() + refused;
    if ids.is_empty() {
        return Ok(n);
    }
    acknowledge(kv, s, g, ids).map(|()| n)
}

/// The most sinks, and declared indexes, and the longest name of a stream or prefix of one. All of them are copied each time
/// the thread of the sinks, or a write to a hash, looks at them.
const MOST_DECLARED: usize = 1_000;
const LONGEST_NAME: usize = 4_096;

/// Why one more of `there` cannot be declared under `name`, for the keys `keys`.
fn declared<'a>(name: &str, what: &str, keys: &str, mut there: impl ExactSizeIterator<Item = &'a str>) -> EsResult<()> {
    if name.len() > 255 {
        return Err(EsError::illegal(format!(
            "a name of {} bytes is longer than 255",
            name.len()
        )));
    }
    if keys.len() > LONGEST_NAME {
        return Err(EsError::illegal(format!(
            "[{what}] is {} bytes, more than {LONGEST_NAME}",
            keys.len()
        )));
    }
    if there.len() >= MOST_DECLARED && !there.any(|n| n == name) {
        return Err(EsError::illegal(format!(
            "there are {MOST_DECLARED} of them, the most there can be"
        )));
    }
    Ok(())
}

fn sinks_of(kv: &rdb_kv::Kv) -> Vec<Sink> {
    kv.meta_of("sink:")
        .into_iter()
        .filter_map(|(name, v)| {
            let j: J = crate::jsonin::from_slice(&v).ok()?;
            Sink::of(name, &j)
        })
        .collect()
}

/// What is declared in a cluster whose kv has shards: in its state, for the hashes and streams of all of them.
/// `what`: `index:` or `sink:`.
fn shared(s: &crate::cluster::CState, what: &str) -> Vec<(String, J)> {
    let all = s.meta.get("kv").into_iter().flat_map(|m| m.iter());
    all.filter_map(|(k, v)| Some((k.strip_prefix(what)?.to_string(), (**v).clone())))
        .collect()
}

/// The declarations of the cluster on the primary of a shard, whose replicas follow it. True: an index is new here.
fn take_shared(kv: &rdb_kv::Kv, node: &crate::cluster::Node, s: &crate::cluster::CState) -> bool {
    /// This shard gave those it had by itself (older versions kept them so) to the cluster.
    const GIVEN: &str = "declared:shared";
    let (indices, sinks) = (shared(s, "index:"), shared(s, "sink:"));
    let here = kv.indices();
    if kv.meta_of(GIVEN).is_empty() {
        let mut all = true;
        for (n, p) in &here {
            if !indices.iter().any(|(x, _)| **x == **n) {
                all = false;
                change(node, s, &format!("index:{n}"), Some(json!({"prefix": text(p)})));
            }
        }
        for x in sinks_of(kv) {
            if !sinks.iter().any(|(n, _)| *n == x.name) {
                all = false;
                change(node, s, &format!("sink:{}", x.name), Some(x.declaration()));
            }
        }
        if !all {
            return false;
        }
        kv.set_meta(GIVEN, b"1");
    }
    let mut new = false;
    for (n, j) in &indices {
        let p = j["prefix"].as_str().unwrap_or("").as_bytes();
        if !here.iter().any(|(x, q)| **x == **n && q == p) {
            kv.declare_index(n, p);
            new = true;
        }
    }
    for (n, _) in here.iter().filter(|(n, _)| !indices.iter().any(|(x, _)| **x == **n)) {
        kv.drop_index(n);
    }
    let there = sinks_of(kv);
    for (n, j) in &sinks {
        let Some(x) = Sink::of(n.clone(), j) else { continue };
        if !there.contains(&x) {
            kv.set_meta(&format!("sink:{n}"), j.to_string().as_bytes());
        }
    }
    for x in there.iter().filter(|x| !sinks.iter().any(|(n, _)| *n == x.name)) {
        kv.del_meta(&format!("sink:{}", x.name));
    }
    new
}

fn sinks(kv: Arc<rdb_kv::Kv>, core: Weak<Core>, stop: Arc<AtomicBool>) {
    let mut started: Vec<String> = Vec::new();
    // (a sink that failed waits by itself, the others go on)
    let mut waits: std::collections::HashMap<String, (std::time::Instant, u32)> = Default::default();
    // (how much of each is read at once: little until it is known to go well)
    const LEAST: usize = 64 << 10;
    let mut sizes: std::collections::HashMap<String, usize> = Default::default();
    while !stop.load(Ordering::Relaxed) {
        let Some(c) = core.upgrade() else { return };
        // (sinks run on the primary: a replica follows its groups)
        if kv.repl.replica.load(Ordering::Relaxed) {
            started.clear();
            drop(c);
            std::thread::sleep(Duration::from_millis(200));
            continue;
        }
        let mut moved = 0;
        // (as all of its work: where there is no memory for it, it comes later)
        let Ok(all) = crate::memgov::job(|| Ok(sinks_of(&kv))) else {
            drop(c);
            std::thread::sleep(Duration::from_millis(200));
            continue;
        };
        for s in all {
            // (with shards: the one that has the stream runs it, and begins with what is pending there)
            if !kv.holds(s.stream.as_bytes()) {
                started.retain(|n| *n != s.name);
                continue;
            }
            // (twice as long each time, up to half a minute)
            let failed = waits.get(&s.name).copied();
            if failed.is_some_and(|(t, n)| t.elapsed() < Duration::from_millis(500 << n)) {
                continue;
            }
            let first = !started.contains(&s.name);
            // (what was read and is not indexed stays pending, and comes first the next time)
            let size = sizes.get(&s.name).copied().unwrap_or(1 << 20);
            let step = || sink_step(&kv, &c, &s, first, size).map_err(|e| EsError::new(500, "exception", e));
            match crate::memgov::job(step).map_err(|e| e.reason) {
                Ok(n) => {
                    waits.remove(&s.name);
                    if n > 0 {
                        sizes.insert(s.name.clone(), (2 * size).min(BATCH));
                    }
                    moved += n;
                    if first && n == 0 {
                        started.push(s.name.clone());
                    }
                }
                Err(e) => {
                    rdb_common::log!(Module::Ingest, Level::Warn, "kv: stream sink failed"; sink = s.name.as_str(), error = e.as_str());
                    // (what is pending comes before what is new)
                    started.retain(|n| *n != s.name);
                    let n = failed.map_or(0, |f| (f.1 + 1).min(6));
                    waits.insert(s.name.clone(), (std::time::Instant::now(), n));
                    // (whatever it was, it may have been too much at once)
                    sizes.insert(s.name.clone(), (size / 2).max(LEAST));
                }
            }
        }
        drop(c);
        if moved == 0 {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

// --- cluster ---

/// What a kv module says of its records (`INFO replication`).
struct Records {
    /// Their history, and the offset in it.
    id: String,
    off: u64,
    /// The history before its last promotion; None: a version that does not tell.
    before: Option<String>,
    /// It follows another node (one chosen as the primary has a new history once it does so no more).
    replica: bool,
}

impl Records {
    /// Whether it has the records of `history`: as those of its own, or it went on from them since.
    fn has(&self, history: &str) -> bool {
        !history.is_empty() && (self.id == history || self.before.as_deref() == Some(history))
    }
}

/// None when the module at `addr` does not answer.
fn records_of(addr: &str, auth: Option<&(String, String)>) -> Option<Records> {
    use std::io::{BufRead, BufReader, Write};
    let s = rdb_kv::proxy::dial(addr, Duration::from_secs(1)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let mut w = s.try_clone().ok()?;
    let mut b = Vec::new();
    if let Some((u, p)) = auth {
        rdb_kv::resp::encode_cmd(
            &mut b,
            &[b"AUTH".to_vec(), u.as_bytes().to_vec(), p.as_bytes().to_vec()],
        );
    }
    rdb_kv::resp::encode_cmd(&mut b, &[b"INFO".to_vec(), b"replication".to_vec()]);
    w.write_all(&b).ok()?;
    let mut r = BufReader::new(s);
    let mut line = String::new();
    if auth.is_some() {
        r.read_line(&mut line).ok()?;
        if !line.starts_with("+OK") {
            return None;
        }
    }
    let (mut id, mut before, mut replica) = (String::new(), None, false);
    for _ in 0..64 {
        line.clear();
        if r.read_line(&mut line).ok()? == 0 {
            return None;
        }
        if line.trim() == "role:slave" {
            replica = true;
        }
        if let Some(v) = line.trim().strip_prefix("master_replid:") {
            id = v.to_string();
        }
        if let Some(v) = line.trim().strip_prefix("master_replid2:") {
            before = Some(v.to_string());
        }
        if let Some(v) = line.trim().strip_prefix("master_repl_offset:") {
            return Some(Records {
                id,
                off: v.parse().ok()?,
                before,
                replica,
            });
        }
    }
    None
}

/// Whether this node has the keys of its shard, as far as anybody can tell: it leads the shard, or has what the live
/// `primary` had when it was first asked (`goal`: the history and the offset then), or there is no such primary.
fn caught_up(
    kv: &rdb_kv::Kv,
    primary: Option<&str>,
    goal: &mut Option<(String, u64)>,
    auth: Option<&(String, String)>,
) -> bool {
    if !kv.repl.replica.load(Ordering::Relaxed) {
        return true;
    }
    let Some(addr) = primary else { return true };
    if !kv.repl.linked.load(Ordering::Relaxed) {
        // (the primary may be another one the next time)
        *goal = None;
        return false;
    }
    if goal.as_ref().is_none_or(|g| g.0 != kv.repl.id()) {
        *goal = records_of(addr, auth).filter(|r| !r.replica).map(|r| (r.id, r.off));
    }
    let has = |g: &(String, u64)| g.0 == kv.repl.id() && kv.repl.applied.load(Ordering::Relaxed) >= g.1;
    goal.as_ref().is_some_and(has)
}

/// The largest offset in `history` of the live nodes of the shard other than `me`; None: none of them has it.
fn others_off(
    s: &crate::cluster::CState,
    shard: Option<usize>,
    me: &str,
    history: &str,
    auth: Option<&(String, String)>,
) -> Option<u64> {
    let (count, members) = layout(s);
    s.nodes
        .iter()
        .filter(|(name, n)| *name != me && n.alive && !n.kv.is_empty())
        .filter(|(name, _)| count == 1 || members.get(*name).copied() == shard)
        .filter_map(|(_, n)| records_of(&n.kv, auth).filter(|r| r.has(history)))
        .map(|r| r.off)
        .max()
}

/// Whether the entry of a primary names a node that was chosen for the records of `history` it had, and has not said yet
/// that it leads.
fn chosen_for(entry: &J) -> bool {
    entry["chosen"] == json!(true) && entry["history"].as_str().is_some_and(|h| !h.is_empty())
}

/// Whether the node this entry has chosen is no `replica` that becomes the primary, but still one of that very history.
fn leads_again(entry: &J, replica: bool, id: &str) -> bool {
    !replica && chosen_for(entry) && entry["history"] == json!(id)
}

/// Whether a node that was chosen for the records of a history becomes the primary: `has` them, now that it follows nobody
/// any more. Without them it waits for a node that has them (`others`: there is one; the leader
/// chooses that) or gets them back, the former primary, until `waited` is too long.
fn takes_over(has: bool, others: impl FnOnce() -> bool, waited: Duration) -> bool {
    has || waited >= COME_BACK && !others()
}

/// Shards of kv in the cluster state (`kv` → `shards`): their number, and the shard of each node that holds
/// keys. One shard (no entry): every kv node holds all keys, as before shards.
fn layout(s: &crate::cluster::CState) -> (usize, crate::btree::BTreeMap<String, usize>) {
    let Some(l) = s.meta.get("kv").and_then(|m| m.get("shards")) else {
        return (1, Default::default());
    };
    let count = l["count"].as_u64().unwrap_or(1).max(1) as usize;
    let members = l["members"]
        .as_object()
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| Some((k.clone(), v.as_u64()? as usize)))
                .collect()
        })
        .unwrap_or_default();
    (count, members)
}

/// The number of shards a resharding goes to: `target` of `kv` → `shards` while shards are being removed (their
/// slots move to the first `target` shards first), else `count`.
fn target_of(s: &crate::cluster::CState, count: usize) -> usize {
    s.meta
        .get("kv")
        .and_then(|m| m.get("shards"))
        .and_then(|l| l["target"].as_u64())
        .map_or(count, |t| (t as usize).clamp(1, count))
}

/// The name of the primary entry of a shard: `primary` with one shard, `primary.<i>` with several.
fn primary_key(count: usize, shard: usize) -> String {
    if count == 1 {
        "primary".into()
    } else {
        format!("primary.{shard}")
    }
}

fn primary_of(s: &crate::cluster::CState, key: &str) -> Option<String> {
    s.meta
        .get("kv")
        .and_then(|m| m.get(key))
        .and_then(|v| v["node"].as_str())
        .map(String::from)
}

/// Who has each slot: `(from, to, shard)` ranges in order. Kept in the state (`slots` of `kv` → `shards`)
/// once a resharding began; before that the even split of `count`.
fn slot_table(s: &crate::cluster::CState, count: usize) -> Vec<(u16, u16, usize)> {
    let kept = s
        .meta
        .get("kv")
        .and_then(|m| m.get("shards"))
        .and_then(|l| l["slots"].as_array())
        .map(|a| {
            a.iter()
                .filter_map(|r| Some((r[0].as_u64()? as u16, r[1].as_u64()? as u16, r[2].as_u64()? as usize)))
                .collect::<Vec<_>>()
        });
    match kept {
        Some(t) if !t.is_empty() => t,
        _ => even_table(count),
    }
}

fn even_table(count: usize) -> Vec<(u16, u16, usize)> {
    (0..count)
        .map(|i| {
            let (a, b) = slots_of(i, count);
            (a, b, i)
        })
        .collect()
}

/// The shard of each slot, from a table.
fn owners(t: &[(u16, u16, usize)]) -> Vec<usize> {
    let mut o = vec![0usize; rdb_kv::cluster::SLOTS as usize];
    for &(a, b, i) in t {
        for x in a..=b {
            o[x as usize] = i;
        }
    }
    o
}

/// Ranges from the shard of each slot.
fn table_of(o: &[usize]) -> Vec<(u16, u16, usize)> {
    let mut t: Vec<(u16, u16, usize)> = Vec::new();
    for (x, &i) in o.iter().enumerate() {
        match t.last_mut() {
            Some(l) if l.2 == i && l.1 as usize + 1 == x => l.1 = x as u16,
            _ => t.push((x as u16, x as u16, i)),
        }
    }
    t
}

/// The next range to move toward the even split of `target` shards (of the `count` there are): at most 256
/// slots with one owner now and one owner then, both with a live primary; with the addresses of the two
/// primaries.
fn next_move(
    s: &crate::cluster::CState,
    count: usize,
    target: usize,
    table: &[(u16, u16, usize)],
    waits: &dyn Fn(u16) -> bool,
) -> Option<(u16, u16, usize, String, String)> {
    let now = owners(table);
    let want = owners(&even_table(target));
    let addr = |i: usize| {
        let p = primary_of(s, &primary_key(count, i))?;
        s.nodes
            .get(&p)
            .filter(|n| n.alive && !n.kv.is_empty())
            .map(|n| n.kv.clone())
    };
    let mut x = 0usize;
    while x < now.len() {
        if now[x] == want[x] {
            x += 1;
            continue;
        }
        let (from, to) = (now[x], want[x]);
        let mut y = x;
        while y + 1 < now.len() && y + 1 - x < 256 && now[y + 1] == from && want[y + 1] == to {
            y += 1;
        }
        if let (Some(a), Some(b), false) = (addr(from), addr(to), waits(x as u16)) {
            return Some((x as u16, y as u16, to, a, b));
        }
        x = y + 1;
    }
    None
}

/// The entry `shards` of `kv` is read, changed and written back by one at a time, on the leader of the masters only.
static SHARDS: rdb_common::sync::Turn = rdb_common::sync::Turn::new();

/// Puts the number of shards that was asked for (`PUT /_kv/_shards`, on any node) into the entry `shards`; whether
/// there was one.
fn apply_wanted(node: &crate::cluster::Node) -> bool {
    let s = node.sm.get();
    let Some(want) = s.meta.get("kv").and_then(|m| m.get("want_shards")) else {
        return false;
    };
    let want = want["count"].as_u64().unwrap_or(0) as usize;
    let (count, members) = layout(&s);
    if count > 1 && (2..=1024).contains(&want) {
        let slots: Vec<J> = slot_table(&s, count)
            .iter()
            .map(|&(a, b, i)| json!([a, b, i]))
            .collect();
        // (fewer: the count stays until the slots of the shards that go have moved, see `reshard_step`)
        let l = if want < count {
            json!({"count": count, "target": want, "members": members, "slots": slots})
        } else {
            json!({"count": want, "members": members, "slots": slots})
        };
        let l = with_restore(&s, l);
        if !change(node, &s, "shards", Some(l)) {
            return true;
        }
    }
    change(node, &s, "want_shards", None);
    true
}

/// The ranges whose copy failed, by their first slot: when each is tried again, and how long it waited. A key that does
/// not fit in the memory of its new shard would block the writes to its slots nearly all the time otherwise, and keep
/// the other ranges from moving.
static FAILED: Mutex<crate::btree::BTreeMap<u16, (std::time::Instant, Duration)>> =
    Mutex::new(crate::btree::BTreeMap::new());

/// One step of a resharding, on the leader: copies a range to its new shard, gives it to that shard in the
/// state, and has the old shard delete its keys. False when there is nothing to move (or it failed: the
/// next round tries again).
fn reshard_step(node: &crate::cluster::Node, auth: Option<&(String, String)>) -> bool {
    let s = node.sm.get();
    // (the keys of all shards are being replaced: what is copied now would be a part of them)
    let restore = restore_of(&s);
    if restores(node, &s, &restore) {
        return false;
    }
    let (count, _) = layout(&s);
    let table = slot_table(&s, count);
    let target = target_of(&s, count);
    let failed = || FAILED.lock().unwrap_or_else(|p| p.into_inner());
    let waits = |x: u16| failed().get(&x).is_some_and(|f| std::time::Instant::now() < f.0);
    let Some((from, to, shard, src, dst)) = next_move(&s, count, target, &table, &waits) else {
        if target < count && owners(&table) == owners(&even_table(target)) {
            // (the shards being removed hold no slot: they go, their nodes join the others as replicas)
            let _entry = SHARDS.wait();
            let s = node.sm.get();
            let (now, members) = layout(&s);
            if (now, target_of(&s, now)) != (count, target) || slot_table(&s, now) != table || restore_of(&s) != restore
            {
                return false;
            }
            let slots: Vec<J> = table.iter().map(|&(a, b, i)| json!([a, b, i])).collect();
            let l = with_restore(&s, json!({"count": target, "members": members, "slots": slots}));
            let done = change(node, &s, "shards", Some(l));
            if done {
                rdb_common::log!(Module::Core, Level::Info, "kv shards removed"; count = target as u64, previous = count as u64);
            }
            return done;
        }
        return false;
    };
    let (f, t) = (from.to_string(), to.to_string());
    // (a node that is gone without a word does not hold the resharding for the whole time)
    let there = |addr: &str| node.sm.get().nodes.values().any(|n| n.alive && n.kv == addr);
    // (a call of this move that arrives late does nothing to a later one)
    let token = crate::util::uuid();
    let call = |addr: &str, argv: &[&str]| kv_call(addr, auth, argv, Duration::from_secs(600), &|| there(addr));
    match call(&src, &["RYNTAR.MIGRATE", &dst, &f, &t, &token]) {
        Some(r) if r.starts_with(':') => {}
        r => {
            rdb_common::log!(Module::Core, Level::Warn, "kv slots not copied"; from = from as u64, to = to as u64, reply = r.unwrap_or_default().as_str());
            let _ = call(&src, &["RYNTAR.UNBLOCK", &f, &t, &token]);
            let mut failed = failed();
            let wait = failed.get(&from).map_or(Duration::from_millis(500), |f| 2 * f.1);
            let wait = wait.min(Duration::from_secs(60));
            failed.insert(from, (std::time::Instant::now() + wait, wait));
            return false;
        }
    }
    failed().remove(&from);
    {
        // (the entry as it is now: the copy took a while)
        let _entry = SHARDS.wait();
        let s = node.sm.get();
        let (now, members) = layout(&s);
        let mut o = owners(&slot_table(&s, now));
        let same = (from..=to).all(|x| o[x as usize] == owners(&table)[x as usize]);
        let sides = [(o[from as usize], &src), (shard, &dst)].into_iter().all(|(i, a)| {
            primary_of(&s, &primary_key(now, i)).is_some_and(|p| s.nodes.get(&p).is_some_and(|n| n.kv == *a))
        });
        let leads = node.raft.as_ref().is_some_and(|r| r.leads_now());
        // (keys that were replaced while they were copied are not all there)
        if !leads || !same || !sides || shard >= target_of(&s, now) || restore_of(&s) != restore {
            let _ = call(&src, &["RYNTAR.UNBLOCK", &f, &t, &token]);
            return false;
        }
        for x in from..=to {
            o[x as usize] = shard;
        }
        let slots: Vec<J> = table_of(&o).iter().map(|&(a, b, i)| json!([a, b, i])).collect();
        let mut l = json!({"count": now, "members": members, "slots": slots});
        if target_of(&s, now) < now {
            l["target"] = json!(target_of(&s, now));
        }
        let l = with_restore(&s, l);
        if !change(node, &s, "shards", Some(l)) {
            // (it may still come true: the source ends the block itself when it sees who has the slots,
            // `Kv::settle_moves`)
            return false;
        }
    }
    // (the old shard deletes the keys once its view has the new owner: see `rdb_kv::migrate::drop_slots`)
    let r = call(&src, &["RYNTAR.DROPSLOTS", &f, &t, &token]);
    rdb_common::log!(Module::Core, Level::Info, "kv slots moved"; from = from as u64, to = to as u64, shard = shard as u64, deleted = r.unwrap_or_default().as_str());
    true
}

/// The first line of the reply of a kv node to `argv` (after `AUTH` with `auth`); None when it cannot be reached.
fn kv_call(
    addr: &str,
    auth: Option<&(String, String)>,
    argv: &[&str],
    timeout: Duration,
    there: &dyn Fn() -> bool,
) -> Option<String> {
    use std::io::{BufRead, BufReader, Write};
    let s = rdb_kv::proxy::dial(addr, Duration::from_secs(2)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let mut w = s.try_clone().ok()?;
    let mut b = Vec::new();
    if let Some((u, p)) = auth {
        rdb_kv::resp::encode_cmd(
            &mut b,
            &[b"AUTH".to_vec(), u.as_bytes().to_vec(), p.as_bytes().to_vec()],
        );
    }
    rdb_kv::resp::encode_cmd(&mut b, &argv.iter().map(|x| x.as_bytes().to_vec()).collect::<Vec<_>>());
    w.write_all(&b).ok()?;
    let mut r = BufReader::new(s);
    let t0 = std::time::Instant::now();
    let mut line = || {
        let mut b = Vec::new();
        loop {
            match r.read_until(b'\n', &mut b) {
                Ok(_) => return Some(text(&b)),
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                    if t0.elapsed() > timeout || !there() {
                        return None;
                    }
                }
                Err(_) => return None,
            }
        }
    };
    if auth.is_some() && !line()?.starts_with("+OK") {
        return None;
    }
    Some(line()?.trim_end().to_string())
}

/// What `/_prometheus/metrics` tells of kv: whether each shard has a primary (every node of a cluster knows), and of the
/// node itself how far its replicas are behind and whether its journal can be written.
pub(crate) fn gauges(
    node: Option<&crate::cluster::Node>,
    kv: Option<&rdb_kv::Kv>,
    g: &mut Vec<(&'static str, Vec<(&'static str, String)>, f64)>,
) {
    for (i, n) in node.map(shard_nodes_now).unwrap_or_default().iter().enumerate() {
        let has = n.is_some() as u8;
        g.push(("kv_shard_has_primary", vec![("shard", i.to_string())], has.into()));
    }
    let Some(kv) = kv else { return };
    if let Some(a) = &kv.aof {
        let failed = a.failed.load(Ordering::Relaxed) as u8;
        g.push(("kv_journal_failed", vec![], failed.into()));
    }
    if !kv.repl.replica.load(Ordering::Relaxed) {
        let (end, replicas) = (kv.repl.end(), kv.repl.replicas());
        g.push(("kv_replicas", vec![], replicas.len() as f64));
        for (addr, has) in replicas {
            let behind = end.saturating_sub(has) as f64;
            g.push(("kv_replica_lag_bytes", vec![("replica", addr)], behind));
        }
    }
}

/// The nodes that have the kv shards now, in the order of the shards (`None`: the shard has no primary); none when no
/// node runs the module.
fn shard_nodes_now(node: &crate::cluster::Node) -> Vec<Option<String>> {
    let s = node.sm.get();
    let (count, _) = layout(&s);
    if !s.nodes.values().any(|n| n.data && !n.kv.is_empty()) {
        return Vec::new();
    }
    (0..count)
        .map(|i| {
            let key = if count == 1 {
                "primary".to_string()
            } else {
                primary_key(count, i)
            };
            primary_of(&s, &key).and_then(|p| s.nodes.get(&p).filter(|n| n.alive).map(|n| n.addr.clone()))
        })
        .collect()
}

fn no_primary(shard: usize) -> EsError {
    EsError::new(
        503,
        "no_shard_available_action_exception",
        format!("kv shard [{shard}] has no primary now"),
    )
}

/// [`shard_nodes_now`], every one of them.
fn shard_nodes(node: &crate::cluster::Node) -> EsResult<Vec<String>> {
    let nodes = shard_nodes_now(node).into_iter().enumerate();
    nodes.map(|(i, n)| n.ok_or_else(|| no_primary(i))).collect()
}

/// How long a snapshot waits for the kv shards: a failover takes less.
const SHARDS_WAIT: Duration = Duration::from_secs(30);

/// Waits until every kv shard has a primary.
pub(crate) fn wait_shards(node: &crate::cluster::Node) -> EsResult<()> {
    let end = Instant::now() + SHARDS_WAIT;
    loop {
        match shard_nodes(node) {
            Err(_) if Instant::now() < end => std::thread::sleep(Duration::from_millis(500)),
            r => return r.map(|_| ()),
        }
    }
}

/// Objects in the store of the cluster on their way between a node and a repository, which only the node that makes
/// or restores the snapshot may reach; deleted when dropped.
struct OnTheWay<'a>(&'a crate::cluster::Node, Vec<String>);

impl Drop for OnTheWay<'_> {
    fn drop(&mut self) {
        for x in &self.1 {
            let _ = self.0.store.delete(x);
        }
    }
}

/// The keys of every kv shard as objects of a repository: what the snapshot keeps of them. `partial`: a shard that
/// cannot be read is named in `missing` instead of failing the snapshot.
pub(crate) fn dump_shards(node: &crate::cluster::Node, st: &Store, uuid: &str, partial: bool) -> EsResult<J> {
    // (shards are read one after another: keys that moved between them meanwhile would be missing, or there twice)
    let layout_now = || {
        let s = node.sm.get();
        let (count, _) = layout(&s);
        (count, slot_table(&s, count), shard_nodes_now(node))
    };
    let end = Instant::now() + SHARDS_WAIT;
    loop {
        let before = layout_now();
        if before.2.is_empty() {
            return Ok(J::Null);
        }
        let last = Instant::now() >= end;
        let gone = before.2.iter().position(Option::is_none);
        let r = match gone {
            Some(i) if !(partial && last) => Err(no_primary(i)),
            _ => dump_nodes(node, st, uuid, (&before.2, &before.1), partial && last),
        };
        let rest = layout_now() == before;
        match r {
            Ok(v) if rest => return Ok(v),
            Err(e) if last && rest => return Err(e),
            _ if last => break,
            _ => {}
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    let why = "the slots of the kv shards are moving: take the snapshot once they are at rest";
    if partial {
        let all: Vec<J> = (0..shard_nodes_now(node).len())
            .map(|i| json!({"shard": i, "reason": why}))
            .collect();
        return Ok(json!({"shards": [], "missing": all, "keys": 0, "size_in_bytes": 0}));
    }
    Err(EsError::new(503, "snapshot_exception", why))
}

/// `lax`: a shard that cannot be read is left out, and named in `missing`.
fn dump_nodes(
    node: &crate::cluster::Node,
    st: &Store,
    uuid: &str,
    (nodes, table): (&[Option<String>], &[(u16, u16, usize)]),
    lax: bool,
) -> EsResult<J> {
    let mut way = OnTheWay(node, Vec::new());
    let (mut shards, mut missing, mut keys, mut size) = (Vec::new(), Vec::new(), 0, 0);
    let bad = |i: usize, why: &str| {
        let why = format!("the keys of kv shard [{i}] {why}");
        EsError::new(500, "snapshot_exception", why)
    };
    for (i, addr) in nodes.iter().enumerate() {
        let name = format!("kv-snapshots/{uuid}/{i}");
        way.1.push(name.clone());
        let one = || -> EsResult<(u64, u64, J)> {
            let addr = addr.as_ref().ok_or_else(|| no_primary(i))?;
            let r = node.post_long(addr, "/_internal/kv/dump", &{
                json!({"name": name, "slots": slots_in(table, i)})
            })?;
            let blob = crate::snaprepo::kv_name(uuid, i);
            let from = || node.store.open(&name)?.ok_or_else(|| bad(i, "are missing"));
            let (len, crc) = crate::snapshot::copy_all(&from, st, &blob)?;
            if r["crc32"].as_u64().is_some_and(|c| c != u64::from(crc)) {
                return Err(bad(i, "were damaged on the way"));
            }
            let n = r["keys"].as_u64().unwrap_or(0);
            Ok((
                n,
                len,
                json!({"blob": blob, "keys": n, "size_in_bytes": len, "crc32": crc}),
            ))
        };
        match one() {
            Ok((n, len, shard)) => {
                keys += n;
                size += len;
                shards.push(shard);
            }
            Err(e) if lax => missing.push(json!({"shard": i, "reason": e.reason})),
            Err(e) => return Err(e),
        }
    }
    let mut out = json!({"shards": shards, "keys": keys, "size_in_bytes": size});
    if !missing.is_empty() {
        out["missing"] = J::Array(missing);
    }
    Ok(out)
}

/// The last restore of the keys of all shards, as the entry `shards` has it: its `id`, the `node` that runs it, and
/// whether it is `on`. It stays there when it is over: a range that was copied meanwhile is known by it.
fn restore_of(s: &crate::cluster::CState) -> J {
    let l = s.meta.get("kv").and_then(|m| m.get("shards"));
    l.map_or(J::Null, |l| l["restore"].clone())
}

/// A new entry `shards` with the restore of the one it replaces.
fn with_restore(s: &crate::cluster::CState, mut l: J) -> J {
    let r = restore_of(s);
    if !r.is_null() {
        l["restore"] = r;
    }
    l
}

/// The restores of kv keys this node runs.
static RESTORES: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn runs_here(id: &str) -> bool {
    let r = RESTORES.lock().unwrap_or_else(|p| p.into_inner());
    r.iter().any(|x| x == id)
}

/// Whether the restore `r` of the state still goes on: the node that ran it may have gone, or started again.
fn restores(node: &crate::cluster::Node, s: &crate::cluster::CState, r: &J) -> bool {
    let (Some(id), true) = (r["id"].as_str(), r["on"] == json!(true)) else {
        return false;
    };
    let name = r["node"].as_str().unwrap_or("");
    if name == node.conf.id {
        return runs_here(id);
    }
    let Some(n) = s.nodes.get(name).filter(|n| n.alive) else {
        return false;
    };
    // (one that does not answer now may still run it)
    node.post(&n.addr, "/_internal/kv/restore", &json!({ "goes_on": id }))
        .map_or(true, |a| a["goes_on"] != json!(false))
}

/// Keeps the slots of the kv shards where they are while the keys of all shards are replaced.
struct SlotsHeld<'a> {
    node: &'a crate::cluster::Node,
    id: String,
}

impl<'a> SlotsHeld<'a> {
    fn new(node: &'a crate::cluster::Node, end: Instant) -> EsResult<SlotsHeld<'a>> {
        let held = SlotsHeld {
            node,
            id: crate::util::uuid(),
        };
        RESTORES.lock().unwrap_or_else(|p| p.into_inner()).push(held.id.clone());
        loop {
            let s = node.sm.get();
            let entry = s.meta.get("kv").and_then(|m| m.get("shards"));
            // (one shard: no slot ever moves)
            let Some(entry) = entry else { return Ok(held) };
            let other = restores(node, &s, &restore_of(&s));
            if !other {
                let mut l = (**entry).clone();
                l["restore"] = json!({"id": held.id, "node": node.conf.id, "on": true});
                change(node, &s, "shards", Some(l));
                // (the state of this node may come a moment later)
                let seen = Instant::now() + Duration::from_secs(5);
                while Instant::now() < seen {
                    if held.is_held() {
                        return Ok(held);
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
            if Instant::now() > end {
                let why = match other {
                    true => "the kv keys of another snapshot are being restored",
                    false => "the slots of the kv shards could not be held in their places",
                };
                return Err(EsError::new(503, "snapshot_restore_exception", why));
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    }

    fn is_held(&self) -> bool {
        let r = restore_of(&self.node.sm.get());
        r["id"] == json!(self.id) && r["on"] == json!(true)
    }
}

impl Drop for SlotsHeld<'_> {
    fn drop(&mut self) {
        // (should none of these reach the masters: they ask this node, which does not run it any more)
        for _ in 0..10 {
            if !self.is_held() {
                break;
            }
            let s = self.node.sm.get();
            if let Some(entry) = s.meta.get("kv").and_then(|m| m.get("shards")) {
                let mut l = (**entry).clone();
                l["restore"]["on"] = json!(false);
                if change(self.node, &s, "shards", Some(l)) {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let mut r = RESTORES.lock().unwrap_or_else(|p| p.into_inner());
        r.retain(|x| *x != self.id);
    }
}

/// Loads the kv keys of a snapshot into the shards there are now, however many there were.
pub(crate) fn restore_shards(node: &crate::cluster::Node, st: &Store, blobs: &[(&str, Option<u32>)]) -> EsResult<()> {
    if shard_nodes(node)?.is_empty() {
        return Ok(());
    }
    let held = SlotsHeld::new(node, Instant::now() + SHARDS_WAIT)?;
    let mut way = OnTheWay(node, Vec::new());
    let id = crate::util::uuid();
    let crcs: Vec<Option<u32>> = blobs.iter().map(|b| b.1).collect();
    for (i, (b, _)) in blobs.iter().enumerate() {
        let missing = || {
            let why = format!("the kv keys of the snapshot are missing: {b}");
            EsError::new(500, "snapshot_restore_exception", why)
        };
        let name = format!("kv-snapshots/{id}/{i}");
        way.1.push(name.clone());
        crate::snapshot::copy_all(&|| st.open(b)?.ok_or_else(missing), &node.store, &name)?;
    }
    // (the slots are held, but a leader of an earlier version does not know that; and a primary that went may have left the
    // new keys to nobody)
    for _ in 0..3 {
        let (table, nodes) = (table_now(node), shard_nodes(node)?);
        load_nodes(node, &nodes, &table, &way.1, &crcs)?;
        if (table_now(node), shard_nodes_now(node)) == (table, nodes.into_iter().map(Some).collect())
            && (held.is_held() || layout(&node.sm.get()).0 == 1)
        {
            return Ok(());
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    let why = "the slots of the kv shards, or their primaries, changed while the keys were loaded, and some keys may be missing: \
               restore them once the shards are at rest";
    Err(EsError::new(503, "snapshot_restore_exception", why))
}

fn table_now(node: &crate::cluster::Node) -> Vec<(u16, u16, usize)> {
    let s = node.sm.get();
    slot_table(&s, layout(&s).0)
}

/// The ranges of slots of a shard, as a node is told them.
fn slots_in(table: &[(u16, u16, usize)], shard: usize) -> Vec<J> {
    let of = table.iter().filter(|r| r.2 == shard);
    of.map(|r| json!([r.0, r.1])).collect()
}

/// Has the primaries of all shards load the keys of these objects that are in their slots.
fn load_nodes(
    node: &crate::cluster::Node,
    nodes: &[String],
    table: &[(u16, u16, usize)],
    names: &[String],
    crcs: &[Option<u32>],
) -> EsResult<()> {
    // (all are asked first whether they can: each throws away the keys it has. A node of an earlier version does not know
    // the question, and loads them twice)
    for (at, addr) in nodes.iter().enumerate() {
        let b = json!({ "names": names, "crc32": crcs, "only_look": true });
        node.post_long(addr, "/_internal/kv/restore", &b).map_err(|mut e| {
            e.reason = format!("the keys of kv shard [{at}] cannot be restored: {}", e.reason);
            e
        })?;
    }
    for (at, addr) in nodes.iter().enumerate() {
        let b = json!({ "names": names, "crc32": crcs, "slots": slots_in(table, at) });
        node.post_long(addr, "/_internal/kv/restore", &b).map_err(|mut e| {
            if at > 0 {
                e.reason = format!(
                    "kv shards [0] to [{}] have the keys of the snapshot, [{at}] does not: {}",
                    at - 1,
                    e.reason
                );
            }
            e
        })?;
    }
    Ok(())
}

/// `/_internal/kv/dump` and `/_internal/kv/restore`: the part of the primary of a shard.
pub(crate) fn shard_snapshot(node: &crate::cluster::Node, what: &str, b: &J) -> EsResult<J> {
    if let Some(id) = b["goes_on"].as_str() {
        return Ok(json!({ "goes_on": runs_here(id) }));
    }
    let kv = node.server.kv.get().filter(|k| !k.repl.replica.load(Ordering::Relaxed));
    let kv = kv.ok_or_else(|| {
        EsError::new(
            503,
            "no_shard_available_action_exception",
            "this node is not the primary of a kv shard",
        )
    })?;
    if what == "dump" {
        let name = b["name"].as_str().unwrap_or("");
        wait_slots(kv, &b["slots"])?;
        let all = kv.dump().map_err(no_capture)?;
        let (keys, _, crc) = crate::snapshot::put_kv(&node.store, kv, name, &all, None)?;
        return Ok(json!({"keys": keys, "crc32": crc}));
    }
    let crc = |i: usize| b["crc32"][i].as_u64().and_then(|c| u32::try_from(c).ok());
    let names: Vec<(&str, Option<u32>)> = b["names"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(i, n)| Some((n.as_str()?, crc(i))))
        .collect();
    wait_slots(kv, &b["slots"])?;
    crate::snaprestore::load_kv(&node.store, kv, &names, b["only_look"] == true)?;
    Ok(json!({"acknowledged": true}))
}

/// Waits until this node knows that these are the slots of its shard: it may hear of their last move a little later than
/// the one that asks, and would leave out keys that no other shard takes.
fn wait_slots(kv: &rdb_kv::Kv, slots: &J) -> EsResult<()> {
    let Some(r) = slots.as_array() else {
        return Ok(());
    };
    let mut want = vec![false; rdb_kv::cluster::SLOTS as usize];
    for r in r {
        let at = |i: usize| r[i].as_u64().unwrap_or(0) as usize;
        if let Some(w) = want.get_mut(at(0)..=at(1)) {
            w.fill(true);
        }
    }
    let end = Instant::now() + Duration::from_secs(5);
    while kv.slots_here().is_some_and(|h| h != want) {
        if Instant::now() > end {
            return Err(EsError::new(
                503,
                "snapshot_exception",
                "the slots of this kv shard are changing",
            ));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

/// How long a kv primary takes writes after it asked the leader of the masters for that right. Above the time an
/// election of the masters takes, so that one does not stop writes.
const LEASE: Duration = Duration::from_secs(5);
/// How long the leader waits before it gives the shard of an unreachable primary to another node: the lease, and the
/// time a leader that was cut off with that primary may go on renewing it (it steps down after 3 s).
const TAKE_OVER: Duration = Duration::from_secs(9);
/// How long the leader waits for the last node with the records of a shard to come back (a restart, an upgrade, a pod
/// that moves with its disk) before the shard goes on without them on a node that has none.
const COME_BACK: Duration = Duration::from_secs(600);

/// The leader was asked for the right to write by a primary whose history the cluster state does not have yet.
static UNKNOWN: AtomicBool = AtomicBool::new(false);

/// Whether the node of this entry may write records of `history` (None: a version that does not say it). The state has to
/// have that history first: should the node go, the next primary is looked for by it, and one that has not these records
/// would be taken for one that has them all.
fn may_write(entry: &J, id: &str, history: Option<&str>) -> bool {
    entry["node"] == json!(id) && !chosen_for(entry) && history.is_none_or(|h| entry["history"] == json!(h))
}

/// Whether kv node `id` may take writes: asked of the leader, which has to see the node alive and the primary of a
/// shard.
pub(crate) fn may_lead(node: &crate::cluster::Node, id: &str, history: Option<&str>) -> bool {
    if !node.raft.as_ref().is_some_and(|r| r.leads_now()) {
        return false;
    }
    let s = node.sm.get();
    let (count, _) = layout(&s);
    let leads = |key: &str| {
        if primary_of(&s, key).as_deref() != Some(id) {
            return false;
        }
        let entry = s.meta.get("kv").and_then(|m| m.get(key));
        let may = entry.is_some_and(|e| may_write(e, id, history));
        if !may {
            UNKNOWN.store(true, Ordering::Relaxed);
        }
        may
    };
    s.nodes.get(id).is_some_and(|n| n.alive)
        && if count == 1 {
            leads("primary")
        } else {
            (0..count).any(|i| leads(&primary_key(count, i)))
        }
}

/// What the master at `addr` says to [`may_lead`]; None: nothing.
fn ask_lease(node: &crate::cluster::Node, addr: &str, me: &str, history: &str) -> Option<J> {
    let r = node
        .internal_get(addr, "/_internal/kv/lease")
        .query("node", me)
        .query("history", history)
        .timeout(Duration::from_millis(800))
        .call();
    crate::jsonin::from_str(&r.ok()?.into_string().ok()?).ok()
}

/// Whether a master that said this is one of a majority (one of 1.6 does not say).
fn in_touch(said: &Option<J>) -> bool {
    said.as_ref().is_some_and(|v| v["majority"] != json!(false))
}

/// Renews the lease of this node while the masters give it. In a thread of its own: the work of [`cluster`] can take
/// longer than the lease.
fn lease(kv: Arc<rdb_kv::Kv>, core: Weak<Core>, stop: Arc<AtomicBool>) {
    let now = || (std::time::Instant::now(), crate::util::now_ms() as u64);
    let (t, ms) = now();
    // (none before the masters were asked)
    kv.grant(t, ms, Duration::ZERO);
    // (when a replica last asked whether the masters are there)
    let mut asked: Option<Instant> = None;
    while !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(300));
        let Some(c) = core.upgrade() else { break };
        let Some(node) = c.api().node.get().cloned() else {
            continue;
        };
        drop(c);
        if let Some(r) = &node.raft {
            kv.majority.store(r.in_step(), Ordering::Relaxed);
        }
        let me = &node.conf.id;
        if kv.repl.replica.load(Ordering::Relaxed) {
            if node.raft.is_none() && asked.is_none_or(|t| t.elapsed() > Duration::from_secs(2)) {
                asked = Some(Instant::now());
                let any = node
                    .conf
                    .masters
                    .iter()
                    .any(|(_, a)| in_touch(&ask_lease(&node, a, me, "")));
                kv.majority.store(any, Ordering::Relaxed);
            }
            continue;
        }
        let (t, ms) = now();
        let history = kv.repl.id();
        let mut touch = false;
        let granted = may_lead(&node, me, Some(&history))
            || node.conf.masters.iter().filter(|(id, _)| id != me).any(|(_, addr)| {
                let said = ask_lease(&node, addr, me, &history);
                touch |= in_touch(&said);
                // (none also from a master of a version without leases: it cannot say who the primary is)
                said.is_some_and(|v| v["granted"] == json!(true))
            });
        if node.raft.is_none() {
            kv.majority.store(granted || touch, Ordering::Relaxed);
        }
        if granted && kv.repl.id() == history {
            kv.grant(t, ms, LEASE);
        }
    }
}

/// Whether nothing listens at `addr` on a host that answers.
fn refuses(addr: &str) -> bool {
    let Ok(all) = std::net::ToSocketAddrs::to_socket_addrs(addr) else {
        return false;
    };
    let mut all = all.peekable();
    all.peek().is_some()
        && all.all(|sa| {
            std::net::TcpStream::connect_timeout(&sa, Duration::from_secs(1))
                .is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionRefused)
        })
}

/// The slots of shard `i` of `count`, evenly.
fn slots_of(i: usize, count: usize) -> (u16, u16) {
    let n = rdb_kv::cluster::SLOTS as usize;
    ((i * n / count) as u16, ((i + 1) * n / count - 1) as u16)
}

/// The leader of the masters puts each data node with kv in a shard (the one with the fewest nodes; a node
/// stays in its shard) and chooses the primary of each shard, keeping both in the cluster state: when a shard
/// has no primary, or its node is gone, the node of the shard with the most records (the replica that
/// acknowledged the most writes). Runs on every cluster node; only the leader acts.
pub(crate) fn elect(node: Arc<crate::cluster::Node>) {
    let auth = auth::clients_enabled()
        .then(|| auth::cluster_secret().map(|s| cluster_login(s, crate::tls::on())))
        .flatten();
    // (a choice waits for every live kv node of the shard to say its offset, at most this long)
    let mut unsure_since: std::collections::HashMap<usize, std::time::Instant> = Default::default();
    // (when the primary of a shard was first found gone, and when its history was last looked up)
    let mut gone_since: std::collections::HashMap<usize, std::time::Instant> = Default::default();
    let mut known: std::collections::HashMap<usize, std::time::Instant> = Default::default();
    // (since when no live node has the records of a shard)
    let mut away_since: std::collections::HashMap<usize, std::time::Instant> = Default::default();
    let mut moving: Option<JoinHandle<()>> = None;
    let mut term = None;
    while !node.stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(500));
        // (one that stood still may find out only later that another leads: what it decides then does not count)
        let led = node.raft.as_ref().and_then(|r| r.lead());
        if led.is_none() || term != crate::raft::Led::term() {
            // (what an earlier term saw may have changed under the leaders in between)
            unsure_since.clear();
            gone_since.clear();
            away_since.clear();
            known.clear();
        }
        let Some(_led) = led else {
            term = None;
            continue;
        };
        term = crate::raft::Led::term();
        let entry = SHARDS.wait();
        if apply_wanted(&node) {
            continue;
        }
        let s = node.sm.get();
        let (count, mut members) = layout(&s);
        if count > 1 {
            let before = members.clone();
            // (a primary that left keeps its shard until another node with its records takes over, or it is given up:
            // a node that stops for a restart leaves the state at once)
            let alive = |n: &String| s.nodes.get(n).is_some_and(|x| x.alive && !x.kv.is_empty());
            members.retain(|n, i| {
                let away = !alive(n) && primary_of(&s, &primary_key(count, *i)).as_ref() == Some(n);
                *i < count
                    && if away {
                        away_since.get(i).is_none_or(|t| t.elapsed() < COME_BACK)
                    } else {
                        s.nodes.contains_key(n)
                    }
            });
            for (name, n) in &s.nodes {
                if n.alive && n.data && !n.kv.is_empty() && !members.contains_key(name) {
                    let mut sizes = vec![0usize; count];
                    for i in members.values() {
                        sizes[*i] += 1;
                    }
                    let i = (0..count).min_by_key(|&i| (sizes[i], i)).unwrap_or(0);
                    rdb_common::log!(Module::Core, Level::Info, "kv node put in a shard"; node = name.as_str(), shard = i as u64);
                    members.insert(name.clone(), i);
                }
            }
            // (a new shard without nodes takes a replica of the shard with the most nodes)
            let mut sizes = vec![0usize; count];
            for i in members.values() {
                sizes[*i] += 1;
            }
            // (only from a shard whose primary is there: else the replica may be the last one with the records)
            let led = |i: usize| {
                primary_of(&s, &primary_key(count, i)).is_some_and(|p| alive(&p) && members.get(&p) == Some(&i))
            };
            if let (Some(empty), Some(big)) = (
                (0..count).find(|&i| sizes[i] == 0),
                (0..count)
                    .filter(|&i| sizes[i] >= 2 && led(i))
                    .max_by_key(|&i| (sizes[i], std::cmp::Reverse(i))),
            ) {
                let p = primary_of(&s, &primary_key(count, big));
                if let Some(name) = members
                    .iter()
                    .filter(|(n, i)| **i == big && Some(*n) != p.as_ref())
                    .map(|(n, _)| n.clone())
                    .next_back()
                {
                    rdb_common::log!(Module::Core, Level::Info, "kv node moved to a new shard"; node = name.as_str(), from = big as u64, to = empty as u64);
                    members.insert(name, empty);
                }
            }
            if members != before {
                let mut l = s
                    .meta
                    .get("kv")
                    .and_then(|m| m.get("shards"))
                    .map_or_else(|| json!({}), |l| (**l).clone());
                l["count"] = json!(count);
                l["members"] = json!(members);
                change(&node, &s, "shards", Some(l));
                continue;
            }
        }
        drop(entry);
        let unknown = UNKNOWN.swap(false, Ordering::Relaxed);
        for shard in 0..count {
            let key = primary_key(count, shard);
            let in_shard = |name: &String| count == 1 || members.get(name) == Some(&shard);
            let primary = primary_of(&s, &key);
            let ok = primary
                .as_ref()
                .and_then(|p| s.nodes.get(p).map(|n| (p, n)))
                .is_some_and(|(p, n)| n.alive && !n.kv.is_empty() && in_shard(p));
            let stored = s.meta.get("kv").and_then(|m| m.get(&key));
            let history = stored.and_then(|v| v["history"].as_str()).unwrap_or("").to_string();
            let mut lost = false;
            if ok {
                unsure_since.remove(&shard);
                gone_since.remove(&shard);
                // (the history of its records is kept: only nodes that have it can follow the primary)
                // (and until the state has it, the primary takes no writes)
                if unknown
                    || history.is_empty()
                    || known.get(&shard).is_none_or(|t| t.elapsed() > Duration::from_secs(2))
                {
                    known.insert(shard, std::time::Instant::now());
                    let p = primary.as_deref().unwrap_or("");
                    let now = s.nodes.get(p).and_then(|n| records_of(&n.kv, auth.as_ref()));
                    // (one that restarted without the end of its journal waits until it is chosen again, or another
                    // node that has more of the same records)
                    // (nor does one that restarted with none of them. One that was just chosen had the most of all: it
                    // becomes the primary at any moment, and goes only if it has none any more. Looked at twice: in the
                    // middle of that it may show a part of either)
                    let chosen = stored.is_some_and(|e| chosen_for(e));
                    if let Some(r) = now.as_ref().filter(|r| r.replica && !history.is_empty()) {
                        let none = |r: &Records| r.replica && !r.has(&history);
                        let again = || s.nodes.get(p).and_then(|n| records_of(&n.kv, auth.as_ref()));
                        lost = (!chosen || none(r) && again().is_some_and(|r| none(&r)))
                            && others_off(&s, Some(shard), p, &history, auth.as_ref())
                                .is_some_and(|o| !r.has(&history) || o > r.off);
                    }
                    if let Some(r) = now.filter(|r| r.id != history && !r.id.is_empty() && !r.replica) {
                        // (a primary without a journal that restarted has none of the records: a replica that has
                        // them takes its place)
                        lost = !history.is_empty()
                            && r.before.as_ref().is_some_and(|b| *b != history)
                            && others_off(&s, Some(shard), p, &history, auth.as_ref()).is_some();
                        if !lost {
                            let mut e = json!({"node": p, "history": r.id});
                            if stored.is_some_and(|v| v["alone"] == json!(true)) {
                                e["alone"] = json!(true);
                            }
                            change(&node, &s, &key, Some(e));
                        }
                    }
                }
                if !lost {
                    away_since.remove(&shard);
                    continue;
                }
            }
            // (a primary that cannot be reached takes writes until its lease is over: `TAKE_OVER`. One
            // whose port refuses connections is gone)
            let cut_off = primary.as_ref().is_some_and(|p| match s.nodes.get(p) {
                Some(n) => !n.alive && !n.kv.is_empty() && !refuses(&n.kv),
                // (it went from the cluster: with a word that it takes no more writes, see `leave`, or without)
                None => stored.is_some_and(|v| v["left"] != json!(true)),
            });
            if cut_off && !lost {
                let t = *gone_since.entry(shard).or_insert_with(std::time::Instant::now);
                if t.elapsed() < TAKE_OVER {
                    continue;
                }
            }
            gone_since.remove(&shard);
            known.remove(&shard);
            let live: Vec<(String, Option<Records>)> = s
                .nodes
                .iter()
                .filter(|(name, n)| n.alive && !n.kv.is_empty() && in_shard(name))
                .map(|(name, n)| (name.clone(), records_of(&n.kv, auth.as_ref())))
                .collect();
            if live.iter().any(|(_, o)| o.is_none()) {
                let t = *unsure_since.entry(shard).or_insert_with(std::time::Instant::now);
                if t.elapsed() < Duration::from_secs(30) {
                    continue;
                }
            }
            unsure_since.remove(&shard);
            // (what the former primary has it says itself, once it is back)
            let back = live.iter().any(|(n, o)| Some(n) == primary.as_ref() && o.is_some());
            // (offsets compare within one history and the one that goes on from it; a node with another one comes only when
            // there is no other)
            let best = live
                .into_iter()
                .filter_map(|(name, o)| o.map(|r| (r.has(&history), r.off, name, r.id)))
                .max_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)).then(b.2.cmp(&a.2)));
            // (the former primary may come back with the records: a node without them would drop them all. One that
            // is in another shard by now has them no more)
            let may_return = primary.as_ref().is_some_and(|p| {
                // (one that has just started is in the cluster before its kv port is)
                members.get(p) == Some(&shard)
                    || count == 1 && !s.nodes.get(p).is_some_and(|n| n.alive && !n.kv.is_empty())
            });
            // (the primary said how far its records went when it left: one that has fewer lacks acknowledged writes)
            // (or that it goes on alone: no other has them all, see `tell_alone`)
            let end = match stored {
                Some(e) if e["alone"] == json!(true) => u64::MAX,
                e => e.and_then(|e| e["off"].as_u64()).unwrap_or(0),
            };
            let whole = best.as_ref().is_some_and(|b| b.0 && (b.1 >= end || back));
            if !whole && !history.is_empty() && (may_return || lost) {
                let first = !away_since.contains_key(&shard);
                let t = *away_since.entry(shard).or_insert_with(std::time::Instant::now);
                if first {
                    rdb_common::log!(Module::Core, Level::Warn, "kv: the only node with the records of a shard is away; the shard waits for it"; shard = shard as u64, node = primary.as_deref().unwrap_or(""), seconds = COME_BACK.as_secs());
                }
                if t.elapsed() < COME_BACK {
                    continue;
                }
            }
            // (one that left before the history of its records was noted is given up after a while too)
            if best.is_none() && history.is_empty() {
                away_since.entry(shard).or_insert_with(std::time::Instant::now);
            }
            if let Some((same, off, name, has)) = best {
                away_since.remove(&shard);
                if !same && !history.is_empty() {
                    rdb_common::log!(Module::Core, Level::Warn, "kv: no node has the records of the former primary"; shard = shard as u64);
                }
                // (it is chosen for these records: it has to have them still when it becomes the primary)
                let entry = match same {
                    true => json!({"node": name, "history": has, "chosen": true}),
                    false => json!({"node": name}),
                };
                if change(&node, &s, &key, Some(entry)) {
                    rdb_common::log!(Module::Core, Level::Info, "kv primary chosen"; node = name.as_str(), shard = shard as u64, offset = off, previous = primary.as_deref().unwrap_or(""));
                }
            }
        }
        // (one range at a time; a resharding goes on until the even split of `count` is reached. In a thread of its
        // own: a copy may take long, and shards may lose their primaries meanwhile)
        if count > 1 && moving.as_ref().is_none_or(|t| t.is_finished()) {
            let (n, a) = (node.clone(), auth.clone());
            moving = rdb_common::thread::Builder::new()
                .name("kv-reshard".into())
                .stack_size(rdb_kv::STACK)
                .spawn(move || {
                    let _led = term.map(crate::raft::Led::of);
                    reshard_step(&n, a.as_ref());
                })
                .ok();
        }
    }
}

/// `host:port` as a node of a view; None when it is not one.
fn addr_node(name: &str, addr: &str) -> Option<rdb_kv::cluster::Node> {
    let (h, p) = addr.rsplit_once(':')?;
    // (clients are told the bare address of IPv6)
    let bare = h.strip_prefix('[').and_then(|x| x.strip_suffix(']'));
    Some(rdb_kv::cluster::Node {
        id: rdb_kv::cluster::node_id(name),
        host: bare.unwrap_or(h).to_string(),
        port: p.parse().ok()?,
        offset: 0,
    })
}

/// What clients of the kv module of this node see: the shards and their slots (several shards), or the
/// primary and its replicas as Sentinels tell them (one shard).
fn views(
    s: &crate::cluster::CState,
    me: &str,
    count: usize,
    members: &crate::btree::BTreeMap<String, usize>,
    sentinel_name: &str,
    version: u64,
) -> (Option<rdb_kv::cluster::View>, Option<rdb_kv::sentinel::View>) {
    let live = |name: &String| s.nodes.get(name).filter(|n| n.alive && !n.kv.is_empty());
    if count > 1 {
        let table = slot_table(s, count);
        let mut shards = Vec::new();
        for i in 0..count {
            let p = primary_of(s, &primary_key(count, i));
            let primary = p.as_ref().and_then(|p| live(p).and_then(|n| addr_node(p, &n.kv)));
            let replicas = members
                .iter()
                .filter(|(n, j)| **j == i && Some(*n) != p.as_ref())
                .filter_map(|(n, _)| live(n).and_then(|x| addr_node(n, &x.kv)))
                .collect();
            shards.push(rdb_kv::cluster::Shard {
                slots: table.iter().filter(|r| r.2 == i).map(|r| (r.0, r.1)).collect(),
                primary,
                replicas,
            });
        }
        let extra = s
            .nodes
            .iter()
            .filter(|(name, n)| n.alive && !n.kv.is_empty() && !members.contains_key(*name))
            .filter_map(|(name, n)| addr_node(name, &n.kv))
            .collect();
        let view = rdb_kv::cluster::View {
            shards,
            me: rdb_kv::cluster::node_id(me),
            epoch: version,
            extra,
        };
        return (Some(view), None);
    }
    let p = primary_of(s, "primary");
    let sent = |name: &String, n: &crate::cluster::NodeInfo| {
        addr_node(name, &n.kv).map(|x| rdb_kv::sentinel::Addr {
            id: x.id,
            host: x.host,
            port: x.port,
        })
    };
    let all: Vec<(&String, &crate::cluster::NodeInfo)> =
        s.nodes.iter().filter(|(_, n)| n.alive && !n.kv.is_empty()).collect();
    let view = rdb_kv::sentinel::View {
        name: sentinel_name.to_string(),
        primary: p
            .as_ref()
            .and_then(|p| all.iter().find(|(n, _)| *n == p))
            .and_then(|(n, x)| sent(n, x)),
        replicas: all
            .iter()
            .filter(|(n, _)| Some(*n) != p.as_ref())
            .filter_map(|(n, x)| sent(n, x))
            .collect(),
        sentinels: all.iter().filter_map(|(n, x)| sent(n, x)).collect(),
        me: rdb_kv::cluster::node_id(me),
        epoch: 1,
    };
    (None, Some(view))
}

/// The kv module of a cluster node: the primary the cluster chose for its shard takes writes, the others of
/// the shard replicate from it; a node without data (a coordinator) is, with several shards, a proxy to them.
#[allow(clippy::too_many_arguments)]
fn cluster(
    kv: Arc<rdb_kv::Kv>,
    core: Weak<Core>,
    port: u16,
    auth: Option<(String, String)>,
    want_shards: usize,
    sentinel_name: String,
    pending: Arc<Pending>,
    stop: Arc<AtomicBool>,
) {
    let mut follow: Option<(String, Arc<AtomicBool>, JoinHandle<()>)> = None;
    let end = |f: &mut Option<(String, Arc<AtomicBool>, JoinHandle<()>)>| {
        if let Some((_, s, h)) = f.take() {
            s.store(true, Ordering::Relaxed);
            let _ = h.join();
        }
    };
    *kv.cluster_auth.lock().unwrap_or_else(|p| p.into_inner()) = auth.clone();
    let mut warned = false;
    // (the shard of this node: one that moves to another shard starts it empty)
    let mut my_shard: Option<usize> = None;
    let mut behind: Option<std::time::Instant> = None;
    // (that it was chosen for records it has no more)
    let mut told = false;
    // (what the primary had when this node came to follow it: `caught_up`)
    let mut goal = None;
    let began = Instant::now();
    while !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(300));
        let Some(c) = core.upgrade() else { break };
        let Some(node) = c.api().node.get().cloned() else {
            continue;
        };
        drop(c);
        let host = node
            .conf
            .addr
            .rsplit_once(':')
            .map_or(node.conf.addr.as_str(), |(h, _)| h);
        let me = node.conf.id.clone();
        // (a node that has not heard of the cluster yet knows nothing of its shards)
        if node.sm.version() == 0 {
            continue;
        }
        let s = node.sm.get();
        let (count, members) = layout(&s);
        // (a cluster of one shard never wrote a number: that it has a primary tells)
        let kv_of = |k: &str| s.meta.get("kv").is_some_and(|m| m.contains_key(k));
        if want_shards > 1 && !kv_of("shards") && !kv_of("primary") {
            // (what this node has read of its disk may be of a time before the cluster had either)
            if !node.has_joined() {
                continue;
            }
            // (the first kv node with shards in its settings writes their number; never over what is there: the
            // state of this node may be an old one)
            let new = json!({"count": want_shards, "members": {}});
            let _ = node.server.meta_replace("kv", "shards", None, Some(new));
            continue;
        }
        // (only now can it be chosen as a primary: a cluster that has one keeps the number of shards it has)
        let _ = node.kv_addr.set(format!("{host}:{port}"));
        if count != want_shards && !warned {
            warned = true;
            rdb_common::log!(Module::Core, Level::Warn, "kv shards of the cluster differ from this node's settings; the cluster's count is used"; cluster = count as u64, settings = want_shards as u64);
        }
        let (cv, sv) = views(&s, &me, count, &members, &sentinel_name, node.sm.version());
        kv.set_cluster(cv);
        kv.set_sentinel(sv);
        let proxy = count > 1 && !node.conf.data;
        kv.proxy.store(proxy, Ordering::Relaxed);
        if proxy {
            kv.has_caught_up.store(true, Ordering::Relaxed);
            end(&mut follow);
            continue;
        }
        if count > 1 {
            let now = members.get(&me).copied();
            if let (Some(a), Some(b)) = (my_shard, now) {
                if a != b {
                    end(&mut follow);
                    if let Err(e) = kv.forget() {
                        rdb_common::log!(Module::Core, Level::Error, "kv node in a new shard: its keys cannot be dropped"; from = a as u64, to = b as u64, error = e.as_str());
                        continue;
                    }
                    rdb_common::log!(Module::Core, Level::Info, "kv node in a new shard: its keys dropped"; from = a as u64, to = b as u64);
                }
            }
            if now.is_some() {
                my_shard = now;
            }
        }
        let primary = if count == 1 {
            primary_of(&s, "primary")
        } else {
            members.get(&me).and_then(|i| primary_of(&s, &primary_key(count, *i)))
        };
        // (once is enough: a node that loses its primary later is no reason to take it out of the service)
        // (a node without a shard gets one from the leader of the masters)
        let has_shard = count == 1 || members.contains_key(&me) || began.elapsed() > Duration::from_secs(60);
        if has_shard && !kv.has_caught_up.load(Ordering::Relaxed) {
            let live = |p: &String| s.nodes.get(p).filter(|n| n.alive && !n.kv.is_empty());
            let addr = primary.as_ref().and_then(live).map(|n| n.kv.as_str());
            if caught_up(&kv, addr, &mut goal, auth.as_ref()) {
                kv.has_caught_up.store(true, Ordering::Relaxed);
            }
        }
        match primary {
            Some(p) if p == me => {
                kv.settle_moves();
                // (it was the primary before the one after it went, and never heard of that one: a new history says that
                // it leads again, or it would have no right to write, see `may_write`)
                let key = primary_key(count, members.get(&me).copied().unwrap_or(0));
                let entry = s.meta.get("kv").and_then(|m| m.get(&key));
                if entry.is_some_and(|e| leads_again(e, kv.repl.replica.load(Ordering::Relaxed), &kv.repl.id())) {
                    kv.grant(std::time::Instant::now(), crate::util::now_ms() as u64, Duration::ZERO);
                    kv.alone.store(false, Ordering::SeqCst);
                    kv.promote();
                    rdb_common::log!(Module::Core, Level::Info, "kv primary on this node again"; offset = kv.repl.end());
                }
                if count > 1 && !kv.repl.replica.load(Ordering::Relaxed) && take_shared(&kv, &node, &s) {
                    pending.declared.store(true, Ordering::Relaxed);
                }
                if kv.repl.replica.load(Ordering::Relaxed) {
                    let shard = members.get(&me).copied();
                    let entry = s
                        .meta
                        .get("kv")
                        .and_then(|m| m.get(&primary_key(count, shard.unwrap_or(0))));
                    let history = entry.and_then(|v| v["history"].as_str()).unwrap_or("");
                    // (it restarted without a journal and has nothing: a replica that has the records is chosen
                    // instead, and would lose them if it followed this one)
                    // (or without the last part of it: the same, but only for a while. A leader of an older version
                    // does not choose again)
                    let since = *behind.get_or_insert_with(std::time::Instant::now);
                    if entry.is_some_and(|e| chosen_for(e)) {
                        // (first: what it was still taking in may be too much for it, and then it has no records)
                        end(&mut follow);
                        // (it may have followed one that went on from that history since)
                        let has = kv.repl.id() == history || !history.is_empty() && kv.repl.id2() == history;
                        let others = || others_off(&s, shard, &me, history, auth.as_ref()).is_some();
                        if !takes_over(has, others, since.elapsed()) {
                            if !told {
                                told = true;
                                rdb_common::log!(Module::Core, Level::Warn, "kv: chosen as the primary, this node has no records any more; it waits for another that has them"; seconds = COME_BACK.as_secs());
                            }
                            continue;
                        }
                    } else if !history.is_empty() {
                        let others = others_off(&s, shard, &me, history, auth.as_ref());
                        let same = kv.repl.id() == history || kv.repl.id2() == history;
                        let wait = match others {
                            Some(o) if same => o > kv.repl.end() && since.elapsed() < Duration::from_secs(30),
                            Some(_) => true,
                            None => false,
                        };
                        if wait {
                            continue;
                        }
                    }
                    (behind, told) = (None, false);
                    end(&mut follow);
                    // (what was left of an earlier lease is not for the history that begins)
                    kv.grant(std::time::Instant::now(), crate::util::now_ms() as u64, Duration::ZERO);
                    kv.alone.store(false, Ordering::SeqCst);
                    kv.promote();
                    rdb_common::log!(Module::Core, Level::Info, "kv primary on this node"; offset = kv.repl.end());
                }
                tell_alone(&kv, &node, &s, &key);
            }
            Some(p) => {
                (behind, told) = (None, false);
                let Some(addr) = s.nodes.get(&p).map(|n| n.kv.clone()).filter(|a| !a.is_empty()) else {
                    continue;
                };
                if follow.as_ref().is_some_and(|f| f.0 == addr && !f.2.is_finished()) {
                    continue;
                }
                end(&mut follow);
                let (k2, a2, au, flag) = (kv.clone(), addr.clone(), auth.clone(), Arc::new(AtomicBool::new(false)));
                let f2 = flag.clone();
                if let Ok(h) = rdb_common::thread::Builder::new()
                    .name("kv-replica".into())
                    .stack_size(rdb_kv::STACK)
                    .spawn(move || k2.replicate(a2, au, f2))
                {
                    follow = Some((addr, flag, h));
                }
            }
            None => {}
        }
    }
    end(&mut follow);
}

/// Starts the module of `k`, with the data directory of `cfg`.
pub fn start(k: &KvConfig, cfg: &Config, core: &Arc<Core>) -> Result<Running, Error> {
    let bad = |what: &str, v: &str| Error::Config(format!("kv {what}: unknown value [{v}]"));
    let policy = rdb_kv::Policy::parse(&k.policy).ok_or_else(|| bad("maxmemory policy", &k.policy))?;
    let fsync = rdb_kv::aof::Fsync::parse(&k.appendfsync).ok_or_else(|| bad("appendfsync", &k.appendfsync))?;
    let kcfg = rdb_kv::Config {
        addr: k.addr.clone(),
        maxmemory: k.maxmemory.unwrap_or(0),
        policy,
        dir: k.persist.then(|| cfg.data_dir.join("kv")),
        temp: (!k.persist).then(|| cfg.data_dir.join("kv-transfers")),
        fsync,
        auth: auth_fn(auth::cluster_secret()),
        maxclients: k.maxclients,
        // (in a cluster a write in `always` is acknowledged once a replica has it too)
        min_replicas: usize::from(cfg.cluster.is_some() && fsync == rdb_kv::aof::Fsync::Always),
        ..Default::default()
    };
    // (the memory of the process, as `carve_memory` divided it)
    rdb_kv::refuse::set(rdb_kv::refuse::Refuser {
        begin: crate::memgov::begin,
        run: crate::memgov::command,
        commit: crate::memgov::commit,
        room: crate::memgov::reserve,
        taken: crate::memgov::unreserve,
        asks: crate::memgov::asks,
        left: crate::memgov::left,
        takes: crate::memgov::takes,
        found: crate::memgov::granted,
        inner: |f| crate::memgov::inner(f),
        short: |n| {
            // (who asks goes by the answer: a message in two forms, and its copy)
            crate::memgov::granted(3 * n);
            crate::memgov::left() < n.saturating_add(1 << 20)
        },
        accepted: |f| crate::memgov::accepted(f),
        stored: |f| crate::memgov::acknowledged(f),
        whole: |f| crate::memgov::unstoppable(f),
    });
    rdb_kv::cmd::limit_replies(match SHARED.load(Ordering::Relaxed) {
        0 => Memory::of(cfg)?.limit + k.maxmemory.unwrap_or(0),
        full => full,
    });
    let kv = rdb_kv::Kv::open(kcfg).map_err(|e| Error::Start(format!("kv: {e}")))?;
    if cfg.cluster.is_some() {
        // (a node takes writes only once the cluster made it the primary)
        kv.repl.replica.store(true, Ordering::Relaxed);
    } else {
        kv.has_caught_up.store(true, Ordering::Relaxed);
    }
    let stop = Arc::new(AtomicBool::new(false));
    /// Ends the threads when the module does not start after all: nobody else would.
    struct Unless(Option<Arc<AtomicBool>>);
    impl Drop for Unless {
        fn drop(&mut self) {
            if let Some(stop) = &self.0 {
                stop.store(true, Ordering::Relaxed);
            }
        }
    }
    let mut unless = Unless(Some(stop.clone()));
    let pending = Arc::new(Pending::default());
    let told = pending.clone();
    kv.set_hooks(Arc::new(Indexer(pending.clone(), Arc::downgrade(&kv))));
    let mut threads = Vec::new();
    let (k2, w, st) = (kv.clone(), Arc::downgrade(core), stop.clone());
    threads.push(
        rdb_common::thread::Builder::new()
            .name("kv-indexer".into())
            .stack_size(rdb_kv::STACK)
            .spawn(move || indexer(w, k2, pending, st))
            .map_err(|e| Error::Start(e.to_string()))?,
    );
    let (k2, w, st) = (kv.clone(), Arc::downgrade(core), stop.clone());
    threads.push(
        rdb_common::thread::Builder::new()
            .name("kv-sinks".into())
            .stack_size(rdb_kv::STACK)
            .spawn(move || sinks(k2, w, st))
            .map_err(|e| Error::Start(e.to_string()))?,
    );
    let server =
        rdb_kv::Server::serve(kv.clone()).map_err(|e| Error::Listen(format!("listen {} (kv): {e}", k.addr)))?;
    if cfg.cluster.is_some() {
        let (k2, w, st, port) = (kv.clone(), Arc::downgrade(core), stop.clone(), server.addr.port());
        let (shards, sname) = (k.shards, k.sentinel_name.clone());
        let auth = auth::clients_enabled()
            .then(|| auth::cluster_secret().map(|s| cluster_login(s, cfg.tls.is_some())))
            .flatten();
        let (k3, w3, st3) = (kv.clone(), w.clone(), stop.clone());
        threads.push(
            rdb_common::thread::Builder::new()
                .name("kv-lease".into())
                .stack_size(rdb_kv::STACK)
                .spawn(move || lease(k3, w3, st3))
                .map_err(|e| Error::Start(e.to_string()))?,
        );
        threads.push(
            rdb_common::thread::Builder::new()
                .name("kv-cluster".into())
                .stack_size(rdb_kv::STACK)
                .spawn(move || cluster(k2, w, port, auth, shards, sname, told, st))
                .map_err(|e| Error::Start(e.to_string()))?,
        );
    }
    let full = SHARED.load(Ordering::Relaxed);
    if full > 0 {
        let (k2, w, st) = (kv.clone(), Arc::downgrade(core), stop.clone());
        threads.push(
            rdb_common::thread::Builder::new()
                .name("kv-memory".into())
                .stack_size(rdb_kv::STACK)
                .spawn(move || balance(k2, w, full, st))
                .map_err(|e| Error::Start(e.to_string()))?,
        );
    }
    let _ = core.set_kv(kv);
    rdb_common::log!(Module::Core, Level::Info, "kv listening (Redis protocol)"; addr = server.addr.to_string().as_str(), maxmemory = k.maxmemory.unwrap_or(0) as u64, persist = k.persist);
    unless.0 = None;
    Ok(Running {
        server: Some(server),
        stop,
        threads,
    })
}

// --- HTTP ---

/// A reply as JSON: strings for bulk strings (lossy UTF-8), numbers, arrays, objects for maps, null.
pub fn reply_json(r: Reply) -> J {
    match r {
        Reply::Ok => json!("OK"),
        Reply::Simple(s) | Reply::Verbatim(s) => J::String(s),
        Reply::VerbatimAs(_, b) | Reply::BigNumber(b) => J::String(own(b)),
        Reply::Err(e) => object([("error", J::String(e))]),
        Reply::Int(i) => json!(i),
        Reply::Bool(b) => json!(b),
        Reply::Bulk(b) => J::String(own(b)),
        Reply::Nil | Reply::NilArray => J::Null,
        Reply::Array(a) | Reply::Set(a) | Reply::Push(a) | Reply::Several(a) => {
            J::Array(a.into_iter().map(reply_json).collect())
        }
        Reply::Map(m) => {
            let plain = |k: &Reply| matches!(k, Reply::Bulk(b) if std::str::from_utf8(b).is_ok());
            let all_plain = m.iter().all(|(k, _)| plain(k));
            let pairs: Vec<(String, J)> = m
                .into_iter()
                .map(|(k, v)| {
                    let k = match k {
                        Reply::Bulk(b) => own(b),
                        o => reply_json(o).to_string(),
                    };
                    (k, reply_json(v))
                })
                .collect();
            // (names that are not UTF-8 may look the same as text: an object would keep one of them)
            let names = |p: &[(String, J)]| {
                p.iter()
                    .map(|(k, _)| k.as_str())
                    .collect::<std::collections::HashSet<_>>()
                    .len()
            };
            match all_plain || names(&pairs) == pairs.len() {
                true => J::Object(pairs.into_iter().collect()),
                false => J::Array(
                    pairs
                        .into_iter()
                        .map(|(k, v)| J::Array(vec![J::String(k), v]))
                        .collect(),
                ),
            }
        }
        // (JSON has no infinity: as RESP writes it)
        Reply::Double(d) if !d.is_finite() => json!(d.to_string().to_ascii_lowercase()),
        Reply::Double(d) => json!(d),
        Reply::DoubleText(t) => match t.parse::<f64>() {
            Ok(d) if d.is_finite() => json!(d),
            _ => J::String(t),
        },
    }
}

fn out(status: u16, v: J) -> Response {
    Response::json(status, serde_json::to_vec(&v).unwrap_or_default())
}

fn err(status: u16, typ: &str, reason: impl Into<String>) -> Response {
    Response::json(status, crate::http::error_body(status, typ, &reason.into()))
}

fn kv_reply(r: Reply) -> Response {
    match r {
        Reply::Err(e) => {
            // (what passes is not the fault of the request)
            let status = match e.split(' ').next().unwrap_or_default() {
                "READONLY" | "LOADING" | "CLUSTERDOWN" | "TRYAGAIN" | "MASTERDOWN" | "NOREPLICAS" | "MISCONF" => 503,
                "OOM" => 429,
                _ => 400,
            };
            err(status, "kv_exception", e)
        }
        r => {
            // (the text may be six times the reply, for which there was room)
            let done = crate::api::guarded_reading(|| {
                let v = object([("result", reply_json(r))]);
                Ok(Response::json(200, crate::util::to_json_bytes(&v)))
            });
            done.unwrap_or_else(|e| {
                err(
                    e.status,
                    &e.typ,
                    format!("the command was run, its reply is too large: {}", e.reason),
                )
            })
        }
    }
}

fn param<'a>(req: &'a Request, name: &str) -> Option<&'a str> {
    req.query.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
}

pub fn is_kv_path(path: &str) -> bool {
    let p = path.trim_start_matches('/');
    let first = p.split('/').next().unwrap_or("");
    first == "_kv" || first == "_queue"
}

/// Held from reading what is declared to the declaration that was checked against it.
static DECLARING: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The documents under the prefix it had would stay for ever: nothing tells the index of their hashes any more.
fn same_prefix(name: &str, was: Option<&str>, prefix: &str) -> EsResult<()> {
    match was {
        Some(w) if w != prefix => Err(EsError::illegal(format!(
            "[{name}] is declared with the prefix [{w}]: delete that declaration first (DELETE /_kv/_index/{name}), and the documents it made"
        ))),
        _ => Ok(()),
    }
}

/// The sink `name` beside those there are.
fn new_sink(name: &str, stream: &str, index: &str, there: &[Sink]) -> EsResult<Sink> {
    crate::api::valid_index_name(index)?;
    declared(name, "stream", stream, there.iter().map(|s| s.name.as_str()))?;
    let was = there
        .iter()
        .find(|s| s.name == name && s.stream == stream && s.index == index);
    let beside = || {
        there
            .iter()
            .any(|s| s.name != name && s.index == index && s.stream != stream)
    };
    Ok(Sink {
        name: name.to_string(),
        stream: stream.into(),
        index: index.into(),
        named: was.map_or_else(beside, |s| s.named),
    })
}

/// `/_kv/_index` and `/_kv/_sink` where kv has shards: each of them looks at the declarations of the cluster, and indexes
/// what it has.
fn shared_api(
    node: &crate::cluster::Node,
    m: &str,
    what: &str,
    name: Option<&str>,
    req: &Request,
) -> EsResult<Response> {
    let s = node.sm.get();
    let kind = if what == "_index" { "index:" } else { "sink:" };
    let there = shared(&s, kind);
    let done = || Ok(out(200, json!({"acknowledged": true})));
    let missing = |what: &str| Err(EsError::illegal(what.to_string()));
    match (m, name) {
        ("GET" | "HEAD", None) => {
            let named = |(n, mut j): (String, J)| {
                j["name"] = json!(n);
                j
            };
            Ok(out(200, J::Array(there.into_iter().map(named).collect())))
        }
        ("PUT", Some(name)) => {
            let body = body_tree(req)?;
            let new = if what == "_index" {
                let Some(prefix) = body["prefix"].as_str() else {
                    return missing("[prefix] is required: the key prefix of the hashes of the index");
                };
                crate::api::valid_index_name(name)?;
                declared(name, "prefix", prefix, there.iter().map(|(n, _)| n.as_str()))?;
                let was = there.iter().find(|(n, _)| n == name);
                same_prefix(name, was.and_then(|(_, j)| j["prefix"].as_str()), prefix)?;
                json!({ "prefix": prefix })
            } else {
                let (Some(stream), Some(index)) = (body["stream"].as_str(), body["index"].as_str()) else {
                    return missing("[stream] and [index] are required");
                };
                let sinks: Vec<Sink> = there.iter().filter_map(|(n, j)| Sink::of(n.clone(), j)).collect();
                let was = sinks.iter().find(|x| x.name == name);
                let mut new = new_sink(name, stream, index, &sinks)?;
                // (two at once for one index do not see each other here. So each says first that its ids have the name of
                // the stream, and takes that back where it is alone after that: the later one sees the other)
                if !new.named && was != Some(&new) {
                    let plain = new.declaration();
                    new.named = true;
                    let key = format!("{kind}{name}");
                    node.server.meta_put("kv", &key, new.declaration())?;
                    let now = shared(&node.sm.get(), kind);
                    let beside = |(n, j): &(String, J)| n != name && j["index"] == index && j["stream"] != stream;
                    if !now.iter().any(beside) {
                        node.server
                            .meta_replace("kv", &key, Some(&new.declaration()), Some(plain))?;
                    }
                    return done();
                }
                new.declaration()
            };
            node.server.meta_put("kv", &format!("{kind}{name}"), new)?;
            done()
        }
        ("DELETE", Some(name)) => {
            node.server.meta_delete("kv", &format!("{kind}{name}"))?;
            done()
        }
        _ => Err(EsError::new(
            405,
            "illegal_argument_exception",
            format!("no kv endpoint for [{m} {}]", req.path),
        )),
    }
}

/// The role that a request below `/_kv` or `/_queue` needs.
pub(crate) fn required_role(m: &str, parts: &[&str]) -> Role {
    match (m, parts) {
        (_, ["_kv", "_index" | "_sink" | "_shards", ..]) if !matches!(m, "GET" | "HEAD") => Role::Admin,
        // (a writing command needs Write: checked with the command)
        ("POST", ["_kv", "_command"]) => Role::Read,
        ("GET" | "HEAD", _) => Role::Read,
        _ => Role::Write,
    }
}

/// `/_kv` and `/_queue`; None when the path is neither.
pub fn http(core: &Arc<Core>, req: &Request, role: Role) -> Option<Response> {
    let seg = req.segments();
    let first = seg.first().map(|s| s.as_str())?;
    if first != "_kv" && first != "_queue" {
        return None;
    }
    let Some(kv) = core.kv() else {
        return Some(err(
            400,
            "illegal_argument_exception",
            "the kv module is off: start the server with --kv-addr",
        ));
    };
    let m = req.method.as_str();
    let parts: Vec<&str> = seg.iter().map(|s| s.as_str()).collect();
    let need = required_role(m, &parts);
    if role < need {
        return Some(err(
            403,
            "security_exception",
            format!("action [kv {m} {}] needs the role [{need:?}]", req.path),
        ));
    }
    // (with shards the cluster keeps the declarations, whatever node is asked)
    let node = core.api().node.get().filter(|n| layout(&n.sm.get()).0 > 1);
    // (a longer path is none of these: 405)
    let node = node.filter(|_| parts.len() <= 3);
    if let (Some(node), ["_kv", what @ ("_index" | "_sink"), ..]) = (node, parts.as_slice()) {
        return Some(
            shared_api(node, m, what, parts.get(2).copied(), req).unwrap_or_else(|e| err(e.status, &e.typ, e.reason)),
        );
    }
    // (what a replica declared would reach no other node)
    if matches!(parts.as_slice(), ["_kv", "_index" | "_sink", _])
        && matches!(m, "PUT" | "DELETE")
        && kv.repl.replica.load(Ordering::Relaxed)
    {
        return Some(err(
            503,
            "kv_exception",
            "this node is a replica of its kv shard: send this to the primary (GET /_kv/_shards)",
        ));
    }
    if matches!(parts.as_slice(), ["_kv", "_index" | "_sink", _]) && matches!(m, "PUT" | "DELETE") {
        if let Some(e) = kv.no_writes() {
            return Some(kv_reply(e));
        }
    }
    // (a declaration is a write: it is acknowledged once its record is as safe as asked)
    let kept = |seq: u64| match kv.wait_durable(seq) {
        true => None,
        false => Some(err(
            503,
            "kv_exception",
            "the journal cannot be written: the declaration is not on disk",
        )),
    };
    Some(match (m, parts.as_slice()) {
        ("POST", ["_kv", "_command"]) => {
            let argv: EsResult<Vec<Vec<u8>>> = crate::api::guarded_reading(|| {
                let Ok(J::Array(a)) = crate::jsonin::from_slice::<J>(&req.body) else {
                    return Err(EsError::new(
                        400,
                        "parse_exception",
                        "the body must be a JSON array of strings: [\"SET\", \"key\", \"value\"]",
                    ));
                };
                Ok(a.into_iter()
                    .map(|x| match x {
                        J::String(s) => s.into_bytes(),
                        o => o.to_string().into_bytes(),
                    })
                    .collect())
            });
            let argv = match argv {
                Ok(a) => a,
                Err(e) => return Some(err(e.status, &e.typ, e.reason)),
            };
            if argv.is_empty() {
                return Some(err(400, "parse_exception", "empty command"));
            }
            if role < Role::Write && rdb_kv::cmd::lookup(&argv[0]).is_none_or(|s| s.write()) {
                return Some(err(403, "security_exception", "writing commands need the role [Write]"));
            }
            kv_reply(kv.call_routed(argv))
        }
        ("GET" | "HEAD", ["_kv", "_shards"]) => shards_api(core, None),
        ("PUT", ["_kv", "_shards"]) => shards_api(core, Some(&req.body)),
        ("GET" | "HEAD", ["_kv", "_index"]) => out(
            200,
            json!(kv
                .indices()
                .into_iter()
                .map(|(n, p)| json!({"name": *n, "prefix": text(&p)}))
                .collect::<Vec<_>>()),
        ),
        ("PUT", ["_kv", "_index", name]) => {
            let body = match body_tree(req) {
                Ok(b) => b,
                Err(e) => return Some(err(e.status, &e.typ, e.reason)),
            };
            let Some(prefix) = body["prefix"].as_str() else {
                return Some(err(
                    400,
                    "illegal_argument_exception",
                    "[prefix] is required: the key prefix of the hashes of the index",
                ));
            };
            if let Err(e) = crate::api::valid_index_name(name) {
                return Some(Response::json(
                    e.status,
                    crate::http::error_body(e.status, &e.typ, &e.reason),
                ));
            }
            let one = DECLARING.lock().unwrap_or_else(|p| p.into_inner());
            let there = kv.indices();
            let was = there.iter().find(|(n, _)| **n == **name).map(|(_, p)| text(p));
            if let Err(e) = declared(name, "prefix", prefix, there.iter().map(|(n, _)| &**n))
                .and_then(|()| same_prefix(name, was.as_deref(), prefix))
            {
                return Some(err(e.status, &e.typ, e.reason));
            }
            drop(there);
            forget_up_to(&kv, |i| i == *name);
            let seq = kv.declare_index(name, prefix.as_bytes());
            drop(one);
            if let Some(r) = kept(seq) {
                return Some(r);
            }
            let mut n = 0;
            let mut lost = Refused::default();
            let mut at = Some(0);
            while let Some(from) = at {
                // (it is declared by now; what it reads can be refused all the same, and the request sent again)
                let part = match crate::api::guarded_reading(|| Ok(kv.hashes(&|n| (n == *name).then_some(0), from))) {
                    Ok(p) => p,
                    Err(e) => return Some(err(e.status, &e.typ, e.reason)),
                };
                at = part.next;
                n += part.found.len();
                let most = rdb_kv::LONGEST_ID;
                let long = part.long.1.into_iter();
                lost.append(Refused {
                    n: part.long.0,
                    why: long
                        .map(|k| {
                            format!(
                                "{name}/{k}...: the key is longer than {most} bytes or not UTF-8, no document may have such an id"
                            )
                        })
                        .collect(),
                });
                // (what another shard has it finds itself)
                let take = |found| {
                    let mut x = index_hashes(core, &kv, found);
                    x.again.append(&mut x.moving);
                    x.again.append(&mut x.shut);
                    (x.again, x.refused)
                };
                let (mut left, mut refused) = take(part.found);
                for _ in 0..20 {
                    if left.is_empty() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(250));
                    let (l, r) = take(left);
                    left = l;
                    refused.append(r);
                }
                if !left.is_empty() {
                    return Some(err(
                        503,
                        "kv_exception",
                        format!("[{}] hashes cannot be indexed now: send the request again", left.len()),
                    ));
                }
                n -= refused.n;
                lost.append(refused);
            }
            let mut r = json!({"acknowledged": true, "indexed": n});
            if lost.n > 0 {
                r["refused"] = json!(lost.n);
                r["errors"] = json!(lost.why);
            }
            out(200, r)
        }
        ("DELETE", ["_kv", "_index", name]) => {
            let seq = kv.drop_index(name);
            kept(seq).unwrap_or_else(|| out(200, json!({"acknowledged": true})))
        }
        ("GET" | "HEAD", ["_kv", "_sink"]) => out(
            200,
            json!(sinks_of(&kv)
                .into_iter()
                .map(|s| json!({"name": s.name, "stream": s.stream, "index": s.index}))
                .collect::<Vec<_>>()),
        ),
        ("PUT", ["_kv", "_sink", name]) => {
            let body = match body_tree(req) {
                Ok(b) => b,
                Err(e) => return Some(err(e.status, &e.typ, e.reason)),
            };
            let (Some(stream), Some(index)) = (body["stream"].as_str(), body["index"].as_str()) else {
                return Some(err(
                    400,
                    "illegal_argument_exception",
                    "[stream] and [index] are required",
                ));
            };
            let one = DECLARING.lock().unwrap_or_else(|p| p.into_inner());
            let there = sinks_of(&kv);
            let s = match new_sink(name, stream, index, &there) {
                Ok(s) => s,
                Err(e) => return Some(err(e.status, &e.typ, e.reason)),
            };
            drop(there);
            if !kv.holds(stream.as_bytes()) {
                return Some(err(
                    400,
                    "illegal_argument_exception",
                    format!("the stream [{stream}] is on another kv shard: send this to a node that holds its slot (GET /_kv/_shards)"),
                ));
            }
            let made = kv.call_here(vec![
                b("XGROUP"),
                b("CREATE"),
                b(&s.stream),
                b(&sink_group(&s)),
                b("0"),
                b("MKSTREAM"),
            ]);
            if let Reply::Err(e) = made {
                if !e.starts_with("BUSYGROUP") {
                    return Some(err(400, "kv_exception", e));
                }
            }
            let seq = kv.set_meta(&format!("sink:{name}"), s.declaration().to_string().as_bytes());
            drop(one);
            kept(seq).unwrap_or_else(|| out(200, json!({"acknowledged": true})))
        }
        ("DELETE", ["_kv", "_sink", name]) => {
            let seq = kv.del_meta(&format!("sink:{name}"));
            kept(seq).unwrap_or_else(|| out(200, json!({"acknowledged": true})))
        }
        // (these are no keys)
        (_, ["_kv", "_command" | "_shards" | "_index" | "_sink"]) => no_endpoint(m, req),
        ("GET" | "HEAD", ["_kv", key]) => match kv.call_routed(vec![b("GET"), b(key)]) {
            Reply::Bulk(v) => {
                let mut r = Response::json(200, v);
                r.content_type = "application/octet-stream";
                r
            }
            Reply::Nil => err(404, "resource_not_found_exception", format!("no key [{key}]")),
            o => kv_reply(o),
        },
        ("PUT" | "POST", ["_kv", key]) => {
            let mut argv = vec![b("SET"), b(key), req.body.clone()];
            if let Some(t) = param(req, "ttl") {
                match crate::util::parse_duration(t) {
                    Some(d) if d.as_millis() > 0 => {
                        argv.push(b("PX"));
                        argv.push(d.as_millis().to_string().into_bytes());
                    }
                    _ => {
                        return Some(err(
                            400,
                            "illegal_argument_exception",
                            format!("[ttl] is not a duration: [{t}]"),
                        ))
                    }
                }
            }
            kv_reply(kv.call_routed(argv))
        }
        ("DELETE", ["_kv", key]) => kv_reply(kv.call_routed(vec![b("DEL"), b(key)])),
        ("POST" | "PUT", ["_queue", name]) => match kv.call_routed(vec![b("RPUSH"), b(name), req.body.clone()]) {
            Reply::Int(n) => out(200, json!({"length": n})),
            o => kv_reply(o),
        },
        ("POST", ["_queue", name, "_pop"]) => match kv.call_routed(vec![b("LPOP"), b(name)]) {
            Reply::Bulk(v) => {
                let mut r = Response::json(200, v);
                r.content_type = "application/octet-stream";
                r
            }
            Reply::Nil => Response::json(204, Vec::new()),
            o => kv_reply(o),
        },
        ("GET" | "HEAD", ["_queue", name]) => kv_reply(kv.call_routed(vec![b("LLEN"), b(name)])),
        _ => no_endpoint(m, req),
    })
}

fn no_endpoint(m: &str, req: &Request) -> Response {
    let why = format!("no kv endpoint for [{m} {}]", req.path);
    err(405, "illegal_argument_exception", why)
}

/// `GET /_kv/_shards`: the shards of kv, their nodes and slots; `PUT /_kv/_shards {"count": N}`: another number.
/// New shards take nodes that join (or are without a shard) and then slots, a range at a time, until the
/// slots are split evenly; with fewer shards than now the slots move to those that stay, and the others go.
fn shards_api(core: &Arc<Core>, body: Option<&[u8]>) -> Response {
    let Some(node) = core.api().node.get().cloned() else {
        return err(
            400,
            "illegal_argument_exception",
            "kv shards need a cluster (--masters)",
        );
    };
    let s = node.sm.get();
    let (count, members) = layout(&s);
    if let Some(b) = body {
        let want = crate::jsonin::from_slice::<J>(b)
            .ok()
            .and_then(|v| v["count"].as_u64())
            .unwrap_or(0) as usize;
        if !(2..=1024).contains(&want) {
            return err(
                400,
                "illegal_argument_exception",
                format!("kv shards can be from 2 to 1024, not [{want}] (now [{count}])"),
            );
        }
        if count == 1 {
            return err(
                400,
                "illegal_argument_exception",
                "one kv shard keeps all keys on every node, and cannot be divided: only a new cluster takes its number of shards from --kv-shards",
            );
        }
        if let Err(e) = node.server.meta_put("kv", "want_shards", json!({"count": want})) {
            return err(500, &e.typ, e.reason);
        }
        // (the leader of the masters does it: `apply_wanted`)
        let t0 = std::time::Instant::now();
        while node
            .sm
            .get()
            .meta
            .get("kv")
            .is_some_and(|m| m.contains_key("want_shards"))
        {
            if t0.elapsed() > Duration::from_secs(20) {
                return err(
                    503,
                    "kv_exception",
                    "the leader of the masters did not take the number of shards yet (every master has to have this version)",
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        return out(200, json!({"acknowledged": true, "count": want, "previous": count}));
    }
    let table = slot_table(&s, count);
    let shards: Vec<J> = (0..count)
        .map(|i| {
            // (one shard is on every node with kv, and nothing is written of who is in it)
            let nodes: Vec<&String> = match count {
                1 => s.nodes.iter().filter(|(_, n)| !n.kv.is_empty()).map(|(n, _)| n).collect(),
                _ => members.iter().filter(|(_, j)| **j == i).map(|(n, _)| n).collect(),
            };
            let slots: Vec<J> = table.iter().filter(|r| r.2 == i).map(|r| json!([r.0, r.1])).collect();
            let n: u64 = table.iter().filter(|r| r.2 == i).map(|r| (r.1 - r.0) as u64 + 1).sum();
            json!({"shard": i, "primary": primary_of(&s, &primary_key(count, i)), "nodes": nodes, "slots": slots, "slot_count": n})
        })
        .collect();
    let target = target_of(&s, count);
    let even = target == count && owners(&table) == owners(&even_table(count));
    out(
        200,
        json!({"count": count, "target": target, "balanced": even, "shards": shards}),
    )
}

#[cfg(test)]
mod memory_tests {
    use super::*;

    #[test]
    fn the_search_keeps_its_floor_of_a_shared_limit() {
        let full = 1000 << 20;
        assert_eq!(search_floor(full), full / 100 * 18);
        assert_eq!(search_floor(200 << 20), 64 << 20);
        assert_eq!(search_room(full, 0), full);
        assert_eq!(search_room(full, 300 << 20), 700 << 20);
        assert_eq!(search_room(full, full), search_floor(full));
    }
}

#[cfg(test)]
mod chosen_tests {
    use super::*;

    #[test]
    fn a_former_primary_that_is_chosen_leads_again() {
        let chosen = json!({"node": "a", "history": "h", "chosen": true});
        assert!(leads_again(&chosen, false, "h"));
        assert!(!leads_again(&chosen, true, "h"), "a replica takes over in its own way");
        assert!(!leads_again(&chosen, false, "new"), "it has begun a history already");
        assert!(!leads_again(&json!({"node": "a", "history": "h"}), false, "h"));
        assert!(!leads_again(
            &json!({"node": "a", "history": "", "chosen": true}),
            false,
            ""
        ));
    }

    #[test]
    fn a_node_leads_only_with_the_records_it_was_chosen_for() {
        assert!(chosen_for(&json!({"node": "a", "history": "h", "chosen": true})));
        // (one that leads already; one that was taken without the records; a word of an older version)
        for e in [
            json!({"node": "a", "history": "h"}),
            json!({"node": "a"}),
            json!({"node": "a", "history": "", "chosen": true}),
        ] {
            assert!(!chosen_for(&e), "{e}");
        }
        // it writes only what the state knows the history of
        let e = json!({"node": "a", "history": "n"});
        assert!(may_write(&e, "a", Some("n")) && may_write(&e, "a", None));
        assert!(!may_write(&e, "a", Some("h")) && !may_write(&e, "b", Some("n")));
        assert!(!may_write(&json!({"node": "a"}), "a", Some("n")));
        assert!(!may_write(
            &json!({"node": "a", "history": "n", "chosen": true}),
            "a",
            Some("n")
        ));
        // (one that went on with the new primary before the state knew of it has the records)
        let r = |id: &str, before: Option<&str>| Records {
            id: id.into(),
            off: 1,
            before: before.map(String::from),
            replica: true,
        };
        assert!(r("h", None).has("h") && r("n", Some("h")).has("h"));
        assert!(!r("n", Some("")).has("") && !r("n", Some("x")).has("h"));
        let (soon, late) = (Duration::ZERO, COME_BACK);
        assert!(takes_over(true, || panic!("asked for nothing"), soon));
        // (it gave its copy up: another has the records, or the former primary may bring them back)
        assert!(!takes_over(false, || false, soon));
        assert!(!takes_over(false, || true, late));
        assert!(takes_over(false, || false, late));
    }
}

#[cfg(test)]
mod pending_tests {
    use super::*;

    #[test]
    fn clients_are_told_the_bare_address_of_ipv6() {
        let host = |a: &str| addr_node("a", a).map(|n| (n.host, n.port));
        assert_eq!(host("[::1]:6379"), Some(("::1".into(), 6379)));
        assert_eq!(host("10.0.0.1:6379"), Some(("10.0.0.1".into(), 6379)));
        assert_eq!(addr_node("a", "[::1]:6379").unwrap().addr(), "[::1]:6379");
    }

    /// A queue that stays full: what it did not take is looked for from the first of them on, not from the last.
    #[test]
    fn what_a_full_queue_drops_is_looked_for_from_the_first_on() {
        let p = Pending::default();
        let change = |k: usize| HashChange {
            index: "i".into(),
            key: format!("{k:0>4000}").into_bytes(),
            gone: false,
        };
        let mut k = 0;
        while p.q.lock().unwrap().behind.is_none() {
            p.add((k..k + 1000).map(change).collect(), Origin::Commands { all: true });
            k += 1000;
            assert!(k < 100_000, "the queue has no limit");
        }
        let first = p.q.lock().unwrap().behind;
        std::thread::sleep(Duration::from_millis(20));
        p.add(vec![change(k)], Origin::Commands { all: true });
        assert!(!p.is_done());
        assert_eq!(p.was_behind(), None, "changes wait");
        while !p.take(1000).is_empty() {}
        assert_eq!(p.was_behind(), first);
        assert_eq!(p.was_behind(), None);
        assert!(p.is_done());
    }

    /// Changes that wait for slots stand in nobody's way, and are changes like others once the slots are here.
    #[test]
    fn changes_of_slots_that_move_wait_by_themselves() {
        let p = Pending::default();
        let change = |k: &str, gone: bool| HashChange {
            index: "i".into(),
            key: k.into(),
            gone,
        };
        let keys = |p: &Pending| {
            let mut k: Vec<_> = p.take(9).into_iter().map(|c| own(c.key)).collect();
            k.sort();
            k
        };
        p.add_moving(vec![change("a", false), change("b", false), change("a", true)]);
        p.add(
            vec![change("b", false), change("c", false)],
            Origin::Commands { all: true },
        );
        assert_eq!(keys(&p), ["b", "c"]);
        assert!(p.is_idle() && !p.is_done());
        p.add(vec![change("b", false)], Origin::Commands { all: true });
        p.moved();
        assert_eq!(keys(&p), ["a", "b"]);
        assert!(p.is_done());
        assert_eq!(p.q.lock().unwrap().bytes, 0);
    }

    /// The stream of the entries an index refuses is in the shard of the stream they come from, whatever its name is.
    #[test]
    fn refused_entries_stay_in_the_shard_of_their_stream() {
        let of = |stream: &str| {
            failed_stream(&Sink {
                name: "x".into(),
                stream: stream.into(),
                index: "i".into(),
                named: false,
            })
        };
        assert_eq!(of("log"), "{log}:failed:x");
        assert_eq!(of("a{b}c"), "a{b}c:failed:x");
        let slot = |s: &str| rdb_kv::cluster::slot(s.as_bytes());
        for s in ["log", "a{b}c", "a{b", "a}b", "a{}b", "{}", "}{", "{a}{b}", "", "{", "}"] {
            assert_eq!(slot(&of(s)), slot(s), "{s:?}: {}", of(s));
        }
    }

    /// A new primary begins with the hashes that the index of the former one may not have.
    #[test]
    fn a_new_primary_knows_how_far_the_index_is() {
        let kv = rdb_kv::Kv::open(rdb_kv::Config::default()).unwrap();
        assert_eq!(up_to(&kv, "a"), 0);
        kv.set_meta("indexed:uptown", b"7");
        kv.set_meta(UP_TO, b"1234");
        assert_eq!(up_to(&kv, "a"), 1234);
        // (one of them takes nothing: the time of all stays, for versions that know no other)
        for i in ["a", "ab", "b"] {
            kv.declare_index(i, i.as_bytes());
        }
        note_up_to(&kv, &["a".into()], 2000);
        let all = |kv: &rdb_kv::Kv| ["a", "ab", "b"].map(|i| up_to(kv, i));
        assert_eq!(all(&kv), [1234, 2000, 2000]);
        kv.drop_index("b");
        note_up_to(&kv, &["a".into()], 2500);
        assert_eq!(all(&kv), [1234, 2500, 1234]);
        note_up_to(&kv, &[], 3000);
        assert_eq!(all(&kv), [3000; 3]);
        assert!(kv.meta_of(UP_TO_OF).is_empty());
    }

    /// An index that takes nothing waits alone: however much changes under it, the changes of the others are taken in.
    #[test]
    fn a_shut_index_waits_alone() {
        let p = Pending::default();
        let change = |i: &str, k: usize| HashChange {
            index: i.into(),
            key: format!("{k:0>4000}").into_bytes(),
            gone: false,
        };
        let commands = Origin::Commands { all: true };
        // (what is in the queue when it is found shut, too)
        p.add(vec![change("a", 0), change("b", 0), change("a", 1)], commands);
        p.shut(&"a".into(), vec![change("a", 2)], false);
        let got = p.take(9);
        assert_eq!(got.iter().map(|c| &*c.index).collect::<Vec<_>>(), ["b"]);
        assert!(p.is_idle() && !p.is_done());
        assert_eq!(p.late().unwrap(), ["a".into()]);
        for k in 0..60 {
            p.add((k * 1000..(k + 1) * 1000).map(|k| change("a", k)).collect(), commands);
        }
        assert!(!p.is_crowded());
        p.add(vec![change("b", 1)], commands);
        assert_eq!(p.take(9).len(), 1);
        assert_eq!(p.was_behind(), None);
        // (a look at older hashes that finds it shut begins there again)
        p.add(vec![change("a", 99_999)], Origin::Walk(5));
        let one = p.one_of("a").unwrap();
        p.shut(&"a".into(), vec![one], false);
        let n = p.q.lock().unwrap().shut["a"].waiting.len();
        assert_eq!(p.open("a"), (Some(5), true));
        let mut all = 0;
        while !p.is_idle() {
            all += p.take(1000).len();
        }
        assert_eq!(all, n);
        assert!(p.is_done());
        let q = p.q.lock().unwrap();
        assert_eq!((q.bytes, q.shut_bytes), (0, 0));
    }
}
