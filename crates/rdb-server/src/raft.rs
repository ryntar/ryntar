//! Raft for cluster metadata: leader election, log replication, state snapshot.
//! Only master nodes vote (a static membership from settings). Transport — JSON over the internal HTTP API.
//! Persistent state (term, vote, snapshot, log tail) is written durably (temp file + fsync + atomic rename +
//! directory fsync) before any RPC reply that depends on it and before the leader counts its own log entry.
//! A node that cannot persist never acknowledges: it answers "not granted" / "retry" and a leader steps down.
use crate::error::{EsError, EsResult};
use rdb_common::sync::{Arc, Condvar, Mutex};
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value as J};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// State machine: commands are applied strictly in log order.
pub trait StateMachine: Send + Sync {
    fn apply(&self, cmd: J) -> J;
    /// Whether the state has room for what the command adds: asked of the leader, before the log gets it.
    fn admit(&self, _cmd: &RawValue) -> EsResult<()> {
        Ok(())
    }
    /// The masters that do not vote, as the last [`Config`] that was applied says.
    fn without(&self) -> Vec<String> {
        Vec::new()
    }
    /// The state as it is now.
    fn snapshot(&self) -> Arc<dyn Frozen>;
    /// Reads a state. What is given back puts it in the place of the one there is: one that cannot be read changes
    /// nothing.
    fn restore(&self, snap: &str) -> EsResult<Box<dyn FnOnce() + '_>>;
}

/// A state that does not change any more, whatever is applied meanwhile. It is JSON.
pub trait Frozen: Send + Sync {
    fn text(&self) -> Box<RawValue>;
    /// Into a file, without the text in memory.
    fn write(&self, w: &mut dyn std::io::Write) -> serde_json::Result<()>;
}

impl<T: Serialize + Send + Sync> Frozen for T {
    fn text(&self) -> Box<RawValue> {
        text_of(self)
    }
    fn write(&self, w: &mut dyn std::io::Write) -> serde_json::Result<()> {
        serde_json::to_writer(w, self)
    }
}

/// The state at the beginning of the log.
#[derive(Clone)]
enum Snap {
    Text(Arc<RawValue>),
    /// its text is being made
    State(Arc<dyn Frozen>),
}

impl Snap {
    fn write(&self, w: &mut dyn std::io::Write) -> serde_json::Result<()> {
        match self {
            Snap::Text(t) => serde_json::to_writer(w, &**t),
            Snap::State(s) => s.write(w),
        }
    }
}

/// A command in the log. It is a text there, shared by all who send, write or apply it: as a tree it takes many times
/// that, and none of them can refuse it any more.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Entry {
    pub term: u64,
    pub cmd: Arc<RawValue>,
}

impl Entry {
    /// The entry a new leader begins its term with.
    fn noop(term: u64) -> Entry {
        let cmd = text_of(&json!({"noop": true})).into();
        Entry { term, cmd }
    }

    fn is_noop(&self) -> bool {
        self.cmd.get().len() < 32 && self.cmd.get().contains("\"noop\"")
    }
}

/// The command that says which of the masters do not vote (`POST /_cluster/voting_config_exclusions`), all of them each
/// time. It counts as soon as it is in the log, decided or not (Raft §6), so it is known by how its text begins. Each one
/// has one voter more or less than the one before: any two majorities of the two have a master in common.
#[derive(Serialize)]
pub struct Config<'a> {
    section: &'static str,
    name: &'static str,
    op: &'static str,
    body: &'a [String],
}

impl Config<'_> {
    pub const SECTION: &'static str = "voting_config";
    pub const NAME: &'static str = "without";
    const BEGINS: &'static str = r#"{"section":"voting_config","name":"without","#;

    pub fn new(without: &[String]) -> Config<'_> {
        Config {
            section: Self::SECTION,
            name: Self::NAME,
            op: "meta_put",
            body: without,
        }
    }

    /// Those that do not vote, if the command is one of these.
    fn read(cmd: &RawValue) -> Option<Vec<String>> {
        #[derive(Deserialize)]
        struct Body {
            body: Vec<String>,
        }
        let text = cmd.get();
        text.starts_with(Self::BEGINS)
            .then(|| crate::jsonin::from_str::<Body>(text).ok())
            .flatten()
            .map(|b| b.body)
    }
}

pub fn text_of<T: Serialize>(v: &T) -> Box<RawValue> {
    let null = || RawValue::from_string("null".into()).unwrap_or_default();
    // (its length first: a buffer that grows is there twice, and the state is long)
    struct Len(usize);
    impl std::io::Write for Len {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0 += b.len();
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut n = Len(0);
    if serde_json::to_writer(&mut n, v).is_err() {
        return null();
    }
    let mut text = Vec::with_capacity(n.0);
    let made = serde_json::to_writer(&mut text, v).ok();
    made.and_then(|()| String::from_utf8(text).ok())
        .and_then(|t| RawValue::from_string(t).ok())
        .unwrap_or_else(null)
}

/// What a leader sends: a part of its log, or its snapshot.
#[derive(Serialize, Deserialize)]
struct Append {
    term: u64,
    leader: String,
    commit: u64,
    #[serde(default)]
    prev_index: u64,
    #[serde(default)]
    prev_term: u64,
    #[serde(default)]
    entries: Vec<Entry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot: Option<Snapshot>,
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    index: u64,
    term: u64,
    state: Arc<RawValue>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

struct Persist {
    term: u64,
    voted_for: Option<String>,
    snap_index: u64,
    snap_term: u64,
    snap: Snap,
    log: Vec<Entry>,
}

/// The state file, as [`Raft::write_with`] writes it.
#[derive(Deserialize)]
struct StateFile {
    term: u64,
    voted_for: Option<String>,
    snap_index: u64,
    snap_term: u64,
    snap: Arc<RawValue>,
    /// the entries, or [`Journaled`] while a journal belongs to the file. (Versions before 1.3.2 know the list alone: they
    /// refuse to start over a file whose journal they would not see. A node that is stopped leaves the list.)
    log: Box<RawValue>,
}

#[derive(Deserialize)]
struct Journaled {
    journal: u64,
    entries: Vec<Entry>,
}

/// What changed in the state after its file was written: a record for each change, appended and synced. The file has all of
/// the cluster state, and is written anew only when the log is compacted.
struct Journal {
    file: std::fs::File,
    number: u64,
    bytes: usize,
    records: usize,
}

/// A record: the state has this term and vote, the first `keep` entries of its log, and `log` after them.
#[derive(Serialize)]
struct Change<'a> {
    term: u64,
    voted_for: &'a Option<String>,
    keep: usize,
    log: &'a [Entry],
}

#[derive(Deserialize)]
struct Changed {
    term: u64,
    voted_for: Option<String>,
    keep: usize,
    log: Vec<Entry>,
}

impl Journal {
    /// The checksum and the length of a record, in hexadecimal digits, before its JSON; a line end is after it.
    const HEAD: usize = 8 + 1 + 16 + 1;
    /// Records and bytes after which the state goes into a new file.
    const MOST: (usize, usize) = (1024, 2 * COMPACT_BYTES);

    fn is_long(&self) -> bool {
        self.records >= Self::MOST.0 || self.bytes >= Self::MOST.1
    }

    fn append(&mut self, c: &Change) -> std::io::Result<()> {
        use std::io::Write;
        // (its checksum first: a command may be long, and is not copied)
        struct Sum(crc32fast::Hasher, usize);
        impl Write for Sum {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.update(b);
                self.1 += b.len();
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut sum = Sum(crc32fast::Hasher::new(), 0);
        serde_json::to_writer(&mut sum, c)?;
        let mut w = std::io::BufWriter::with_capacity(64 << 10, &self.file);
        write!(w, "{:08x} {:016x} ", sum.0.finalize(), sum.1)?;
        serde_json::to_writer(&mut w, c)?;
        w.write_all(b"\n")?;
        w.flush()?;
        drop(w);
        self.file.sync_data()?;
        self.bytes += Self::HEAD + sum.1 + 1;
        self.records += 1;
        Ok(())
    }

    /// The JSON of the record at the beginning of `b`, if a whole one is there.
    fn record(b: &[u8]) -> Option<&[u8]> {
        let head = std::str::from_utf8(b.get(..Self::HEAD)?).ok()?;
        let (sum, len) = head.strip_suffix(' ')?.split_once(' ')?;
        let sum = u32::from_str_radix(sum, 16).ok()?;
        let len = usize::from_str_radix(len, 16).ok()?;
        let text = b.get(Self::HEAD..Self::HEAD.checked_add(len)?)?;
        (b.get(Self::HEAD + len) == Some(&b'\n') && crc32fast::hash(text) == sum).then_some(text)
    }

    /// Makes the changes that the journal `b` has. The last one may be there in part: it was never acknowledged. One that
    /// is damaged before others was, and without it the node would forget a vote or an entry.
    fn replay(b: &[u8], p: &mut Persist) -> Result<(), String> {
        let mut at = 0;
        while let Some(text) = Self::record(&b[at..]) {
            let c: Changed = crate::util::read_deep(text).map_err(|e| e.to_string())?;
            if c.keep > p.log.len() || c.term < p.term {
                return Err(format!(
                    "the record at byte {at} of the journal does not follow from the one before"
                ));
            }
            p.term = c.term;
            p.voted_for = c.voted_for;
            p.log.truncate(c.keep);
            p.log.extend(c.log);
            at += Self::HEAD + text.len() + 1;
        }
        let mut rest = at;
        while let Some(n) = b[rest..].iter().position(|x| *x == b'\n') {
            rest += n + 1;
            if Self::record(&b[rest..]).is_some() {
                return Err(format!("the record at byte {at} of the journal is damaged"));
            }
        }
        Ok(())
    }
}

impl Default for Persist {
    fn default() -> Persist {
        Persist {
            term: 0,
            voted_for: None,
            snap_index: 0,
            snap_term: 0,
            snap: Snap::Text(text_of(&J::Null).into()),
            log: Vec::new(),
        }
    }
}

struct Inner {
    p: Persist,
    /// `p` has changes that are not on disk yet. Nothing that depends on them may be acknowledged.
    dirty: bool,
    /// entries at the beginning of the log that are on disk as they are here
    saved: usize,
    /// where changes go; `None`: into a new state file
    journal: Option<Journal>,
    /// the node stops: the state is in its file alone, which the versions before read too
    closed: bool,
    /// the log was not compacted: when it is tried again
    compact_after: Option<std::time::Instant>,
    role: Role,
    leader: Option<String>,
    /// the leaders this node has known, one after the other, and when each began
    leaders: std::collections::VecDeque<(Instant, String)>,
    /// a follower: it has all that its leader said was decided, in the last message of the leader
    has_all: bool,
    /// when a leader was last heard
    led: Option<Instant>,
    commit: u64,
    applied: u64,
    deadline: Instant,
    next: HashMap<String, u64>,
    matched: HashMap<String, u64>,
    /// a leader: when each peer answered last
    heard: HashMap<String, Instant>,
    /// the entries (index, term) whose apply result a local `propose` call is waiting for
    waiting: HashMap<u64, u64>,
    results: HashMap<u64, J>,
    /// the masters that do not vote, by the last [`Config`] in the log, decided or not; without one by the state
    without: Vec<String>,
    /// where that one is in the log
    config_at: u64,
    /// the last entries that the snapshot has: their indices end with its own
    kept: std::collections::VecDeque<Entry>,
}

impl Inner {
    /// Keeps in mind who leads by now.
    fn note_leader(&mut self) {
        const MOST: usize = 64;
        let Some(l) = &self.leader else { return };
        if self.leaders.back().is_some_and(|b| b.1 == *l) {
            return;
        }
        if self.leaders.len() == MOST {
            self.leaders.pop_front();
        }
        self.leaders.push_back((Instant::now(), l.clone()));
    }

    fn last_index(&self) -> u64 {
        self.p.snap_index + self.p.log.len() as u64
    }
    fn term_at(&self, i: u64) -> Option<u64> {
        if i == self.p.snap_index {
            return Some(self.p.snap_term);
        }
        if i < self.p.snap_index {
            return None;
        }
        self.p.log.get((i - self.p.snap_index - 1) as usize).map(|e| e.term)
    }
    /// The state is `p` from here on, and on disk.
    fn replace(&mut self, p: Persist, journal: Option<Journal>) {
        self.saved = p.log.len();
        self.p = p;
        self.dirty = false;
        self.journal = journal;
    }
    /// For a follower that lacks the entries from `next` on, which are in the snapshot already: the term of the one before
    /// them, and the next of them.
    fn kept_from(&self, next: u64) -> Option<(u64, Vec<Entry>)> {
        let first = self.p.snap_index + 1 - self.kept.len() as u64;
        // (the one before has to be there, too)
        let at = (next <= self.p.snap_index).then(|| next.checked_sub(first + 1))??;
        let prev = self.kept.get(at as usize)?.term;
        let mut bytes = 0;
        let few = |e: &&Entry| {
            let first = bytes == 0;
            bytes += e.cmd.get().len();
            first || bytes <= BATCH_BYTES
        };
        let from = self.kept.iter().skip(at as usize + 1).take(BATCH);
        Some((prev, from.take_while(few).cloned().collect()))
    }
    /// The last entries of the log that go into the snapshot up to `index` stay in the memory: a follower that is behind by
    /// a few is not sent the whole state.
    fn keep(&mut self, index: u64) {
        const MOST: usize = 256;
        const MOST_BYTES: usize = 4 << 20;
        let n = (index.saturating_sub(self.p.snap_index) as usize).min(self.p.log.len());
        self.kept.extend(self.p.log[..n].iter().cloned());
        let mut bytes: usize = self.kept.iter().map(|e| e.cmd.get().len()).sum();
        while self.kept.len() > MOST || bytes > MOST_BYTES {
            let Some(e) = self.kept.pop_front() else { break };
            bytes -= e.cmd.get().len();
        }
    }
    fn votes(&self, id: &str) -> bool {
        !self.without.iter().any(|x| x == id)
    }
    /// The entries of the log from `from` on are new.
    fn note_configs(&mut self, from: u64) {
        let skip = from.saturating_sub(self.p.snap_index + 1) as usize;
        let first = self.p.snap_index + 1 + skip as u64;
        let new = self.p.log.iter().skip(skip).enumerate();
        let last = new
            .rev()
            .find_map(|(k, e)| Some((first + k as u64, Config::read(&e.cmd)?)));
        if let Some((at, without)) = last {
            (self.config_at, self.without) = (at, without);
        }
    }
    /// Entries of the log are gone, or others have come into their place.
    fn read_configs(&mut self, sm: &dyn StateMachine) {
        (self.config_at, self.without) = (0, sm.without());
        self.note_configs(0);
    }
    /// Position of log index `i` (> snap_index) in `p.log`.
    fn pos(&self, i: u64) -> usize {
        (i - self.p.snap_index - 1) as usize
    }
    /// Move to a newer term: the vote of the old term no longer applies (Raft §5.1).
    fn enter_term(&mut self, term: u64) {
        debug_assert!(term > self.p.term);
        self.p.term = term;
        self.p.voted_for = None;
        self.role = Role::Follower;
        self.leader = None;
        self.has_all = false;
        self.dirty = true;
    }
}

/// A file that nothing names yet goes again if what it is for fails: on a full disk one would be left by each try.
struct Unnamed(Option<PathBuf>);

impl Drop for Unnamed {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = std::fs::remove_file(p);
        }
    }
}

fn sync_dir(dir: &std::path::Path) -> Result<(), String> {
    rdb_common::dirs::sync(dir).map_err(|e| e.to_string())
}

pub struct Raft {
    pub id: String,
    /// voting nodes: id → address
    pub peers: Vec<(String, String)>,
    inner: Mutex<Inner>,
    cv: Condvar,
    sm: Arc<dyn StateMachine>,
    path: PathBuf,
    agent: ureq::Agent,
    stop: Arc<AtomicBool>,
    /// the log is being compacted, on a thread of its own
    compacting: AtomicBool,
    /// peers with an append on its way: the next goes when it is answered or given up
    sending: Mutex<HashSet<String>>,
    /// whether there is something to send, or to apply, before the next heartbeat
    more: (Mutex<bool>, Condvar),
    /// the number of the last journal
    journals: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    fail_persist: AtomicBool,
}

/// A leader that a majority has not answered for this long steps down: it may be cut off, with another leader
/// elsewhere.
const LEADERLESS: Duration = Duration::from_secs(3);
const HEARTBEAT: Duration = Duration::from_millis(150);
/// Who heard a leader so lately wants no other one ([`Raft::on_prevote`]). Several heartbeats, and less than the shortest
/// election timeout: when a leader is gone, those who heard it a moment later than others hold nobody up.
const LED_NOW: Duration = Duration::from_millis(750);
/// A message of so many bytes may take longer to arrive than a follower waits for its leader.
const LONG: usize = 1 << 20;

/// How long a message of `bytes` bytes and its answer may take.
fn time_for(bytes: usize) -> Duration {
    Duration::from_secs(3 + (bytes >> 20) as u64)
}
const COMPACT_EVERY: usize = 64;
/// Bytes of commands after which the log is compacted, too: it is written and read as a whole.
const COMPACT_BYTES: usize = 8 << 20;
/// Entries per AppendEntries RPC, and bytes after which no further one goes with it.
const BATCH: usize = 256;
const BATCH_BYTES: usize = 4 << 20;
/// The longest command: masters of 1.3.0 and before take no message over 100 MB, and one that was in the log and could
/// not be sent would end the cluster.
const MOST_BYTES: usize = 90 << 20;

/// Refuses a command that is too long for the masters.
pub fn check_size(cmd: &RawValue) -> EsResult<()> {
    let n = cmd.get().len();
    if n <= MOST_BYTES {
        return Ok(());
    }
    Err(EsError::new(
        413,
        "content_too_large_exception",
        format!("the change of the cluster state takes {n} bytes, more than the limit of [{MOST_BYTES}]"),
    ))
}

/// The follower answered what was asked at `at`: answers to what was asked earlier may come later.
fn heard(all: &mut HashMap<String, Instant>, pid: &str, at: Instant) {
    let last = all.entry(pid.to_string()).or_insert(at);
    *last = at.max(*last);
}

thread_local! {
    /// The term in which this thread decides for the cluster.
    static LED: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    /// Until when the request of this thread waits for a master.
    static MASTER_BY: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

/// Runs a request that waits for a master no longer than `limit` (`master_timeout`); without one as long as any other.
pub fn patient<T>(limit: Option<Duration>, f: impl FnOnce() -> T) -> T {
    struct Back(Option<Instant>);
    impl Drop for Back {
        fn drop(&mut self) {
            MASTER_BY.set(self.0);
        }
    }
    let Some(end) = limit.and_then(|t| Instant::now().checked_add(t)) else {
        return f();
    };
    let _back = Back(MASTER_BY.replace(Some(end)));
    f()
}

/// Until when this request waits for a master, `usually` if it does not say.
pub fn master_by(usually: Duration) -> Instant {
    MASTER_BY.get().unwrap_or_else(|| Instant::now() + usually)
}

/// The error of a request for which there is no master.
pub fn no_master() -> EsError {
    EsError::new(503, "master_not_discovered_exception", "no elected master")
}

/// While it lives, what this thread proposes is a decision of the leader of one term. It is made from the state that node
/// has, and holds only as long as that is the state there is: a process may stand still between the two (a paused machine),
/// and go on when another leads, who has decided otherwise. So it is proposed in that term or not at all, and never handed
/// on to another leader as the request of a client is.
pub struct Led(Option<u64>);

impl Led {
    /// Of a server without a cluster.
    pub fn alone() -> Led {
        Led(LED.get())
    }

    /// For a thread that goes on with a decision of the term.
    pub fn of(term: u64) -> Led {
        Led(LED.replace(Some(term)))
    }

    /// The term this thread decides in.
    pub fn term() -> Option<u64> {
        LED.get()
    }
}

impl Drop for Led {
    fn drop(&mut self) {
        LED.set(self.0);
    }
}

fn election_timeout() -> Duration {
    // 1.0–2.0 s: with headroom for scheduler delays in containers
    // (random for each process: taken from the clock, nodes that start together would stand for election together, time
    // after time, and none would get a majority)
    use std::hash::{BuildHasher, Hasher};
    let r = std::collections::hash_map::RandomState::new().build_hasher().finish() % 1000;
    Duration::from_millis(1000 + r)
}

fn unavailable(reason: &str) -> EsError {
    EsError::new(503, "process_cluster_event_timeout_exception", reason)
}

impl Raft {
    pub fn new(
        id: String,
        peers: Vec<(String, String)>,
        dir: PathBuf,
        sm: Arc<dyn StateMachine>,
        stop: Arc<AtomicBool>,
    ) -> EsResult<Arc<Raft>> {
        let r = Arc::new(Self::open(id, peers, dir, sm, stop)?);
        let rr = r.clone();
        rdb_common::thread::Builder::new()
            .name("raft".into())
            .spawn(move || {
                let ended = |why: &str| {
                    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error, "raft: a step failed, going on"; error = why);
                };
                rdb_common::thread::kept(|| rr.clone().run(), ended);
            })
            .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
        Ok(r)
    }

    /// Load the persisted state; does not start the background thread.
    fn open(
        id: String,
        peers: Vec<(String, String)>,
        dir: PathBuf,
        sm: Arc<dyn StateMachine>,
        stop: Arc<AtomicBool>,
    ) -> EsResult<Raft> {
        let fail = |e: String| EsError::new(500, "exception", format!("raft state: {e}"));
        rdb_common::dirs::make(&dir, true, Some(0o700)).map_err(|e| fail(e.to_string()))?;
        let path = dir.join("raft.json");
        // Only "no file yet" means a fresh node. Any other read error must stop the node: starting from an
        // empty state would forget the vote and the log, which breaks Raft safety.
        let (p, number) = match std::fs::read(&path) {
            Ok(b) => Self::read(&dir, &b).map_err(fail)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (Persist::default(), 0),
            Err(e) => return Err(fail(e.to_string())),
        };
        if let (true, Snap::Text(snap)) = (p.snap_index > 0, &p.snap) {
            sm.restore(snap.get())
                .map_err(|e| fail(format!("its snapshot cannot be read: {}", e.reason)))?();
        }
        let applied = p.snap_index;
        let without = sm.without();
        let agent = crate::tls::peer_agent(ureq::AgentBuilder::new())
            .timeout_connect(Duration::from_millis(500))
            .timeout(Duration::from_secs(3))
            .build();
        let r = Raft {
            id,
            peers,
            inner: Mutex::new(Inner {
                without,
                config_at: 0,
                saved: p.log.len(),
                p,
                dirty: false,
                journal: None,
                closed: false,
                compact_after: None,
                role: Role::Follower,
                leader: None,
                leaders: Default::default(),
                has_all: false,
                led: None,
                commit: applied,
                applied,
                deadline: Instant::now() + election_timeout(),
                next: HashMap::new(),
                matched: HashMap::new(),
                heard: HashMap::new(),
                waiting: HashMap::new(),
                results: HashMap::new(),
                kept: Default::default(),
            }),
            cv: Condvar::new(),
            sm,
            path,
            agent,
            stop,
            compacting: AtomicBool::new(false),
            sending: Mutex::default(),
            more: Default::default(),
            journals: std::sync::atomic::AtomicU64::new(number),
            #[cfg(test)]
            fail_persist: AtomicBool::new(false),
        };
        r.lock().note_configs(0);
        Ok(r)
    }

    fn lock(&self) -> rdb_common::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The state of the file `b` with the changes of its journal, and the number of the journal.
    fn read(dir: &std::path::Path, b: &[u8]) -> Result<(Persist, u64), String> {
        let text = |e: serde_json::Error| e.to_string();
        let f: StateFile = crate::util::read_deep(b).map_err(text)?;
        let log = f.log.get().as_bytes();
        let list = log.first() == Some(&b'[');
        let (number, log) = if list {
            (None, crate::util::read_deep(log).map_err(text)?)
        } else {
            let j: Journaled = crate::util::read_deep(log).map_err(text)?;
            (Some(j.journal), j.entries)
        };
        let mut p = Persist {
            term: f.term,
            voted_for: f.voted_for,
            snap_index: f.snap_index,
            snap_term: f.snap_term,
            snap: Snap::Text(f.snap),
            log,
        };
        if let Some(n) = number {
            // (it was there before the state file named it: without it, votes and entries would be forgotten)
            let path = Self::journal_path(dir, n);
            let b = std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            Journal::replay(&b, &mut p)?;
        }
        Ok((p, number.unwrap_or(0)))
    }

    fn journal_path(dir: &std::path::Path, number: u64) -> PathBuf {
        dir.join(format!("raft.{number}.log"))
    }

    /// Durably replace the state file: temp file + fsync, atomic rename, fsync of the directory.
    /// `closed`: without a journal for what comes after.
    fn write(&self, p: &Persist, closed: bool) -> Result<Option<Journal>, String> {
        #[cfg(test)]
        if self.fail_persist.load(Ordering::Relaxed) {
            return Err("injected persistence failure".into());
        }
        let io = |e: std::io::Error| e.to_string();
        let dir = self.path.parent().ok_or("no directory")?;
        let sync_dir = || sync_dir(dir);
        let mut unnamed = [Unnamed(None), Unnamed(Some(self.path.with_extension("tmp")))];
        let journal = if closed {
            None
        } else {
            let number = self.journals.fetch_add(1, Ordering::Relaxed) + 1;
            unnamed[0].0 = Some(Self::journal_path(dir, number));
            let file = std::fs::File::create(Self::journal_path(dir, number)).map_err(io)?;
            file.sync_all().map_err(io)?;
            // (it is there before the state file names it)
            sync_dir()?;
            Some(Journal {
                file,
                number,
                bytes: 0,
                records: 0,
            })
        };
        let tmp = self.path.with_extension("tmp");
        Self::write_state(&tmp, p, journal.as_ref().map(|j| j.number))?;
        std::fs::rename(&tmp, &self.path).map_err(io)?;
        unnamed.iter_mut().for_each(|u| u.0 = None);
        sync_dir()?;
        self.end_journals(journal.as_ref());
        Ok(journal)
    }

    /// Writes a state file at `to`, which names this journal.
    fn write_state(to: &std::path::Path, p: &Persist, journal: Option<u64>) -> Result<(), String> {
        use std::io::Write;
        let io = |e: std::io::Error| e.to_string();
        let mut f = std::io::BufWriter::with_capacity(64 << 10, std::fs::File::create(to).map_err(io)?);
        let json = |e: serde_json::Error| e.to_string();
        let vote = serde_json::to_string(&p.voted_for).map_err(json)?;
        write!(
            f,
            "{{\"term\":{},\"voted_for\":{vote},\"snap_index\":{},\"snap_term\":{},\"snap\":",
            p.term, p.snap_index, p.snap_term
        )
        .map_err(io)?;
        p.snap.write(&mut f).map_err(json)?;
        f.write_all(b",\"log\":").map_err(io)?;
        if let Some(number) = journal {
            write!(f, "{{\"journal\":{number},\"entries\":").map_err(io)?;
        }
        serde_json::to_writer(&mut f, &p.log).map_err(json)?;
        f.write_all(if journal.is_some() { b"}}" } else { b"}" }).map_err(io)?;
        f.flush().map_err(io)?;
        let f = f.into_inner().map_err(|e| e.to_string())?;
        f.sync_all().map_err(io)
    }

    /// Deletes the journals of the state files before the one with this journal; one that stays is deleted the next time.
    fn end_journals(&self, own: Option<&Journal>) {
        let Some(dir) = self.path.parent() else { return };
        let own = own.map(|j| Self::journal_path(dir, j.number));
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let name = e.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("raft.") && name.ends_with(".log") && Some(e.path()) != own {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }

    /// Make the in-memory persistent state durable. No-op (no fsync) when nothing changed, so heartbeats
    /// stay free. On error the state stays dirty and the caller must not acknowledge anything.
    fn persist(&self, i: &mut Inner) -> Result<(), String> {
        if !i.dirty {
            return Ok(());
        }
        // (a journal that failed is not written to again: what is at its end is not known)
        let done = match i.journal.take().filter(|j| !j.is_long()) {
            Some(j) => self.append_change(i, j),
            None => self.write(&i.p, i.closed),
        };
        match done {
            Ok(journal) => {
                i.journal = journal;
                i.saved = i.p.log.len();
                i.dirty = false;
                Ok(())
            }
            Err(e) => {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error, "raft: failed to persist state"; err = e.as_str());
                Err(e)
            }
        }
    }

    fn append_change(&self, i: &Inner, mut j: Journal) -> Result<Option<Journal>, String> {
        #[cfg(test)]
        if self.fail_persist.load(Ordering::Relaxed) {
            return Err("injected persistence failure".into());
        }
        let keep = i.saved.min(i.p.log.len());
        let change = Change {
            term: i.p.term,
            voted_for: &i.p.voted_for,
            keep,
            log: &i.p.log[keep..],
        };
        j.append(&change).map_err(|e| e.to_string())?;
        Ok(Some(j))
    }

    /// The node stops: its state goes into one file, which the versions before 1.3.2 read too.
    pub fn close(&self) {
        let mut i = self.lock();
        if i.closed {
            return;
        }
        i.closed = true;
        if i.journal.take().is_some() || self.journals.load(Ordering::Relaxed) > 0 {
            i.dirty = true;
        }
        let _ = self.persist(&mut i);
    }

    /// A higher term was seen in a reply: step down. Nothing is acknowledged here, so a failed write is only
    /// retried later (the state stays dirty).
    fn step_down(&self, i: &mut Inner, term: u64) {
        i.enter_term(term);
        i.deadline = Instant::now() + election_timeout();
        let _ = self.persist(i);
    }

    /// The masters that vote, this one among them or not.
    fn voters<'a>(&'a self, i: &'a Inner) -> impl Iterator<Item = &'a str> {
        self.peers.iter().map(|p| p.0.as_str()).filter(|id| i.votes(id))
    }

    fn quorum(&self, i: &Inner) -> usize {
        self.voters(i).count() / 2 + 1
    }

    /// The masters that do not vote, if that is decided.
    pub fn without(&self) -> Option<Vec<String>> {
        let i = self.lock();
        (i.config_at <= i.commit).then(|| i.without.clone())
    }

    /// What to change next so that the masters `excluded` do not vote and all others do: the whole of a [`Config`], with one
    /// voter more or less than there is. `None`: nothing, or nothing that can be done now. A voter goes only when most of
    /// those that stay answer, and one comes only when it answers and has the log: the cluster goes on without a break.
    pub fn next_config(&self, excluded: &HashSet<&str>) -> Option<Vec<String>> {
        let i = self.lock();
        if !self.decides(&i) || i.config_at > i.commit {
            return None;
        }
        let answers = |id: &str| id == self.id || i.heard.get(id).is_some_and(|t| t.elapsed() < LEADERLESS);
        let most = |ids: &[&str]| ids.iter().filter(|id| answers(id)).count() > ids.len() / 2;
        let changed = |without: Vec<&str>| Some(without.into_iter().map(String::from).collect());
        let now: Vec<&str> = i.without.iter().map(String::as_str).collect();
        // (one that is back first: with it there are more that can go)
        let has_log = |id: &str| i.matched.get(id).is_some_and(|m| *m >= i.commit);
        let back = now
            .iter()
            .find(|id| !excluded.contains(*id) && answers(id) && has_log(id));
        if let Some(back) = back {
            return changed(now.iter().filter(|id| *id != back).copied().collect());
        }
        let all: Vec<&str> = self.voters(&i).collect();
        let (mut go, stay): (Vec<&str>, Vec<&str>) = all.iter().copied().partition(|id| excluded.contains(id));
        if go.is_empty() || !most(&stay) {
            return None;
        }
        // (those that are away first, this one last: it leads until then)
        go.sort_by_key(|id| (*id == self.id, answers(id)));
        let rest: Vec<&str> = all.iter().filter(|id| **id != go[0]).copied().collect();
        most(&rest).then(|| changed([&now[..], &go[..1]].concat()))?
    }

    pub fn status(&self) -> J {
        let i = self.lock();
        json!({"id": self.id, "role": i.role, "term": i.p.term, "leader": i.leader, "commit": i.commit, "applied": i.applied,
               "last_index": i.last_index(), "voters": self.voters(&i).collect::<Vec<_>>()})
    }

    pub fn leader(&self) -> Option<(String, String)> {
        let i = self.lock();
        let l = i.leader.clone()?;
        self.peers.iter().find(|p| p.0 == l).cloned()
    }

    /// The leaders of the last `window`, the one at its beginning with them.
    pub(crate) fn recent_leaders(&self, window: Duration) -> Vec<String> {
        let i = self.lock();
        // (each was the leader until the next one began)
        let past = |k: usize| i.leaders.get(k + 1).is_some_and(|next| next.0.elapsed() > window);
        let all = i.leaders.iter().enumerate();
        all.filter(|(k, _)| !past(*k)).map(|(_, l)| l.1.clone()).collect()
    }

    pub fn is_leader(&self) -> bool {
        self.lock().role == Role::Leader
    }

    /// Whether this node leads `i` for sure, and knows all that was decided before: with the first entry of its own term it
    /// has applied what the leaders before it committed. Until then the state is an older one.
    fn decides(&self, i: &Inner) -> bool {
        i.role == Role::Leader && self.answered(i) >= self.quorum(i) && i.term_at(i.applied) == Some(i.p.term)
    }

    /// Whether it is the leader for sure: a majority answered what it asked within the last [`LEADERLESS`]. One whose
    /// process stood still finds out only later that there is another.
    pub fn leads_now(&self) -> bool {
        self.decides(&self.lock())
    }

    /// Whether this master is one of a majority that can go on without another one: it leads, or follows a leader and has
    /// all that was decided.
    pub fn in_step(&self) -> bool {
        let i = self.lock();
        self.decides(&i) || i.role == Role::Follower && i.leader.is_some() && i.has_all
    }

    /// Whether the state here has all that a leader, this node or another, has said was decided.
    pub fn is_current(&self) -> bool {
        self.in_step() && {
            let i = self.lock();
            i.applied >= i.commit
        }
    }

    /// This thread decides for the cluster from here on, if this node leads for sure.
    pub fn lead(&self) -> Option<Led> {
        let term = {
            let i = self.lock();
            self.decides(&i).then_some(i.p.term)
        };
        term.map(Led::of)
    }

    /// How many of the voters have answered lately, this node with them.
    fn answered(&self, i: &Inner) -> usize {
        let lately = |id: &str| id == self.id || i.heard.get(id).is_some_and(|t| t.elapsed() < LEADERLESS);
        self.voters(i).filter(|id| lately(id)).count()
    }

    // ------------------------------------------------------------ main loop

    fn run(self: Arc<Self>) {
        while !self.stop.load(Ordering::Relaxed) {
            let leads = self.lock().role == Role::Leader;
            self.nap(if leads { HEARTBEAT } else { Duration::from_millis(50) });
            let (role, expired) = {
                let i = self.lock();
                (i.role, Instant::now() > i.deadline)
            };
            match role {
                Role::Leader => self.broadcast(),
                _ if expired => self.stand(),
                _ => {}
            }
            self.apply_committed();
            self.compact_beside();
        }
    }

    /// Asks the other voters `what` and counts those for whom `grants` says yes to the answer (none: the peer does not
    /// know the question). Whether they are `need` with this node, before its deadline and while `waits`.
    fn ask(
        self: &Arc<Self>,
        what: &'static str,
        req: J,
        need: usize,
        grants: impl Fn(&mut Inner, Option<&J>) -> bool + Copy + Send + 'static,
        waits: impl Fn(&Inner) -> bool,
    ) -> bool {
        let (tx, votes) = rdb_common::sync::mpsc::channel();
        let (asked, own) = {
            let i = self.lock();
            let asked = self.peers.iter().filter(|p| p.0 != self.id && i.votes(&p.0));
            (asked.collect::<Vec<_>>(), i.votes(&self.id))
        };
        for (_, addr) in asked {
            let (me, addr, req, tx) = (self.clone(), addr.clone(), req.clone(), tx.clone());
            let ask = move || {
                let answer = match me.rpc_or_status(&addr, what, &req) {
                    Ok(r) => Some(Some(r)),
                    // (what a master of an older version answers to a path it does not know)
                    Err(Some(400 | 404 | 405)) => Some(None),
                    Err(_) => None,
                };
                let granted = answer.is_some_and(|r| {
                    let mut i = me.lock();
                    let rt = r.as_ref().and_then(|r| r["term"].as_u64()).unwrap_or(0);
                    if rt > i.p.term {
                        me.step_down(&mut i, rt);
                        return false;
                    }
                    grants(&mut i, r.as_ref())
                });
                let _ = tx.send(granted);
            };
            // (without a thread it is a voter that does not answer)
            let _ = rdb_common::thread::Builder::new().spawn(ask);
        }
        drop(tx);
        // (a majority decides: a voter that hangs is not waited for)
        let end = self.lock().deadline;
        let mut n = usize::from(own);
        while n < need && Instant::now() < end {
            match votes.recv_timeout(Duration::from_millis(50)) {
                Ok(granted) => n += usize::from(granted),
                Err(rdb_common::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                // (another node won meanwhile: there is nothing to wait for)
                Err(_) if !waits(&self.lock()) => break,
                Err(_) => {}
            }
        }
        n >= need
    }

    /// Stands for election if a majority would vote for it. A node that was cut off, or stood still, hears here that the
    /// others have a leader: a new term of its own would depose that one (Raft §9.6; Elasticsearch's `PreVoteCollector`).
    ///
    /// A node without any state begins a cluster only when all voters say that there is none yet: masters that were added
    /// to one, or lost their disks, could be a majority by themselves and begin a second one beside the first.
    fn stand(self: &Arc<Self>) {
        let (term, req, need, li) = {
            let mut i = self.lock();
            if i.role == Role::Leader || Instant::now() <= i.deadline {
                return;
            }
            i.leader = None;
            i.deadline = Instant::now() + election_timeout();
            // (one that is known not to vote leaves it to the others. Until that is decided, it may be the only one that
            // has the log: then the others need it)
            if !i.votes(&self.id) && i.config_at <= i.commit {
                return;
            }
            let li = i.last_index();
            let lt = i.term_at(li).unwrap_or(0);
            let req = json!({"term": i.p.term + 1, "candidate": self.id, "last_index": li, "last_term": lt});
            (
                i.p.term,
                req,
                if li == 0 { self.peers.len() } else { self.quorum(&i) },
                li,
            )
        };
        let waits = move |i: &Inner| i.leader.is_none() && i.p.term == term;
        // (a master of version 1.3.2 or older knows only the vote itself: it is asked for that, as before)
        let grants = |_: &mut Inner, r: Option<&J>| r.is_none_or(|r| r["granted"] == true);
        if self.ask("prevote", req, need, grants, waits) && waits(&self.lock()) {
            return self.campaign();
        }
        // (now and then: it is asked every second or two)
        static VAIN: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        if need == self.peers.len()
            && li == 0
            && waits(&self.lock())
            && VAIN.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % 30 == 10
        {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "raft: this master has no state yet and waits until all masters answer, or one of a cluster leads"; masters = self.peers.len() as u64);
        }
    }

    fn campaign(self: &Arc<Self>) {
        let (term, li, lt, need) = {
            let mut i = self.lock();
            let t = i.p.term + 1;
            i.enter_term(t);
            i.p.voted_for = Some(self.id.clone());
            i.deadline = Instant::now() + election_timeout();
            // the own vote must be durable before it is counted
            if self.persist(&mut i).is_err() {
                return;
            }
            i.role = Role::Candidate;
            let li = i.last_index();
            (i.p.term, li, i.term_at(li).unwrap_or(0), self.quorum(&i))
        };
        let req = json!({"term": term, "candidate": self.id, "last_index": li, "last_term": lt});
        let grants = move |i: &mut Inner, r: Option<&J>| {
            r.is_some_and(|r| r["granted"] == true) && i.role == Role::Candidate && i.p.term == term
        };
        let won = self.ask("vote", req, need, grants, |i| i.role == Role::Candidate);
        let mut i = self.lock();
        if won && i.role == Role::Candidate && i.p.term == term {
            // an empty entry of the current term: commits entries of previous terms (Raft §5.4.2)
            i.p.log.push(Entry::noop(term));
            i.dirty = true;
            if self.persist(&mut i).is_err() {
                // cannot lead without a durable log: give the entry up and let another node win
                i.p.log.pop();
                i.role = Role::Follower;
                return;
            }
            i.role = Role::Leader;
            i.leader = Some(self.id.clone());
            i.note_leader();
            let li = i.last_index();
            i.next.clear();
            i.matched.clear();
            i.heard = self
                .peers
                .iter()
                .filter(|p| p.0 != self.id)
                .map(|p| (p.0.clone(), Instant::now()))
                .collect();
            for (pid, _) in &self.peers {
                i.next.insert(pid.clone(), li);
                i.matched.insert(pid.clone(), 0);
            }
            i.matched.insert(self.id.clone(), li);
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "raft: became leader"; term = term);
        }
    }

    fn broadcast(self: &Arc<Self>) {
        let start = Instant::now();
        let (tx, answers) = rdb_common::sync::mpsc::channel();
        for (pid, addr) in self.peers.iter().filter(|p| p.0 != self.id) {
            // (one that hangs is not sent more, and the others get their heartbeats without waiting for it)
            if !self.sending().insert(pid.clone()) {
                continue;
            }
            let (pid, addr) = (pid.clone(), addr.clone());
            let me = self.clone();
            let tx = tx.clone();
            struct Done(Arc<Raft>, String);
            impl Drop for Done {
                fn drop(&mut self) {
                    self.0.sending().remove(&self.1);
                }
            }
            let done = Done(me.clone(), pid.clone());
            let send = move || {
                me.replicate(&pid, &addr);
                drop(done);
                let _ = tx.send(());
            };
            // (without a thread it is sent with the next heartbeat)
            let _ = rdb_common::thread::Builder::new().spawn(send);
        }
        drop(tx);
        while answers.recv_timeout(HEARTBEAT.saturating_sub(start.elapsed())).is_ok() {
            self.advance_commit();
        }
        self.advance_commit();
        self.check_majority();
    }

    /// Sleeps for `most`, or until there is something to do.
    fn nap(&self, most: Duration) {
        let more = self.more.0.lock().unwrap_or_else(|p| p.into_inner());
        let woken = self.more.1.wait_timeout_while(more, most, |more| !*more);
        *woken.unwrap_or_else(|p| p.into_inner()).0 = false;
    }

    /// Ends the [`Raft::nap`]: an entry goes to the followers, and they hear that it is decided, without waiting for the
    /// heartbeats.
    fn wake(&self) {
        *self.more.0.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.more.1.notify_all();
    }

    fn sending(&self) -> rdb_common::sync::MutexGuard<'_, HashSet<String>> {
        self.sending.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Steps down when a majority has not answered for [`LEADERLESS`] (this node counts as one).
    fn check_majority(&self) {
        let mut i = self.lock();
        if i.role != Role::Leader {
            return;
        }
        if self.answered(&i) < self.quorum(&i) {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "raft: the majority does not answer, no longer the leader"; term = i.p.term);
            i.role = Role::Follower;
            i.leader = None;
            i.deadline = Instant::now() + election_timeout();
        }
    }

    fn replicate(&self, pid: &str, addr: &str) {
        let (term, req) = {
            let i = self.lock();
            if i.role != Role::Leader {
                return;
            }
            let term = i.p.term;
            let next = (*i.next.get(pid).unwrap_or(&(i.last_index() + 1))).min(i.last_index() + 1);
            let mut req = Append {
                term: i.p.term,
                leader: self.id.clone(),
                commit: i.commit,
                prev_index: 0,
                prev_term: 0,
                entries: Vec::new(),
                snapshot: None,
            };
            if let Some((prev_term, entries)) = i.kept_from(next) {
                (req.prev_index, req.prev_term, req.entries) = (next - 1, prev_term, entries);
            } else if next <= i.p.snap_index {
                let Snap::Text(state) = &i.p.snap else {
                    // (it gets the state as soon as there is a text of it)
                    drop(i);
                    return self.beat(pid, addr, term);
                };
                req.snapshot = Some(Snapshot {
                    index: i.p.snap_index,
                    term: i.p.snap_term,
                    state: state.clone(),
                });
            } else {
                req.prev_index = next - 1;
                req.prev_term = i.term_at(next - 1).unwrap_or(0);
                let mut bytes = 0;
                let few = |e: &&Entry| {
                    let first = bytes == 0;
                    bytes += e.cmd.get().len();
                    first || bytes <= BATCH_BYTES
                };
                let from = i.p.log.iter().skip(i.pos(next)).take(BATCH);
                req.entries = from.take_while(few).cloned().collect();
            }
            (term, req)
        };
        // (the answer tells how it was when this was asked: it may be read long after)
        let asked = Instant::now();
        let long = match &req.snapshot {
            Some(s) => s.state.get().len(),
            None => req.entries.iter().map(|e| e.cmd.get().len()).sum(),
        };
        let r = match long < LONG {
            true => self.rpc_append(addr, req),
            // (a follower hears the leader when a message has come whole: until then it is told that there is one)
            false => rdb_common::thread::scope(|s| {
                let (done, over) = rdb_common::sync::mpsc::channel::<()>();
                let _ = s.try_spawn(move || {
                    use rdb_common::sync::mpsc::RecvTimeoutError::Timeout;
                    while matches!(over.recv_timeout(HEARTBEAT), Err(Timeout)) {
                        self.beat(pid, addr, term);
                    }
                });
                let r = self.rpc_append(addr, req);
                drop(done);
                r
            }),
        };
        let Some(r) = r else { return };
        let mut i = self.lock();
        let rt = r["term"].as_u64().unwrap_or(0);
        if rt > i.p.term {
            self.step_down(&mut i, rt);
            return;
        }
        // a reply to a request of an earlier leadership says nothing about the current log
        if i.role != Role::Leader || i.p.term != term {
            return;
        }
        heard(&mut i.heard, pid, asked);
        let m = r["match"].as_u64().unwrap_or(0).min(i.last_index());
        if r["ok"].as_bool() == Some(true) {
            // replies may arrive out of order: the match index only grows
            let m = m.max(i.matched.get(pid).copied().unwrap_or(0));
            i.matched.insert(pid.to_string(), m);
            i.next.insert(pid.to_string(), m + 1);
        } else if r["retry"].as_bool() != Some(true) {
            // log mismatch: back off, using the follower's hint to skip ahead
            let n = i.next.get(pid).copied().unwrap_or(1);
            i.next.insert(pid.to_string(), (m + 1).min(n.saturating_sub(1)).max(1));
        }
    }

    /// A heartbeat beside a long message: it says nothing of the log.
    fn beat(&self, pid: &str, addr: &str, term: u64) {
        let req = Append {
            term,
            leader: self.id.clone(),
            commit: 0,
            prev_index: 0,
            prev_term: 0,
            entries: Vec::new(),
            snapshot: None,
        };
        // (it may be long that the message beside this was begun)
        let leads = |i: &Inner| i.role == Role::Leader && i.p.term == term;
        if !leads(&self.lock()) {
            return;
        }
        let asked = Instant::now();
        let Some(r) = self.rpc(addr, "append", &req) else {
            return;
        };
        let mut i = self.lock();
        let rt = r["term"].as_u64().unwrap_or(0);
        if rt > i.p.term {
            self.step_down(&mut i, rt);
        } else if i.role == Role::Leader && i.p.term == term {
            heard(&mut i.heard, pid, asked);
        }
    }

    fn advance_commit(&self) {
        let mut i = self.lock();
        if i.role != Role::Leader {
            return;
        }
        let mut ms: Vec<u64> = self.voters(&i).map(|id| *i.matched.get(id).unwrap_or(&0)).collect();
        ms.sort_unstable_by(|a, b| b.cmp(a));
        let Some(&n) = ms.get(self.quorum(&i) - 1) else { return };
        // only entries of the current term are committed by counting replicas (Raft §5.4.2)
        if n > i.commit && i.term_at(n) == Some(i.p.term) {
            i.commit = n;
            self.cv.notify_all();
            self.wake();
        }
    }

    fn apply_committed(&self) {
        let mut i = self.lock();
        while i.applied < i.commit {
            let idx = i.applied + 1;
            let Some(e) = i.p.log.get(i.pos(idx)).cloned() else {
                break;
            };
            let res = if e.is_noop() {
                J::Null
            } else {
                match crate::util::read_deep(e.cmd.get().as_bytes()) {
                    Ok(cmd) => self.sm.apply(cmd),
                    // (it was read as JSON before: no master gets here)
                    Err(why) => json!({"error": why.to_string()}),
                }
            };
            i.applied = idx;
            // (another entry may have come into the place of the one that is waited for)
            if i.waiting.remove(&idx) == Some(e.term) {
                i.results.insert(idx, res);
            }
        }
        // (it led until it was decided that it does not vote any more: one of the others leads from here on)
        if i.role == Role::Leader && !i.votes(&self.id) && i.config_at <= i.applied && self.decides(&i) {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "raft: this node does not vote any more, another one will lead"; term = i.p.term);
            i.role = Role::Follower;
            i.leader = None;
            i.deadline = Instant::now() + 2 * election_timeout();
        }
        self.cv.notify_all();
    }

    /// Whether the log is long enough to be compacted, or the text of the state is still to be made.
    fn is_to_compact(&self, i: &Inner) -> bool {
        if i.closed {
            return false;
        }
        let bytes = || i.p.log.iter().map(|e| e.cmd.get().len()).sum::<usize>();
        // (one that failed is not tried again at once: each try writes the whole state, and the disk may be full)
        let long = i.applied > i.p.snap_index
            && i.compact_after.is_none_or(|t| Instant::now() >= t)
            && (i.p.log.len() > COMPACT_EVERY || bytes() > COMPACT_BYTES);
        long || matches!(i.p.snap, Snap::State(_))
    }

    /// [`Raft::compact`] on a thread of its own, if it is time for it: writing a large state may take longer than a leader
    /// may be silent, and a follower may hear nothing.
    fn compact_beside(self: &Arc<Self>) {
        if self.compacting.load(Ordering::Acquire) || !self.is_to_compact(&self.lock()) {
            return;
        }
        struct Done(Arc<Raft>);
        impl Drop for Done {
            fn drop(&mut self) {
                self.0.compacting.store(false, Ordering::Release);
            }
        }
        self.compacting.store(true, Ordering::Release);
        let done = Done(self.clone());
        // (without a thread it is tried again in a moment)
        let _ = rdb_common::thread::Builder::new()
            .name("raft-compact".into())
            .spawn(move || done.0.compact());
    }

    /// Puts the state in the place of the applied entries of the log. The state is written without the lock: changes
    /// go on to the journal there is, and those that the new file does not have go into its own journal before the file
    /// takes the place of the old one. Until then the old file and its journal are whole.
    fn compact(&self) {
        let p = {
            let i = self.lock();
            if !self.is_to_compact(&i) {
                return;
            }
            match &i.p.snap {
                Snap::State(s) => Err((i.p.snap_index, s.clone())),
                _ => Ok(Persist {
                    term: i.p.term,
                    voted_for: i.p.voted_for.clone(),
                    snap_index: i.applied,
                    snap_term: i.term_at(i.applied).unwrap_or(0),
                    snap: Snap::State(self.sm.snapshot()),
                    log: Vec::new(),
                }),
            }
        };
        let (index, state) = match p {
            Err(left) => left,
            Ok(p) => {
                let (index, snap) = (p.snap_index, p.snap.clone());
                if let Err(e) = self.write_compacted(p) {
                    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "raft: the log was not compacted"; err = e.as_str());
                    self.lock().compact_after = Some(Instant::now() + Duration::from_secs(10));
                    return;
                }
                let Snap::State(state) = snap else { return };
                (index, state)
            }
        };
        // (the text before is gone: there is one at a time)
        if self.lock().p.snap_index != index {
            return;
        }
        let text = state.text().into();
        let mut i = self.lock();
        if i.p.snap_index == index {
            i.p.snap = Snap::Text(text);
        }
    }

    /// Makes `p`, a state without what follows it in the log, the beginning of the log, on disk and here.
    fn write_compacted(&self, mut p: Persist) -> Result<(), String> {
        #[cfg(test)]
        if self.fail_persist.load(Ordering::Relaxed) {
            return Err("injected persistence failure".into());
        }
        let io = |e: std::io::Error| e.to_string();
        let dir = self.path.parent().ok_or("no directory")?;
        let number = self.journals.fetch_add(1, Ordering::Relaxed) + 1;
        // (the lock may be held for a file of its own meanwhile, see `persist`)
        let tmp = self.path.with_extension("next");
        let mut unnamed = [
            Unnamed(Some(tmp.clone())),
            Unnamed(Some(Self::journal_path(dir, number))),
        ];
        Self::write_state(&tmp, &p, Some(number))?;
        let mut i = self.lock();
        // (the node stops, or the leader has sent a later state)
        if i.closed || i.p.snap_index >= p.snap_index {
            return Ok(());
        }
        p.term = i.p.term;
        p.voted_for = i.p.voted_for.clone();
        p.log = i.p.log[i.pos(p.snap_index) + 1..].to_vec();
        let mut journal = Journal {
            file: std::fs::File::create(Self::journal_path(dir, number)).map_err(io)?,
            number,
            bytes: 0,
            records: 0,
        };
        let change = Change {
            term: p.term,
            voted_for: &p.voted_for,
            keep: 0,
            log: &p.log,
        };
        journal.append(&change).map_err(io)?;
        journal.file.sync_all().map_err(io)?;
        sync_dir(dir)?;
        std::fs::rename(&tmp, &self.path).map_err(io)?;
        unnamed.iter_mut().for_each(|u| u.0 = None);
        if let Err(e) = sync_dir(dir) {
            // (which of the two files is there after a crash is not known, and each has all there is until now: what comes
            // next goes into a new one)
            i.journal = None;
            return Err(e);
        }
        self.end_journals(Some(&journal));
        i.keep(p.snap_index);
        i.replace(p, Some(journal));
        i.compact_after = None;
        Ok(())
    }

    /// The single place where outgoing internal requests are built (authentication headers go here).
    fn request(&self, addr: &str, what: &str) -> ureq::Request {
        let r = self
            .agent
            .post(&crate::tls::peer_url(addr, &format!("/_internal/raft/{what}")));
        let id = self.peers.iter().find(|p| p.1 == addr).map(|p| p.0.as_str());
        crate::cluster::meant_for(crate::auth::sign(r), id, addr).set("content-type", "application/json")
    }

    fn rpc(&self, addr: &str, what: &str, body: &impl Serialize) -> Option<J> {
        self.rpc_or_status(addr, what, body).ok()
    }

    /// [`Raft::rpc`]; the error is the status of the answer, if there was one.
    fn rpc_or_status(&self, addr: &str, what: &str, body: &impl Serialize) -> Result<J, Option<u16>> {
        let body = serde_json::to_string(body).map_err(|_| None)?;
        let r = self
            .request(addr, what)
            .timeout(time_for(body.len()))
            .send_string(&body)
            .map_err(|e| match e {
                // (another node: the one that was asked has not answered)
                ureq::Error::Status(crate::cluster::MISDIRECTED, _) => None,
                ureq::Error::Status(code, _) => Some(code),
                ureq::Error::Transport(_) => None,
            })?;
        let text = r.into_string().map_err(|_| None)?;
        crate::jsonin::from_str(&text).map_err(|_| None)
    }

    /// Sends an [`Append`]. The text of a snapshot goes out as it is: one for each master, beside the one that is kept,
    /// would not fit in the memory there is.
    fn rpc_append(&self, addr: &str, req: Append) -> Option<J> {
        use std::io::Read;
        let Some(s) = req.snapshot else {
            return self.rpc(addr, "append", &req);
        };
        let head = format!(
            "{{\"term\":{},\"leader\":{},\"commit\":{},\"snapshot\":{{\"index\":{},\"term\":{},\"state\":",
            req.term,
            J::from(req.leader),
            req.commit,
            s.index,
            s.term
        );
        let (state, tail) = (s.state.get().as_bytes(), "}}");
        let len = head.len() + state.len() + tail.len();
        let r = self
            .request(addr, "append")
            .timeout(time_for(len))
            .set("content-length", &len.to_string())
            .send(head.as_bytes().chain(state).chain(tail.as_bytes()))
            .ok()?;
        crate::jsonin::from_str(&r.into_string().ok()?).ok()
    }

    // ------------------------------------------------------------ RPC handlers

    /// Whether this node would vote for the candidate, which has not begun a term yet. Nothing changes here. Who has a
    /// leader wants no other.
    pub fn on_prevote(&self, req: &J) -> J {
        let term = req["term"].as_u64().unwrap_or(0);
        let i = self.lock();
        let led = match i.role {
            Role::Leader => self.answered(&i) >= self.quorum(&i),
            _ => i.led.is_some_and(|t| t.elapsed() < LED_NOW),
        };
        let granted = !led && self.may_lead(&i, req) && term > i.p.term;
        json!({"term": i.p.term, "granted": granted})
    }

    /// Whether the candidate is a configured voter, and its log at least as up-to-date as the one here (Raft §5.4.1).
    fn may_lead(&self, i: &Inner, req: &J) -> bool {
        let li = i.last_index();
        let own = (i.term_at(li).unwrap_or(0), li);
        let of = |k: &str| req[k].as_u64().unwrap_or(0);
        let known = self
            .peers
            .iter()
            .any(|p| Some(p.0.as_str()) == req["candidate"].as_str());
        known && (of("last_term"), of("last_index")) >= own
    }

    pub fn on_vote(&self, req: &J) -> J {
        let term = req["term"].as_u64().unwrap_or(0);
        let cand = req["candidate"].as_str().unwrap_or("");
        let mut i = self.lock();
        // only configured voters may be elected
        if !self.peers.iter().any(|p| p.0 == cand) {
            return json!({"term": i.p.term, "granted": false});
        }
        if term > i.p.term {
            i.enter_term(term);
        }
        let mut granted =
            term == i.p.term && self.may_lead(&i, req) && i.p.voted_for.as_deref().is_none_or(|v| v == cand);
        if granted && i.p.voted_for.is_none() {
            i.p.voted_for = Some(cand.to_string());
            i.dirty = true;
        }
        // term and vote must be on disk before the reply; otherwise a restart could vote twice in one term
        if self.persist(&mut i).is_err() {
            granted = false;
        }
        if granted {
            i.deadline = Instant::now() + election_timeout();
        }
        json!({"term": i.p.term, "granted": granted})
    }

    #[cfg(test)]
    fn on_append(&self, req: &J) -> J {
        self.append(req.to_string().as_bytes()).unwrap()
    }

    /// `body`: an [`Append`]. It cannot be refused: a follower that does not answer looks for another leader.
    pub fn append(&self, body: &[u8]) -> EsResult<J> {
        let req = crate::util::read_deep(body).map_err(|e| EsError::x_content(e.to_string()))?;
        Ok(self.appended(req))
    }

    fn appended(&self, req: Append) -> J {
        let term = req.term;
        let mut i = self.lock();
        if term < i.p.term {
            return json!({"term": i.p.term, "ok": false, "match": i.last_index()});
        }
        if term > i.p.term {
            i.enter_term(term);
        }
        // same term: a candidate (or a deposed leader) recognises the leader; its vote of this term stays
        i.role = Role::Follower;
        i.leader = Some(req.leader);
        i.note_leader();
        i.led = Some(Instant::now());
        i.deadline = Instant::now() + election_timeout();
        // "could not persist": nothing is acknowledged and the leader keeps its position for this node
        let retry = |i: &Inner| json!({"term": i.p.term, "ok": false, "retry": true, "match": i.commit});

        if let Some(s) = req.snapshot {
            let (si, st) = (s.index, s.term);
            if si > i.p.snap_index {
                // Raft §7: if the log has the snapshot's last entry, keep what follows it; otherwise the whole
                // log is superseded. The new state is written first and swapped in only when durable.
                let keep = i.term_at(si) == Some(st);
                let np = Persist {
                    term: i.p.term,
                    voted_for: i.p.voted_for.clone(),
                    snap_index: si,
                    snap_term: st,
                    snap: Snap::Text(s.state.clone()),
                    log: if keep {
                        i.p.log[i.pos(si) + 1..].to_vec()
                    } else {
                        Vec::new()
                    },
                };
                let restored = match !keep || i.applied < si {
                    true => match self.sm.restore(s.state.get()) {
                        Ok(f) => Some(f),
                        Err(e) => {
                            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error, "raft: the state of the master cannot be read"; error = e.reason.as_str());
                            return retry(&i);
                        }
                    },
                    false => None,
                };
                match self.write(&np, i.closed) {
                    Ok(journal) => {
                        // (they are not those before this snapshot)
                        i.kept.clear();
                        i.replace(np, journal)
                    }
                    Err(_) => {
                        // (the state file may name another journal already: what comes next goes into a new one)
                        i.journal = None;
                        i.dirty = true;
                        return retry(&i);
                    }
                }
                if let Some(f) = restored {
                    f();
                    i.applied = si;
                }
                i.read_configs(&*self.sm);
                // (that may have taken longer than the leader has to be heard: nobody could tell of it meanwhile)
                i.led = Some(Instant::now());
                i.deadline = Instant::now() + election_timeout();
                i.commit = if keep { i.commit.max(si) } else { si };
            } else if self.persist(&mut i).is_err() {
                return retry(&i);
            }
            // everything up to the snapshot index is known to match the leader; the tail is checked by appends
            return json!({"term": i.p.term, "ok": true, "match": si.max(i.p.snap_index)});
        }

        let (prev, prev_term, entries) = (req.prev_index, req.prev_term, req.entries);
        // Consistency check (Raft §5.3). Below the snapshot index there is nothing to compare, and no need to:
        // those entries are committed, and the leader of a term >= ours holds every committed entry.
        let mismatch = prev > i.last_index() || (prev >= i.p.snap_index && i.term_at(prev) != Some(prev_term));
        if mismatch {
            i.has_all = false;
            let hint = i.last_index().min(prev.saturating_sub(1)).max(i.commit);
            return match self.persist(&mut i) {
                Ok(()) => json!({"term": i.p.term, "ok": false, "match": hint}),
                Err(_) => retry(&i),
            };
        }
        let last_new = prev + entries.len() as u64;
        // (a sign of life says nothing of the log)
        if prev > 0 || !entries.is_empty() {
            i.has_all = req.commit <= last_new;
        }
        let (mut first_new, mut replaced) = (None, false);
        for (k, e) in entries.into_iter().enumerate() {
            let idx = prev + 1 + k as u64;
            if idx <= i.p.snap_index {
                continue; // already covered by the snapshot
            }
            match i.term_at(idx) {
                Some(t) if t == e.term => continue, // duplicate or reordered RPC: already have it
                Some(_) => {
                    if idx <= i.commit {
                        // a committed entry can never conflict with a legitimate leader: refuse, do not corrupt
                        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error, "raft: append conflicts with a committed entry"; index = idx);
                        return retry(&i);
                    }
                    let keep = i.pos(idx);
                    i.p.log.truncate(keep);
                    i.saved = i.saved.min(keep);
                    i.p.log.push(e);
                    i.dirty = true;
                    replaced = true;
                }
                None => {
                    i.p.log.push(e);
                    i.dirty = true;
                    first_new = first_new.or(Some(idx));
                }
            }
        }
        match (replaced, first_new) {
            (true, _) => i.read_configs(&*self.sm),
            (_, Some(first)) => i.note_configs(first),
            _ => {}
        }
        // new entries must be durable before they are acknowledged (one fsync per RPC, none for a heartbeat)
        let durable = self.persist(&mut i);
        i.deadline = Instant::now() + election_timeout();
        if durable.is_err() {
            return retry(&i);
        }
        // commit index: never beyond what this RPC verified, never backwards
        let c = req.commit.min(last_new);
        if c > i.commit {
            i.commit = c;
            self.cv.notify_all();
            self.wake();
        }
        json!({"term": i.p.term, "ok": true, "match": last_new.max(i.p.snap_index)})
    }

    /// Propose a command. On the leader — append and wait for it to be applied; otherwise — forward to the leader.
    /// It is refused before it is appended, or not at all: every master has to hold and apply it then.
    pub fn propose(&self, cmd: Arc<RawValue>) -> EsResult<J> {
        check_size(&cmd)?;
        const AT_MOST: Duration = Duration::from_secs(15);
        let found_by = master_by(AT_MOST);
        let mut admitted = false;
        let led = LED.get();
        loop {
            let mut i = self.lock();
            if led.is_some_and(|t| i.role != Role::Leader || i.p.term != t) {
                return Err(unavailable("this node does not lead the masters any longer"));
            }
            if i.role == Role::Leader {
                if !admitted {
                    drop(i);
                    self.sm.admit(&cmd)?;
                    admitted = true;
                    continue;
                }
                let text = cmd.get();
                if text.len() > 64 << 10 {
                    // (a text for each master, and the tree that is applied and what stays of it)
                    let bytes = self.peers.len() * text.len() + 2 * crate::util::tree_bytes(text.as_bytes());
                    drop(i);
                    crate::memgov::check_room(bytes, "<cluster_state>")?;
                    i = self.lock();
                    if i.role != Role::Leader || led.is_some_and(|t| i.p.term != t) {
                        continue;
                    }
                }
                let t = i.p.term;
                let config = Config::read(&cmd);
                // (the one before is decided first)
                if config.is_some() && i.config_at > i.commit {
                    return Err(unavailable("the voters are being changed"));
                }
                i.p.log.push(Entry { term: t, cmd });
                i.dirty = true;
                if self.persist(&mut i).is_err() {
                    // not durable: the entry was never sent (the lock is held), drop it and stop leading
                    i.p.log.pop();
                    i.role = Role::Follower;
                    i.leader = None;
                    i.deadline = Instant::now() + election_timeout();
                    return Err(unavailable("failed to persist cluster state update"));
                }
                let idx = i.last_index();
                if let Some(without) = config {
                    (i.config_at, i.without) = (idx, without);
                }
                // the leader counts itself only now that the entry is on its disk
                i.matched.insert(self.id.clone(), idx);
                i.waiting.insert(idx, t);
                self.wake();
                let deadline = Instant::now() + AT_MOST;
                while i.applied < idx {
                    // leadership of term `t` held without interruption is what ties `idx` to this command
                    if Instant::now() > deadline || i.role != Role::Leader || i.p.term != t {
                        i.waiting.remove(&idx);
                        i.results.remove(&idx);
                        return Err(unavailable("failed to commit cluster state update"));
                    }
                    i = self
                        .cv
                        .wait_timeout(i, Duration::from_millis(100))
                        .map(|r| r.0)
                        .unwrap_or_else(|p| p.into_inner().0);
                }
                i.waiting.remove(&idx);
                // (none: a snapshot of another leader covers the place where the command was, with it or without)
                return i.results.remove(&idx).ok_or_else(|| {
                    EsError::new(
                        503,
                        "failed_to_commit_cluster_state_exception",
                        "outcome of the cluster state update is unknown: this node does not lead the masters any longer",
                    )
                });
            }
            let leader = i.leader.clone();
            drop(i);
            if let Some(addr) = leader.and_then(|l| self.peers.iter().find(|p| p.0 == l).map(|p| p.1.clone())) {
                // (the leader waits as long as this request would, and then for the others to have the command)
                let left = found_by.saturating_duration_since(Instant::now());
                match self
                    .request(&addr, "propose")
                    .set(crate::cluster::MASTER_WAIT, &left.as_millis().to_string())
                    .timeout(left.min(AT_MOST) + AT_MOST + time_for(cmd.get().len()))
                    .send_string(cmd.get())
                {
                    Ok(r) => {
                        let v: J =
                            crate::util::read_deep(r.into_string().unwrap_or_default().as_bytes()).unwrap_or(J::Null);
                        let why = "outcome of the cluster state update is unknown: the answer of the leader broke off";
                        let broken = || EsError::new(503, "failed_to_commit_cluster_state_exception", why);
                        return v.get("result").cloned().ok_or_else(broken);
                    }
                    // the request never reached the leader: nothing was appended, retrying is safe
                    Err(ureq::Error::Transport(t))
                        if matches!(t.kind(), ureq::ErrorKind::ConnectionFailed | ureq::ErrorKind::Dns) => {}
                    // (another node is at this address by now: it has done nothing)
                    Err(ureq::Error::Status(crate::cluster::MISDIRECTED, _)) => {}
                    // the leader answered with an error: report it, the command may already be in its log,
                    // so re-proposing could apply it twice
                    Err(ureq::Error::Status(code, r)) => {
                        let v: J =
                            crate::util::read_deep(r.into_string().unwrap_or_default().as_bytes()).unwrap_or(J::Null);
                        let e = &v["error"];
                        return Err(EsError::new(
                            code,
                            e["type"].as_str().unwrap_or("failed_to_commit_cluster_state_exception"),
                            e["reason"].as_str().unwrap_or("failed to commit cluster state update"),
                        ));
                    }
                    // sent, but no answer: the outcome is unknown, never re-propose
                    Err(e) => {
                        return Err(EsError::new(
                            503,
                            "failed_to_commit_cluster_state_exception",
                            format!("outcome of the cluster state update is unknown: {e}"),
                        ))
                    }
                }
            }
            if Instant::now() > found_by || rdb_common::holders::is_over() {
                return Err(no_master());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Sm(Mutex<Vec<J>>);
    impl StateMachine for Sm {
        fn apply(&self, cmd: J) -> J {
            self.0.lock().unwrap().push(cmd);
            J::Null
        }
        fn without(&self) -> Vec<String> {
            let all = self.0.lock().unwrap();
            let last = all.iter().rev().find(|c| c["name"] == Config::NAME);
            last.map_or(vec![], |c| serde_json::from_value(c["body"].clone()).unwrap())
        }
        fn snapshot(&self) -> Arc<dyn Frozen> {
            Arc::new(self.0.lock().unwrap().clone())
        }
        fn restore(&self, snap: &str) -> EsResult<Box<dyn FnOnce() + '_>> {
            let of = crate::jsonin::from_str(snap).map_err(|e| EsError::illegal(e.to_string()))?;
            Ok(Box::new(move || *self.0.lock().unwrap() = of))
        }
    }

    fn node(name: &str) -> (Raft, Arc<Sm>, PathBuf) {
        // (tests that run at the same time may use the same name)
        static NODES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "rdb-raft-{name}-{}-{}",
            std::process::id(),
            NODES.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let sm = Arc::new(Sm::default());
        let peers = ["a", "b", "c"]
            .iter()
            .map(|p| (p.to_string(), "127.0.0.1:1".to_string()))
            .collect();
        let r = Raft::open(
            "a".into(),
            peers,
            dir.clone(),
            sm.clone(),
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap();
        (r, sm, dir)
    }

    /// A follower that lacks entries which the leader has compacted away gets them, and not the whole state.
    #[test]
    fn a_follower_a_little_behind_gets_entries_and_no_state() {
        let (r, _, dir) = node("kept");
        let mut i = r.lock();
        let log = |v: std::ops::Range<u64>| {
            v.map(|v| Entry {
                term: v,
                cmd: serde_json::value::to_raw_value(&v).unwrap().into(),
            })
        };
        i.p.log = log(1..11).collect();
        i.keep(6);
        i.p.log.drain(..6);
        i.p.snap_index = 6;
        let terms = |next: u64| {
            let (prev, l) = i.kept_from(next)?;
            Some((prev, l.iter().map(|e| e.term).collect::<Vec<_>>()))
        };
        assert_eq!(terms(3), Some((2, vec![3, 4, 5, 6])));
        assert_eq!(terms(6), Some((5, vec![6])));
        // (nobody knows the term of the entry before the first, and what is in the log is sent from there)
        assert_eq!((terms(1), terms(7)), (None, None));
        let mut i = i;
        // (a few hundred of them)
        i.p.log = log(7..1007).collect();
        i.keep(1006);
        assert_eq!((i.kept.len(), i.kept.back().unwrap().term), (256, 1006));
        drop(i);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A master that hands a command on says how long its client waits.
    #[test]
    fn the_leader_is_told_how_long_the_client_waits() {
        use std::io::{Read, Write};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut r, _, dir) = node("wait");
        r.peers[1].1 = l.local_addr().unwrap().to_string();
        r.lock().leader = Some("b".into());
        let asked = rdb_common::thread::spawn(move || {
            let (mut c, _) = l.accept().unwrap();
            let (mut got, mut b) = (String::new(), [0u8; 4096]);
            while !got.ends_with("{\"op\":1}") {
                let n = c.read(&mut b).unwrap();
                assert!(n > 0, "{got}");
                got.push_str(std::str::from_utf8(&b[..n]).unwrap());
            }
            c.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 12\r\nconnection: close\r\n\r\n{\"result\":7}")
                .unwrap();
            got.to_ascii_lowercase()
        });
        let cmd: Arc<RawValue> = RawValue::from_string("{\"op\":1}".into()).unwrap().into();
        let done = patient(Some(Duration::from_secs(4)), || r.propose(cmd)).unwrap();
        assert_eq!(done, 7);
        let asked = asked.join().unwrap();
        let wait = asked
            .lines()
            .find_map(|l| l.strip_prefix(crate::cluster::MASTER_WAIT))
            .expect("told");
        let ms: u64 = wait.trim_start_matches(':').trim().parse().unwrap();
        assert!((1..=4000).contains(&ms), "{ms}");
        let _ = std::fs::remove_dir_all(dir);
    }

    fn reopen(dir: &std::path::Path) -> Raft {
        let peers = ["a", "b", "c"]
            .iter()
            .map(|p| (p.to_string(), "127.0.0.1:1".to_string()))
            .collect();
        Raft::open(
            "a".into(),
            peers,
            dir.to_path_buf(),
            Arc::new(Sm::default()),
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap()
    }

    fn ent(term: u64, v: u64) -> J {
        json!({"term": term, "cmd": {"v": v}})
    }

    fn append(r: &Raft, term: u64, prev: u64, prev_term: u64, entries: Vec<J>, commit: u64) -> J {
        r.on_append(
            &json!({"term": term, "leader": "b", "prev_index": prev, "prev_term": prev_term, "entries": entries, "commit": commit}),
        )
    }

    /// What a roll-out waits for before it stops the next master.
    #[test]
    fn a_master_is_in_step_with_all_that_was_decided() {
        let (r, _, dir) = node("step");
        assert!(!r.in_step(), "it has heard of no leader");
        append(&r, 1, 0, 0, vec![ent(1, 1)], 3);
        assert!(!r.in_step(), "two entries are missing");
        append(&r, 1, 5, 1, vec![], 5);
        assert!(!r.in_step(), "a gap");
        append(&r, 1, 1, 1, vec![ent(1, 2), ent(1, 3)], 3);
        assert!(r.in_step());
        r.on_vote(&json!({"term": 2, "candidate": "c", "last_index": 9, "last_term": 2}));
        assert!(!r.in_step(), "a new term without a leader");
        let _ = std::fs::remove_dir_all(dir);
    }

    fn config(term: u64, without: &[&str]) -> J {
        let without: Vec<String> = without.iter().map(|x| x.to_string()).collect();
        // (as the text is in the log: the order of its keys counts)
        let text = text_of(&Config::new(&without));
        json!({"term": term, "cmd": crate::jsonin::from_str::<J>(text.get()).unwrap()})
    }

    /// Who votes is what the last such entry of the log says, decided or not, and the state where the log has none.
    #[test]
    fn the_voters_follow_the_log() {
        let (r, sm, dir) = node("config");
        let without = |r: &Raft| r.lock().without.join(",");
        let quorum = |r: &Raft| r.quorum(&r.lock());
        assert_eq!((without(&r), quorum(&r)), (String::new(), 2));
        append(&r, 1, 0, 0, vec![ent(1, 1), config(1, &["c"])], 1);
        assert_eq!((without(&r), quorum(&r)), ("c".into(), 2));
        assert_eq!(r.without(), None, "it is not decided");
        append(&r, 1, 2, 1, vec![config(1, &["c", "b"]), ent(1, 2)], 2);
        assert_eq!((without(&r), quorum(&r)), ("c,b".into(), 1));
        // (another leader has other entries in their place)
        append(&r, 2, 2, 1, vec![ent(2, 3)], 3);
        assert_eq!((without(&r), quorum(&r)), ("c".into(), 2));
        assert_eq!(r.without(), Some(vec!["c".to_string()]));
        assert_eq!(r.status()["voters"], json!(["a", "b"]));
        r.apply_committed();
        append(&r, 2, 3, 2, vec![config(2, &[])], 3);
        append(&r, 3, 3, 2, vec![ent(3, 4)], 3);
        assert_eq!((sm.without(), without(&r)), (vec!["c".to_string()], "c".into()));
        // after a start, and when the log begins with a state that has it
        drop(r);
        assert_eq!(without(&reopen(&dir)), "c");
        let r = reopen(&dir);
        append(&r, 3, 4, 3, vec![], 4);
        r.apply_committed();
        {
            let mut i = r.lock();
            i.p.snap = Snap::Text(text_of(&*sm.0.lock().unwrap()).into());
            (i.p.snap_index, i.p.snap_term) = (4, 3);
            i.p.log.clear();
            i.dirty = true;
            i.journal = None;
            r.persist(&mut i).unwrap();
        }
        drop(r);
        assert_eq!(without(&reopen(&dir)), "c");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A voter goes only when most of the others answer, one at a time, and comes back only with the log.
    #[test]
    fn voters_go_and_come_one_at_a_time() {
        let (r, _, dir) = node("voters");
        append(&r, 1, 0, 0, vec![ent(1, 1)], 1);
        r.apply_committed();
        let now = Instant::now;
        let set = |without: &[&str], heard: &[&str], matched: &[(&str, u64)]| {
            let mut i = r.lock();
            i.role = Role::Leader;
            i.without = without.iter().map(|x| x.to_string()).collect();
            i.heard = heard.iter().map(|x| (x.to_string(), now())).collect();
            i.matched = matched.iter().map(|(x, m)| (x.to_string(), *m)).collect();
        };
        let next = |excluded: &[&str]| r.next_config(&excluded.iter().copied().collect()).map(|l| l.join(","));
        let all = [("b", 1), ("c", 1)];
        set(&[], &["b", "c"], &all);
        assert_eq!(next(&[]), None);
        assert_eq!(next(&["b"]).as_deref(), Some("b"));
        assert_eq!(next(&["a", "b"]).as_deref(), Some("b"), "the leader goes last");
        assert_eq!(next(&["a", "b", "c"]), None, "somebody has to vote");
        // the one that is away goes first; where it is to stay, the others must be most without it
        set(&[], &["b"], &all);
        assert_eq!(next(&["b", "c"]).as_deref(), Some("c"));
        assert_eq!(next(&["a", "b"]), None, "the last voter does not answer");
        assert_eq!(next(&["b"]), None, "one of two is no majority");
        set(&["c"], &["b"], &all);
        assert_eq!(next(&["a", "c"]).as_deref(), Some("c,a"));
        // back again: only with the log
        assert_eq!(next(&[]), None, "it does not answer");
        set(&["c"], &["b", "c"], &[("b", 1), ("c", 0)]);
        assert_eq!(next(&[]), None, "it lacks an entry");
        set(&["c"], &["b", "c"], &all);
        assert_eq!(next(&[]).as_deref(), Some(""));
        r.lock().config_at = 2;
        assert_eq!(next(&[]), None, "the one before is not decided");
        // (who does not vote any more leads no longer)
        r.lock().config_at = 1;
        set(&["a", "c"], &["b"], &all);
        r.apply_committed();
        assert!(!r.is_leader());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Who has a leader, or a newer log, wants no other one; nothing changes by the question.
    #[test]
    fn a_vote_is_asked_for_before_a_term_begins() {
        let (r, _, dir) = node("prevote");
        append(&r, 3, 0, 0, vec![ent(3, 1)], 1);
        let ask = |term: u64, candidate: &str, last: (u64, u64)| {
            let q = json!({"term": term, "candidate": candidate, "last_term": last.0, "last_index": last.1});
            let a = r.on_prevote(&q);
            assert_eq!((&a["term"], r.lock().p.term), (&json!(3), 3), "{a}");
            a["granted"] == true
        };
        assert!(!ask(4, "c", (3, 1)), "it hears a leader");
        assert_eq!(r.leader().unwrap().0, "b");
        r.lock().led = Instant::now().checked_sub(LED_NOW);
        assert!(ask(4, "c", (3, 1)));
        assert!(r.lock().p.voted_for.is_none());
        for (term, candidate, last) in [(3, "c", (3, 1)), (4, "x", (3, 1)), (4, "c", (3, 0)), (4, "c", (2, 9))] {
            assert!(!ask(term, candidate, last), "{term} {candidate} {last:?}");
        }
        {
            let mut i = r.lock();
            i.role = Role::Leader;
            i.heard.insert("b".into(), Instant::now());
        }
        assert!(!ask(4, "c", (3, 1)), "it leads");
        r.lock().heard.clear();
        assert!(ask(4, "c", (3, 1)), "nobody answers it");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A node that comes back while the others have a leader begins no term; with the word of a majority, and where the
    /// others know no such question (masters of 1.3.2), it does.
    #[test]
    fn a_node_that_returns_leaves_the_leader_alone() {
        let led = r#"{"term": 1, "granted": false}"#;
        let stood = |name: &str, one: String, other: String| {
            let (mut r, _, dir) = node(name);
            append(&r, 1, 0, 0, vec![ent(1, 1)], 1);
            (r.peers[1].1, r.peers[2].1) = (one, other);
            let r = Arc::new(r);
            r.stand();
            assert_eq!(r.leader().map(|l| l.0).as_deref(), Some("b"), "its time is not over");
            r.lock().deadline = Instant::now().checked_sub(Duration::from_millis(1)).unwrap();
            r.stand();
            let _ = std::fs::remove_dir_all(dir);
            assert!(r.is_leader() || r.leader().is_none());
            let term = r.lock().p.term;
            (term, r.is_leader())
        };
        assert_eq!(stood("led", peer("200 OK", led), peer("200 OK", led)), (1, false));
        assert_eq!(stood("free", voter(), "127.0.0.1:1".into()), (2, true));
        assert_eq!(stood("lonely", "127.0.0.1:1".into(), "127.0.0.1:1".into()), (1, false));
        // (one that knows no `prevote` grants no `vote` here either: the term begins, and is lost)
        assert_eq!(
            stood("old", peer("404 Not Found", "{}"), "127.0.0.1:1".into()),
            (2, false)
        );
        // a newer term is taken over from the answer: else none of two nodes would ever ask in the right one
        let later = r#"{"term": 7, "granted": false}"#;
        assert_eq!(stood("behind", peer("200 OK", later), "127.0.0.1:1".into()), (7, false));
    }

    /// Masters added to a cluster are a majority of the new list, and know nothing of the one that has the state.
    #[test]
    fn a_first_leader_needs_the_word_of_all_masters() {
        let new = || peer("200 OK", r#"{"term": 0, "granted": true}"#);
        for (name, other, leads) in [("alone", "127.0.0.1:1".to_string(), false), ("first", new(), true)] {
            let (mut r, _, dir) = node(name);
            (r.peers[1].1, r.peers[2].1) = (new(), other);
            let r = Arc::new(r);
            r.lock().deadline = Instant::now().checked_sub(Duration::from_millis(1)).unwrap();
            r.stand();
            assert_eq!(r.is_leader(), leads, "{name}");
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// Changes go into the journal, not into a new state file, and a restart has them all, up to one that was not
    /// written whole.
    #[test]
    fn changes_are_journaled() {
        let (r, _, dir) = node("journal");
        append(&r, 1, 0, 0, vec![ent(1, 1)], 0);
        let file = || std::fs::read(dir.join("raft.json")).unwrap();
        let journal = || {
            let mut all = std::fs::read_dir(&dir).unwrap().flatten().map(|e| e.path());
            let found = all.find(|p| p.extension().is_some_and(|e| e == "log")).unwrap();
            assert!(!all.any(|p| p.extension().is_some_and(|e| e == "log")));
            found
        };
        let first = file();
        append(&r, 1, 1, 1, vec![ent(1, 2), ent(1, 3)], 0);
        assert_eq!(
            r.on_vote(&json!({"term": 4, "candidate": "b", "last_index": 9, "last_term": 3}))["granted"],
            true
        );
        // (a line end inside a command is no end of a record)
        let long = r#"{"term": 5, "leader": "b", "prev_index": 1, "prev_term": 1, "commit": 1, "entries": [{"term": 5, "cmd": {"v":
            7}}]}"#;
        assert_eq!(r.append(long.as_bytes()).unwrap()["ok"], true);
        assert!(file() == first);
        let whole = std::fs::read(journal()).unwrap();
        let state = |r: &Raft| {
            let i = r.lock();
            (
                i.p.term,
                i.p.voted_for.clone(),
                i.p.log.iter().map(|e| e.term).collect::<Vec<_>>(),
            )
        };
        assert_eq!(state(&reopen(&dir)), (5, None, vec![1, 5]));
        // one that ends in the middle was not acknowledged; the vote before it was
        for cut in [1, 5, 40] {
            std::fs::write(journal(), &whole[..whole.len() - cut]).unwrap();
            assert_eq!(state(&reopen(&dir)), (4, Some("b".into()), vec![1, 1, 1]));
        }
        std::fs::write(journal(), [&whole[..], &[0; 100]].concat()).unwrap();
        assert_eq!(state(&reopen(&dir)), (5, None, vec![1, 5]));
        // a damaged one before others is not passed over
        let open = || {
            let no = || Arc::new(AtomicBool::new(false));
            Raft::open("a".into(), vec![], dir.clone(), Arc::new(Sm::default()), no()).map(|_| ())
        };
        for at in [3, 12, 60] {
            let mut bad = whole.clone();
            bad[at] ^= 1;
            std::fs::write(journal(), bad).unwrap();
            assert!(open().unwrap_err().reason.contains("is damaged"), "{at}");
        }
        std::fs::write(journal(), &whole).unwrap();
        // a node that goes on after a restart begins a new journal
        let r = reopen(&dir);
        append(&r, 5, 2, 5, vec![ent(5, 8)], 0);
        assert_eq!(state(&reopen(&dir)), (5, None, vec![1, 5, 5]));
        // and one that stops leaves a file that older versions read, also with what comes after
        r.close();
        let list = |n: usize| {
            let f: J = crate::jsonin::from_slice(&file()).unwrap();
            assert_eq!(f["log"].as_array().unwrap().len(), n);
        };
        list(3);
        append(&r, 5, 3, 5, vec![ent(5, 9)], 0);
        list(4);
        assert!(!std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .any(|e| e.path().extension().is_some_and(|e| e == "log")));
        assert_eq!(state(&reopen(&dir)), (5, None, vec![1, 5, 5, 5]));
    }

    /// A leader that is told of a newer state while a command waits does not answer that the command is done.
    #[test]
    fn a_command_lost_with_the_leadership_is_no_success() {
        let (r, _, _) = node("lost");
        append(&r, 1, 0, 0, vec![ent(1, 1)], 1);
        r.lock().role = Role::Leader;
        let r = Arc::new(r);
        let waits = {
            let r = r.clone();
            rdb_common::thread::spawn(move || r.propose(text_of(&json!({"v": 7})).into()))
        };
        while r.lock().waiting.is_empty() {
            std::thread::sleep(Duration::from_millis(1));
        }
        r.on_append(&json!({"term": 2, "leader": "b", "snapshot": {"index": 9, "term": 2, "state": []}, "commit": 9}));
        let e = waits.join().unwrap().unwrap_err();
        assert_eq!(e.status, 503, "{}", e.reason);
    }

    #[test]
    fn a_decision_of_an_earlier_term_is_not_proposed() {
        let (r, _, dir) = node("led");
        assert!(r.lead().is_none() && Led::term().is_none());
        let lead = |term: u64| {
            let mut i = r.lock();
            i.role = Role::Leader;
            i.p.term = term;
        };
        let propose = || r.propose(text_of(&json!({"v": 7})).into()).map_err(|e| e.reason);
        lead(5);
        {
            let _led = Led::of(5);
            // another led meanwhile, and this node leads again
            lead(7);
            let start = Instant::now();
            assert!(propose().unwrap_err().contains("does not lead"));
            r.lock().role = Role::Follower;
            assert!(propose().unwrap_err().contains("does not lead"));
            assert!(start.elapsed() < Duration::from_secs(1), "it is not handed on");
            assert_eq!(r.lock().last_index(), 0);
        }
        assert_eq!(Led::term(), None);
        drop(r);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn log_vals(r: &Raft) -> Vec<(u64, u64)> {
        r.lock()
            .p
            .log
            .iter()
            .map(|e| {
                (
                    e.term,
                    crate::jsonin::from_str::<J>(e.cmd.get()).unwrap()["v"]
                        .as_u64()
                        .unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn election_timeouts_do_not_follow_the_clock() {
        let all: HashSet<Duration> = (0..200).map(|_| election_timeout()).collect();
        assert!(all.len() > 100, "{}", all.len());
        assert!(all.iter().all(|t| (1000..2000).contains(&t.as_millis())));
    }

    #[test]
    fn vote_is_durable_and_single_per_term() {
        let (r, _, dir) = node("vote");
        let v = r.on_vote(&json!({"term": 3, "candidate": "b", "last_index": 0, "last_term": 0}));
        assert_eq!(v, json!({"term": 3, "granted": true}));
        // another candidate in the same term is refused, also after a restart
        assert_eq!(
            r.on_vote(&json!({"term": 3, "candidate": "c", "last_index": 9, "last_term": 3}))["granted"],
            false
        );
        let r2 = reopen(&dir);
        assert_eq!(r2.lock().p.voted_for.as_deref(), Some("b"));
        assert_eq!(
            r2.on_vote(&json!({"term": 3, "candidate": "c", "last_index": 9, "last_term": 3}))["granted"],
            false
        );
        // the same candidate asking again gets the same answer
        assert_eq!(
            r2.on_vote(&json!({"term": 3, "candidate": "b", "last_index": 0, "last_term": 0}))["granted"],
            true
        );
        // unknown nodes are not voters
        assert_eq!(
            r2.on_vote(&json!({"term": 9, "candidate": "x", "last_index": 9, "last_term": 9}))["granted"],
            false
        );
        assert_eq!(r2.lock().p.term, 3);
    }

    #[test]
    fn vote_requires_up_to_date_log() {
        let (r, _, _) = node("uptodate");
        assert_eq!(append(&r, 2, 0, 0, vec![ent(1, 1), ent(2, 2)], 0)["ok"], true);
        // shorter log of the same last term, and longer log of an older term: both refused
        assert_eq!(
            r.on_vote(&json!({"term": 3, "candidate": "c", "last_index": 1, "last_term": 2}))["granted"],
            false
        );
        assert_eq!(
            r.on_vote(&json!({"term": 3, "candidate": "c", "last_index": 5, "last_term": 1}))["granted"],
            false
        );
        assert_eq!(
            r.on_vote(&json!({"term": 3, "candidate": "c", "last_index": 2, "last_term": 2}))["granted"],
            true
        );
    }

    #[test]
    fn term_advance_via_append_resets_vote() {
        let (r, _, dir) = node("resetvote");
        assert_eq!(
            r.on_vote(&json!({"term": 1, "candidate": "b", "last_index": 0, "last_term": 0}))["granted"],
            true
        );
        // a leader of term 2 appears: the vote of term 1 must not carry over into term 2
        assert_eq!(append(&r, 2, 0, 0, vec![], 0)["ok"], true);
        assert_eq!(r.lock().p.voted_for, None);
        assert_eq!(reopen(&dir).lock().p.term, 2, "the new term is durable");
        assert_eq!(
            r.on_vote(&json!({"term": 2, "candidate": "c", "last_index": 0, "last_term": 0}))["granted"],
            true
        );
        // same-term append keeps the vote
        assert_eq!(append(&r, 2, 0, 0, vec![], 0)["ok"], true);
        assert_eq!(r.lock().p.voted_for.as_deref(), Some("c"));
    }

    #[test]
    fn append_below_snapshot_index_keeps_log_aligned() {
        let (r, sm, _) = node("belowsnap");
        // snapshot covers 1..=5, then entries 6 and 7
        let s = r.on_append(
            &json!({"term": 2, "leader": "b", "snapshot": {"index": 5, "term": 1, "state": [{"v": 1}]}, "commit": 5}),
        );
        assert_eq!(s, json!({"term": 2, "ok": true, "match": 5}));
        assert_eq!(append(&r, 2, 5, 1, vec![ent(2, 6), ent(2, 7)], 5)["match"], 7);
        // a delayed RPC that starts before the snapshot index: entries 4..=8
        let a = append(
            &r,
            2,
            3,
            1,
            vec![ent(1, 4), ent(1, 5), ent(2, 6), ent(2, 7), ent(2, 8)],
            8,
        );
        assert_eq!(a, json!({"term": 2, "ok": true, "match": 8}));
        assert_eq!(
            log_vals(&r),
            vec![(2, 6), (2, 7), (2, 8)],
            "nothing appended at a wrong index"
        );
        assert_eq!(r.lock().last_index(), 8);
        // an RPC that lies entirely below the snapshot changes nothing and does not move commit backwards
        let a = append(&r, 2, 1, 1, vec![ent(1, 2), ent(1, 3)], 3);
        assert_eq!(a, json!({"term": 2, "ok": true, "match": 5}));
        assert_eq!(r.lock().commit, 8);
        assert_eq!(log_vals(&r).len(), 3);
        r.apply_committed();
        assert_eq!(
            sm.snapshot().text().get(),
            json!([{"v": 1}, {"v": 6}, {"v": 7}, {"v": 8}]).to_string()
        );
    }

    #[test]
    fn conflicting_suffix_is_truncated_and_committed_prefix_protected() {
        let (r, _, dir) = node("conflict");
        assert_eq!(
            append(&r, 1, 0, 0, vec![ent(1, 1), ent(1, 2), ent(1, 3), ent(1, 4)], 2)["match"],
            4
        );
        // prev entry term mismatch → rejected with a hint, log untouched
        let a = append(&r, 3, 4, 2, vec![ent(3, 5)], 2);
        assert_eq!((a["ok"].as_bool(), a["match"].as_u64()), (Some(false), Some(3)));
        // new leader overwrites the uncommitted suffix 3..=4
        let a = append(&r, 3, 2, 1, vec![ent(3, 30), ent(3, 40), ent(3, 50)], 4);
        assert_eq!(a, json!({"term": 3, "ok": true, "match": 5}));
        assert_eq!(log_vals(&r), vec![(1, 1), (1, 2), (3, 30), (3, 40), (3, 50)]);
        assert_eq!(r.lock().commit, 4);
        // a stale duplicate of an older RPC of the same leader neither truncates nor lowers commit
        let a = append(&r, 3, 2, 1, vec![ent(3, 30)], 3);
        assert_eq!(a["match"], 3);
        assert_eq!(log_vals(&r).len(), 5);
        assert_eq!(r.lock().commit, 4);
        // an entry conflicting with a committed one is refused, never applied
        let a = append(&r, 4, 0, 0, vec![ent(4, 99)], 0);
        assert_eq!((a["ok"].as_bool(), a["retry"].as_bool()), (Some(false), Some(true)));
        assert_eq!(log_vals(&r)[0], (1, 1));
        // the log on disk matches memory
        assert_eq!(log_vals(&reopen(&dir)), vec![(1, 1), (1, 2), (3, 30), (3, 40), (3, 50)]);
        // stale term is rejected outright
        assert_eq!(append(&r, 2, 5, 3, vec![ent(2, 6)], 5)["ok"], false);
        assert_eq!(r.lock().last_index(), 5);
    }

    #[test]
    fn persistence_failure_never_acknowledges() {
        let (r, _, dir) = node("persistfail");
        assert_eq!(append(&r, 1, 0, 0, vec![ent(1, 1)], 0)["ok"], true);
        r.fail_persist.store(true, Ordering::Relaxed);
        // vote: not granted while the vote cannot be stored
        assert_eq!(
            r.on_vote(&json!({"term": 2, "candidate": "b", "last_index": 1, "last_term": 1}))["granted"],
            false
        );
        // append: not acknowledged, commit not advanced
        let a = append(&r, 2, 1, 1, vec![ent(2, 2)], 2);
        assert_eq!((a["ok"].as_bool(), a["retry"].as_bool()), (Some(false), Some(true)));
        assert_eq!(r.lock().commit, 0);
        // snapshot install: state machine and log untouched
        let s = r.on_append(
            &json!({"term": 2, "leader": "b", "snapshot": {"index": 9, "term": 2, "state": []}, "commit": 9}),
        );
        assert_eq!(s["ok"], false);
        let (snap_index, applied) = {
            let i = r.lock();
            (i.p.snap_index, i.applied)
        };
        assert_eq!((snap_index, applied), (0, 0));
        // a heartbeat that changes nothing still cannot be acknowledged while earlier changes are not durable
        assert_eq!(append(&r, 2, 1, 1, vec![], 0)["ok"], false);
        // a leader that cannot persist drops the entry and steps down
        {
            let mut i = r.lock();
            i.role = Role::Leader;
        }
        let n = r.lock().p.log.len();
        assert!(r.propose(text_of(&json!({"v": 7})).into()).is_err());
        let (len, role) = {
            let i = r.lock();
            (i.p.log.len(), i.role)
        };
        assert_eq!((len, role), (n, Role::Follower));
        // disk still has the last durable state only
        let d = reopen(&dir);
        let term = d.lock().p.term;
        assert_eq!((term, log_vals(&d)), (1, vec![(1, 1)]));
        // once the disk works again the retried RPC goes through and becomes durable
        r.fail_persist.store(false, Ordering::Relaxed);
        assert_eq!(
            append(&r, 2, 1, 1, vec![ent(2, 2)], 2),
            json!({"term": 2, "ok": true, "match": 2})
        );
        let d = reopen(&dir);
        let term = d.lock().p.term;
        assert_eq!((term, log_vals(&d)), (2, vec![(1, 1), (2, 2)]));
    }

    #[test]
    fn snapshot_install_keeps_matching_suffix_and_never_rolls_back() {
        let (r, sm, _) = node("snapsuffix");
        assert_eq!(
            append(&r, 1, 0, 0, vec![ent(1, 1), ent(1, 2), ent(1, 3)], 3)["match"],
            3
        );
        r.apply_committed();
        // snapshot at index 2 matches the log: entry 3 stays, the applied state is not rolled back
        let s = r.on_append(&json!({"term": 1, "leader": "b", "snapshot": {"index": 2, "term": 1, "state": [{"v": 1}, {"v": 2}]}, "commit": 3}));
        assert_eq!(s["match"], 2);
        let (applied, commit) = {
            let i = r.lock();
            (i.applied, i.commit)
        };
        assert_eq!((log_vals(&r), applied, commit), (vec![(1, 3)], 3, 3));
        assert_eq!(sm.0.lock().unwrap().len(), 3);
        // an older snapshot is ignored
        let s = r.on_append(
            &json!({"term": 1, "leader": "b", "snapshot": {"index": 1, "term": 1, "state": []}, "commit": 1}),
        );
        assert_eq!((s["match"].as_u64(), r.lock().p.snap_index), (Some(2), 2));
        // a snapshot ahead of the log with a different history replaces everything
        let s = r.on_append(
            &json!({"term": 2, "leader": "b", "snapshot": {"index": 9, "term": 2, "state": [{"v": 90}]}, "commit": 9}),
        );
        assert_eq!(s, json!({"term": 2, "ok": true, "match": 9}));
        let (applied, commit) = {
            let i = r.lock();
            (i.applied, i.commit)
        };
        assert_eq!((log_vals(&r), applied, commit), (vec![], 9, 9));
        assert_eq!(sm.snapshot().text().get(), json!([{"v": 90}]).to_string());
    }

    /// A state that takes long to write: until the test lets it go on.
    struct Slow(Vec<J>, Arc<(Mutex<Going>, Condvar)>);

    #[derive(Default)]
    struct Going {
        begun: bool,
        on: bool,
    }

    impl Serialize for Slow {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            let mut g = self.1 .0.lock().unwrap();
            g.begun = true;
            self.1 .1.notify_all();
            drop(self.1 .1.wait_while(g, |g| !g.on).unwrap());
            self.0.serialize(s)
        }
    }

    struct SlowSm(Sm, Arc<(Mutex<Going>, Condvar)>);
    impl StateMachine for SlowSm {
        fn apply(&self, cmd: J) -> J {
            self.0.apply(cmd)
        }
        fn snapshot(&self) -> Arc<dyn Frozen> {
            Arc::new(Slow(self.0 .0.lock().unwrap().clone(), self.1.clone()))
        }
        fn restore(&self, snap: &str) -> EsResult<Box<dyn FnOnce() + '_>> {
            self.0.restore(snap)
        }
    }

    /// While the state is written the node hears its leader, votes and takes entries; all of it is there after a restart,
    /// and so is what was decided before.
    #[test]
    fn a_log_is_compacted_beside_the_work_of_the_node() {
        for installs in [false, true] {
            let (mut r, _, dir) = node(&format!("beside{installs}"));
            let go = Arc::new((Mutex::new(Going::default()), Condvar::new()));
            let sm = Arc::new(SlowSm(Sm::default(), go.clone()));
            r.sm = sm.clone();
            let r = Arc::new(r);
            let n = COMPACT_EVERY as u64 + 1;
            append(&r, 1, 0, 0, (1..=n).map(|v| ent(1, v)).collect(), n);
            r.apply_committed();
            r.compact_beside();
            assert!(r.compacting.load(Ordering::Acquire));
            // (the state is that of the moment the thread began)
            drop(go.1.wait_while(go.0.lock().unwrap(), |g| !g.begun).unwrap());
            let t = Instant::now();
            assert_eq!(append(&r, 1, n, 1, vec![ent(1, n + 1)], n + 1)["match"], n + 1);
            r.apply_committed();
            let vote = json!({"term": 4, "candidate": "b", "last_index": 999, "last_term": 3});
            assert_eq!(r.on_vote(&vote)["granted"], true);
            assert_eq!(append(&r, 4, n + 1, 1, vec![ent(4, n + 2)], n + 1)["ok"], true);
            assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
            // (nothing of it depends on the file that is being written)
            let had = |r: &Raft| {
                let i = r.lock();
                (i.p.term, i.p.voted_for.clone(), i.last_index())
            };
            assert_eq!(had(&reopen(&dir)), (4, Some("b".into()), n + 2));
            if installs {
                let state: Vec<J> = (1..=n + 5).map(|v| json!({ "v": v })).collect();
                let s = json!({"index": n + 5, "term": 4, "state": state});
                let s = r.on_append(&json!({"term": 4, "leader": "b", "snapshot": s, "commit": n + 5}));
                assert_eq!(s["match"], n + 5);
            }
            go.0.lock().unwrap().on = true;
            go.1.notify_all();
            while r.compacting.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            let (index, last) = match installs {
                true => (n + 5, n + 5),
                false => (n, n + 2),
            };
            let now = |r: &Raft| {
                let i = r.lock();
                let Snap::Text(t) = &i.p.snap else {
                    panic!("no text of the state")
                };
                let state: Vec<J> = crate::jsonin::from_str(t.get()).unwrap();
                assert_eq!(state.len() as u64, index);
                (i.p.snap_index, i.p.term, i.p.voted_for.clone(), i.last_index())
            };
            let want = (index, 4, Some("b".to_string()), last);
            assert_eq!((now(&r), now(&reopen(&dir))), (want.clone(), want));
            // what comes next goes to the journal of the new file
            append(&r, 4, last, 4, vec![ent(4, 99)], 0);
            assert_eq!(had(&reopen(&dir)).2, last + 1);
            let files = std::fs::read_dir(&dir).unwrap().count();
            assert_eq!(files, 2, "the state and its journal");
        }
    }

    /// A peer whose connections are taken and never answered, as those of a frozen process.
    fn frozen() -> (std::net::TcpListener, String) {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let a = l.local_addr().unwrap().to_string();
        (l, a)
    }

    /// A peer that grants every vote.
    fn voter() -> String {
        peer("200 OK", r#"{"term": 1, "granted": true, "ok": true, "match": 1}"#)
    }

    /// A peer that answers everything so.
    fn peer(status: &'static str, body: &'static str) -> String {
        use std::io::{Read, Write};
        let (l, a) = frozen();
        rdb_common::thread::spawn(move || {
            for s in l.incoming() {
                let Ok(mut s) = s else { return };
                // (the whole request: what is left unread at the close resets the connection)
                let (mut got, mut b) = (Vec::new(), [0; 4096]);
                while !got.ends_with(b"}") {
                    match s.read(&mut b) {
                        Ok(n) if n > 0 => got.extend_from_slice(&b[..n]),
                        _ => break,
                    }
                }
                let _ = write!(
                    s,
                    "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        a
    }

    #[test]
    fn a_frozen_voter_holds_up_neither_an_election_nor_heartbeats() {
        let (mut r, _, dir) = node("frozen");
        let (_l, addr) = frozen();
        r.peers[1].1 = addr;
        r.peers[2].1 = voter();
        let r = Arc::new(r);
        let t = Instant::now();
        r.campaign();
        assert!(r.is_leader());
        r.broadcast();
        r.broadcast();
        assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
        assert!(r.is_leader());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_leader_without_a_majority_steps_down() {
        let (mut r, _, dir) = node("alone");
        r.peers[2].1 = voter();
        let r = Arc::new(r);
        r.campaign();
        assert!(r.is_leader());
        // (it decides nothing before it has applied an entry of its own term: what others committed may be missing)
        {
            let mut i = r.lock();
            let was = std::mem::replace(&mut i.applied, 0);
            assert!(!r.decides(&i));
            i.applied = was;
        }
        for t in r.lock().heard.values_mut() {
            *t = Instant::now().checked_sub(LEADERLESS).unwrap();
        }
        assert!(r.is_leader() && !r.leads_now());
        r.check_majority();
        assert!(!r.is_leader() && r.leader().is_none());
        let _ = std::fs::remove_dir_all(dir);
    }
}
