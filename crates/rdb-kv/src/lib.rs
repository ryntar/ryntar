//! ryntar kv: keys in memory, pub/sub and queues, spoken over the Redis protocol (RESP2 and RESP3), so that
//! Redis clients work unchanged. Off unless a listening address is given.
//!
//! A supported command answers as Redis 7 answers; an unsupported one gets an error. Keys live in 1024 shards,
//! each under its own lock: commands on different keys run in parallel, a command on several keys holds their
//! shards (in one order, so they cannot deadlock), `MULTI`/`EXEC` and whole-keyspace commands hold all of them.
pub mod aof;
pub mod block;
mod cjson;
pub mod clients;
pub mod cluster;
pub mod cmd;
pub mod cpufit;
pub mod ctx;
pub mod db;
pub mod dbs;
pub mod glob;
pub mod json;
pub mod log;
mod lstruct;
pub mod migrate;
mod need;
pub mod num;
mod others;
pub mod proxy;
pub mod pubsub;
mod queue;
pub mod ranked;
pub mod refuse;
pub mod repl;
pub mod replica;
pub mod resp;
mod script;
pub mod sentinel;
mod session;
mod slowlog;
pub mod snowball;
pub mod stream;
pub mod types;

use crate::aof::{Aof, Fsync};
use crate::block::Waiters;
use crate::cmd::Spec;
use crate::ctx::{note, Ctx, Effects, HashChange};
use crate::db::Db;
use crate::pubsub::PubSub;
use crate::resp::Reply;
use crate::types::Bytes;
use rdb_common::btree::BTreeMap;
use std::io::{self, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// The version of Redis whose answers are matched (`redis_version` of `INFO`, `HELLO`).
pub const REDIS_VERSION: &str = "7.4.0";
/// The stack of every thread that runs commands. A replica and the replay of the journal run what a connection ran: with
/// less stack than it had they would end the process on a command it could still do.
pub const STACK: usize = 4 << 20;

/// `min-replicas-to-write`: writes are refused with fewer replicas attached (0: never).
pub(crate) static MIN_TO_WRITE: AtomicUsize = AtomicUsize::new(0);

/// `min-replicas-max-lag`: the seconds since its last acknowledgement after which a replica does not count (0: any).
pub(crate) static MAX_LAG: AtomicUsize = AtomicUsize::new(10);

/// Checks a user and a password; Some(may write) when they are right.
pub type AuthFn = dyn Fn(&str, &str) -> Option<bool> + Send + Sync;

/// Receives the changes of hashes under the prefix of a declared index, after the command.
pub trait Hooks: Send + Sync {
    /// Whether so many wait that commands that take memory have to wait for them, too ([`Kv::crowded`]).
    fn hashes(&self, changes: Vec<HashChange>) -> bool;
}

/// The longest id a document may have: a hash with a longer key is in no index.
pub const LONGEST_ID: usize = 512;

/// Whether the key can be the id of a document, which is text.
fn can_be_id(key: &[u8]) -> bool {
    key.len() <= LONGEST_ID && std::str::from_utf8(key).is_ok()
}

const BETWEEN_COPIES: &str =
    "ERR this replica takes the keys of its primary anew: the snapshot on disk stays until they are whole";

/// A part of the hashes of the declared indices ([`Kv::hashes`]).
#[derive(Default)]
pub struct Hashes {
    pub found: Vec<HashChange>,
    /// How many have a key that can be no id, and what some of those begin with.
    pub long: (usize, Vec<String>),
    /// Where to go on, if that was not all.
    pub next: Option<usize>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Policy {
    NoEviction = 0,
    AllKeysLru,
    VolatileLru,
    AllKeysLfu,
    VolatileLfu,
    AllKeysRandom,
    VolatileRandom,
    VolatileTtl,
}

impl Policy {
    const ALL: [(Policy, &'static str); 8] = [
        (Policy::NoEviction, "noeviction"),
        (Policy::AllKeysLru, "allkeys-lru"),
        (Policy::VolatileLru, "volatile-lru"),
        (Policy::AllKeysLfu, "allkeys-lfu"),
        (Policy::VolatileLfu, "volatile-lfu"),
        (Policy::AllKeysRandom, "allkeys-random"),
        (Policy::VolatileRandom, "volatile-random"),
        (Policy::VolatileTtl, "volatile-ttl"),
    ];
    pub fn parse(s: &str) -> Option<Policy> {
        Policy::ALL
            .iter()
            .find(|(_, n)| n.eq_ignore_ascii_case(s))
            .map(|(p, _)| *p)
    }
    pub fn name(self) -> &'static str {
        Policy::ALL
            .iter()
            .find(|(p, _)| *p == self)
            .map(|(_, n)| *n)
            .unwrap_or("noeviction")
    }
    fn from_u8(v: u8) -> Policy {
        Policy::ALL
            .get(v as usize)
            .map(|(p, _)| *p)
            .unwrap_or(Policy::NoEviction)
    }
    fn volatile(self) -> bool {
        matches!(
            self,
            Policy::VolatileLru | Policy::VolatileLfu | Policy::VolatileRandom | Policy::VolatileTtl
        )
    }
}

#[derive(Clone)]
pub struct Config {
    /// `host:port` to listen on.
    pub addr: String,
    /// Memory for keys in bytes; 0: no limit.
    pub maxmemory: usize,
    pub policy: Policy,
    /// Directory of the journal and snapshots; None: memory only.
    pub dir: Option<PathBuf>,
    /// Directory for the files of transfers without `dir`; None: that of the system.
    pub temp: Option<PathBuf>,
    pub fsync: Fsync,
    /// Users; None: no authentication.
    pub auth: Option<Arc<AuthFn>>,
    pub maxclients: usize,
    /// Rewrite the journal into a snapshot once it is this large and twice the last snapshot (0: never).
    pub rewrite_min: u64,
    /// Bytes of entries a stream keeps in memory; older ones go to segment files under `dir` (0: never).
    pub stream_memory: usize,
    /// Replicas that acknowledge a write before its reply, of those connected (as `WAIT` after each write).
    pub min_replicas: usize,
    /// The longest a reply waits for them.
    pub replica_timeout: std::time::Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            addr: "127.0.0.1:6379".into(),
            maxmemory: 0,
            policy: Policy::NoEviction,
            dir: None,
            temp: None,
            fsync: Fsync::EverySec,
            auth: None,
            maxclients: 10_000,
            rewrite_min: 64 << 20,
            stream_memory: 64 << 20,
            min_replicas: 0,
            replica_timeout: std::time::Duration::from_secs(5),
        }
    }
}

#[derive(Default)]
pub struct Stats {
    pub commands: AtomicU64,
    pub connections: AtomicU64,
    pub rejected: AtomicU64,
    /// Connections beyond `maxclients`.
    pub turned_away: AtomicU64,
    pub expired: AtomicU64,
    pub evicted: AtomicU64,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    /// Changes since the last snapshot.
    pub dirty: AtomicU64,
}

/// What `CLIENT LIST` shows of a connection.
#[derive(Clone, Debug, Default)]
pub struct ClientInfo {
    pub addr: String,
    pub name: String,
    pub created: u64,
    pub last_cmd: Arc<Mutex<String>>,
    pub live: Arc<Live>,
    pub lib_name: String,
    pub lib_ver: String,
    pub proto: u8,
    /// `SELECT`.
    pub db: u32,
    /// The user it authenticated as.
    pub user: String,
    pub laddr: String,
    /// Subscribed to channels or patterns (`CLIENT KILL TYPE pubsub`).
    pub pubsub: bool,
    /// A replica that took the connection over.
    pub replica: bool,
}

/// What of a client changes with its commands: it is looked at only for `CLIENT LIST`.
#[derive(Debug, Default)]
pub struct Live {
    /// When it sent something last (ms).
    pub seen: AtomicI64,
    pub subs: AtomicUsize,
    pub psubs: AtomicUsize,
    /// The commands queued in `MULTI`, and one more; 0: in none.
    pub multi: AtomicUsize,
    pub watch: AtomicUsize,
    pub blocked: AtomicBool,
}

impl ClientInfo {
    /// Its type, as `CLIENT LIST TYPE` and `CLIENT KILL TYPE` name them.
    pub fn kind(&self) -> &'static str {
        match self {
            c if c.replica => "replica",
            c if c.pubsub => "pubsub",
            _ => "normal",
        }
    }
}

/// A rewrite of the journal that goes on.
struct Rewriting(Arc<aof::Aof>);

impl Drop for Rewriting {
    fn drop(&mut self) {
        self.0.rewriting.store(false, Ordering::SeqCst);
    }
}

/// The keys are being replaced, see [`Kv::restore_as`].
struct Replacing<'a>(&'a AtomicBool);

impl<'a> Replacing<'a> {
    fn new(on: &'a AtomicBool) -> Self {
        on.store(true, Ordering::SeqCst);
        Replacing(on)
    }
}

impl Drop for Replacing<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

thread_local! {
    /// Whether this thread puts the keys of a snapshot in the place of those there are.
    static RESTORES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The name that says, among the settings kept with the keys, that they are a part of a snapshot which is being restored.
const HALF: &str = "restore:half";

/// The keys of a snapshot take the place of those there are: until it is dropped nobody else has a command run, see
/// [`Kv::loading`].
struct Restoring<'a>(&'a Kv);

impl<'a> Restoring<'a> {
    /// There is one at a time ([`Kv::restores`]).
    fn new(kv: &'a Kv) -> Self {
        RESTORES.set(true);
        kv.restoring.store(true, Ordering::SeqCst);
        Restoring(kv)
    }
}

impl Drop for Restoring<'_> {
    fn drop(&mut self) {
        self.0.restoring.store(false, Ordering::SeqCst);
        RESTORES.set(false);
    }
}

/// The right of a primary to take writes, given by the masters for some time.
#[derive(Clone, Copy)]
struct Lease {
    /// By both clocks: the wall clock can be set back, the other one stands still while a machine sleeps.
    until: std::time::Instant,
    until_ms: u64,
}

impl Lease {
    fn over(&self) -> bool {
        std::time::Instant::now() >= self.until || now_ms() as u64 >= self.until_ms
    }
}

pub struct Kv {
    pub db: Db,
    pub ps: PubSub,
    /// Kill, pause and tracking of clients.
    pub ctl: clients::Ctl,
    pub blk: Waiters,
    /// Where old stream entries go.
    pub spill: log::Spill,
    /// Replication: the backlog of a primary, the state of a replica.
    pub repl: repl::Repl,
    pub aof: Option<Arc<Aof>>,
    /// The directory is this store's alone, see [`Kv::release`].
    locked: Mutex<Option<std::fs::File>>,
    maxmemory: AtomicUsize,
    policy: AtomicU8,
    notify: AtomicU32,
    pub stats: Stats,
    pub start: Instant,
    pub clients: Mutex<BTreeMap<u64, ClientInfo>>,
    next_client: AtomicU64,
    /// Declared indices of hashes: name and key prefix.
    indices: RwLock<Vec<(Arc<str>, Bytes)>>,
    has_indices: AtomicBool,
    /// The indexes are so far behind that commands that take memory are refused.
    pub crowded: AtomicBool,
    /// Settings of the embedding program (stream sinks), journaled with the data.
    /// (shared: the code of a library of functions is as long as it likes, and nobody copies it to look at it)
    meta: RwLock<BTreeMap<String, Arc<[u8]>>>,
    hooks: RwLock<Option<Arc<dyn Hooks>>>,
    pub cfg: Config,
    pub stop: Arc<AtomicBool>,
    pub port: AtomicU32,
    /// The Lua interpreter of scripts, started on the first one.
    lua: Mutex<Option<script::Engine>>,
    /// Changes of the libraries of functions in the metadata.
    lua_gen: AtomicU64,
    /// What the script that runs may use in any case (see `limit_lua`).
    lua_least: AtomicUsize,
    /// The indexes of `FT.*` and the ids of their documents.
    pub ft: Mutex<cmd::search::Ft>,
    /// Some index of `FT.*` exists: writes give documents new ids.
    pub ft_on: AtomicBool,
    /// Shards by hash slot (`cluster.rs`); read on each command when `cluster_on`.
    cluster_view: RwLock<Option<Arc<cluster::View>>>,
    cluster_on: AtomicBool,
    /// Messages published here, for the primaries of the other shards.
    pub(crate) pub_out: cluster::fanout::Line,
    /// The user and password this node uses on the others (the cluster's).
    pub cluster_auth: Mutex<Option<(String, String)>>,
    /// This node holds no keys: commands with keys go to the primaries of their shards (`proxy.rs`).
    pub proxy: AtomicBool,
    /// Until when a primary of a cluster takes writes (None: always, a node without a cluster).
    lease: Mutex<Option<Lease>>,
    /// Bytes that values are growing by in the commands under way ([`ctx::Ctx::grow`]).
    growing: AtomicUsize,
    /// The primary may acknowledge writes that no replica has, though replicas are asked for: there is none, and its
    /// cluster knows that no other node has all of its writes. (Always, without a cluster.)
    pub alone: AtomicBool,
    /// The node is leaving its cluster: the lease is over and none is taken any more.
    leaving: AtomicBool,
    /// Slot ranges being copied to another shard: writes to them answer TRYAGAIN (`migrate.rs`).
    pub(crate) moving: RwLock<Vec<migrate::Move>>,
    /// A node of a cluster: it has had the keys of its shard since it started. Set by the server.
    pub has_caught_up: AtomicBool,
    /// The copies that may write here: `migrate::Import`.
    pub(crate) imports: std::sync::Mutex<Vec<migrate::Import>>,
    /// When slots were last cleared to be copied here (ms since the epoch).
    pub(crate) import_at: AtomicI64,
    /// See [`Replacing`].
    replacing: AtomicBool,
    /// See [`Restoring`]: whether there is one, and its turn.
    restoring: AtomicBool,
    restores: std::sync::Mutex<()>,
    /// Goes up when slots begin or end to move, or the owner of some changes.
    pub(crate) slots_gen: AtomicU64,
    /// About how many bytes the built documents of `FT.SEARCH` take.
    pub(crate) ft_mem: AtomicUsize,
    /// What the ids of the keys under the prefixes of the indexes take.
    pub(crate) ft_ids: AtomicUsize,
    /// What this node answers as a Sentinel.
    sentinel_view: RwLock<Option<sentinel::View>>,
    /// The last primary of a view of [`Kv::sentinel`] that had one.
    last_primary: Mutex<Option<sentinel::Addr>>,
    sentinel_on: AtomicBool,
    /// This node is in touch with a majority of the masters: another primary can be chosen (`SENTINEL CKQUORUM`).
    pub majority: AtomicBool,
    /// the thread that hands messages on to the other nodes is there
    pub(crate) pub_fwd: AtomicBool,
    /// The number of the run of a script, whether it was told to end, and whether it has begun to write (see `script`).
    script_state: AtomicU64,
    script_busy: AtomicBool,
    pub(crate) slow: slowlog::Slowlog,
    /// When the running script started, and whether it is a function.
    script_start: AtomicI64,
    script_fn: AtomicBool,
    /// The running script (name, command) and the count of functions, for FUNCTION STATS while the interpreter is busy.
    script_desc: Mutex<(String, Vec<Bytes>)>,
    lua_counts: AtomicUsize,
}

/// Milliseconds since the epoch.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

thread_local! {
    static RNG: std::cell::Cell<u64> = std::cell::Cell::new({
        use std::hash::BuildHasher;
        std::collections::hash_map::RandomState::new().hash_one(now_ms()) | 1
    });
}

pub fn rand_u64() -> u64 {
    RNG.with(|r| {
        let mut x = r.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        r.set(x);
        x
    })
}

pub fn rand_below(n: usize) -> usize {
    if n == 0 {
        0
    } else {
        (rand_u64() % n as u64) as usize
    }
}

pub fn rand_f64() -> f64 {
    (rand_u64() >> 11) as f64 / (1u64 << 53) as f64
}

/// `n` different numbers below `len` at random, in random order; all of them when `n` is not less.
pub fn sample(len: usize, n: usize) -> Vec<usize> {
    if n < len / 4 {
        let mut seen = std::collections::HashSet::with_capacity(n);
        let mut out = Vec::with_capacity(n);
        while out.len() < n {
            let i = rand_below(len);
            if seen.insert(i) {
                out.push(i);
            }
        }
        return out;
    }
    let mut v: Vec<usize> = (0..len).collect();
    let n = n.min(len);
    for i in 0..n {
        v.swap(i, i + rand_below(len - i));
    }
    v.truncate(n);
    v
}

/// The records of one command, such that a journal that is cut, or a replica, has all of them or none.
fn together(mut recs: Vec<Vec<Bytes>>) -> Vec<Vec<Bytes>> {
    // (what a consumer was given is written down entry by entry: each record is true by itself, and they are counted by
    // their kind)
    let of_group = |r: &Vec<Bytes>| matches!(r[0].as_slice(), b"RYNTAR.XPEL" | b"XGROUP");
    if recs.len() > 1 && !recs.iter().any(of_group) {
        recs.insert(0, vec![b"MULTI".to_vec()]);
        recs.push(vec![b"EXEC".to_vec()]);
    }
    recs
}

/// How a command is run.
#[derive(Clone, Copy, Default)]
pub struct Opts {
    pub client: u64,
    pub v3: bool,
    /// May wait (a blocking command outside `MULTI`).
    pub may_block: bool,
    pub loading: bool,
    /// Runs whatever `maxmemory` says.
    pub over_limit: bool,
    pub read_only: bool,
    /// The database (`SELECT`) of the client.
    pub db: u32,
    /// The state of the slots ([`Kv::slots_gen`]) in which the command was found to belong here: a write is refused
    /// when they changed before it had its locks.
    pub slots: Option<u64>,
    /// Errors of a script that read like those of the cluster are marked ([`OF_SCRIPT`]).
    pub marks: bool,
    /// The keys go because their slots do: the shard that has them now looks after their documents.
    pub leaves: bool,
}

/// Before the text of an error that a script made and that reads like one of the cluster, for who sends commands on.
pub(crate) const OF_SCRIPT: &str = "RYNTAR.OFSCRIPT ";

/// What running a command gave.
pub struct Out {
    pub reply: Reply,
    pub would_block: bool,
    pub retry_as: Option<Vec<Bytes>>,
    /// Journal record to wait for (`appendfsync always`).
    pub seq: u64,
}

pub(crate) fn moved_since() -> Reply {
    Reply::err("TRYAGAIN the slot is moving to another shard, try again")
}

/// A command of a transaction, as [`Kv::run_multi`] takes it.
pub enum Step {
    /// One of the table, with its keys as they are stored, in this database.
    Data(Vec<Bytes>, u32),
    /// `EVAL`, `FCALL` and the like, in this database, and whether who runs it may only read.
    Script(Vec<Bytes>, u32, bool),
    /// `INFO`, `FUNCTION` and others that look at the store from outside of the table: with the locks there are
    /// ([`session::held`]).
    Held(Vec<Bytes>),
    /// Already done: it needs no key.
    Done(Reply),
}

/// The reply of a `HELP`.
pub(crate) fn help(lines: &[&str]) -> Reply {
    Reply::Array(lines.iter().map(|l| Reply::Simple(l.to_string())).collect())
}

pub fn unknown_command(argv: &[Bytes]) -> Reply {
    const MOST: usize = 128;
    let cut = |b: &[u8], n: usize| String::from_utf8_lossy(&b[..b.len().min(n)]).into_owned();
    // (as in Redis: all of the arguments together get that much)
    let mut args = String::new();
    for a in argv.iter().skip(1) {
        if args.len() >= MOST {
            break;
        }
        args.push_str(&format!("'{}' ", cut(a, MOST - args.len())));
    }
    let name = cut(&argv[0], MOST);
    Reply::err(format!(
        "ERR unknown command '{name}', with args beginning with: {args}"
    ))
}

/// Arity of `argv` against the spec.
pub fn arity_ok(spec: &Spec, n: usize) -> bool {
    if spec.arity >= 0 {
        n == spec.arity as usize
    } else {
        n >= (-spec.arity) as usize
    }
}

impl Kv {
    /// Opens the store: replays the journal of `cfg.dir`, if any.
    pub fn open(cfg: Config) -> io::Result<Arc<Kv>> {
        if let (None, Some(t)) = (&cfg.dir, &cfg.temp) {
            aof::private_dir(t)?;
        }
        let locked = match &cfg.dir {
            Some(d) => {
                aof::private_dir(d)?;
                Some(aof::lock_dir(d)?)
            }
            None => None,
        };
        // (files of transfers a crash left)
        for d in [&cfg.dir, &cfg.temp].into_iter().flatten() {
            for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
                if e.file_name().to_string_lossy().starts_with("tmp-") {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        let (aof, replay) = match &cfg.dir {
            Some(d) => {
                let (a, r) = Aof::open(d, cfg.fsync)?;
                (Some(a), Some(r))
            }
            None => (None, None),
        };
        let kv = Arc::new(Kv {
            db: Db::new(),
            ps: PubSub::default(),
            ctl: clients::Ctl::default(),
            repl: repl::Repl::default(),
            spill: log::Spill::new(cfg.dir.as_ref().map(|d| d.join("streams")), cfg.stream_memory)?,
            blk: Waiters::default(),
            aof,
            locked: Mutex::new(locked),
            maxmemory: AtomicUsize::new(cfg.maxmemory),
            policy: AtomicU8::new(cfg.policy as u8),
            notify: AtomicU32::new(0),
            stats: Stats::default(),
            start: Instant::now(),
            clients: Mutex::new(BTreeMap::new()),
            next_client: AtomicU64::new(1),
            indices: RwLock::new(Vec::new()),
            has_indices: AtomicBool::new(false),
            crowded: AtomicBool::new(false),
            meta: RwLock::new(BTreeMap::new()),
            hooks: RwLock::new(None),
            cfg,
            stop: Arc::new(AtomicBool::new(false)),
            port: AtomicU32::new(0),
            lua: Mutex::new(None),
            lua_gen: AtomicU64::new(0),
            lua_least: AtomicUsize::new(0),
            ft: Mutex::new(cmd::search::Ft::default()),
            ft_on: AtomicBool::new(false),
            cluster_view: RwLock::new(None),
            cluster_on: AtomicBool::new(false),
            pub_out: Default::default(),
            cluster_auth: Mutex::new(None),
            proxy: AtomicBool::new(false),
            lease: Mutex::new(None),
            growing: AtomicUsize::new(0),
            alone: AtomicBool::new(true),
            leaving: AtomicBool::new(false),
            moving: RwLock::new(Vec::new()),
            has_caught_up: AtomicBool::new(false),
            imports: Default::default(),
            import_at: AtomicI64::new(0),
            replacing: AtomicBool::new(false),
            restoring: AtomicBool::new(false),
            restores: std::sync::Mutex::new(()),
            slots_gen: AtomicU64::new(0),
            ft_mem: AtomicUsize::new(0),
            ft_ids: AtomicUsize::new(0),
            sentinel_view: RwLock::new(None),
            last_primary: Mutex::new(None),
            sentinel_on: AtomicBool::new(false),
            majority: AtomicBool::new(true),
            pub_fwd: AtomicBool::new(false),
            script_state: AtomicU64::new(0),
            script_busy: AtomicBool::new(false),
            slow: Default::default(),
            script_start: AtomicI64::new(0),
            script_fn: AtomicBool::new(false),
            script_desc: Mutex::new((String::new(), Vec::new())),
            lua_counts: AtomicUsize::new(0),
        });
        let o = Opts {
            loading: true,
            ..Default::default()
        };
        // the history of replication and its offset: from the snapshot, then the bytes of each record after it
        let (mut rid, mut roff, mut counting) = (None, 0u64, false);
        let mut prev = (String::new(), 0u64);
        let number = |b: &[u8]| std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()).unwrap_or(0);
        let mut apply = |r: Vec<Bytes>| {
            if r[0] == b"RYNTAR.JOURNAL" {
                counting = true;
                return;
            }
            if r[0] == b"RYNTAR.REPL" && r.len() == 3 {
                rid = Some(String::from_utf8_lossy(&r[1]).into_owned());
                roff = number(&r[2]);
                prev = Default::default();
                return;
            }
            if r[0] == b"RYNTAR.PREV" && r.len() == 3 {
                prev = (String::from_utf8_lossy(&r[1]).into_owned(), number(&r[2]));
                return;
            }
            if counting {
                roff += repl::encoded_len(&r);
            }
            if r[0].eq_ignore_ascii_case(b"multi") || r[0].eq_ignore_ascii_case(b"exec") {
                return;
            }
            if r[0] == b"RYNTAR.INDEX" && r.len() == 3 {
                kv.declare_index_local(&String::from_utf8_lossy(&r[1]), &r[2]);
                return;
            }
            if r[0] == b"RYNTAR.META" && r.len() == 3 {
                kv.meta_local(&String::from_utf8_lossy(&r[1]), Some(r[2].as_slice().into()));
                return;
            }
            if r[0] == b"RYNTAR.UNMETA" && r.len() == 2 {
                kv.meta_local(&String::from_utf8_lossy(&r[1]), None);
                return;
            }
            if r[0] == b"RYNTAR.UNINDEX" && r.len() == 2 {
                kv.drop_index_local(&String::from_utf8_lossy(&r[1]));
                return;
            }
            let Some(r) = kv.take_string(r) else { return };
            let out = kv.run(&r, &o);
            if let Reply::Err(e) = &out.reply {
                rdb_log(&format!(
                    "kv: journal record {} failed on replay: {e}",
                    String::from_utf8_lossy(&r[0])
                ));
            }
        };
        if let Some(r) = replay {
            refuse::stored(|| r.each(&mut apply))?;
        }
        if kv.is_half() {
            rdb_log("kv: the process ended while a snapshot was being restored: the keys it had read by then are dropped, restore it again");
            kv.forget_half();
            // (the records after `roff` are no use without the keys before them: a history of its own begins)
            (rid, roff, prev) = (None, 0, Default::default());
            kv.repl.on.store(false, Ordering::Relaxed);
        }
        kv.repl.load(&rid.clone().unwrap_or_else(|| kv.repl.id()), roff);
        kv.repl.load_prev(&prev.0, prev.1);
        if rid.is_none() {
            kv.note_history();
        }
        kv.db.recount();
        // (what was read from the journal is no command of a client)
        kv.stats.commands.store(0, Ordering::Relaxed);
        Ok(kv)
    }

    /// Lets another store open the directory. Nothing is written to it from here any more.
    pub fn release(&self) {
        *self.locked.lock().unwrap_or_else(|p| p.into_inner()) = None;
    }

    pub fn maxmemory(&self) -> usize {
        self.maxmemory.load(Ordering::Relaxed)
    }
    pub fn set_maxmemory(&self, m: usize) {
        self.maxmemory.store(m, Ordering::Relaxed);
    }
    pub fn policy(&self) -> Policy {
        Policy::from_u8(self.policy.load(Ordering::Relaxed))
    }
    pub fn set_policy(&self, p: Policy) {
        self.policy.store(p as u8, Ordering::Relaxed);
    }
    pub fn lfu(&self) -> bool {
        matches!(self.policy(), Policy::AllKeysLfu | Policy::VolatileLfu)
    }
    pub fn notify_flags(&self) -> u32 {
        self.notify.load(Ordering::Relaxed)
    }
    pub fn set_notify(&self, f: u32) {
        self.notify.store(f, Ordering::Relaxed);
    }
    pub fn next_client_id(&self) -> u64 {
        self.next_client.fetch_add(1, Ordering::Relaxed)
    }

    pub fn set_hooks(&self, h: Arc<dyn Hooks>) {
        *self.hooks.write().unwrap_or_else(|p| p.into_inner()) = Some(h);
    }

    pub fn has_indices(&self) -> bool {
        self.has_indices.load(Ordering::Relaxed)
    }

    /// The indices whose prefix `key` has; a key of another database than 0 is in none.
    pub fn indices_of(&self, key: &[u8]) -> Vec<Arc<str>> {
        if !self.has_indices() || dbs::of(key) != 0 || !can_be_id(key) {
            return Vec::new();
        }
        let ix = self.indices.read().unwrap_or_else(|p| p.into_inner());
        let of = ix.iter().filter(|(_, p)| key.starts_with(p));
        of.map(|(n, _)| n.clone()).collect()
    }

    /// [`Kv::indices_of`] for a hash that was written: the log says once a minute that one is in no index.
    pub(crate) fn indices_for(&self, key: &[u8]) -> Vec<Arc<str>> {
        if self.has_indices() && !can_be_id(key) {
            static SAID: AtomicU64 = AtomicU64::new(0);
            let minute = now_ms() as u64 / 60_000;
            let ix = self.indices.read().unwrap_or_else(|p| p.into_inner());
            if dbs::of(key) == 0
                && ix.iter().any(|(_, p)| key.starts_with(p))
                && SAID.swap(minute, Ordering::Relaxed) != minute
            {
                let from = String::from_utf8_lossy(&key[..key.len().min(64)]);
                rdb_log(&format!(
                    "kv: hashes with keys longer than {LONGEST_ID} bytes, or not in UTF-8, are not indexed: {from:?}..."
                ));
            }
            return Vec::new();
        }
        self.indices_of(key)
    }

    pub(crate) fn meta_local(&self, k: &str, v: Option<Arc<[u8]>>) {
        if let Some(name) = k.strip_prefix(cmd::search::META_PREFIX) {
            let mut ft = self.ft.lock().unwrap_or_else(|p| p.into_inner());
            cmd::search::load(&mut ft, name, v.as_deref());
            // (nothing else looks at it once the last index is gone)
            ft.drop_ids(self);
            self.ft_mem.store(ft.mem(), Ordering::Relaxed);
            self.ft_on.store(!ft.idx.is_empty(), Ordering::Release);
        }
        let mut m = self.meta.write().unwrap_or_else(|p| p.into_inner());
        match v {
            Some(v) => m.insert(k.to_string(), v),
            None => m.remove(k),
        };
        if k.starts_with(script::LIB_PREFIX) {
            self.lua_gen.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// The settings of the embedding program.
    pub fn meta(&self) -> Vec<(String, Arc<[u8]>)> {
        self.meta_of("")
    }

    /// Those whose names begin with `prefix`, named without it.
    pub fn meta_of(&self, prefix: &str) -> Vec<(String, Arc<[u8]>)> {
        self.meta
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .range::<str, _>((std::ops::Bound::Included(prefix), std::ops::Bound::Unbounded))
            .map_while(|(k, v)| Some((k.strip_prefix(prefix)?.to_string(), v.clone())))
            .collect()
    }

    /// Whether there is one of this name.
    pub(crate) fn has_meta(&self, k: &str) -> bool {
        self.meta.read().unwrap_or_else(|p| p.into_inner()).contains_key(k)
    }

    /// The record of it, for [`Kv::wait_durable`]; so do those below.
    pub fn set_meta(&self, k: &str, v: &[u8]) -> u64 {
        refuse::commit();
        let _lk = self.db.lock_all();
        self.meta_local(k, Some(v.into()));
        self.journal(&[vec![b"RYNTAR.META".to_vec(), k.as_bytes().to_vec(), v.to_vec()]])
    }

    pub fn del_meta(&self, k: &str) -> u64 {
        refuse::commit();
        let _lk = self.db.lock_all();
        self.meta_local(k, None);
        self.journal(&[vec![b"RYNTAR.UNMETA".to_vec(), k.as_bytes().to_vec()]])
    }

    pub fn indices(&self) -> Vec<(Arc<str>, Bytes)> {
        self.indices.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub(crate) fn declare_index_local(&self, name: &str, prefix: &[u8]) {
        let mut ix = self.indices.write().unwrap_or_else(|p| p.into_inner());
        ix.retain(|(n, _)| **n != *name);
        ix.push((name.into(), prefix.to_vec()));
        self.has_indices.store(true, Ordering::Relaxed);
    }

    pub(crate) fn drop_index_local(&self, name: &str) {
        let mut ix = self.indices.write().unwrap_or_else(|p| p.into_inner());
        ix.retain(|(n, _)| **n != *name);
        self.has_indices.store(!ix.is_empty(), Ordering::Relaxed);
    }

    /// Declares that hashes under `prefix` are documents of index `name`. Every write to a hash from then on is told to
    /// the hooks; those there now: [`Kv::hashes`].
    pub fn declare_index(&self, name: &str, prefix: &[u8]) -> u64 {
        refuse::commit();
        // (under every lock: a write to a hash is before the declaration or after it)
        let _lk = self.db.lock_all();
        self.declare_index_local(name, prefix);
        self.journal(&[vec![
            b"RYNTAR.INDEX".to_vec(),
            name.as_bytes().to_vec(),
            prefix.to_vec(),
        ]])
    }

    /// The hashes of the declared indices whose version is what `since` gives for the index, or later (versions are
    /// times in microseconds; `None`: not those of this index): what an index may lack. A few at a time, for the keys of all may be most of the memory:
    /// those of the shards from `at` on, until there are a thousand.
    pub fn hashes(&self, since: &dyn Fn(&str) -> Option<u64>, mut at: usize) -> Hashes {
        const ENOUGH: usize = 1000;
        let mut out = Vec::new();
        let mut long = (0, Vec::new());
        let indices = self.indices().into_iter();
        let indices: Vec<_> = indices.filter_map(|(n, p)| Some((since(&n)?, n, p))).collect();
        let first = indices.iter().map(|i| i.0).min().unwrap_or(0);
        let now = now_ms();
        while at < db::SHARDS && out.len() < ENOUGH && !indices.is_empty() {
            for e in self.db.shard(at).all() {
                let hash = matches!(&*e.val, types::Value::Hash(_));
                if e.ver >= first && !e.expired(now) && hash && dbs::of(&e.key) == 0 {
                    for (_, name, _) in indices.iter().filter(|(s, _, p)| e.ver >= *s && e.key.starts_with(p)) {
                        if !can_be_id(&e.key) {
                            long.0 += 1;
                            if long.1.len() < 10 {
                                long.1
                                    .push(String::from_utf8_lossy(&e.key[..e.key.len().min(64)]).into_owned());
                            }
                            break;
                        }
                        out.push(HashChange {
                            index: name.clone(),
                            key: e.key.clone(),
                            gone: false,
                        });
                    }
                }
            }
            at += 1;
        }
        let more = at < db::SHARDS && !indices.is_empty();
        Hashes {
            found: out,
            long,
            next: more.then_some(at),
        }
    }

    /// Gives `each` the fields of the hash under `key` as they are now, without a copy of them. False: there is none.
    pub fn hash_fields(&self, key: &[u8], mut each: impl FnMut(&[u8], &[u8])) -> bool {
        let h = self.db.hash(key);
        let sh = self.db.shard(Db::shard_of(h));
        match sh.get(h, key).map(|e| &*e.val) {
            Some(types::Value::Hash(x)) => {
                x.map().iter().for_each(|(k, v)| each(k, v));
                true
            }
            _ => false,
        }
    }

    /// Whether there is a hash under `key` now.
    pub fn has_hash(&self, key: &[u8]) -> bool {
        let h = self.db.hash(key);
        let sh = self.db.shard(Db::shard_of(h));
        sh.get(h, key).is_some_and(|e| matches!(&*e.val, types::Value::Hash(_)))
    }

    pub fn drop_index(&self, name: &str) -> u64 {
        refuse::commit();
        let _lk = self.db.lock_all();
        self.drop_index_local(name);
        self.journal(&[vec![b"RYNTAR.UNINDEX".to_vec(), name.as_bytes().to_vec()]])
    }

    /// Runs one data command (one of the command table) under the locks of its keys.
    pub fn run(&self, argv: &[Bytes], o: &Opts) -> Out {
        self.run_record(argv, o, None)
    }

    /// [`Kv::run`]; `rec`: the record of the primary this is, journaled as it came under the locks of its keys, so that
    /// a snapshot has both the change and the offset, or neither.
    fn run_record(&self, argv: &[Bytes], o: &Opts, rec: Option<&[Vec<Bytes>]>) -> Out {
        let Some(spec) = cmd::lookup(&argv[0]) else {
            return Out {
                reply: unknown_command(argv),
                would_block: false,
                retry_as: None,
                seq: 0,
            };
        };
        if !arity_ok(spec, argv.len()) {
            return Out {
                reply: cmd::wrong_args(spec.name),
                would_block: false,
                retry_as: None,
                seq: 0,
            };
        }
        if spec.write() && o.read_only {
            return Out {
                reply: Reply::err(format!(
                    "NOPERM User has no permissions to run the '{}' command",
                    spec.name
                )),
                would_block: false,
                retry_as: None,
                seq: 0,
            };
        }
        let refused = |e: Reply| Out {
            reply: e,
            would_block: false,
            retry_as: None,
            seq: 0,
        };
        if spec.flags & cmd::DENYOOM != 0 && !o.loading && !o.over_limit && self.crowded.load(Ordering::Relaxed) {
            return refused(self.no_role().unwrap_or_else(behind));
        }
        if spec.flags & cmd::DENYOOM != 0 && !o.loading && !o.over_limit && self.over_limit() {
            // (what takes no writes evicts nothing either)
            if let Some(e) = self.no_role() {
                return refused(e);
            }
            if let Err(e) = self.make_room() {
                return Out {
                    reply: e,
                    would_block: false,
                    retry_as: None,
                    seq: 0,
                };
            }
        }
        // (half a gigabyte of payload is read here, while nobody waits for its shard)
        let payload_whole = (spec.name == "restore").then(|| cmd::dump::whole(&argv[3]));
        // (what was built for this command stays until it has run)
        let mut _built = None;
        let searches = rec.is_none() && !o.loading && spec.name.starts_with("ft.");
        let lk = loop {
            if searches {
                match cmd::search::ahead(self, argv) {
                    Ok(b) => _built = b,
                    Err(e) => return refused(e),
                }
            }
            let lk = if spec.whole(argv) {
                self.db.lock_all()
            } else {
                self.db.lock(spec.keys(argv).map(|i| argv[i].as_slice()))
            };
            // (it may be gone again: to build it here would stop everyone else)
            if !searches || cmd::search::is_built(self, argv) {
                break lk;
            }
            drop(lk);
            _built = None;
        };
        if let Some(e) = self.loading().filter(|_| !o.loading) {
            return refused(e);
        }
        // (under the locks: a node that became a replica, or lost its lease, while the command waited for them
        // writes nothing)
        if spec.write() && !o.loading {
            if let Some(e) = self.no_role() {
                return refused(e);
            }
        }
        if spec.write() && self.slots_moved(o) {
            return refused(moved_since());
        }
        let mut c = Ctx::new(self, lk, now_ms());
        c.loading = o.loading;
        c.leaves = o.leaves;
        c.fed = rec.is_some();
        c.restores = o.over_limit;
        c.no_block = !o.may_block;
        c.alone = rec.is_none() && !o.loading;
        c.client = o.client;
        c.v3 = o.v3;
        c.db = o.db;
        c.payload_whole = payload_whole;
        let reply = apply(&mut c, spec, argv);
        let noted = rec.is_none_or(|r| may_note(self, r));
        let firm = rdb_common::sync::Firm::new();
        let seq = match rec {
            Some(_) if !noted => 0,
            Some(r) => self.journal_fed(r, true),
            None if o.loading => 0,
            None => self.journal(&together(std::mem::take(&mut c.fx.journal))),
        };
        let fx = std::mem::take(&mut c.fx);
        let (would_block, retry_as) = (c.would_block, c.retry_as.take());
        drop(c);
        drop(firm);
        self.post(fx);
        self.stats.commands.fetch_add(1, Ordering::Relaxed);
        Out {
            reply,
            would_block,
            retry_as,
            seq,
        }
    }

    /// Applies the records of the primary that belong together (one, or a transaction with its `MULTI` and `EXEC`) and
    /// journals them as they came, so that offsets stay those of the primary; the journal record to wait for.
    ///
    /// None: there was no memory for one of them, and the copy has been given up.
    pub(crate) fn run_records(&self, recs: &[Vec<Bytes>]) -> Option<u64> {
        refuse::begin();
        let seq = self.run_fed(recs);
        if self.repl.no_room.swap(false, Ordering::Relaxed) {
            self.give_up_copy();
            return None;
        }
        Some(seq)
    }

    /// The keys here are not those of the primary at any offset: they go, so that they pass for nothing, and the next copy
    /// is whole again.
    fn give_up_copy(&self) {
        let o = Opts {
            loading: true,
            over_limit: true,
            ..Default::default()
        };
        // (first: half of the keys must not pass for all of them)
        self.leave_history();
        let _ = self.run(&[b"FLUSHALL".to_vec()], &o);
    }

    fn run_fed(&self, recs: &[Vec<Bytes>]) -> u64 {
        let o = Opts {
            loading: true,
            ..Default::default()
        };
        let known = |r: &[Bytes]| r.first().and_then(|c| cmd::lookup(c)).filter(|s| arity_ok(s, r.len()));
        let failed = |r: &[Bytes], reply: &Reply| {
            if let Reply::Err(e) = reply {
                let name = String::from_utf8_lossy(&r[0]);
                rdb_log(&format!("kv: a record of the primary failed: {name} {e}"));
            }
        };
        if let [r] = recs {
            if known(r).is_some() && !replica::is_own(r) {
                let out = self.run_record(r, &o, Some(recs));
                failed(r, &out.reply);
                return out.seq;
            }
        }
        let mut c = Ctx::new(self, self.db.lock_all(), now_ms());
        c.loading = true;
        c.fed = true;
        c.no_block = true;
        // (room for the copies of all of it is there before the first change: as much as the primary asked for, which
        // has it done already)
        if in_a_moment(|| refuse::room(takes(recs))).is_err() {
            self.repl.no_room.store(true, Ordering::Relaxed);
            return 0;
        }
        for r in recs {
            if self.own_record(r) {
                continue;
            }
            let reply = match known(r) {
                Some(spec) => apply(&mut c, spec, r),
                None => unknown_command(r),
            };
            if self.repl.no_room.load(Ordering::Relaxed) {
                return 0;
            }
            failed(r, &reply);
            self.stats.commands.fetch_add(1, Ordering::Relaxed);
        }
        if !may_note(self, recs) {
            return 0;
        }
        let firm = rdb_common::sync::Firm::new();
        let seq = self.journal_fed(recs, true);
        let fx = std::mem::take(&mut c.fx);
        drop(c);
        drop(firm);
        self.post(fx);
        seq
    }

    /// Refuses a command while the keys of a snapshot take the place of those there are, as Redis does: what it writes would
    /// be in the way of theirs, and what it reads is neither the old keys nor the new ones. Asked under the locks: the old
    /// keys go under all of them.
    pub(crate) fn loading(&self) -> Option<Reply> {
        (self.restoring.load(Ordering::SeqCst) && !RESTORES.get())
            .then(|| Reply::err("LOADING ryntar is loading the dataset in memory"))
    }

    /// Why this node takes no writes now, if it takes none.
    fn no_role(&self) -> Option<Reply> {
        self.no_writes().or_else(|| {
            self.repl
                .replica
                .load(Ordering::Relaxed)
                .then(|| Reply::err("READONLY You can't write against a read only replica."))
        })
    }

    pub(crate) fn slots_moved(&self, o: &Opts) -> bool {
        !o.loading && o.slots.is_some_and(|g| g != self.slots_gen.load(Ordering::Acquire))
    }

    /// Runs `n` commands of a transaction under every lock, those `step` gives (which must not take a lock of the
    /// store), and puts their replies to `replies`; false when a watched key changed. `grows`: one of them may need more
    /// memory, `writes`: may write.
    pub(crate) fn run_multi(
        &self,
        (n, replies): (usize, &mut Vec<Reply>),
        step: &mut dyn FnMut(usize) -> Step,
        (grows, writes): (bool, bool),
        watch: &[(Bytes, u64)],
        room: &mut cmd::Room,
        o: &Opts,
    ) -> (bool, u64) {
        // (keys are evicted before the transaction: it holds every lock)
        let full = grows && self.make_room().is_err();
        let lk = self.db.lock_all();
        if let Some(e) = self.loading() {
            replies.extend((0..n).map(|_| e.clone()));
            return (true, 0);
        }
        let mut c = Ctx::new(self, lk, now_ms());
        c.client = o.client;
        c.v3 = o.v3;
        c.no_block = true;
        let (places, gen) = self.places();
        if writes && o.slots.is_some_and(|g| g != gen) {
            replies.extend((0..n).map(|_| moved_since()));
            return (true, 0);
        }
        c.places = Some(places);
        for (k, ver) in watch {
            if c.watched(k) != *ver {
                let fx = std::mem::take(&mut c.fx);
                let seq = self.journal(&fx.journal);
                drop(c);
                self.post(fx);
                return (false, seq);
            }
        }
        let mut recs: Vec<Vec<Bytes>> = Vec::new();
        for i in 0..n {
            let next = step(i);
            let argv = match next {
                Step::Done(r) => {
                    replies.push(room.keep(r));
                    continue;
                }
                Step::Script(argv, db, read_only) => {
                    c.db = db;
                    c.wrote |= !recs.is_empty();
                    let (r, back) = self.script_in(Some(c), &argv, &Opts { db, read_only, ..*o });
                    let held = rdb_common::sync::Firm::new();
                    c = back.unwrap_or_else(|| unreachable!("a script gives its locks back"));
                    c.v3 = o.v3;
                    recs.append(&mut c.fx.journal);
                    // (what it did is noted: from here on only its reply may be refused)
                    drop(held);
                    replies.push(room.keep(r));
                    continue;
                }
                Step::Held(argv) => {
                    let r = session::held(&mut c, &argv);
                    let held = rdb_common::sync::Firm::new();
                    c.owe(0);
                    recs.append(&mut c.fx.journal);
                    drop(held);
                    replies.push(room.keep(r));
                    continue;
                }
                Step::Data(argv, db) => {
                    c.db = db;
                    argv
                }
            };
            let Some(spec) = cmd::lookup(&argv[0]) else {
                replies.push(unknown_command(&argv));
                continue;
            };
            // (once it has changed something, the state of the server does not stop it half way)
            c.wrote |= !recs.is_empty();
            let begins = !c.wrote;
            if spec.write() && begins && self.repl.replica.load(Ordering::Relaxed) {
                replies.push(Reply::err("READONLY You can't write against a read only replica."));
                continue;
            }
            if let Some(e) = (spec.write() && begins).then(|| self.no_writes()).flatten() {
                replies.push(e);
                continue;
            }
            if spec.write() && o.read_only {
                replies.push(Reply::err(format!(
                    "NOPERM User has no permissions to run the '{}' command",
                    spec.name
                )));
                continue;
            }
            if spec.flags & cmd::DENYOOM != 0 && begins && self.crowded.load(Ordering::Relaxed) {
                replies.push(behind());
                continue;
            }
            let over = || self.over_limit() && self.policy() == Policy::NoEviction;
            if spec.flags & cmd::DENYOOM != 0 && (full || begins && over()) {
                replies.push(oom());
                continue;
            }
            let t0 = std::time::Instant::now();
            let r = apply(&mut c, spec, &argv);
            spec.counts.ran(&r, t0.elapsed());
            let held = rdb_common::sync::Firm::new();
            if spec.flags & cmd::WRITE == 0 && self.ctl.tracks() && !r.is_err() {
                // (`CLIENT CACHING` is for all of the transaction)
                self.ctl.read(o.client, spec.keys(&argv).map(|i| &argv[i]));
            }
            c.owe(0);
            recs.append(&mut c.fx.journal);
            drop(held);
            replies.push(room.keep(r));
            self.stats.commands.fetch_add(1, Ordering::Relaxed);
        }
        let firm = rdb_common::sync::Firm::new();
        let seq = if recs.len() > 1 {
            let mut all = vec![vec![b"MULTI".to_vec()]];
            all.extend(recs);
            all.push(vec![b"EXEC".to_vec()]);
            self.journal(&all)
        } else {
            self.journal(&recs)
        };
        let fx = std::mem::take(&mut c.fx);
        drop(c);
        drop(firm);
        self.post(fx);
        (true, seq)
    }

    /// The current version of `key` (`WATCH`), see [`db::Shard::watched`].
    pub fn version(&self, key: &[u8]) -> u64 {
        let h = self.db.hash(key);
        let mut sh = self.db.shard(Db::shard_of(h));
        sh.watch();
        sh.watched(h, key, now_ms())
    }

    pub(crate) fn journal(&self, recs: &[Vec<Bytes>]) -> u64 {
        // (a replica's own records, keys it expires or evicts on reads, are not journaled: its journal is what
        // its primary sent, and the offsets of replication are the bytes of its records)
        if self.repl.replica.load(Ordering::Relaxed) {
            return 0;
        }
        self.journal_fed(recs, true)
    }

    pub(crate) fn journal_fed(&self, recs: &[Vec<Bytes>], feed: bool) -> u64 {
        if recs.is_empty() {
            return 0;
        }
        // (a record is there whole, for the replicas and in the journal, or the bytes after it are read wrong)
        let _firm = rdb_common::sync::Firm::new();
        // (a delivery from a group counts once, as in Redis; the pending-entry updates it journals do not count)
        let xpel = recs
            .iter()
            .filter(|r| r.first().is_some_and(|c| c == b"RYNTAR.XPEL"))
            .count();
        let n = if xpel > 0 && recs.iter().all(|r| r[0] == b"RYNTAR.XPEL" || r[0] == b"XGROUP") {
            (recs.len() - xpel).min(1)
        } else {
            let around = |r: &&Vec<Bytes>| matches!(r[0].as_slice(), b"MULTI" | b"EXEC");
            recs.len() - recs.iter().filter(around).count()
        };
        self.stats.dirty.fetch_add(n as u64, Ordering::Relaxed);
        if feed {
            self.repl.feed(recs);
        }
        match &self.aof {
            Some(a) => a.append(recs),
            None => 0,
        }
    }

    /// `reply` once its records are as safe as asked, or the error when they cannot be written.
    pub(crate) fn durable(&self, seq: u64, reply: Reply) -> Reply {
        if self.wait_durable(seq) {
            return reply;
        }
        Reply::err("MISCONF Errors writing to the AOF file: the write is not on disk")
    }

    /// Waits until the records up to `seq` are as safe as asked; `false`: the journal cannot be written.
    pub fn wait_durable(&self, seq: u64) -> bool {
        self.aof.as_ref().is_none_or(|a| a.wait(seq))
    }

    /// Effects of a command after its locks: notifications, index updates, blocked clients. The change is done and
    /// written down, so its critical section is over ([`Firm`](rdb_common::sync::Firm)): each of these begins one of its
    /// own, or may be refused.
    fn post(&self, fx: Effects) {
        let firm = rdb_common::sync::Firm::new();
        if fx.flushed {
            self.ctl.flushed();
        } else if !fx.modified.is_empty() {
            self.ctl.changed(&fx.modified, fx.by);
        }
        drop(firm);
        for (_, event, key) in fx.notes {
            let f = self.notify_flags();
            // (a message for each pattern that matches, with the key in it. Nobody was promised one: without the memory
            // for it there is none)
            let _ = refuse::run(|| {
                let (db, key) = dbs::split(&key);
                if f & note::KEYSPACE != 0 {
                    let mut ch = format!("__keyspace@{db}__:").into_bytes();
                    ch.extend_from_slice(key);
                    let _ = self.ps.publish(&ch, event.as_bytes());
                }
                if f & note::KEYEVENT != 0 {
                    let mut ch = format!("__keyevent@{db}__:").into_bytes();
                    ch.extend_from_slice(event.as_bytes());
                    let _ = self.ps.publish(&ch, key);
                }
            });
        }
        let _firm = rdb_common::sync::Firm::new();
        self.tell_hashes(fx.hashes);
        if fx.wake {
            self.blk.wake_all();
        }
        self.blk.wake(&fx.woken);
    }

    /// The indexes learn of these changes; they read the hashes later, when no command holds them.
    pub(crate) fn tell_hashes(&self, changes: Vec<HashChange>) {
        // (the primary indexes hashes; a replica has the same index through it)
        if changes.is_empty() || self.repl.replica.load(Ordering::Relaxed) {
            return;
        }
        let h = self.hooks.read().unwrap_or_else(|p| p.into_inner()).clone();
        if let Some(h) = h {
            self.crowded.store(h.hashes(changes), Ordering::Relaxed);
        }
    }

    /// This node may take writes as a primary for `time` from `asked` (and `asked_ms`, the wall clock then): when the
    /// masters were asked, not when their answer came, which may have waited in a queue for long.
    pub fn grant(&self, asked: std::time::Instant, asked_ms: u64, time: std::time::Duration) {
        let mut lease = self.lease.lock().unwrap_or_else(|p| p.into_inner());
        if self.leaving.load(Ordering::SeqCst) && !time.is_zero() {
            return;
        }
        *lease = Some(Lease {
            until: asked + time,
            until_ms: asked_ms + time.as_millis() as u64,
        });
    }

    /// This node takes no writes as a primary from now on.
    pub fn give_up_lease(&self) {
        self.grant(std::time::Instant::now(), now_ms() as u64, std::time::Duration::ZERO);
        self.leaving.store(true, Ordering::SeqCst);
        self.grant(std::time::Instant::now(), now_ms() as u64, std::time::Duration::ZERO);
    }

    /// Why this node takes no writes now: its journal cannot be written, it lost the masters of its cluster (another
    /// node may be the primary by now), or `min-replicas-to-write` asks for more replicas than have the
    /// keys and acknowledge.
    pub fn no_writes(&self) -> Option<Reply> {
        if let Some(e) = self.loading() {
            return Some(e);
        }
        if let Some(e) = self.aof.as_ref().and_then(|a| a.refusal()) {
            return Some(e);
        }
        let replica = self.repl.replica.load(Ordering::Relaxed);
        if !replica
            && self
                .lease
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some_and(|l| l.over())
        {
            return Some(Reply::err("CLUSTERDOWN this node has lost the masters of the cluster"));
        }
        let n = MIN_TO_WRITE.load(Ordering::Relaxed);
        let lag = match MAX_LAG.load(Ordering::Relaxed) {
            0 => None,
            s => Some(std::time::Duration::from_secs(s as u64)),
        };
        (n > 0 && !self.repl.replica.load(Ordering::Relaxed) && self.repl.good(lag) < n)
            .then(|| Reply::err("NOREPLICAS Not enough good replicas to write."))
    }

    /// Bytes the keys hold now (as `INFO memory` counts them), and what `FT.SEARCH` keeps of them.
    pub fn used_memory(&self) -> usize {
        let search = self.ft_mem.load(Ordering::Relaxed) + self.ft_ids.load(Ordering::Relaxed);
        self.db.used.load(Ordering::Relaxed) + search
    }

    pub fn over_limit(&self) -> bool {
        self.over_limit_with(0)
    }

    /// Whether `more` bytes do not fit under `maxmemory`.
    pub(crate) fn over_limit_with(&self, more: usize) -> bool {
        let m = self.maxmemory();
        m > 0 && self.used_memory().saturating_add(more) > m
    }

    /// Evicts keys by the policy until memory is under `maxmemory`; Err when it cannot.
    pub fn make_room(&self) -> Result<(), Reply> {
        // (what a search built can be built again: it goes before any key, and before a write is refused)
        if self.over_limit() && self.ft_mem.load(Ordering::Relaxed) > 0 {
            cmd::search::drop_caches(self);
        }
        // (what takes no writes evicts nothing: a replica would have fewer keys than its primary)
        if self.no_role().is_some() {
            return Ok(());
        }
        let t0 = std::time::Instant::now();
        let mut n = 0u32;
        while self.over_limit() {
            let p = self.policy();
            let full = || {
                self.stats.rejected.fetch_add(1, Ordering::Relaxed);
                Err(oom())
            };
            if p == Policy::NoEviction {
                return full();
            }
            // (a command does not wait longer for room: the next ones go on with it, as in Redis)
            n += 1;
            if n.is_multiple_of(64) && t0.elapsed() > Duration::from_millis(50) {
                break;
            }
            let Some(key) = self.victim(p) else {
                return full();
            };
            let lk = self.db.lock(std::iter::once(key.as_slice()));
            let mut c = Ctx::new(self, lk, now_ms());
            if p.volatile() && c.peek(&key).is_some_and(|e| e.exp == 0) {
                continue;
            }
            // (from the change to its record nothing ends it, whoever needs the room)
            let firm = rdb_common::sync::Firm::new();
            if c.del(&key) {
                c.fx.journal.push(vec![b"DEL".to_vec(), key.clone()]);
                c.notify(note::EVICTED, "evicted", &key);
                self.stats.evicted.fetch_add(1, Ordering::Relaxed);
            }
            c.finish();
            if self.ft_on.load(Ordering::Acquire) {
                self.ft.lock().unwrap_or_else(|p| p.into_inner()).gone(self, &key);
            }
            self.journal(&c.fx.journal);
            let fx = std::mem::take(&mut c.fx);
            drop(c);
            drop(firm);
            self.post(fx);
        }
        Ok(())
    }

    /// A key to evict: the best of a few sampled ones, as Redis samples (`maxmemory-samples` 5).
    fn victim(&self, p: Policy) -> Option<Bytes> {
        let mut best: Option<(u64, Bytes)> = None;
        let volatile = p.volatile();
        let minute = (now_ms() / 60_000) as u32;
        for _ in 0..5 {
            for _ in 0..16 {
                let r = rand_u64();
                let sh = self.db.shard(Db::shard_of(r));
                if sh.count == 0 || volatile && sh.volatile == 0 {
                    continue;
                }
                let pick = if volatile {
                    sh.from(r)
                        .chain(sh.from(0))
                        .map(|(_, e)| e)
                        .take(64)
                        .find(|e| e.exp != 0)
                } else {
                    sh.at_or_after(r)
                };
                let Some(e) = pick else { continue };
                // the lower the score, the better to evict
                let score = match p {
                    Policy::AllKeysLru | Policy::VolatileLru => e.lru as u64,
                    Policy::AllKeysLfu | Policy::VolatileLfu => e.freq_at(minute) as u64,
                    Policy::VolatileTtl => e.exp as u64,
                    _ => rand_u64(),
                };
                if best.as_ref().map(|(s, _)| score < *s).unwrap_or(true) {
                    best = Some((score, e.key.clone()));
                }
                break;
            }
        }
        if best.is_none() {
            // (few keys in many shards: chance missed them)
            let from = Db::shard_of(rand_u64());
            for i in 0..db::SHARDS {
                let sh = self.db.shard((from + i) % db::SHARDS);
                if sh.count == 0 || volatile && sh.volatile == 0 {
                    continue;
                }
                let mut all = sh.all().filter(|e| !volatile || e.exp != 0);
                if let Some(e) = all.next() {
                    return Some(e.key.clone());
                }
            }
        }
        best.map(|(_, k)| k)
    }

    /// Removes expired keys, a few per shard each tick (lazy expiry catches the rest when they are read).
    fn sweep(&self) {
        // (a replica expires nothing itself: the primary's deletes come)
        if self.repl.replica.load(Ordering::Relaxed) {
            return;
        }
        let now = now_ms();
        for i in 0..db::SHARDS {
            let h = (i as u64) << (64 - db::SHARD_BITS) | 1;
            let keys: Vec<Bytes> = {
                let mut sh = self.db.shard(i);
                if sh.volatile == 0 {
                    continue;
                }
                let from = sh.sweep.max(h);
                let mut next = 0;
                let mut v = Vec::new();
                for (n, (hh, e)) in sh.from(from).enumerate() {
                    if n >= 64 {
                        next = hh;
                        break;
                    }
                    if e.expired(now) {
                        v.push(e.key.clone());
                    }
                }
                sh.sweep = next;
                v
            };
            if keys.is_empty() {
                continue;
            }
            let lk = self.db.lock(keys.iter().map(|k| k.as_slice()));
            let mut c = Ctx::new(self, lk, now);
            for k in &keys {
                // (`exists` removes it, and records the removal, when it expired)
                c.exists(k);
            }
            c.finish();
            self.journal(&c.fx.journal);
            let fx = std::mem::take(&mut c.fx);
            drop(c);
            self.post(fx);
        }
    }

    /// The records of the declared indices and of the metadata (they come first in a snapshot).
    pub(crate) fn meta_records(&self) -> Vec<MetaRec> {
        let indices = self.indices().into_iter();
        let indices = indices.map(|(n, p)| MetaRec::Own(vec![b"RYNTAR.INDEX".to_vec(), n.as_bytes().to_vec(), p]));
        let meta = self.meta().into_iter().map(|(k, v)| MetaRec::Meta(k, v));
        indices.chain(meta).collect()
    }

    /// The whole store at this moment, to be written out afterwards (the snapshots of ryntar take it): only
    /// the capture holds the locks, the values are shared, not copied.
    pub fn dump(&self) -> Result<Dump, String> {
        let entries = self.db.capture(&mut self.db.lock_all());
        // (what an unfinished move left of the slots of other shards is not this shard's)
        Ok(Dump::new(entries, self.meta_records(), self.cluster()))
    }

    /// Replaces the whole store with the records of dumps (`restore` of a snapshot with its global state): keys,
    /// declared indices and metadata. With shards there is a dump of each, and only the keys whose slots this node
    /// has are taken. The new contents are journaled like any write. Returns the keys.
    pub fn restore(self: &Arc<Self>, paths: &[std::path::PathBuf]) -> io::Result<usize> {
        self.restore_as(paths, &Opts::default())
    }

    /// What the keys of these dumps take beyond those there are now, which go first.
    pub fn restore_needs(&self, paths: &[std::path::PathBuf]) -> io::Result<usize> {
        self.needs(paths, self.cluster().as_deref())
    }

    /// Whether these files are whole and there is memory for the keys of this shard in them; nothing is changed.
    pub fn may_restore(&self, paths: &[std::path::PathBuf]) -> io::Result<()> {
        let need = self.restore_needs(paths)?;
        refuse::fits(need).map_err(|e| io::Error::other(format!("there is no memory for these keys: {e}")))
    }

    /// [`Kv::restore_needs`]; `view`: only the keys of this shard are taken.
    fn needs(&self, paths: &[std::path::PathBuf], view: Option<&cluster::View>) -> io::Result<usize> {
        // (of a stream only so much is in memory, and the places of the rest)
        let hot = match self.cfg.dir {
            Some(_) if self.cfg.stream_memory > 0 => self.cfg.stream_memory,
            _ => usize::MAX,
        };
        let of_stream = |bytes: usize, n: usize| match bytes + n * log::ENTRY {
            all if all <= hot => all,
            _ => hot + n * log::COLD,
        };
        let mut need = need::Need::default();
        let (mut streams, mut stream) = (0usize, (Vec::new(), 0usize, 0usize));
        for path in paths {
            aof::records(path, &mut |r| {
                if foreign(view, &r) {
                    return Ok(());
                }
                if let [c, key, _, fields @ ..] = &r[..] {
                    if c == b"XADD" {
                        if stream.0 != *key {
                            streams += of_stream(stream.1, stream.2);
                            stream = (key.clone(), 0, 0);
                        }
                        stream.1 += fields.iter().map(|f| f.len() + 4).sum::<usize>();
                        stream.2 += 1;
                        return Ok(());
                    }
                }
                need.add(&r);
                Ok(())
            })?;
        }
        streams += of_stream(stream.1, stream.2);
        Ok(need.all(streams).saturating_sub(self.used_memory()))
    }

    /// `restore` with the options of its commands (a replica loads its primary's keys as a journal is read).
    pub(crate) fn restore_as(self: &Arc<Self>, paths: &[std::path::PathBuf], o: &Opts) -> io::Result<usize> {
        // (a replica has its records of the primary only, one after the other)
        let _turn = (!o.loading).then(|| self.restores.lock().unwrap_or_else(|p| p.into_inner()));
        let view = self.cluster().filter(|_| !o.loading);
        // (whole and readable, before anything is thrown away)
        let need = match self.needs(paths, view.as_deref()) {
            // (one of them is so long that it cannot be read beside the keys there are. A replica has no use for those: it
            // asked for new ones)
            Err(e) if o.loading && e.kind() == io::ErrorKind::OutOfMemory => {
                self.give_up_copy();
                self.needs(paths, view.as_deref())?
            }
            r => r?,
        };
        let mut fits = refuse::fits(need);
        if fits.is_err() && o.loading && self.used_memory() > 0 {
            // (nor beside those that are here: what they take is more than what they count for)
            self.give_up_copy();
            let need = self.needs(paths, view.as_deref())?;
            self.has_room(need);
            fits = refuse::fits(need);
        }
        fits.map_err(|e| io::Error::other(format!("there is no memory for these keys: {e}")))?;
        let _replacing = o.loading.then(|| Replacing::new(&self.replacing));
        if o.loading {
            // (while the keys are replaced this replica has no records of any history: should the primary go now, half of
            // them must not be taken for all of them)
            self.leave_history();
        }
        // (the old keys are served until here)
        let _restoring = (!o.loading).then(|| Restoring::new(self));
        let done = refuse::whole(|| refuse::accepted(|| self.replace_all(paths, o)));
        // (there may be less memory by now than it seemed. Half of the keys would pass for all of them)
        match &done {
            Err(_) if o.loading => self.give_up_copy(),
            Err(_) if self.is_half() => self.drop_half(o),
            // (nothing of the keys before has gone)
            Err(_) => {}
            Ok(_) => {}
        }
        done
    }

    /// Puts the string of a plain `SET` that is read from a file where it belongs, without a copy: it may be as large as
    /// half of the memory there is. Any other record is given back.
    fn take_string(&self, mut r: Vec<Bytes>) -> Option<Vec<Bytes>> {
        if r.len() != 3 || r[0] != b"SET" {
            return Some(r);
        }
        let v = r.pop()?;
        let mut c = Ctx::new(self, self.db.lock(std::iter::once(r[1].as_slice())), now_ms());
        c.loading = true;
        c.put(&r[1], types::Value::Str(v), 0);
        // (those who track it are told, and the indexes)
        c.finish();
        let fx = std::mem::take(&mut c.fx);
        drop(c);
        self.post(fx);
        self.stats.commands.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Waits a moment for room for `bytes` more; whether there is any.
    fn has_room(&self, bytes: usize) -> bool {
        let end = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while refuse::left() < bytes {
            if std::time::Instant::now() > end || self.stop.load(Ordering::Relaxed) {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        true
    }

    /// The part of [`Kv::restore_as`] that cannot be left half way.
    fn replace_all(self: &Arc<Self>, paths: &[std::path::PathBuf], o: &Opts) -> io::Result<usize> {
        let view = self.cluster().filter(|_| !o.loading);
        // (the old keys are gone: half of the new ones, because they do not fit, would be the worst of all. As in Redis
        // the limit holds for what comes after)
        let o = &Opts { over_limit: true, ..*o };
        let foreign = |r: &[Bytes]| foreign(view.as_deref(), r);
        if let Reply::Err(e) = self.run(&[b"FLUSHALL".to_vec()], o).reply {
            return Err(io::Error::other(format!("kv restore: {e}")));
        }
        for (n, _) in self.indices() {
            self.drop_index(&n);
        }
        for (k, _) in self.meta() {
            self.del_meta(&k);
        }
        // (whoever reads the journal of a process that ended before the last key does not take these for all)
        if !o.loading {
            self.set_meta(HALF, b"1");
        }
        let mut since = 0;
        // (written to the disk by the megabyte, not record by record)
        let last = std::cell::Cell::new(0);
        let on_disk = || match self.wait_durable(last.get()) {
            true => Ok(()),
            false => Err(io::Error::other("kv restore: the journal cannot be written")),
        };
        let mut load = |r: Vec<Bytes>| {
            // (nothing is refused in here: it is looked at from time to time whether the rest still fits)
            since += r.iter().map(|x| x.len() + 100).sum::<usize>();
            if since > 1 << 20 {
                if !self.has_room(since.min(16 << 20)) {
                    return Err(io::Error::other(
                        "kv restore: there is no memory for the rest of the keys",
                    ));
                }
                on_disk()?;
                since = 0;
            }
            match r.first().map(|c| c.as_slice()) {
                Some(b"RYNTAR.SNAPSHOT") | None => {}
                Some(_) if foreign(&r) => {}
                Some(b"RYNTAR.INDEX") if r.len() == 3 => {
                    self.declare_index(&String::from_utf8_lossy(&r[1]), &r[2]);
                }
                Some(b"RYNTAR.META") if r.len() == 3 && r[1] == HALF.as_bytes() => {}
                Some(b"RYNTAR.META") if r.len() == 3 => {
                    self.set_meta(&String::from_utf8_lossy(&r[1]), &r[2]);
                }
                Some(_) => {
                    // (internal records of streams, RYNTAR.XPEL and the like, run as when a journal is read)
                    let r = match o.loading {
                        true => match self.take_string(r) {
                            Some(r) => r,
                            None => return Ok(()),
                        },
                        false => r,
                    };
                    let out = self.run(&r, o);
                    if let Reply::Err(e) = &out.reply {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, format!("kv restore: {e}")));
                    }
                    last.set(out.seq.max(last.get()));
                }
            }
            Ok(())
        };
        for path in paths {
            aof::records(path, &mut load)?;
        }
        on_disk()?;
        if !o.loading {
            self.del_meta(HALF);
        }
        Ok(self.db.len())
    }

    /// Takes away the keys of a snapshot that were not all of it.
    fn drop_half(&self, o: &Opts) {
        // (what is run while the files are read is not written down)
        if !o.loading {
            let gone = self.run(&[b"FLUSHALL".to_vec()], &Opts { over_limit: true, ..*o });
            if !matches!(gone.reply, Reply::Err(_)) && self.wait_durable(gone.seq) {
                self.del_meta(HALF);
                return;
            }
        }
        // (the journal cannot be written, or this node is no primary any more: they go from here all the same)
        self.forget_half();
    }

    /// Takes the keys of half a snapshot away without a record of that, and with them the history they are of: no replica
    /// goes on from what is left. The files are written anew once that is possible; until then they say that they are half.
    fn forget_half(&self) {
        let o = Opts {
            loading: true,
            over_limit: true,
            ..Default::default()
        };
        // (first, as in `give_up_copy`)
        self.leave_history();
        let _ = self.run(&[b"FLUSHALL".to_vec()], &o);
        self.meta_local(HALF, None);
        if !self.repl.replica.load(Ordering::SeqCst) {
            self.repl.reset(&repl::new_id(), 0);
        }
    }

    /// Whether the keys here are half of a snapshot: the primary was restoring it when the last record came.
    fn is_half(&self) -> bool {
        self.meta.read().unwrap_or_else(|p| p.into_inner()).contains_key(HALF)
    }

    /// The keys are about to be of no history, and the files stay with the one they have: no snapshot sees one of the two
    /// without the other.
    fn leave_history(&self) {
        // (the disk first, then the keys)
        let _turn = self.aof.as_ref().map(|a| a.turn());
        let _all = self.db.lock_all();
        self.outdated();
        self.repl.reset("", 0);
    }

    /// The keys are replaced without records of that: see [`aof::Aof::outdated`].
    pub(crate) fn outdated(&self) {
        if let Some(a) = &self.aof {
            a.outdated();
        }
    }

    /// Puts the keys on disk, those of `history`, after they were replaced without records of that. A snapshot that runs
    /// already is of the state before. Ends early when `over`.
    pub(crate) fn settle_keys(self: &Arc<Self>, history: (&str, u64), over: &dyn Fn() -> bool) -> Result<(), String> {
        let Some(aof) = &self.aof else { return Ok(()) };
        aof.outdated();
        loop {
            while aof.rewriting.load(Ordering::Relaxed) && !over() {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            if over() {
                return Err("stopped before the keys were on disk".into());
            }
            match self.rewrite_as(true, Some(history)) {
                Err(e) if e.contains("already in progress") => {}
                r => break r?,
            }
        }
        // (writes are acknowledged again)
        aof.flush(true).map_err(|e| e.to_string())
    }

    /// Whether the files are the last whole copy this replica has: its keys are being replaced, or they were and are not
    /// on disk yet, and only [`Kv::settle_keys`] knows when they are whole again and of which history. (One that became
    /// the primary has what it has.)
    fn between_copies(&self) -> bool {
        self.aof.as_ref().is_some_and(|a| a.owed())
            && (self.repl.replica.load(Ordering::SeqCst) || self.replacing.load(Ordering::SeqCst))
    }

    /// Writes a snapshot; the journal starts over after it. Without `wait` it is made by a thread of its own from the
    /// start: that one waits for the disk before it has the state of the keys.
    pub fn rewrite(self: &Arc<Self>, wait: bool) -> Result<(), String> {
        self.rewrite_as(wait, None)
    }

    /// [`Kv::rewrite`] that says the keys are those of `history` (its id and the offset) instead of the one the store has
    /// now; it waits.
    fn rewrite_as(self: &Arc<Self>, wait: bool, history: Option<(&str, u64)>) -> Result<(), String> {
        let Some(aof) = self.aof.clone() else {
            return Err("ERR the journal is off (no data directory)".into());
        };
        if history.is_none() && self.between_copies() {
            return Err(BETWEEN_COPIES.into());
        }
        if aof.rewriting.swap(true, Ordering::SeqCst) {
            return Err("ERR Background append only file rewriting already in progress".into());
        }
        // (however this ends, a panic or a thread that cannot start included)
        let busy = Rewriting(aof.clone());
        if wait || history.is_some() {
            return self.snapshot(busy, history, false);
        }
        let me = self.clone();
        rdb_common::thread::Builder::new()
            .name("kv-snapshot".into())
            .spawn(move || {
                let failed = me.snapshot(busy, None, true).is_err();
                aof.last_failed.store(failed, Ordering::Relaxed);
                if failed {
                    aof.rewrite_failed.store(true, Ordering::SeqCst);
                }
            })
            .map(|_| ())
            .map_err(|e| format!("ERR the snapshot thread cannot start: {e}"))
    }

    /// The work of [`Kv::rewrite_as`]. In the `background` it is given up once the server stops: who waits for that finds
    /// the journal at rest.
    fn snapshot(&self, busy: Rewriting, history: Option<(&str, u64)>, background: bool) -> Result<(), String> {
        let r = self.snapshot_as(&busy.0, history, background);
        match &r {
            Err(_) if background && self.stop.load(Ordering::SeqCst) => {}
            Err(e) => rdb_log(&format!("kv: snapshot failed: {e}")),
            Ok(()) => {}
        }
        r
    }

    fn snapshot_as(&self, aof: &aof::Aof, history: Option<(&str, u64)>, background: bool) -> Result<(), String> {
        let failed = |e: std::io::Error| format!("ERR journal rotation failed: {e}");
        let turn = aof.turn();
        if background && self.stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        // (what the journal was given is written before the keys are locked: little is left to do then)
        let _ = aof.flush_in(&turn, false);
        let saved;
        let (old, entries, repl_rec) = {
            let mut lk = self.db.lock_all();
            // (once more: a replica may have begun to take new keys since)
            if history.is_none() && self.between_copies() {
                return Err(BETWEEN_COPIES.into());
            }
            let old = aof.rotate().map_err(failed)?;
            let known = match history {
                Some((id, off)) => vec![repl::history_record(id, off)],
                None => self.repl.history(),
            };
            saved = self.stats.dirty.load(Ordering::Relaxed);
            (old, self.db.capture(&mut lk), known)
        };
        let gen = old.settle().map_err(failed)?;
        let mut meta: Vec<MetaRec> = repl_rec.into_iter().map(MetaRec::Own).collect();
        // (these change with a record in the journal, or, when all is replaced, by who had the turn first)
        meta.extend(self.meta_records());
        drop(turn);
        let over = || background && self.stop.load(Ordering::SeqCst);
        aof.write_snapshot(gen, &entries, meta, &over)
            .map_err(|e| format!("ERR snapshot failed: {e}"))?;
        aof.whole_again(gen);
        self.stats.dirty.fetch_sub(saved, Ordering::Relaxed);
        Ok(())
    }

    /// Runs a command as a trusted internal client (the HTTP API, stream sinks): no blocking, no authentication.
    pub fn call(self: &Arc<Self>, argv: Vec<Bytes>) -> Reply {
        self.call_as(&argv, &Opts::default())
    }

    fn call_as(self: &Arc<Self>, argv: &[Bytes], o: &Opts) -> Reply {
        if argv.is_empty() {
            return Reply::err("ERR empty command");
        }
        if session::is_script_cmd(argv) {
            let r = self.script(argv, o);
            return self.durable(r.seq, r.reply);
        }
        if let Some(r) = session::admin(self, argv, false) {
            return r;
        }
        if cmd::lookup(&argv[0]).is_some_and(|s| s.flags & cmd::INTERNAL != 0) {
            return unknown_command(argv);
        }
        let out = self.run(argv, o);
        self.durable(out.seq, out.reply)
    }
}

impl Kv {
    /// [`Kv::call`] in a cluster with shards: a command whose keys belong to another shard goes to its primary, what
    /// loads or deletes scripts and functions to every shard. Writes here wait for replicas, as those of a client.
    pub fn call_routed(self: &Arc<Self>, argv: Vec<Bytes>) -> Reply {
        self.call_where(argv, true)
    }

    /// [`Kv::call`] for a key this node must have the slot of: an error when another shard has it.
    pub fn call_here(self: &Arc<Self>, argv: Vec<Bytes>) -> Reply {
        self.call_where(argv, false)
    }

    /// [`Kv::call_here`] of a command that reads entries (`XREADGROUP`): as many as fit in about `bytes`, one at least.
    pub fn call_part(self: &Arc<Self>, argv: Vec<Bytes>, bytes: usize) -> Reply {
        cmd::smaller(bytes, || self.call_where(argv, false))
    }

    /// While the slot of the keys moves this waits as a proxy does, for the caller knows nothing of slots: the shards say
    /// TRYAGAIN for a moment, and MOVED when they know more than this node.
    fn call_where(self: &Arc<Self>, argv: Vec<Bytes>, forward: bool) -> Reply {
        for _ in 1..if forward { 100 } else { 1 } {
            let r = self.call_once(&argv, forward);
            // (nothing ran. What a script says is marked)
            let again = matches!(&r, Reply::Err(e) if e.starts_with("TRYAGAIN") || e.starts_with("MOVED "));
            if !again || time_is_up() || self.stop.load(Ordering::Relaxed) {
                return session::unmarked(r);
            }
            std::thread::sleep(std::time::Duration::from_millis(30));
        }
        session::unmarked(self.call_once(&argv, forward))
    }

    fn call_once(self: &Arc<Self>, argv: &Vec<Bytes>, forward: bool) -> Reply {
        use cluster::Route;
        // (before the view: a write is refused when the slots changed since)
        let slots_now = self.slots_gen.load(Ordering::Acquire);
        let mut o = Opts {
            marks: true,
            ..Default::default()
        };
        let there = |a: &str| {
            // (nothing waits here for a key to be written; in a transaction no command does)
            let waits = argv
                .first()
                .and_then(|n| cmd::lookup(n))
                .is_some_and(|s| s.flags & cmd::BLOCKING != 0);
            let alone;
            let cmds = match waits {
                true => {
                    alone = [vec![b"MULTI".to_vec()], argv.clone(), vec![b"EXEC".to_vec()]];
                    &alone[..]
                }
                false => std::slice::from_ref(argv),
            };
            let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
            let gone = || time_is_up() || std::time::Instant::now() > until;
            // (what it changes there is changed whatever becomes of its reply here)
            let writes = argv.first().is_none_or(|n| cmd::lookup(n).is_none_or(|s| s.write()));
            if writes {
                refuse::commit();
            }
            let sent = refuse::run(
                || match proxy::Upstreams::default().call_for(self, a, false, cmds, &gone) {
                    Ok(r) => {
                        let last = r.last().and_then(|r| proxy::reply(r));
                        match last {
                            Some(Reply::Array(mut v)) if waits && v.len() == 1 => v.pop(),
                            // (it was not queued: that error says why)
                            Some(Reply::Err(_)) if waits => r.get(1).and_then(|r| proxy::reply(r)),
                            r => r,
                        }
                        .unwrap_or_else(|| Reply::err("ERR a bad reply of another shard"))
                    }
                    Err(e) => Reply::err(format!("CLUSTERDOWN the primary {a} cannot be reached: {e}")),
                },
            );
            match sent {
                Ok(r) => r,
                Err(Reply::Err(e)) if writes => Reply::Err(format!(
                    "{e} (the command was sent to its shard and may have been run: only its reply is lost)"
                )),
                Err(e) => e,
            }
        };
        if let (Some(v), Some(first)) = (self.cluster(), argv.first()) {
            o.slots = Some(slots_now);
            let name = cmd::word(first);
            let sub = argv.get(1).map(|x| cmd::word(x)).unwrap_or_default();
            let everywhere = match name.as_str() {
                "script" => matches!(sub.as_str(), "load" | "flush"),
                "function" => matches!(sub.as_str(), "load" | "delete" | "flush" | "restore"),
                _ => false,
            };
            if forward && matches!(name.as_str(), "script" | "function") && sub == "kill" {
                // (any shard may be the one that runs the script)
                let me = v.mine().and_then(|s| s.primary.as_ref()).filter(|p| p.id == v.me);
                let me = me.map(|p| p.addr());
                let mut last: Option<Reply> = None;
                for a in proxy::primaries(&v) {
                    let r = if me.as_ref() == Some(&a) {
                        self.call_as(argv, &o)
                    } else {
                        there(&a)
                    };
                    match &r {
                        Reply::Err(e) if e.starts_with("NOTBUSY") && last.is_some() => {}
                        Reply::Err(_) => last = Some(r),
                        _ => return r,
                    }
                }
                return last.unwrap_or_else(|| Reply::err("CLUSTERDOWN no shard has a primary"));
            }
            if everywhere && forward {
                if !proxy::whole(&v) {
                    return Reply::err(proxy::NOT_WHOLE);
                }
                let me = v.mine().and_then(|s| s.primary.as_ref()).filter(|p| p.id == v.me);
                let me = me.map(|p| p.addr());
                let mut first = None;
                for a in proxy::primaries(&v) {
                    let r = if me.as_ref() == Some(&a) {
                        self.call_taken(argv, &o)
                    } else {
                        there(&a)
                    };
                    if r.is_err() {
                        return r;
                    }
                    first.get_or_insert(r);
                }
                return first.unwrap_or_else(|| Reply::err("CLUSTERDOWN no shard has a primary"));
            }
            // (these read all the keys, or change them: those of every shard, as on the Redis port of a proxy)
            if forward && matches!(name.as_str(), "flushall" | "flushdb" | "dbsize" | "keys") {
                let me = v.mine().and_then(|s| s.primary.as_ref()).filter(|p| p.id == v.me);
                let me = me.map(|p| p.addr());
                let (mut told, mut n, mut left): (Option<Reply>, i64, _) = (None, 0, cmd::max_reply());
                if !proxy::whole(&v) {
                    return Reply::err(proxy::NOT_WHOLE);
                }
                for a in proxy::primaries(&v) {
                    let r = match me.as_ref() == Some(&a) {
                        true => self.call_taken(argv, &o),
                        false => there(&a),
                    };
                    left = match left.checked_sub(r.mem()) {
                        Some(l) => l,
                        None => return cmd::too_large(),
                    };
                    told = Some(match (told, r) {
                        (_, Reply::Err(e)) => return Reply::Err(e),
                        (_, Reply::Int(i)) => {
                            n += i;
                            Reply::Int(n)
                        }
                        (Some(Reply::Array(mut all)), Reply::Array(more)) => {
                            all.extend(more);
                            Reply::Array(all)
                        }
                        (_, r) => r,
                    });
                }
                return told.unwrap_or_else(|| Reply::err("CLUSTERDOWN no shard has a primary"));
            }
            if forward && (matches!(name.as_str(), "scan" | "randomkey") || name.starts_with("ft.")) {
                return Reply::err(format!(
                    "ERR '{name}' is not served over HTTP where kv has shards: use a Redis Cluster client, or a node of a shard"
                ));
            }
            let write = match cmd::lookup(first) {
                Some(spec) => spec.write(),
                None => session::is_script_cmd(argv) && !name.ends_with("_ro"),
            };
            let slots: Vec<u16> = session::key_places(argv)
                .into_iter()
                .filter_map(|i| argv.get(i))
                .map(|k| cluster::slot(k))
                .collect();
            // (what no key gives a shard goes where scripts are loaded: to a primary)
            let of_scripts = matches!(name.as_str(), "script" | "function") || session::is_script_cmd(argv);
            if slots.is_empty() && forward && of_scripts && !v.am_primary() {
                return match proxy::primaries(&v).first() {
                    Some(a) => there(a),
                    None => Reply::err("CLUSTERDOWN no shard has a primary"),
                };
            }
            if !slots.is_empty() {
                match v.route(&slots, write, false) {
                    Route::Here if write && slots.iter().any(|&s| self.slot_moving(s)) => return moved_since(),
                    Route::Here => {}
                    Route::Moved(_, a) if forward => return there(&a),
                    Route::Moved(s, a) => return Reply::err(format!("MOVED {s} {a}")),
                    Route::Cross => return Reply::err("CROSSSLOT Keys in request don't hash to the same slot"),
                    Route::Down => return Reply::err("CLUSTERDOWN Hash slot not served"),
                }
            }
        }
        self.call_taken(argv, &o)
    }

    /// Runs it here and waits until the replicas asked for have what it wrote.
    fn call_taken(self: &Arc<Self>, argv: &[Bytes], o: &Opts) -> Reply {
        let _ = repl::Repl::take_fed();
        let r = self.call_as(argv, o);
        let fed = repl::Repl::take_fed();
        if fed > 0 && !self.taken(fed) {
            return Reply::err("NOREPLICAS the write reached no replica in time: it may be lost");
        }
        r
    }

    /// Waits until as many replicas as are asked for, of those there are, have the writes up to `fed`. Without any the
    /// cluster has to know first that this node is alone with them ([`Self::alone`]).
    pub(crate) fn taken(&self, fed: u64) -> bool {
        if self.cfg.min_replicas == 0 {
            return true;
        }
        let end = std::time::Instant::now() + self.cfg.replica_timeout;
        loop {
            let left = end.saturating_duration_since(std::time::Instant::now());
            match self.repl.wait_for_those(fed, self.cfg.min_replicas, left) {
                repl::Took::Yes => return true,
                repl::Took::Late => return false,
                // (also one that was waited for and went, as when it gets a shard of its own)
                repl::Took::Nobody => {}
            }
            if self.alone.load(Ordering::SeqCst) {
                return true;
            }
            if left.is_zero() {
                return false;
            }
            // (or until one comes)
            self.repl
                .wait(fed, 1, Some(left.min(std::time::Duration::from_millis(10))));
        }
    }

    pub fn is_leaving(&self) -> bool {
        self.leaving.load(Ordering::SeqCst)
    }

    /// The slots this node's shard has, as this node knows it; None: no shards.
    pub fn slots_here(&self) -> Option<Vec<bool>> {
        let v = self.cluster()?;
        let mine = v.mine();
        Some((0..cluster::SLOTS).map(|s| mine.is_some_and(|m| m.owns(s))).collect())
    }

    /// Whether this node holds the slot of `key` (always, without shards).
    pub fn holds(&self, key: &[u8]) -> bool {
        self.cluster()
            .is_none_or(|v| matches!(v.route(&[cluster::slot(key)], true, false), cluster::Route::Here))
    }

    /// Another number whenever slots went to another shard, or began to move.
    pub fn slots_version(&self) -> u64 {
        self.slots_gen.load(Ordering::Acquire)
    }

    /// Which shard has `key`. A slot that is being copied here is still elsewhere: its keys wait for the move to end.
    pub fn place(&self, key: &[u8]) -> Place {
        let Some(v) = self.cluster() else { return Place::Here };
        match v.route(&[cluster::slot(key)], true, false) {
            cluster::Route::Here => Place::Here,
            cluster::Route::Moved(..) => {
                let comes = now_ms().saturating_sub(self.import_at.load(Ordering::Relaxed)) < 600_000;
                let there = || {
                    let h = self.db.hash(key);
                    self.db.shard(Db::shard_of(h)).get(h, key).is_some()
                };
                if comes && there() {
                    Place::Unknown
                } else {
                    Place::Elsewhere
                }
            }
            _ => Place::Unknown,
        }
    }
}

/// Where a key is ([`Kv::place`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    Here,
    Elsewhere,
    /// The slot is on its way here, or this node does not know now.
    Unknown,
}

/// A capture of the whole store ([`Kv::dump`]).
pub struct Dump {
    entries: db::Capture,
    meta: Vec<MetaRec>,
    /// Only the keys of the slots this node has in there; None: all.
    view: Option<Arc<cluster::View>>,
    written: std::sync::atomic::AtomicUsize,
}

/// A record of what the store knows besides the keys.
pub(crate) enum MetaRec {
    Own(Vec<Bytes>),
    /// A name and its value, the one of the store: the texts of all libraries together may be a large part of the memory
    /// there is, and nothing refuses the threads that write them out.
    Meta(String, Arc<[u8]>),
}

impl MetaRec {
    /// Writes it as a command, from where it is.
    pub(crate) fn write(&self, w: &mut dyn io::Write) -> io::Result<()> {
        match self {
            MetaRec::Own(r) => resp::write_cmd(w, r),
            MetaRec::Meta(k, v) => {
                let parts = [b"RYNTAR.META", k.as_bytes(), v].map(resp::Part::Bytes);
                resp::write_parts(w, &parts)
            }
        }
    }
}

impl Kv {
    /// PUBLISH of a client here: to the subscribers here, and in a cluster to the other nodes.
    pub fn publish(&self, ch: &[u8], msg: &[u8]) -> Result<i64, Reply> {
        self.not_of_sentinel(ch)?;
        // (it is made for the other nodes before anyone gets it: all do, or none)
        refuse::run(|| {
            let on = self.cluster_on.load(Ordering::Relaxed);
            let others = on.then(|| cluster::fanout::message(ch, msg));
            let n = self.ps.publish(ch, msg)?;
            if let Some(m) = others {
                cluster::fanout::push(self, m);
            }
            Ok(n)
        })?
    }

    /// A node that answers as a Sentinel tells its clients itself where the primary went: such a message of a client would
    /// send them elsewhere.
    pub(crate) fn not_of_sentinel(&self, ch: &[u8]) -> Result<(), Reply> {
        match self.sentinel_on.load(Ordering::Acquire) && ch == b"+switch-master" {
            true => Err(Reply::err("ERR only the server itself publishes on this channel")),
            false => Ok(()),
        }
    }

    /// The keys of database 0 in the hash slots `from..=to`.
    pub fn keys_in_slots(&self, part: usize, from: u16, to: u16) -> Vec<Bytes> {
        let now = now_ms();
        self.db
            .shard(part)
            .all()
            .filter(|e| !e.expired(now) && (from..=to).contains(&cluster::slot(&e.key)))
            .map(|e| e.key.clone())
            .collect()
    }

    /// How many keys of database 0 are in hash slot `s`.
    pub fn count_in_slot(&self, s: u16) -> usize {
        self.db.count_in_slot(s)
    }

    /// Up to `max` keys of database 0 in hash slot `s`.
    /// `held`: every shard is locked already.
    pub(crate) fn keys_in_slot(&self, s: u16, max: usize, mut held: Option<&mut db::Locked>) -> Vec<Bytes> {
        let now = now_ms();
        // (it ends with the last key there is: an empty slot costs nothing)
        let mut left = match held.as_deref_mut() {
            Some(lk) => self.db.count_in_slot_held(s, lk),
            None => self.count_in_slot(s),
        };
        let mut out = Vec::new();
        self.db.each(held, |sh| {
            if left == 0 || out.len() >= max {
                return;
            }
            for e in sh.all() {
                if dbs::of(&e.key) == 0 && cluster::slot(&e.key) == s {
                    left = left.saturating_sub(1);
                    if !e.expired(now) {
                        out.push(e.key.clone());
                    }
                }
                if left == 0 || out.len() >= max {
                    return;
                }
            }
        });
        out
    }
}

/// Whether a record of a dump is of keys that another shard has.
fn foreign(view: Option<&cluster::View>, r: &[Bytes]) -> bool {
    let (Some(v), Some(spec)) = (view, r.first().and_then(|c| cmd::lookup(c))) else {
        return false;
    };
    spec.keys(r)
        .map(|i| cluster::slot(&r[i]))
        .any(|s| !matches!(v.route(&[s], true, false), cluster::Route::Here))
}

impl Dump {
    pub(crate) fn new(entries: db::Capture, meta: Vec<MetaRec>, view: Option<Arc<cluster::View>>) -> Dump {
        Dump {
            entries,
            meta,
            view,
            written: Default::default(),
        }
    }

    /// The keys that [`Dump::write_to`] wrote.
    pub fn keys(&self) -> usize {
        self.written.load(Ordering::Relaxed)
    }

    /// Writes the dump as RESP records, those a snapshot of the journal holds; returns the bytes written. This can be
    /// done once: what is written is given up.
    /// Keys that expired since the capture are written with their expiry and go when they are read back.
    pub fn write_to(&self, w: &mut dyn Write) -> io::Result<u64> {
        struct Counted<'a>(&'a mut dyn Write, u64);
        impl Write for Counted<'_> {
            fn write(&mut self, b: &[u8]) -> io::Result<usize> {
                let n = self.0.write(b)?;
                self.1 += n as u64;
                Ok(n)
            }
            fn flush(&mut self) -> io::Result<()> {
                self.0.flush()
            }
        }
        let mut n = Counted(w, 0);
        let mut out = io::BufWriter::with_capacity(1 << 16, &mut n);
        for r in &self.meta {
            r.write(&mut out)?;
        }
        let mine = self.view.as_ref().and_then(|v| v.mine());
        for i in 0..db::Capture::PARTS {
            for e in self.entries.part(i).map_err(io::Error::other)?.iter() {
                if mine.is_none_or(|m| m.owns(cluster::slot(&e.key))) {
                    aof::write_entry(&mut out, e)?;
                    self.written.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        out.flush()?;
        drop(out);
        Ok(n.1)
    }
}

/// The answer to a write while too many hashes that are gone wait to leave their indexes.
fn behind() -> Reply {
    Reply::err("OOM command not allowed: too many deleted hashes still have to leave their indexes, try again later.")
}

pub fn oom() -> Reply {
    Reply::err("OOM command not allowed when used memory > 'maxmemory'.")
}

fn rdb_log(s: &str) {
    log_at(rdb_common::log::Level::Warn, s);
}

/// (the log of the server takes it: in its format, and nothing here ends because nobody reads it)
fn log_at(l: rdb_common::log::Level, s: &str) {
    rdb_common::log!(rdb_common::log::Module::Core, l, s);
}

/// Runs a command that the primary took. No limit applies to it, but there may be no memory for it here: then it is
/// refused as a whole like that of a client. The keys are those of the primary no longer then, and
/// [`Kv::give_up_copy`] is for whoever finds [`repl::Repl::no_room`].
fn fed(c: &mut Ctx, spec: &Spec, argv: &[Bytes]) -> Reply {
    let kv = c.kv;
    in_a_moment(|| {
        (c.would_block, c.retry_as) = (false, None);
        // (what it takes after its first change has to be there before)
        c.begin(spec.write(), argv);
        (spec.f)(c, argv)
    })
    .unwrap_or_else(|e| {
        kv.repl.no_room.store(true, Ordering::Relaxed);
        e
    })
}

/// Whether the records of the primary that were applied can be written down: they are copied into the journal, at most
/// [`aof::AT_ONCE`] of them in one piece, and for the replicas of this one, and nothing refuses that. (There was room for
/// that before they were applied: only what others took meanwhile can be in the way.)
fn may_note(kv: &Kv, recs: &[Vec<Bytes>]) -> bool {
    if !kv.repl.no_room.load(Ordering::Relaxed) && in_a_moment(|| refuse::room(takes(recs))).is_err() {
        kv.repl.no_room.store(true, Ordering::Relaxed);
    }
    !kv.repl.no_room.load(Ordering::Relaxed)
}

/// What a replica needs to write `recs` down and to pass them on, and to take in the search indexes they declare.
fn takes(recs: &[Vec<Bytes>]) -> usize {
    let bytes = recs.iter().flatten().map(|a| a.len() + 32).sum::<usize>();
    let made: usize = recs.iter().map(|r| declares(r)).sum();
    bytes + bytes.min(aof::AT_ONCE) + made
}

/// About what is made of the record of a search index: of each of its words (a stop word may have two bytes) a value of
/// its JSON, an argument that is kept, and an entry in a set.
fn declares(r: &[Bytes]) -> usize {
    let [name, key, v] = r else { return 0 };
    if !name.eq_ignore_ascii_case(b"RYNTAR.META") || !key.starts_with(cmd::search::META_PREFIX.as_bytes()) {
        return 0;
    }
    3 * v.len() + v.iter().filter(|b| **b == b',').count() * 160
}

/// [`refuse::run`] for what a replica has to do: it waits a moment for memory first.
fn in_a_moment<T>(mut f: impl FnMut() -> T) -> Result<T, Reply> {
    let end = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        match refuse::run(&mut f) {
            Err(_) if std::time::Instant::now() < end => std::thread::sleep(std::time::Duration::from_millis(50)),
            r => return r,
        }
    }
}

/// Runs `spec` in a context that holds its keys, and leaves the journal records in `c.fx.journal`.
fn apply(c: &mut Ctx, spec: &Spec, argv: &[Bytes]) -> Reply {
    c.custom_journal = false;
    c.would_block = false;
    let before = c.fx.journal.len();
    // (what a command before left behind says nothing about this one)
    json::too_many();
    log::read_failed();
    json::limit_paths(if c.loading { usize::MAX } else { cmd::max_reply() });
    num::reads_records(c.loading);
    c.counts = !spec.write() || spec.flags & cmd::READS != 0;
    let mut r = if c.fed {
        fed(c, spec, argv)
    } else if c.loading {
        // (it was accepted)
        (spec.f)(c, argv)
    } else {
        let r = refuse::run(|| {
            c.begin(spec.write(), argv);
            (spec.f)(c, argv)
        });
        r.unwrap_or_else(|e| {
            (c.would_block, c.retry_as) = (false, None);
            e
        })
    };
    // (what it changed is told to everyone who has to know: the journal, the replicas, the indexes)
    // Who calls this goes on so until the locks are given back; what another command does in between is its own.
    let _firm = rdb_common::sync::Firm::new();
    // (one that writes looks at it before it changes anything, see `cmd::json::places`: what was changed is no error)
    if spec.name.starts_with("json.") && json::too_many() && !spec.write() {
        r = json::too_many_error();
    }
    // (what it gave a consumer is pending there, and comes again. What was changed is written down as ever)
    let unread = log::read_failed() && !c.loading && !c.fed;
    let dirty = c.dirty();
    c.finish();
    // (what is loaded, or came from the primary, is written down as it came, if at all)
    if spec.write() && !r.is_err() && !c.custom_journal && dirty && !c.loading {
        c.fx.journal.push(argv.to_vec());
    }
    if r.is_err() && c.custom_journal {
        // (a command that failed recorded nothing it would apply; side records of expiry stay)
        let _ = before;
    }
    if unread {
        return Reply::err("ERR an entry of the stream cannot be read from its file");
    }
    r
}

/// A running server: the listener and its threads.
pub struct Server {
    pub kv: Arc<Kv>,
    pub addr: SocketAddr,
    threads: Vec<JoinHandle<()>>,
}

impl Server {
    /// Opens the store and starts serving on `cfg.addr`.
    pub fn start(cfg: Config) -> io::Result<Server> {
        let kv = Kv::open(cfg)?;
        Server::serve(kv)
    }

    pub fn serve(kv: Arc<Kv>) -> io::Result<Server> {
        let listener = TcpListener::bind(&kv.cfg.addr)?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        kv.port.store(addr.port() as u32, Ordering::Relaxed);
        let mut threads = Vec::new();
        if let Some(a) = kv.aof.clone() {
            let stop = kv.stop.clone();
            threads.push(
                rdb_common::thread::Builder::new()
                    .name("kv-journal".into())
                    .spawn(move || a.writer(stop))?,
            );
        }
        let k = kv.clone();
        threads.push(
            rdb_common::thread::Builder::new()
                .name("kv-cron".into())
                .stack_size(STACK)
                .spawn(move || cron(k))?,
        );
        let k = kv.clone();
        threads.push(
            rdb_common::thread::Builder::new()
                .name("kv-accept".into())
                .spawn(move || session::accept(k, listener))?,
        );
        Ok(Server { kv, addr, threads })
    }

    /// Stops accepting, writes the journal out and waits for the threads, and for a snapshot: the directory is at rest then.
    pub fn stop(self) {
        self.kv.stop.store(true, Ordering::Relaxed);
        self.kv.blk.wake_all();
        for t in self.threads {
            let _ = t.join();
        }
        if let Some(a) = &self.kv.aof {
            if let Err(e) = a.close() {
                rdb_log(&format!("kv: journal flush on stop failed: {e}"));
            }
            while a.rewriting.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        self.kv.release();
    }
}

/// Background work: expiry, automatic snapshots, memory accounting.
fn cron(kv: Arc<Kv>) {
    let mut tick = 0u64;
    // (after a snapshot that could not begin; each try looks at every key)
    let mut later = 0u64;
    // (longer each time: every try begins a journal and copies the table of the keys)
    let mut pause = 100u64;
    while !kv.stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
        tick += 1;
        kv.db.follow_clock();
        kv.sweep();
        if tick.is_multiple_of(100) && (kv.ft_on.load(Ordering::Acquire) || kv.ft_mem.load(Ordering::Relaxed) != 0) {
            cmd::search::tidy(&kv);
        }
        if tick.is_multiple_of(50) {
            kv.db.recount();
        }
        if let Some(a) = &kv.aof {
            if a.rewrite_failed.swap(false, Ordering::SeqCst) {
                later = tick + if a.lost() { 100 } else { pause };
                pause = (pause * 2).min(6000);
            }
            if tick < later || a.rewriting.load(Ordering::SeqCst) || kv.between_copies() {
                continue;
            }
            // (what a failed sync lost of the journal is on disk again with a snapshot of all keys. A replica that became
            // the primary before its keys were there takes writes once they are)
            let lost = a.lost() && (tick.is_multiple_of(50) || a.owed());
            let size = a.journal_size();
            let min = kv.cfg.rewrite_min;
            let long = min > 0 && size >= min && size >= 2 * a.snapshot_size.load(Ordering::Relaxed);
            if !long && !lost {
                pause = 100;
            }
            // (only begun here: expired keys do not wait for the disk)
            if lost || long {
                if let Err(e) = kv.rewrite(false) {
                    rdb_log(&format!("kv: automatic snapshot: {e}"));
                    later = tick + 100;
                }
            }
        }
    }
}

thread_local! {
    static UNTIL: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) };
}

/// Runs `f`: the scripts and `WAIT`s it calls on this thread end at `end`. (A script is stopped where it is: what it
/// has written stays, as after an error in it.)
pub fn until<T>(end: std::time::Instant, f: impl FnOnce() -> T) -> T {
    struct Back(Option<std::time::Instant>);
    impl Drop for Back {
        fn drop(&mut self) {
            UNTIL.with(|u| u.set(self.0));
        }
    }
    let _back = Back(UNTIL.with(|u| u.replace(Some(end))));
    f()
}

/// The end [`until`] set for this thread.
pub(crate) fn call_end() -> Option<std::time::Instant> {
    UNTIL.with(|u| u.get())
}

/// Whether the time [`until`] gave is over.
pub(crate) fn time_is_up() -> bool {
    call_end().is_some_and(|t| std::time::Instant::now() >= t)
}
