//! `POST /_snapshot/{repo}/_analyze`: whether the storage of a repository does what snapshots need of it. Objects of many
//! sizes are written under a path of their own, by all nodes, and read on all of them, whole and in part, also while they
//! are being written; some are written again with other contents, and some writes are broken off. Beside it run the
//! operations the locks of a repository are made of: an object that is created only if it is not there, by one of many
//! that try at the same time ([`ObjectStore::put_if_absent`]). At the end all of it is listed and deleted, whatever
//! happened.
//!
//! The contents follow from a seed and the place in the object, so each byte read is compared with what it must be, on
//! any node, and nothing is kept in memory.
use super::integrity::{human_time, no_body, size_of, time_text, whole, Ended, Watch};
use super::*;
use rdb_common::mem::Pool;
use serde::{Deserialize, Serialize};

pub(crate) const ACTION: &str = "cluster:admin/repository/analyze";
/// Where a node asks another one for an operation of an analysis.
const PATH: &str = "/_internal/snapshot/analyze";
/// The first form of a node (see `cluster::NodeInfo::form`) that knows [`PATH`].
const FORM: u64 = 6;
/// Objects worked on at the same time, whatever `concurrency` is.
const AT_ONCE: usize = 16;
/// Nodes that read one object at the same time.
const READERS: usize = 4;
/// Most operations on a register: each leaves an object until the end.
const MOST_CLAIMS: i32 = 100_000;
/// A read or a write holds so much beside the buffers of the store.
const BUFFER: usize = 64 << 10;
/// The largest object that is created only if it is not there: it is sent from memory.
const SMALL: u64 = 1 << 20;
const MORE: &str =
    "https://www.elastic.co/docs/api/doc/elasticsearch/v9/operation/operation-snapshot-repository-analyze?version=9.5";

// ------------------------------------------------------------------ parameters

struct Params {
    blobs: i32,
    concurrency: i32,
    registers: i32,
    readers: i32,
    early: i32,
    rare: f64,
    seed: i64,
    max_blob: u64,
    max_total: u64,
    timeout: Option<Duration>,
    detailed: bool,
    aborts: bool,
    protection: bool,
    human: bool,
}

impl Params {
    fn read(req: &Request) -> EsResult<Params> {
        no_body(req)?;
        let wrong = |name: &str, must: &str, was: &dyn std::fmt::Display| {
            EsError::illegal(format!("{name} must be {must}, but was [{was}]"))
        };
        let count = |name: &str, called: &str, unless: i32, least: i32| {
            let n = whole::<i32>(req, name, "int", unless)?;
            if n < least {
                return Err(wrong(called, if least == 0 { ">=0" } else { ">0" }, &n));
            }
            Ok(n)
        };
        let blobs = count("blob_count", "blobCount", 100, 1)?;
        if blobs > 100_000 {
            return Err(wrong("blobCount", "<= 100000", &blobs));
        }
        let concurrency = count("concurrency", "concurrency", 10, 1)?;
        let registers = count("register_operation_count", "registerOperationCount", 10, 1)?;
        let readers = count("read_node_count", "readNodeCount", 10, 1)?;
        let early = count("early_read_node_count", "earlyReadNodeCount", 2, 0)?;
        let seed = whole::<i64>(req, "seed", "long", 0)?;
        let rare = whole::<f64>(req, "rare_action_probability", "double", 0.02)?;
        if rare < 0.0 || rare > 1.0 {
            return Err(wrong("rareActionProbability", "between 0 and 1", &double(rare)));
        }
        let bytes = |name: &str, called: &str, unless: i64| {
            let n = size_of(req, name, unless)?;
            if n <= 0 {
                return Err(wrong(called, ">0", &format!("{n}b")));
            }
            Ok(n as u64)
        };
        let max_blob = bytes("max_blob_size", "maxBlobSize", 10 << 20)?;
        let max_total = bytes("max_total_data_size", "maxTotalDataSize", 1 << 30)?;
        crate::api::only_parameters(
            req,
            &[
                "blob_count",
                "concurrency",
                "register_operation_count",
                "read_node_count",
                "early_read_node_count",
                "seed",
                "rare_action_probability",
                "max_blob_size",
                "max_total_data_size",
                "timeout",
                "detailed",
                "rarely_abort_writes",
                "check_overwrite_protection",
            ],
        )?;
        let timeout = match req.param("timeout") {
            Some(t) => util::time_value("timeout", t)?,
            None => Some(Duration::from_secs(30)),
        };
        let p = Params {
            blobs,
            concurrency,
            registers,
            readers,
            early,
            rare,
            seed: if seed == 0 {
                util::now_ms() as i64 & 0x7fff_ffff
            } else {
                seed
            },
            max_blob,
            max_total,
            timeout,
            detailed: crate::api::strict_flag(req, "detailed", false)?,
            aborts: crate::api::strict_flag(req, "rarely_abort_writes", true)?,
            protection: crate::api::strict_flag(req, "check_overwrite_protection", true)?,
            human: crate::api::strict_flag(req, "human", true)?,
        };
        let least = (p.blobs as u64 - 1).saturating_add(max_blob);
        if max_total < least {
            return Err(EsError::illegal(format!(
                "cannot satisfy max total bytes [{max_total}B/{}]: must write at least one byte per blob and at least one \
                 max-sized blob which is [{}B] in total",
                human_bytes(max_total),
                least as i64 // (so there)
            )));
        }
        if registers > MOST_CLAIMS {
            return Err(EsError::unsupported(format!(
                "[register_operation_count] of more than {MOST_CLAIMS}"
            )));
        }
        Ok(p)
    }

    fn time(&self) -> String {
        self.timeout.map_or("-1".into(), |t| time_text(t.as_nanos() as u64, 10))
    }

    fn describe(&self, rname: &str) -> String {
        format!(
            "analysis [repository={rname}, blobCount={}, concurrency={}, readNodeCount={}, earlyReadNodeCount={}, seed={}, \
             rareActionProbability={}, timeout={}, maxBlobSize={}, maxTotalDataSize={}, detailed={}, \
             abortWritePermitted={}, checkOverwriteProtection={}]",
            self.blobs,
            self.concurrency,
            self.readers,
            self.early,
            self.seed,
            double(self.rare),
            self.time(),
            human_bytes(self.max_blob),
            human_bytes(self.max_total),
            self.detailed,
            self.aborts,
            self.protection
        )
    }

    /// The size of each object: one of the largest, and the powers of two below it as evenly as the total allows.
    fn sizes(&self, rng: &mut Random) -> Vec<u64> {
        let mut kinds: Vec<u64> = (0..63).map(|n| 1 << n).take_while(|s| *s < self.max_blob).collect();
        kinds.push(self.max_blob);
        let mut out = vec![self.max_blob];
        let mut room = self.max_total - self.max_blob;
        for left in (1..self.blobs as u64).rev() {
            // (a byte at least for each of the others)
            let most = (room - (left - 1)).min((room / left).saturating_mul(8)).max(1);
            let fit = kinds.partition_point(|s| *s <= most);
            let size = kinds[rng.below(fit as u64) as usize];
            room -= size;
            out.push(size);
        }
        for i in (1..out.len()).rev() {
            out.swap(i, rng.below(i as u64 + 1) as usize);
        }
        out
    }
}

/// A number as Java prints it, as far as a probability goes.
fn double(n: f64) -> String {
    match n.is_infinite() {
        true => format!("{}Infinity", if n < 0.0 { "-" } else { "" }),
        false => format!("{n:?}"),
    }
}

/// Numbers that follow from a seed.
struct Random(u64);

fn mix(n: u64) -> u64 {
    let n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    n ^ (n >> 31)
}

const STEP: u64 = 0x9e37_79b9_7f4a_7c15;

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(STEP);
        mix(self.0)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn happens(&mut self, p: f64) -> bool {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64 <= p && p > 0.0
    }
    /// So many of `n` nodes, each once.
    fn some(&mut self, n: usize, most: usize) -> Vec<usize> {
        let mut all: Vec<usize> = (0..n).collect();
        for i in 0..most.min(n) {
            all.swap(i, i + self.below((n - i) as u64) as usize);
        }
        all.truncate(most);
        all
    }
}

// ------------------------------------------------------------------ contents

/// The bytes of the object with this seed, from `at` on.
fn fill(seed: u64, at: u64, buf: &mut [u8]) {
    let mut done = 0;
    while done < buf.len() {
        let here = at + done as u64;
        let word = mix(seed ^ (here / 8).wrapping_mul(STEP)).to_le_bytes();
        let from = (here % 8) as usize;
        let n = (8 - from).min(buf.len() - done);
        buf[done..done + n].copy_from_slice(&word[from..from + n]);
        done += n;
    }
}

/// An object as it is sent to the store.
struct Content<'a> {
    seed: u64,
    at: u64,
    len: u64,
    /// where the write is broken off
    breaks: Option<u64>,
    limiter: &'a Limiter,
    over: &'a (dyn Fn() -> bool + Sync),
    throttled: u64,
}

impl Read for Content<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if (self.over)() {
            return Err(std::io::Error::other("aborted"));
        }
        if self.breaks.is_some_and(|b| self.at >= b) {
            return Err(std::io::Error::other("the write is broken off on purpose"));
        }
        let end = self.breaks.unwrap_or(self.len);
        let n = ((end - self.at).min(buf.len() as u64) as usize).min(self.limiter.chunk());
        self.throttled += wait(self.limiter, n, self.over);
        fill(self.seed, self.at, &mut buf[..n]);
        self.at += n as u64;
        Ok(n)
    }
}

/// Waits for the limit; for how long.
fn wait(limiter: &Limiter, n: usize, over: &(dyn Fn() -> bool + Sync)) -> u64 {
    let t = Instant::now();
    limiter.take(n, &|| over());
    let took = t.elapsed();
    if took < Duration::from_millis(1) {
        0
    } else {
        took.as_nanos() as u64
    }
}

// ------------------------------------------------------------------ one operation, on any node

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
enum What {
    /// writes the object; `breaks`: only so much of it, then the write is broken off
    Write { breaks: Option<u64> },
    /// creates the object if it is not there
    Create,
    /// reads the bytes `from..to` of it
    Read { from: u64, to: u64 },
    /// creates the objects `name`/0, `name`/1, … of `size` that are not there
    Claim,
    /// ends the operations under this path
    Stop,
}

/// What a node is asked for (as JSON).
#[derive(Serialize, Deserialize, Clone, Debug)]
struct Op {
    path: String,
    name: String,
    seed: u64,
    size: u64,
    what: What,
}

#[derive(Serialize, Deserialize, Default, Debug)]
struct Did {
    /// the object was there
    #[serde(default)]
    found: bool,
    /// so many objects were created
    #[serde(default)]
    made: u64,
    #[serde(default)]
    first: u64,
    #[serde(default)]
    elapsed: u64,
    #[serde(default)]
    throttled: u64,
    /// what was read is not what was written
    #[serde(default)]
    wrong: Option<String>,
}

impl Op {
    fn key(&self) -> String {
        format!("{}/{}", self.path, self.name)
    }

    /// Does it on this node, until `over`. What a copy of a snapshot tries again after a failure is tried again here.
    fn run(&self, srv: &Server, st: &Store, def: &J, rname: &str, over: &(dyn Fn() -> bool + Sync)) -> EsResult<Did> {
        let tries = match self.what {
            What::Write { breaks: None } | What::Read { .. } => 5,
            _ => 1,
        };
        let mut n = 1;
        loop {
            match self.once(srv, st, def, rname, over) {
                Err(e) if n < tries && e.status == 503 && !over() => std::thread::sleep(Duration::from_millis(50 << n)),
                done => return done,
            }
            n += 1;
        }
    }

    fn once(&self, srv: &Server, st: &Store, def: &J, rname: &str, over: &(dyn Fn() -> bool + Sync)) -> EsResult<Did> {
        let holds = match self.what {
            What::Stop => return Ok(Did::default()),
            What::Write { .. } => st.buffer_bytes() + BUFFER,
            What::Create => 2 * self.size as usize + BUFFER,
            What::Read { .. } | What::Claim => 2 * BUFFER,
        };
        let _room = room(srv, holds, over)?;
        let key = self.key();
        let t = Instant::now();
        let took = |t: Instant| t.elapsed().as_nanos() as u64;
        match self.what {
            What::Stop => Ok(Did::default()),
            What::Write { breaks } => {
                let rate = rate(def, "max_snapshot_bytes_per_sec", Some(DEFAULT_RATE));
                let limiter = limiter(srv, format!("analyze/{rname}"), rate);
                let mut r = Content {
                    seed: self.seed,
                    at: 0,
                    len: self.size,
                    breaks,
                    limiter: &limiter,
                    over,
                    throttled: 0,
                };
                let done = st.put_stream(&key, &mut r, self.size);
                let whole = done.is_ok();
                match (done, breaks) {
                    (Err(e), None) => return Err(e),
                    (Ok(()), Some(_)) => {
                        return Err(EsError::new(
                            500,
                            "storage_exception",
                            "a write that was broken off was told to be done",
                        ));
                    }
                    _ => {}
                }
                Ok(Did {
                    made: u64::from(whole),
                    elapsed: took(t),
                    throttled: r.throttled,
                    ..Did::default()
                })
            }
            What::Create => {
                let mut b = vec![0; self.size as usize];
                fill(self.seed, 0, &mut b);
                Ok(Did {
                    made: u64::from(st.put_if_absent(&key, &b)?),
                    elapsed: took(t),
                    ..Did::default()
                })
            }
            What::Claim => {
                let mut made = 0;
                for n in 0..self.size {
                    if over() {
                        break;
                    }
                    made += u64::from(st.put_if_absent(&format!("{key}/{n}"), &self.seed.to_le_bytes())?);
                }
                Ok(Did {
                    made,
                    elapsed: took(t),
                    ..Did::default()
                })
            }
            What::Read { from, to } => {
                let whole = from == 0 && to == self.size;
                let opened = match whole {
                    true => st.open(&key)?,
                    false => st.open_part(&key, from, to - from)?.map(|r| (to - from, r)),
                };
                let Some((len, mut r)) = opened else {
                    return Ok(Did {
                        elapsed: took(t),
                        ..Did::default()
                    });
                };
                let rate = rate(def, "max_restore_bytes_per_sec", None);
                let limiter = limiter(srv, format!("restore/{rname}"), rate);
                let mut did = Did {
                    found: true,
                    ..Did::default()
                };
                let (mut at, mut buf, mut want) = (from, vec![0; BUFFER], vec![0; BUFFER]);
                loop {
                    if over() {
                        return Err(EsError::new(503, "storage_exception", "aborted"));
                    }
                    let most = BUFFER.min(limiter.chunk());
                    let n = match r.read(&mut buf[..most]) {
                        Ok(n) => n,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => {
                            let why = format!("reading [{key}]: {e}");
                            return Err(EsError::new(503, "storage_exception", why));
                        }
                    };
                    if did.first == 0 {
                        did.first = took(t).max(1);
                    }
                    if n == 0 {
                        break;
                    }
                    did.throttled += wait(&limiter, n, over);
                    fill(self.seed, at, &mut want[..n]);
                    if let Some(i) = (0..n).find(|i| buf[*i] != want[*i]).filter(|_| did.wrong.is_none()) {
                        did.wrong = Some(format!("another byte at [{}]", at + i as u64));
                    }
                    at += n as u64;
                }
                if did.wrong.is_none() && (at != to || len != to - from) {
                    did.wrong = Some(format!("[{}] bytes, and the store told of [{len}]", at - from));
                }
                did.elapsed = took(t);
                Ok(did)
            }
        }
    }
}

/// Memory for an operation: it waits a while for that of others.
fn room(srv: &Server, bytes: usize, over: &(dyn Fn() -> bool + Sync)) -> EsResult<rdb_common::mem::Reservation> {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        match srv.budget.reserve(Pool::Ingest, bytes) {
            Ok(r) => return Ok(r),
            Err(e) if over() || Instant::now() > until => return Err(EsError::from(e)),
            Err(_) => std::thread::sleep(Duration::from_millis(20)),
        }
    }
}

/// The operations this node does for analyses of others, by path: whether they are to end.
static RUNNING: Mutex<Vec<(String, Arc<AtomicBool>)>> = Mutex::new(Vec::new());

/// [`PATH`]: an operation for the analysis of another node. It ends when that one says so, or after the time it gives.
pub(crate) fn analyze_here(srv: &Server, b: &J) -> EsResult<J> {
    let bad = |e: serde_json::Error| EsError::illegal(format!("not an operation of an analysis: {e}"));
    let op: Op = serde_json::from_value(b["op"].clone()).map_err(bad)?;
    if op.what == What::Stop {
        for (_, flag) in locked(&RUNNING).iter().filter(|r| r.0 == op.path) {
            flag.store(true, Ordering::Relaxed);
        }
        return Ok(json!({}));
    }
    // (only what is of an analysis is written and read)
    let ours = op.path.strip_prefix("temp-analysis-").is_some_and(|p| !p.contains('/'));
    let sane = match op.what {
        What::Read { from, to } => from <= to && to <= op.size,
        What::Create => op.size <= SMALL,
        What::Claim => op.size <= MOST_CLAIMS as u64,
        What::Write { breaks } => breaks.is_none_or(|b| b < op.size),
        What::Stop => true,
    };
    if !ours || !sane {
        return Err(EsError::illegal("not an operation of an analysis"));
    }
    struct Done(Arc<AtomicBool>);
    impl Drop for Done {
        fn drop(&mut self) {
            locked(&RUNNING).retain(|r| !Arc::ptr_eq(&r.1, &self.0));
        }
    }
    let flag = Done(Arc::new(AtomicBool::new(false)));
    locked(&RUNNING).push((op.path.clone(), flag.0.clone()));
    let st = objstore::open_repo(b["type"].as_str().unwrap_or(""), &b["settings"])?;
    let until = Instant::now() + Duration::from_millis(b["ms"].as_u64().unwrap_or(0));
    let over = || flag.0.load(Ordering::Relaxed) || Instant::now() >= until || closing(srv);
    let did = op.run(srv, &st, b, b["repository"].as_str().unwrap_or(""), &over)?;
    serde_json::to_value(did).map_err(|e| EsError::new(500, "exception", e.to_string()))
}

// ------------------------------------------------------------------ the analysis

struct Peer {
    id: String,
    name: String,
    /// where it is asked; `None`: this node
    addr: Option<String>,
}

/// An object and what is done with it.
struct Blob {
    name: String,
    size: u64,
    seed: u64,
    from: u64,
    to: u64,
    early: Vec<usize>,
    again: bool,
    breaks: Option<u64>,
    writer: usize,
    readers: Vec<usize>,
}

enum Task<'a> {
    Blob(&'a Blob),
    Protected,
    Claims,
    Lock,
}

struct Reading {
    node: usize,
    early: bool,
    did: Did,
}

struct Outcome {
    written: Did,
    again: Option<Did>,
    reads: Vec<Reading>,
}

struct Analysis<'a> {
    srv: &'a Server,
    st: &'a Store,
    def: &'a J,
    rname: &'a str,
    p: &'a Params,
    path: String,
    nodes: Vec<Peer>,
    watch: Watch<'a>,
    /// the first thing that went wrong
    failed: Mutex<Option<EsError>>,
}

/// Whatever becomes of the request, what it wrote is deleted.
struct Tidy<'a>(&'a Store, &'a str, bool);

impl Tidy<'_> {
    /// Deletes everything under the path; what is there after it.
    fn now(&mut self) -> EsResult<Vec<String>> {
        self.2 = true;
        // (room for the names was asked for before anything was written)
        crate::memgov::unstoppable(|| self.delete_all())
    }

    fn delete_all(&self) -> EsResult<Vec<String>> {
        let under = format!("{}/", self.1);
        let all = self.0.list(&under)?;
        let failed: Mutex<Option<EsError>> = Mutex::new(None);
        let next = AtomicUsize::new(0);
        rdb_common::thread::scope(|s| {
            for _ in 0..all.len().min(8) {
                s.spawn(|| {
                    while let Some(name) = all.get(next.fetch_add(1, Ordering::Relaxed)) {
                        if let Err(e) = self.0.delete(name) {
                            locked(&failed).get_or_insert(e);
                        }
                    }
                });
            }
        });
        self.0.sweep_under(self.1);
        self.0.tidy(self.1);
        if let Some(e) = locked(&failed).take() {
            return Err(e);
        }
        self.0.list(&under)
    }
}

impl Drop for Tidy<'_> {
    fn drop(&mut self) {
        if !self.2 {
            let _ = self.now();
        }
    }
}

pub(super) fn analyze(srv: &Server, req: &Request, rname: &str) -> EsResult<Response> {
    let p = Params::read(req)?;
    let (st, def) = open(srv, rname)?;
    if readonly(&def) {
        return Err(EsError::illegal(format!("repository [{rname}] is read-only")));
    }
    crate::tasks::during(
        srv,
        ACTION,
        || Ok(p.describe(rname)),
        || crate::memgov::guarded(|| with(srv, &st, &def, rname, &p)),
    )
}

fn nodes(srv: &Server) -> Vec<Peer> {
    let me = crate::obs::node_id().to_string();
    let mut all = vec![Peer {
        id: me.clone(),
        name: srv.conf.node_name.clone(),
        addr: None,
    }];
    if let Some(n) = srv.node.get() {
        // (one of an older version could not do its part)
        let state = n.sm.get();
        let others = state
            .nodes
            .iter()
            .filter(|(id, n)| **id != me && n.alive && n.form >= FORM);
        all.extend(others.map(|(id, n)| Peer {
            id: id.clone(),
            name: id.clone(),
            addr: Some(n.addr.clone()),
        }));
    }
    all
}

fn with(srv: &Server, st: &Store, def: &J, rname: &str, p: &Params) -> EsResult<Response> {
    let mut rng = Random(p.seed as u64);
    let sizes = p.sizes(&mut rng);
    // (an object that is written again is there twice for a moment)
    let needs = sizes
        .iter()
        .sum::<u64>()
        .saturating_add(p.max_blob.saturating_mul(AT_ONCE.min(p.concurrency as usize) as u64));
    if let Some(free) = st.free_bytes().filter(|free| needs > free / 10 * 9) {
        return Err(EsError::illegal(format!(
            "repository [{rname}] has [{}] of free space, and the analysis would write up to [{}]: choose a smaller \
             [max_total_data_size] or [max_blob_size]",
            human_bytes(free),
            human_bytes(needs)
        )));
    }
    let nodes = nodes(srv);
    // (the plan, and twice the names of all objects in a list)
    let each = 300 + 40 * nodes.len().min(p.readers as usize) + 300;
    let names = 300 * p.registers as usize;
    crate::memgov::check_room(sizes.len() * each + names, "analysis of a repository")?;
    let blobs: Vec<Blob> = (sizes.iter().enumerate())
        .map(|(i, size)| plan(p, &mut rng, nodes.len(), i, *size))
        .collect();
    let now = Instant::now();
    let a = Analysis {
        srv,
        st,
        def,
        rname,
        p,
        path: format!("temp-analysis-{}", util::uuid()),
        nodes,
        watch: Watch::new(srv, Some(now + p.timeout.unwrap_or_default())),
        failed: Mutex::new(None),
    };
    let mut tidy = Tidy(st, &a.path, false);
    // (also when memory ends, what was written is deleted below)
    let results = crate::memgov::guarded(|| a.run(&blobs));
    a.watch.look();
    let listing = Instant::now();
    if results.is_ok() && a.is_well() {
        a.check_list(&blobs);
    }
    let deleting = Instant::now();
    let left = tidy.now();
    let end = Instant::now();
    match left {
        Ok(l) if l.is_empty() => {}
        Ok(l) => a.fail(format!("failed to clean up blobs {}", told(&l)), None),
        Err(e) => a.fail("failed to clean up blobs".into(), Some(e)),
    }
    let results = results?;
    if let Some(e) = a.error() {
        return Err(e);
    }
    a.answer(&blobs, &results, deleting - listing, end - deleting)
}

/// So many names of a list.
fn told(names: &[String]) -> String {
    let some = names.iter().take(10).cloned().collect::<Vec<_>>().join(", ");
    format!("[{some}{}]", if names.len() > 10 { ", ..." } else { "" })
}

fn plan(p: &Params, rng: &mut Random, nodes: usize, i: usize, size: u64) -> Blob {
    let (from, to) = match size {
        // (an object of one byte has no other part)
        2.. if rng.below(2) == 0 => {
            let a = rng.below(size);
            (a, a + 1 + rng.below(size - a))
        }
        _ => (0, size),
    };
    let readers = rng.some(nodes, p.readers as usize);
    let again = rng.happens(p.rare);
    let breaks = (p.aborts && !again && rng.happens(p.rare)).then(|| rng.below(size));
    let early = match rng.happens(p.rare) {
        true => readers.iter().copied().take(p.early as usize).collect(),
        false => vec![],
    };
    Blob {
        name: format!("test-blob-{i}-{}", util::uuid()),
        size,
        seed: rng.next(),
        from,
        to,
        early,
        again,
        breaks,
        writer: rng.below(nodes as u64) as usize,
        readers,
    }
}

impl Analysis<'_> {
    fn is_well(&self) -> bool {
        locked(&self.failed).is_none() && self.watch.why().is_none()
    }

    /// Keeps the first failure, which ends the analysis. What fails once it is over fails for that.
    fn fail(&self, why: String, e: Option<EsError>) {
        if self.watch.why().is_some() {
            return;
        }
        let mut out = EsError::new(
            500,
            "repository_verification_exception",
            format!("[{}] {why}", self.rname),
        );
        if let Some(e) = e {
            out = caused_by(out, &e);
        }
        locked(&self.failed).get_or_insert(out);
        self.watch.end();
    }

    /// Why there is no result.
    fn error(&self) -> Option<EsError> {
        let of = |why: String| {
            EsError::new(
                500,
                "repository_verification_exception",
                format!("[{}] {why}", self.rname),
            )
        };
        let (detail, cause) = match (self.watch.why(), locked(&self.failed).take()) {
            (_, Some(e)) => (
                format!(
                    "Elasticsearch observed the storage system underneath this repository behaved incorrectly which indicates \
                     it is not suitable for use with Elasticsearch snapshots. See [{MORE}] for further information."
                ),
                e,
            ),
            (Some(Ended::Late), None) => (
                format!(
                    "Repository analysis timed out. Consider specifying a longer timeout using the [?timeout] request \
                     parameter. See [{MORE}] for more information."
                ),
                of(format!("analysis timed out after [{}]", self.p.time())),
            ),
            (Some(_), None) => ("Repository analysis was cancelled.".into(), of("analysis cancelled".into())),
            (None, None) => return None,
        };
        let why = format!(
            "[{}] {detail} Elasticsearch attempted to remove the data it wrote at [{}] but may have left some behind. If so, \
             please now remove this data manually.",
            self.rname, self.path
        );
        Some(EsError::because(500, "repository_verification_exception", why, cause))
    }

    /// An operation on a node; the error of one names it.
    fn ask(&self, node: usize, name: &str, seed: u64, size: u64, what: What) -> EsResult<Did> {
        let op = Op {
            path: self.path.clone(),
            name: name.into(),
            seed,
            size,
            what,
        };
        let (Some(addr), Some(n)) = (&self.nodes[node].addr, self.srv.node.get()) else {
            return op.run(self.srv, self.st, self.def, self.rname, &|| self.watch.is_over());
        };
        let ms = self.watch.left().as_millis() as u64;
        let body = json!({"op": op, "type": self.def["type"], "settings": self.def["settings"], "repository": self.rname, "ms": ms});
        // (it ends by itself at that time: this is for a node that does not answer)
        let time = Duration::from_millis(ms) + Duration::from_secs(30);
        let did = n.post_timeout(addr, PATH, &body, Some(time))?;
        serde_json::from_value(did).map_err(|e| EsError::new(500, "exception", e.to_string()))
    }

    /// [`Analysis::ask`]; what fails ends the analysis.
    fn done(&self, node: usize, name: &str, seed: u64, size: u64, what: What) -> Option<Did> {
        match self.ask(node, name, seed, size, what) {
            Ok(d) => Some(d),
            Err(e) => {
                self.fail(
                    format!("failure processing [{name}] on node [{}]", self.nodes[node].name),
                    Some(e),
                );
                None
            }
        }
    }

    /// Does all of it; the results in the order they came.
    fn run(&self, blobs: &[Blob]) -> EsResult<Vec<(usize, Outcome)>> {
        let mut tasks = vec![Task::Claims, Task::Lock];
        if self.p.protection {
            tasks.push(Task::Protected);
        }
        let special = tasks.len();
        tasks.extend(blobs.iter().map(Task::Blob));
        let next = AtomicUsize::new(0);
        let results = Mutex::new(Vec::new());
        let work = || {
            while !self.watch.is_over() {
                let at = next.fetch_add(1, Ordering::Relaxed);
                let Some(task) = tasks.get(at) else { return };
                let done = crate::api::guarded_reading(|| {
                    match task {
                        Task::Blob(b) => {
                            if let Some(r) = self.blob(b) {
                                let mut all = locked(&results);
                                crate::memgov::check_growth(&all, 1, "analysis of a repository")?;
                                all.push((at - special, r));
                            }
                        }
                        Task::Protected => self.protected(),
                        Task::Claims => self.claims(),
                        Task::Lock => self.lock(),
                    }
                    Ok(())
                });
                if let Err(e) = done {
                    self.fail("failure of the analysis".into(), Some(e));
                }
            }
        };
        let told = AtomicBool::new(false);
        let tell = || {
            // the other nodes end what they do, and are waited for
            if self.watch.is_over() && !told.swap(true, Ordering::Relaxed) {
                self.stop_others();
            }
        };
        self.watch.look();
        let n = (self.p.concurrency as usize).min(AT_ONCE).min(tasks.len());
        if !self.watch.is_over() {
            self.watch.run(n, work, tell);
        }
        Ok(results.into_inner().unwrap_or_else(|p| p.into_inner()))
    }

    fn stop_others(&self) {
        let Some(n) = self.srv.node.get() else { return };
        let op = Op {
            path: self.path.clone(),
            name: String::new(),
            seed: 0,
            size: 0,
            what: What::Stop,
        };
        let body = json!({"op": op});
        rdb_common::thread::scope(|s| {
            for addr in self.nodes.iter().filter_map(|p| p.addr.as_ref()) {
                let body = &body;
                s.spawn(move || n.post_timeout(addr, PATH, body, Some(Duration::from_secs(5))));
            }
        });
    }

    /// Reads on several nodes at the same time.
    fn reads(&self, b: &Blob, seed: u64, on: &[usize], early: bool) -> Vec<Reading> {
        let out = Mutex::new(Vec::new());
        let next = AtomicUsize::new(0);
        let work = || {
            while let Some(node) = on
                .get(next.fetch_add(1, Ordering::Relaxed))
                .filter(|_| !self.watch.is_over())
            {
                let Some(did) = self.done(*node, &b.name, seed, b.size, What::Read { from: b.from, to: b.to }) else {
                    return;
                };
                if let Some(why) = &did.wrong {
                    self.fail(
                        format!(
                            "node [{}] failed during analysis: expected to read [{}-{}], [{}] bytes of [{}], but read {why}",
                            self.nodes[*node].name,
                            b.from,
                            b.to,
                            b.to - b.from,
                            b.name
                        ),
                        None,
                    );
                }
                let r = Reading {
                    node: *node,
                    early,
                    did,
                };
                locked(&out).push(r);
            }
        };
        match on.len() {
            0 => {}
            1 => work(),
            n => rdb_common::thread::scope(|s| {
                for _ in 0..n.min(READERS) {
                    s.spawn(work);
                }
            }),
        }
        out.into_inner().unwrap_or_else(|p| p.into_inner())
    }

    fn blob(&self, b: &Blob) -> Option<Outcome> {
        let key = format!("{}/{}", self.path, b.name);
        let head = |there: Option<u64>, when: &str| match self.st.head(&key) {
            Ok(size) if size == there => Some(()),
            Ok(size) => {
                let why = format!(
                    "a request for the length of [{}] {when} told [{size:?}] and not [{there:?}]",
                    b.name
                );
                self.fail(why, None);
                None
            }
            Err(e) => {
                self.fail(
                    format!("the length of [{}] could not be asked for {when}", b.name),
                    Some(e),
                );
                None
            }
        };
        head(None, "before it was written")?;
        let write = |seed: u64| self.done(b.writer, &b.name, seed, b.size, What::Write { breaks: b.breaks });
        let (written, mut reads) = match b.early.is_empty() {
            true => (write(b.seed), vec![]),
            false => rdb_common::thread::scope(|s| {
                let early = s.spawn(|| self.reads(b, b.seed, &b.early, true));
                let w = write(b.seed);
                (w, early.join().unwrap_or_default())
            }),
        };
        let written = written?;
        let mut seed = b.seed;
        let again = match b.again {
            true => {
                seed = mix(b.seed);
                Some(write(seed)?)
            }
            false => None,
        };
        head(b.breaks.is_none().then_some(b.size), "after it was written")?;
        let after = self.reads(b, seed, &b.readers, false);
        for r in &after {
            let node = &self.nodes[r.node].name;
            if !r.did.found && b.breaks.is_none() {
                self.fail(
                    format!(
                        "node [{node}] reported blob not found after it was written: [{}]",
                        b.name
                    ),
                    None,
                );
            }
        }
        if b.breaks.is_some() && reads.iter().chain(&after).any(|r| r.did.found) {
            let why = "upload of blob was aborted, but blob was erroneously found by at least one node";
            self.fail(why.into(), None);
        }
        reads.extend(after);
        self.is_well().then_some(Outcome { written, again, reads })
    }

    /// Many create one object at the same time, each with other contents: one does it, and it has the contents of that one.
    fn protected(&self) {
        let name = format!("test-protected-{}", util::uuid());
        let n = (self.p.concurrency as usize).clamp(2, 8);
        let size = |i: usize| (self.p.max_blob.min(SMALL) >> i).max(1);
        let seed = |i: usize| mix(self.p.seed as u64 ^ (i as u64 + 1).wrapping_mul(STEP));
        let made = Mutex::new(Vec::new());
        rdb_common::thread::scope(|s| {
            for i in 0..n {
                let (name, made) = (&name, &made);
                s.spawn(move || {
                    let node = i % self.nodes.len();
                    if self
                        .done(node, name, seed(i), size(i), What::Create)
                        .is_some_and(|d| d.made > 0)
                    {
                        locked(made).push(i);
                    }
                });
            }
        });
        if !self.is_well() {
            return;
        }
        let made = made.into_inner().unwrap_or_else(|p| p.into_inner());
        match made[..] {
            [] => self.fail("all overwrite protection checks failed".into(), None),
            [i] => {
                let node = self.nodes.len() - 1;
                let read = What::Read { from: 0, to: size(i) };
                match self.done(node, &name, seed(i), size(i), read) {
                    Some(Did {
                        found: true,
                        wrong: None,
                        ..
                    })
                    | None => {}
                    Some(d) => self.fail(
                        format!(
                            "the overwrite-protected blob [{}/{name}] is not that of its one writer: {d:?}",
                            self.path
                        ),
                        None,
                    ),
                }
            }
            _ => self.fail(
                format!(
                    "multiple writes succeeded to overwrite-protected blob [{}/{name}]",
                    self.path
                ),
                None,
            ),
        }
    }

    /// Every node takes the numbers of a row, at the same time: each number goes to one of them.
    fn claims(&self) {
        let name = format!("test-register-contended-{}", util::uuid());
        let count = self.p.registers as u64;
        let made = AtomicU64::new(0);
        let workers = self.nodes.len().clamp(4, AT_ONCE);
        rdb_common::thread::scope(|s| {
            for i in 0..workers {
                let (name, made) = (&name, &made);
                s.spawn(move || {
                    if let Some(d) = self.done(i % self.nodes.len(), name, i as u64, count, What::Claim) {
                        bump(made, d.made);
                    }
                });
            }
        });
        let made = made.into_inner();
        if self.is_well() && made != count {
            self.fail(
                format!("[{count}] operations on the register [{name}] succeeded [{made}] times"),
                None,
            );
        }
    }

    /// What is created is there until it is deleted, and can be created again after that.
    fn lock(&self) {
        let key = format!("{}/test-register-uncontended-{}", self.path, util::uuid());
        for n in 0..(self.p.registers as u64).min(100) {
            if self.watch.is_over() {
                return;
            }
            let (one, other) = (n.to_le_bytes(), (!n).to_le_bytes());
            let round = || {
                let first = self.st.put_if_absent(&key, &one)?;
                let second = self.st.put_if_absent(&key, &other)?;
                let read = self.st.get(&key)?;
                self.st.delete(&key)?;
                Ok::<_, EsError>((first, second, read, self.st.get(&key)?))
            };
            match round() {
                Ok((true, false, Some(read), None)) if read == one => {}
                // (the same as of the others: a service without conditional writes)
                Ok((true, true, ..)) => self.fail("all overwrite protection checks failed".into(), None),
                Ok(r) => self.fail(
                    format!("a lock at [{key}] was not exclusive, or was not freed: {r:?}"),
                    None,
                ),
                Err(e) => self.fail("failure processing the uncontended register".into(), Some(e)),
            }
        }
    }

    /// The list has what was written, with its length, and nothing else.
    fn check_list(&self, blobs: &[Blob]) {
        let list = |what: &str| match self.st.list_sized(&format!("{}/{what}", self.path)) {
            Ok(l) => Some(l),
            Err(e) => {
                self.fail("the blobs could not be listed".into(), Some(e));
                None
            }
        };
        let Some(all) = list("test-blob-") else { return };
        let mut there: HashMap<&str, u64> = HashMap::with_capacity(all.len());
        there.extend(all.iter().map(|(n, len)| (n.rsplit('/').next().unwrap_or(n), *len)));
        let mut missing = Vec::new();
        for b in blobs.iter().filter(|b| b.breaks.is_none()) {
            match there.remove(b.name.as_str()) {
                None => missing.push(b.name.clone()),
                Some(len) if len != b.size => {
                    self.fail(
                        format!("the list has a length of [{len}] for [{}] and not [{}]", b.name, b.size),
                        None,
                    );
                }
                Some(_) => {}
            }
        }
        if !missing.is_empty() {
            self.fail(
                format!(
                    "expected blobs {} missing in [{}:{}]",
                    told(&missing),
                    self.rname,
                    self.path
                ),
                None,
            );
        }
        if !there.is_empty() {
            let more: Vec<String> = there.into_keys().map(String::from).collect();
            self.fail(
                format!("unexpected blobs {} in [{}:{}]", told(&more), self.rname, self.path),
                None,
            );
        }
        let none = format!("no-such-{}", util::uuid());
        if let Some(l) = list(&none).filter(|l| !l.is_empty()) {
            self.fail(
                format!("the list of [{none}] should be empty, but has [{}] blobs", l.len()),
                None,
            );
        }
    }

    fn answer(
        &self,
        blobs: &[Blob],
        all: &[(usize, Outcome)],
        listing: Duration,
        deleting: Duration,
    ) -> EsResult<Response> {
        let p = self.p;
        let out = Form(p.human);
        let (mut wrote, mut read) = (Sums::default(), Sums::default());
        for (i, r) in all {
            let b = &blobs[*i];
            for w in [Some(&r.written), r.again.as_ref()].into_iter().flatten() {
                wrote.add(b.size, w);
            }
            for d in r.reads.iter().filter(|d| d.did.found) {
                read.add(b.to - b.from, &d.did);
            }
        }
        wrote.count = all.len() as u64;
        let nanos = |d: Duration| d.as_nanos() as u64;
        let mut v = Map::new();
        v.insert("coordinating_node".into(), self.node(0));
        v.insert("repository".into(), json!(self.rname));
        for (k, n) in [
            ("blob_count", p.blobs),
            ("concurrency", p.concurrency),
            ("read_node_count", p.readers),
            ("early_read_node_count", p.early),
        ] {
            v.insert(k.into(), json!(n));
        }
        out.size(&mut v, "max_blob_size", p.max_blob);
        out.size(&mut v, "max_total_data_size", p.max_total);
        v.insert("seed".into(), json!(p.seed));
        v.insert(
            "rare_action_probability".into(),
            if p.rare.is_nan() { json!("NaN") } else { json!(p.rare) },
        );
        v.insert("blob_path".into(), json!(self.path));
        v.insert("check_overwrite_protection".into(), json!(p.protection));
        v.insert("issues_detected".into(), json!([]));
        let (mut w, mut r) = (Map::new(), Map::new());
        w.insert("count".into(), json!(wrote.count));
        out.size(&mut w, "total_size", wrote.bytes);
        out.time(&mut w, "total_throttled", wrote.throttled);
        out.time(&mut w, "total_elapsed", wrote.elapsed);
        r.insert("count".into(), json!(read.count));
        out.size(&mut r, "total_size", read.bytes);
        out.time(&mut r, "total_wait", read.wait);
        out.time(&mut r, "max_wait", read.longest);
        out.time(&mut r, "total_throttled", read.throttled);
        out.time(&mut r, "total_elapsed", read.elapsed);
        v.insert("summary".into(), json!({"write": w, "read": r}));
        if p.detailed {
            let mut list = Vec::with_capacity(all.len());
            for (i, r) in all {
                // (a map of a few fields each)
                crate::memgov::try_made(1500 + 800 * r.reads.len(), "details of an analysis")?;
                list.push(self.detail(&out, &blobs[*i], r));
            }
            v.insert("details".into(), J::Array(list));
        }
        out.time(&mut v, "listing_elapsed", nanos(listing));
        out.time(&mut v, "delete_elapsed", nanos(deleting));
        ok(J::Object(v))
    }

    fn node(&self, i: usize) -> J {
        json!({"id": self.nodes[i].id, "name": self.nodes[i].name})
    }

    fn detail(&self, out: &Form, b: &Blob, r: &Outcome) -> J {
        let (mut v, mut blob) = (Map::new(), Map::new());
        blob.insert("name".into(), json!(b.name));
        if out.0 {
            blob.insert("size".into(), json!(human_bytes(b.size)));
        }
        blob.insert("size_bytes".into(), json!(b.size));
        blob.insert("read_start".into(), json!(b.from));
        blob.insert("read_end".into(), json!(b.to));
        blob.insert("read_early".into(), json!(!b.early.is_empty()));
        blob.insert("overwritten".into(), json!(b.again));
        v.insert("blob".into(), J::Object(blob));
        v.insert("writer_node".into(), self.node(b.writer));
        out.time(&mut v, "write_elapsed", r.written.elapsed);
        let mut throttled = r.written.throttled;
        if let Some(again) = &r.again {
            out.time(&mut v, "overwrite_elapsed", again.elapsed);
            throttled += again.throttled;
        }
        out.time(&mut v, "write_throttled", throttled);
        let read = |r: &Reading| {
            let mut v = Map::new();
            v.insert("node".into(), self.node(r.node));
            if r.early {
                v.insert("before_write_complete".into(), json!(true));
            }
            v.insert("found".into(), json!(r.did.found));
            if r.did.found {
                out.time(&mut v, "first_byte_time", r.did.first);
                out.time(&mut v, "elapsed", r.did.elapsed);
                out.time(&mut v, "throttled", r.did.throttled);
            }
            J::Object(v)
        };
        v.insert("reads".into(), J::Array(r.reads.iter().map(read).collect()));
        J::Object(v)
    }
}

fn bump(n: &AtomicU64, by: u64) {
    n.fetch_add(by, Ordering::Relaxed);
}

#[derive(Default)]
struct Sums {
    count: u64,
    bytes: u64,
    throttled: u64,
    elapsed: u64,
    wait: u64,
    longest: u64,
}

impl Sums {
    fn add(&mut self, bytes: u64, d: &Did) {
        self.count += 1;
        self.bytes += bytes;
        self.throttled += d.throttled;
        self.elapsed += d.elapsed;
        self.wait += d.first;
        self.longest = self.longest.max(d.first);
    }
}

/// How numbers are written: with a text for people (`true`), or alone.
struct Form(bool);

impl Form {
    fn size(&self, o: &mut Map<String, J>, k: &str, n: u64) {
        if self.0 {
            o.insert(k.into(), json!(human_bytes(n)));
        }
        o.insert(format!("{k}_bytes"), json!(n));
    }
    fn time(&self, o: &mut Map<String, J>, k: &str, n: u64) {
        if self.0 {
            o.insert(k.into(), json!(human_time(n)));
        }
        o.insert(format!("{k}_nanos"), json!(n));
    }
}

#[cfg(test)]
#[path = "snapanalyze_tests.rs"]
mod tests;
