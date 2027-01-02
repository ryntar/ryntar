//! `POST /_snapshot/{repo}/_verify_integrity`: reads a repository and tells what of it is damaged or missing. It writes
//! nothing and holds no lock, so snapshots may be made and deleted meanwhile. What is told is true all the same by the
//! order of its reads: the descriptions, then the list of the files (and with `verify_blob_contents` the files), then the
//! descriptions once more. A deletion removes a description before the files of it, and a snapshot is made the other way
//! round: a file that the second reading names was there at the time of the list, or is missing.
use super::*;

/// Descriptions read side by side.
const READERS: usize = 8;
/// So many findings are written down; the others are only counted.
const MOST_TOLD: u64 = 100_000;

// ------------------------------------------------------------------ work that can be ended

/// What a request does on threads of its own while it looks whether it is to go on: it may be cancelled as a task, its
/// client may go, the server may stop, and its time may be over.
pub(super) struct Watch<'a> {
    srv: &'a Server,
    until: Option<Instant>,
    over: AtomicBool,
    why: Mutex<Option<Ended>>,
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum Ended {
    Cancelled,
    Late,
    /// nobody waits for the answer, or the server stops
    Left,
}

impl<'a> Watch<'a> {
    pub(super) fn new(srv: &'a Server, until: Option<Instant>) -> Watch<'a> {
        Watch {
            srv,
            until,
            over: AtomicBool::new(false),
            why: Mutex::new(None),
        }
    }

    /// Whether the work is to end (on any thread).
    pub(super) fn is_over(&self) -> bool {
        self.over.load(Ordering::Relaxed)
    }

    pub(super) fn end(&self) {
        self.over.store(true, Ordering::Relaxed);
    }

    /// The time it still has; a day, where there is no limit.
    pub(super) fn left(&self) -> Duration {
        let left = self.until.map(|t| t.saturating_duration_since(Instant::now()));
        left.unwrap_or(Duration::from_secs(86_400))
    }

    pub(super) fn why(&self) -> Option<Ended> {
        *locked(&self.why)
    }

    /// Looks whether the work is to end; on the thread of the request.
    pub(super) fn look(&self) -> Option<Ended> {
        let why = match () {
            () if crate::tasks::cancelled() => Ended::Cancelled,
            () if self.until.is_some_and(|t| Instant::now() >= t) => Ended::Late,
            () if is_over(self.srv) => Ended::Left,
            () => return self.why(),
        };
        locked(&self.why).get_or_insert(why);
        self.end();
        self.why()
    }

    fn check(&self) -> EsResult<()> {
        match self.look() {
            None => Ok(()),
            Some(Ended::Left) => Err(EsError::new(503, "exception", "the server is being shut down")),
            Some(_) => crate::tasks::go_on(),
        }
    }

    /// Runs `work` on `n` threads, and looks after them until they are done.
    pub(super) fn run(&self, n: usize, work: impl Fn() + Sync, tell: impl Fn()) {
        rdb_common::thread::scope(|s| {
            let all: Vec<_> = (0..n).map(|_| s.spawn(&work)).collect();
            let mut pause = 1;
            while all.iter().any(|t| !t.is_finished()) {
                std::thread::sleep(Duration::from_millis(pause));
                pause = (pause * 2).min(50);
                // (ended here, it would wait for threads that nobody tells to stop)
                crate::memgov::unstoppable(|| {
                    self.look();
                    tell();
                });
            }
        });
    }

    /// `f` of every item, `n` at a time, in order; an error, or the end of the work, ends it.
    fn each<T: Sync, R: Send>(
        &self,
        n: usize,
        items: &[T],
        f: impl Fn(&T) -> EsResult<R> + Sync,
        tell: impl Fn(),
    ) -> EsResult<Vec<R>> {
        let next = AtomicUsize::new(0);
        let failed: Mutex<Option<EsError>> = Mutex::new(None);
        let out: Vec<Mutex<Option<R>>> = items.iter().map(|_| Mutex::new(None)).collect();
        let work = || loop {
            let at = next.fetch_add(1, Ordering::Relaxed);
            if at >= items.len() || self.is_over() || locked(&failed).is_some() {
                return;
            }
            match crate::api::guarded_reading(|| f(&items[at])) {
                Ok(r) => *locked(&out[at]) = Some(r),
                Err(e) => {
                    locked(&failed).get_or_insert(e);
                }
            }
        };
        self.run(n.min(items.len()), work, tell);
        self.check()?;
        if let Some(e) = failed.into_inner().unwrap_or_else(|p| p.into_inner()) {
            return Err(e);
        }
        let all = out
            .into_iter()
            .filter_map(|r| r.into_inner().unwrap_or_else(|p| p.into_inner()));
        Ok(all.collect())
    }
}

/// A whole number of a parameter, as Elasticsearch reads it.
pub(super) fn whole<T: std::str::FromStr>(req: &Request, name: &str, kind: &str, unless: T) -> EsResult<T> {
    let Some(v) = req.param(name) else { return Ok(unless) };
    v.parse().map_err(|_| {
        let e = EsError::illegal(format!("Failed to parse {kind} parameter [{name}] with value [{v}]"));
        let why = format!("For input string: \"{v}\"");
        caused_by(e, &EsError::new(400, "number_format_exception", why))
    })
}

/// A size of a parameter; `-1` is a size as well.
pub(super) fn size_of(req: &Request, name: &str, unless: i64) -> EsResult<i64> {
    let Some(v) = req.param(name) else { return Ok(unless) };
    if v.trim() == "-1" {
        return Ok(-1);
    }
    size(v).map(|n| n.min(i64::MAX as u64) as i64).ok_or_else(|| {
        let why = format!(
            "failed to parse setting [{name}] with value [{v}] as a size in bytes: unit is missing or unrecognized"
        );
        EsError::new(400, "parse_exception", why)
    })
}

pub(super) fn no_body(req: &Request) -> EsResult<()> {
    if req.body.is_empty() {
        return Ok(());
    }
    Err(EsError::illegal(format!(
        "request [{} {}] does not support having a body",
        req.method, req.path
    )))
}

// ------------------------------------------------------------------ the request

struct Params {
    readers: usize,
    copiers: usize,
    most_failed: u64,
    contents: bool,
    rate: u64,
    human: bool,
}

impl Params {
    fn read(req: &Request) -> EsResult<Params> {
        const COUNTS: [&str; 6] = [
            "meta_thread_pool_concurrency",
            "blob_thread_pool_concurrency",
            "snapshot_verification_concurrency",
            "index_verification_concurrency",
            "index_snapshot_verification_concurrency",
            "max_failed_shard_snapshots",
        ];
        crate::api::only_parameters(
            req,
            &[&COUNTS[..], &["verify_blob_contents", "max_bytes_per_sec"]].concat(),
        )?;
        no_body(req)?;
        let mut given = [0; COUNTS.len()];
        for (name, n) in COUNTS.iter().zip(&mut given) {
            *n = whole::<i32>(req, name, "int", 0)?;
        }
        let contents = crate::api::strict_flag(req, "verify_blob_contents", false)?;
        let rate = size_of(req, "max_bytes_per_sec", 40 << 20)?;
        if let Some((name, _)) = COUNTS.iter().zip(given).find(|(_, n)| *n < 0) {
            return Err(EsError::illegal(format!("argument [{name}] must be at least [0]")));
        }
        if rate < 1 {
            return Err(EsError::illegal("invalid rate limit"));
        }
        // (0: as many as the server thinks right. More than it has for this are none the better)
        let bound = |given: i32, most: usize| if given == 0 { most } else { most.min(given as usize) };
        let [meta, blobs, snapshots, indices, of_indices, failed] = given;
        Ok(Params {
            readers: [meta, snapshots, indices, of_indices]
                .iter()
                .fold(READERS, |n, g| bound(*g, n)),
            copiers: bound(blobs, COPIERS.min(crate::memgov::sizes().merges).max(1)),
            most_failed: if failed == 0 { 10_000 } else { failed as u64 },
            contents,
            rate: rate as u64,
            human: crate::api::strict_flag(req, "human", false)?,
        })
    }
}

pub(crate) const ACTION: &str = "cluster:admin/repository/verify_integrity";

pub(super) fn verify(srv: &Server, req: &Request, rname: &str) -> EsResult<Response> {
    let p = Params::read(req)?;
    let (st, _) = open(srv, rname)?;
    crate::tasks::during(
        srv,
        ACTION,
        || Ok(format!("verify integrity of repository [{rname}]")),
        || crate::memgov::guarded(|| look_through(srv, rname, &st, &p)),
    )
}

/// What is known of a file of the repository.
enum Found {
    /// its length, where its contents were not read
    There(u64),
    Read(u64, u32),
    Unread(u64, EsError),
}

impl Found {
    fn len(&self) -> u64 {
        match self {
            Found::There(n) | Found::Read(n, _) | Found::Unread(n, _) => *n,
        }
    }
}

/// A file as a description names it.
struct Named<'a> {
    blob: String,
    /// its name without the index and the snapshot
    file: String,
    len: u64,
    crc: u32,
    at: Option<(&'a J, usize)>,
}

#[derive(Default)]
struct Counts {
    snapshots: AtomicU64,
    all_snapshots: AtomicU64,
    indices: AtomicU64,
    all_indices: AtomicU64,
    index_snapshots: AtomicU64,
    all_index_snapshots: AtomicU64,
    blobs: AtomicU64,
    bytes: AtomicU64,
    throttled: AtomicU64,
    anomalies: AtomicU64,
}

/// An index over all snapshots.
#[derive(Default)]
struct OfIndex {
    uuid: String,
    snapshots: u64,
    restorable: u64,
}

struct Look<'a> {
    rname: &'a str,
    st: &'a Store,
    p: &'a Params,
    watch: Watch<'a>,
    uuid: String,
    generation: u64,
    n: Counts,
    log: Mutex<Vec<u8>>,
    indices: Mutex<BTreeMap<String, OfIndex>>,
}

fn bump(n: &AtomicU64, by: u64) {
    n.fetch_add(by, Ordering::Relaxed);
}

/// What the first reading found under a name.
enum First {
    Gone,
    /// a snapshot is being made
    Marker,
    Damaged,
    Snapshot {
        uuid: J,
        failures: u64,
    },
}

fn look_through(srv: &Server, rname: &str, st: &Store, p: &Params) -> EsResult<Response> {
    let names = st.list_replaced("snap-")?;
    let (uuid, damaged) = match repo::repo_uuid(&**st) {
        Ok(None) if names.is_empty() => {
            return Err(EsError::illegal("repository is empty, cannot verify its integrity"));
        }
        Ok(u) => (u, None),
        Err(e) if e.reason.contains(repo::DAMAGED) => (None, Some(e)),
        Err(e) => return Err(e),
    };
    let mut look = Look {
        rname,
        st,
        p,
        watch: Watch::new(srv, None),
        uuid: uuid.unwrap_or_else(|| "_na_".into()),
        generation: 0,
        n: Counts::default(),
        log: Mutex::new(Vec::new()),
        indices: Mutex::new(BTreeMap::new()),
    };
    if let Some(e) = damaged {
        look.anomaly("failed to load repository data", |o| {
            o.insert("blob_name".into(), json!(repo::REPO_FILE));
            o.insert("exception".into(), exception(&e));
        })?;
    }
    let last = look.all(&names);
    let log = std::mem::take(&mut *locked(&look.log));
    let end = match last {
        Ok(generation) => {
            let anomalies = look.n.anomalies.load(Ordering::Relaxed);
            let result = match (anomalies, generation == look.generation) {
                (0, true) => "pass",
                (0, false) => "inconclusive due to concurrent writes",
                _ => "fail",
            };
            json!({"results": {"status": look.status(), "final_repository_generation": generation,
                               "total_anomalies": anomalies, "result": result}})
        }
        // (as in Elasticsearch, where the answer has begun by then. Want of memory is no finding)
        Err(e) if e.status != 429 => json!({"exception": exception(&e)}),
        Err(e) => return Err(e),
    };
    let end = end.to_string();
    let mut body = Vec::new();
    crate::memgov::check_growth(&body, log.len() + end.len() + 16, "integrity of a repository")?;
    body.reserve_exact(log.len() + end.len() + 16);
    body.extend_from_slice(b"{\"log\":[");
    body.extend_from_slice(&log);
    body.extend_from_slice(b"],");
    body.extend_from_slice(&end.as_bytes()[1..]);
    Ok(Response::json(200, body))
}

/// An error as a part of the answer.
fn exception(e: &EsError) -> J {
    let mut v = e.to_json();
    v["status"] = json!(match e.status {
        400 => "BAD_REQUEST",
        403 => "FORBIDDEN",
        404 => "NOT_FOUND",
        429 => "TOO_MANY_REQUESTS",
        503 => "SERVICE_UNAVAILABLE",
        _ => "INTERNAL_SERVER_ERROR",
    });
    v
}

/// The name of the snapshot whose description is this object.
fn name_of(key: &str) -> &str {
    let name = key.strip_prefix("snap-").unwrap_or(key);
    name.strip_suffix(".json").unwrap_or(name)
}

impl Look<'_> {
    /// Looks through everything; the generation at the end.
    fn all(&mut self, names: &[String]) -> EsResult<u64> {
        let used: Mutex<HashSet<(String, u64)>> = Mutex::new(HashSet::new());
        let first = {
            let me = &*self;
            me.watch
                .each(me.p.readers, names, |n| me.first(n, &used), || me.tell())?
        };
        let all = first
            .iter()
            .filter(|f| matches!(f, First::Damaged | First::Snapshot { .. }));
        self.generation = all.count() as u64;
        bump(&self.n.all_snapshots, self.generation);
        bump(&self.n.all_indices, locked(&self.indices).len() as u64);
        let failed: u64 = first
            .iter()
            .map(|f| {
                if let First::Snapshot { failures, .. } = f {
                    *failures
                } else {
                    0
                }
            })
            .sum();
        if failed > self.p.most_failed {
            let why = format!(
                "[{}] Cannot verify the integrity of all index snapshots because this repository contains too many shard snapshot \
                 failures: there are [{failed}] shard snapshot failures but [?max_failed_shard_snapshots] is set to [{}]. \
                 Please increase this limit if it is safe to do so.",
                self.rname, self.p.most_failed
            );
            return Err(EsError::new(500, "repository_verification_exception", why));
        }
        let used = used.into_inner().unwrap_or_else(|p| p.into_inner());
        let found = self.files(used)?;
        let twice: Vec<(&String, &J)> = names
            .iter()
            .zip(&first)
            .filter_map(|(n, f)| {
                if let First::Snapshot { uuid, .. } = f {
                    Some((n, uuid))
                } else {
                    None
                }
            })
            .collect();
        let there = {
            let me = &*self;
            me.watch.each(
                me.p.readers,
                &twice,
                |(n, uuid)| me.second(n, uuid, &found),
                || me.tell(),
            )?
        };
        for (name, i) in &*locked(&self.indices) {
            bump(&self.n.indices, 1);
            self.line(json!({
                "index": {"name": name, "uuid": i.uuid},
                "snapshot_restorability": {"total_snapshot_count": i.snapshots,
                                           "restorable_snapshot_count": i.restorable}}))?;
        }
        self.watch.check()?;
        // what was made and deleted since
        let now = self.st.list_replaced("snap-")?;
        let mut changes = there.iter().filter(|t| !**t).count();
        let before: HashMap<&String, &First> = names.iter().zip(&first).collect();
        for n in &now {
            let was = matches!(before.get(n), Some(First::Snapshot { .. } | First::Damaged));
            let done =
                || crate::api::guarded_reading(|| Ok(matches!(self.read(n)?, Some(Ok(d)) if !in_progress(&d.head))));
            changes += usize::from(!was && done()?);
        }
        Ok(self.generation + changes as u64)
    }

    fn read(&self, key: &str) -> EsResult<Option<Result<Doc, String>>> {
        Ok(self.st.get(key)?.map(Doc::new))
    }

    /// The first reading of a description: what it says of itself.
    fn first(&self, key: &str, used: &Mutex<HashSet<(String, u64)>>) -> EsResult<First> {
        let name = name_of(key);
        let Some(doc) = self.read(key)? else {
            return Ok(First::Gone);
        };
        let doc = match doc {
            Ok(d) if in_progress(&d.head) => return Ok(First::Marker),
            Ok(d) if d.is_whole() => Ok(d),
            Ok(_) => Err("it is not the description of a snapshot".to_string()),
            Err(e) => Err(e),
        };
        bump(&self.n.snapshots, 1);
        let mut doc = match doc {
            Ok(d) => d,
            Err(why) => {
                let e = snap_exc(self.rname, name, "_na_", format!("failed to get snapshot info: {why}"));
                self.anomaly("failed to load snapshot info", |o| {
                    o.insert("snapshot".into(), json!({"snapshot": name, "uuid": "_na_"}));
                    o.insert("exception".into(), exception(&e));
                })?;
                return Ok(First::Damaged);
            }
        };
        doc.head["repository"] = json!(self.rname);
        let head = &doc.head;
        let view = View {
            human: self.p.human,
            ..View::default()
        };
        self.line(json!({"snapshot": render(head, None, &view)?}))?;
        let id = json!({"snapshot": name, "uuid": head["uuid"]});
        let listed: HashSet<&str> = (head["indices"].as_array().into_iter().flatten())
            .filter_map(|i| i.as_str())
            .collect();
        if head["snapshot"] != name || listed != doc.indices().map(|x| x.0).collect() {
            self.anomaly("snapshot contents mismatch", |o| {
                o.insert("snapshot".into(), id.clone());
            })?;
        }
        // (the first versions did not store it)
        if !head["global"].is_null() {
            let bad = match head["global"].is_object() {
                true => crate::snaprestore::check_global(&head["global"]).err(),
                false => Some("it is not an object".into()),
            };
            if let Some(why) = bad {
                let e = snap_exc(self.rname, name, head["uuid"].as_str().unwrap_or("_na_"), why);
                self.anomaly("failed to load global metadata", |o| {
                    o.insert("snapshot".into(), id.clone());
                    o.insert("exception".into(), exception(&e));
                })?;
            }
        }
        let mut names = Vec::new();
        for (index, text) in doc.indices() {
            bump(&self.n.all_index_snapshots, 1);
            let uuid = uuid_of(text);
            {
                let mut all = locked(&self.indices);
                let i = all.entry(index.to_string()).or_default();
                i.snapshots += 1;
                if let Some(u) = uuid {
                    i.uuid = u;
                }
            }
            if self.p.contents {
                for s in Doc::shards(text).into_iter().flatten().flat_map(|s| s.segs) {
                    names.extend(s.files.iter().map(|(ext, len, _)| (blob_name(&s.base, ext), *len)));
                }
            }
        }
        if self.p.contents {
            for (blob, len, _) in crate::snaprestore::kv_blobs(&head["global"]) {
                names.extend(len.map(|len| (blob.to_string(), len)));
            }
            locked(used).extend(names);
        }
        let failures = head["failures"].as_array().map_or(0, Vec::len) as u64;
        Ok(First::Snapshot {
            uuid: head["uuid"].clone(),
            failures,
        })
    }

    /// The files there are; `used`, where their contents are to be read: those of them that have this length.
    fn files(&self, used: HashSet<(String, u64)>) -> EsResult<HashMap<String, Found>> {
        let mut all = self.st.list_sized("blobs/")?;
        all.extend(self.st.list_sized("kv/")?);
        self.watch.check()?;
        let mut found: HashMap<String, Found> = HashMap::with_capacity(all.len());
        found.extend(all.into_iter().map(|(n, len)| (n, Found::There(len))));
        if !self.p.contents {
            return Ok(found);
        }
        let mut list: Vec<(String, u64)> = used.into_iter().collect();
        list.retain(|(n, len)| found.get(n).is_some_and(|f| f.len() == *len));
        list.sort();
        let limiter = Limiter {
            rate: AtomicU64::new(self.p.rate),
            next: Mutex::new(Instant::now()),
        };
        let budget = &self.watch.srv.budget;
        let room = |n: usize| budget.reserve(rdb_common::mem::Pool::Ingest, n * 2 * CHUNK);
        let mut n = self.p.copiers;
        let _room = loop {
            match room(n) {
                Ok(r) => break r,
                Err(e) if n == 1 => return Err(EsError::from(e)),
                Err(_) => n /= 2,
            }
        };
        let read = self.watch.each(
            n,
            &list,
            |(blob, len)| self.contents(blob, *len, &limiter),
            || self.tell(),
        )?;
        for ((blob, _), f) in list.into_iter().zip(read) {
            match f {
                Some(f) => found.insert(blob, f),
                None => found.remove(&blob),
            };
        }
        Ok(found)
    }

    /// Reads a file; `None`: it is not there any more.
    fn contents(&self, blob: &str, len: u64, limiter: &Limiter) -> EsResult<Option<Found>> {
        const TRIES: usize = 3;
        let mut buf = vec![0; limiter.chunk()];
        let mut last = None;
        for _ in 0..TRIES {
            let mut r = match self.st.open(blob) {
                Ok(Some((_, r))) => r,
                Ok(None) => return Ok(None),
                Err(e) if e.status == 429 => return Err(e),
                Err(e) => {
                    last = Some(e);
                    continue;
                }
            };
            let (mut sum, mut n) = (crc32fast::Hasher::new(), 0u64);
            let failed = loop {
                if self.watch.is_over() {
                    return Ok(Some(Found::There(len)));
                }
                match r.read(&mut buf) {
                    Ok(0) => break None,
                    Ok(k) => {
                        let t = Instant::now();
                        limiter.take(k, &|| self.watch.is_over());
                        let waited = t.elapsed();
                        if waited >= Duration::from_millis(1) {
                            bump(&self.n.throttled, waited.as_nanos() as u64);
                        }
                        sum.update(&buf[..k]);
                        n += k as u64;
                        bump(&self.n.bytes, k as u64);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(e) => break Some(e),
                }
            };
            match failed {
                None => return Ok(Some(Found::Read(n, sum.finalize()))),
                Some(e) => last = Some(EsError::new(500, "storage_exception", format!("reading [{blob}]: {e}"))),
            }
        }
        Ok(last.map(|e| Found::Unread(len, e)))
    }

    /// The second reading of a description: what it names is there and whole. Whether it is still the one it was.
    fn second(&self, key: &str, uuid: &J, found: &HashMap<String, Found>) -> EsResult<bool> {
        let Some(Ok(doc)) = self
            .read(key)?
            .filter(|d| matches!(d, Ok(d) if d.head["uuid"] == *uuid))
        else {
            return Ok(false);
        };
        let id = json!({"snapshot": name_of(key), "uuid": uuid});
        for (blob, len, crc) in crate::snaprestore::kv_blobs(&doc.head["global"]) {
            let file = blob.rsplit('/').next().unwrap_or(blob).to_string();
            let of = Named {
                blob: blob.to_string(),
                file,
                len: len.or_else(|| found.get(blob).map(Found::len)).unwrap_or(0),
                crc: 0,
                at: None,
            };
            self.file(&id, of, crc, found)?;
        }
        for (index, text) in doc.indices() {
            if self.watch.is_over() {
                return Ok(true);
            }
            let whole = self.index(&id, index, text, found)?;
            bump(&self.n.index_snapshots, 1);
            if let Some(i) = locked(&self.indices).get_mut(index).filter(|_| whole) {
                i.restorable += 1;
            }
        }
        Ok(true)
    }

    /// Whether the index can be restored from this snapshot.
    fn index(&self, id: &J, index: &str, text: &[u8], found: &HashMap<String, Found>) -> EsResult<bool> {
        let uuid = uuid_of(text).unwrap_or_else(|| "_na_".into());
        // (all that a restore looks at)
        let bad = crate::snaprestore::check_index(index, text).err();
        let shards = Doc::shards(text).filter(|_| bad.is_none());
        let Some(shards) = shards else {
            let e = bad.unwrap_or_else(|| snap_exc(self.rname, index, "_na_", "the list of its shards cannot be read"));
            if e.status == 429 {
                return Err(e);
            }
            self.anomaly("failed to load index metadata", |o| {
                o.insert("snapshot".into(), id.clone());
                o.insert("index".into(), json!({"name": index, "uuid": uuid}));
                o.insert("exception".into(), exception(&e));
            })?;
            return Ok(false);
        };
        let of = json!({"name": index, "uuid": uuid, "shards": shards.len()});
        let mut whole = true;
        for (n, shard) in shards.iter().enumerate() {
            whole &= !shard.failed;
            for s in &shard.segs {
                for (ext, len, crc) in &s.files {
                    let of = Named {
                        blob: blob_name(&s.base, ext),
                        file: format!("{}.{ext}", seg_rest(&s.base).rsplit('/').next().unwrap_or_default()),
                        len: *len,
                        crc: *crc,
                        at: Some((&of, n)),
                    };
                    whole &= self.file(id, of, Some(*crc), found)?;
                }
            }
        }
        Ok(whole)
    }

    /// Whether the file is there and, as far as it was read, whole.
    fn file(&self, id: &J, of: Named, crc: Option<u32>, found: &HashMap<String, Found>) -> EsResult<bool> {
        bump(&self.n.blobs, 1);
        let there = found.get(&of.blob);
        let bad = match there {
            None => "missing blob",
            Some(f) if f.len() != of.len => "mismatched blob length",
            Some(Found::Read(_, sum)) if crc.is_some_and(|c| c != *sum) => "corrupt data blob",
            Some(Found::Unread(..)) => "corrupt data blob",
            Some(_) => return Ok(true),
        };
        let human = self.p.human;
        self.anomaly(bad, |o| {
            let mut put = |k: &str, v: J| o.insert(k.into(), v);
            put("snapshot", id.clone());
            if let Some((index, shard)) = of.at {
                put("index", index.clone());
                put("shard_id", json!(shard));
            }
            put("blob_name", json!(of.blob));
            put("physical_file_name", json!(of.file));
            let content = bad == "corrupt data blob";
            if !content {
                put("part_index", json!(0));
            }
            put("part_count", json!(1));
            let mut len = |k: &str, n: u64| {
                if human {
                    put(k, json!(human_bytes(n)));
                }
                put(&format!("{k}_in_bytes"), json!(n));
            };
            len("file_length", of.len);
            if !content {
                len("part_length", of.len);
            }
            match there {
                Some(Found::Read(_, sum)) if content => {
                    let why = format!(
                        "checksum failed (hardware problem?) : expected={:x} actual={sum:x} (resource=[{}])",
                        crc.unwrap_or(of.crc),
                        of.blob
                    );
                    put(
                        "exception",
                        exception(&EsError::new(500, "corrupt_index_exception", why)),
                    );
                }
                Some(Found::Unread(_, e)) if content => drop(put("exception", exception(e))),
                Some(f) => len("blob_length", f.len()),
                None => {}
            }
        })?;
        Ok(false)
    }

    /// Counts a finding, and writes it down.
    fn anomaly(&self, what: &str, more: impl FnOnce(&mut Map<String, J>)) -> EsResult<()> {
        if self.n.anomalies.fetch_add(1, Ordering::Relaxed) >= MOST_TOLD {
            return Ok(());
        }
        let mut o = Map::new();
        o.insert("anomaly".into(), json!(what));
        more(&mut o);
        self.line(J::Object(o))
    }

    fn line(&self, v: J) -> EsResult<()> {
        let now = util::now_ms() as i64;
        let mut o = Map::new();
        if self.p.human {
            o.insert("timestamp".into(), json!(crate::util_fmt::date_string(now)));
        }
        o.insert("timestamp_in_millis".into(), json!(now));
        if let J::Object(v) = v {
            o.extend(v);
        }
        let text = J::Object(o).to_string();
        let mut log = locked(&self.log);
        crate::memgov::check_growth(&log, text.len() + 1, "integrity of a repository")?;
        if !log.is_empty() {
            log.push(b',');
        }
        log.extend_from_slice(text.as_bytes());
        Ok(())
    }

    fn status(&self) -> J {
        let n = |n: &AtomicU64| n.load(Ordering::Relaxed);
        let mut blobs = Map::new();
        blobs.insert("verified".into(), json!(n(&self.n.blobs)));
        if self.p.contents {
            let (bytes, nanos) = (n(&self.n.bytes), n(&self.n.throttled));
            if self.p.human {
                blobs.insert("verified_size".into(), json!(human_bytes(bytes)));
            }
            blobs.insert("verified_size_in_bytes".into(), json!(bytes));
            if self.p.human {
                blobs.insert("throttled_time".into(), json!(time_text(nanos, 10)));
            }
            blobs.insert("throttled_time_in_millis".into(), json!(nanos / 1_000_000));
        }
        json!({
            "repository": {"name": self.rname, "uuid": self.uuid, "generation": self.generation},
            "snapshots": {"verified": n(&self.n.snapshots), "total": n(&self.n.all_snapshots)},
            "indices": {"verified": n(&self.n.indices), "total": n(&self.n.all_indices)},
            "index_snapshots": {"verified": n(&self.n.index_snapshots), "total": n(&self.n.all_index_snapshots)},
            "blobs": blobs})
    }

    fn tell(&self) {
        crate::tasks::progress(|| self.status());
    }
}

/// The uuid in the definition of an index.
pub(super) fn uuid_of(text: &[u8]) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Named {
        meta: Uuid,
    }
    #[derive(serde::Deserialize)]
    struct Uuid {
        uuid: String,
    }
    util::read_deep::<Named>(text).ok().map(|n| n.meta.uuid)
}

/// A time as Elasticsearch prints it for people: in the largest unit it has one of, with two digits behind the point.
pub(super) fn human_time(nanos: u64) -> String {
    time_text(nanos, 100)
}

/// [`human_time`] with one digit behind the point (`parts` 10) or two (100).
pub(super) fn time_text(nanos: u64, parts: u64) -> String {
    let units = [
        ("d", 86_400_000_000_000u64),
        ("h", 3_600_000_000_000),
        ("m", 60_000_000_000),
        ("s", 1_000_000_000),
        ("ms", 1_000_000),
        ("micros", 1_000),
    ];
    if nanos == 0 {
        return "0s".into();
    }
    for (unit, size) in units {
        if nanos >= size {
            let part = nanos % size * parts / size;
            let digits = if parts == 10 { 1 } else { 2 };
            let text = format!("{}.{part:0digits$}", nanos / size);
            return format!("{}{unit}", text.trim_end_matches('0').trim_end_matches('.'));
        }
    }
    format!("{nanos}nanos")
}

#[cfg(test)]
#[path = "snapverify_tests.rs"]
mod tests;
