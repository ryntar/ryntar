//! Server observability: Prometheus metrics with labels, slow log, OpenTelemetry tracing (OTLP/HTTP JSON).
//!
//! Core metrics without labels (`rdb_common::metrics::METRICS`) are emitted alongside; here — what needs labels:
//! requests by kind/status, errors by type, stage latencies by index and shard, storage operations, etc.
//! The number of series is bounded: request kinds — a fixed list, indices — names from the catalog, shards — numbers.

use crate::btree::BTreeMap;
use rdb_common::metrics::Histogram;
use rdb_common::sync::{Arc, Mutex, OnceLock, RwLock};
use serde_json::{json, Value as J};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type Key = (&'static str, Vec<(&'static str, String)>);

#[derive(Default)]
struct Reg {
    counters: RwLock<BTreeMap<Key, Arc<AtomicU64>>>,
    hists: RwLock<BTreeMap<Key, Arc<Histogram>>>,
}

fn reg() -> &'static Reg {
    static R: OnceLock<Reg> = OnceLock::new();
    R.get_or_init(Reg::default)
}

fn key(name: &'static str, labels: &[(&'static str, &str)]) -> Key {
    (name, labels.iter().map(|(k, v)| (*k, v.to_string())).collect())
}

/// Increase the counter `name{labels}` by `n`.
pub fn count(name: &'static str, labels: &[(&'static str, &str)], n: u64) {
    let k = key(name, labels);
    if let Some(c) = reg().counters.read().ok().and_then(|m| m.get(&k).cloned()) {
        c.fetch_add(n, Ordering::Relaxed);
        return;
    }
    if let Ok(mut m) = reg().counters.write() {
        m.entry(k).or_default().fetch_add(n, Ordering::Relaxed);
    }
}

/// Latency observation `name{labels}` (histogram, seconds).
pub fn observe(name: &'static str, labels: &[(&'static str, &str)], d: Duration) {
    let k = key(name, labels);
    if let Some(h) = reg().hists.read().ok().and_then(|m| m.get(&k).cloned()) {
        h.observe(d);
        return;
    }
    if let Ok(mut m) = reg().hists.write() {
        m.entry(k).or_insert_with(|| Arc::new(Histogram::new())).observe(d);
    }
}

/// The sum of the counters `name` whose labels `which` picks.
pub fn total(name: &str, which: impl Fn(&[(&'static str, String)]) -> bool) -> u64 {
    let Ok(m) = reg().counters.read() else { return 0 };
    let of = m.iter().filter(|((n, l), _)| *n == name && which(l));
    of.map(|(_, c)| c.load(Ordering::Relaxed)).sum()
}

/// How often this node has searched each shard, wherever it is, and for how many seconds: (index, shard, times, seconds).
pub fn shard_searches() -> Vec<(String, String, u64, f64)> {
    let Ok(m) = reg().hists.read() else { return Vec::new() };
    let mut out = Vec::new();
    for ((name, l), h) in m.iter() {
        let ("search_shard_seconds", [(_, phase), (_, index), (_, shard)]) = (*name, &l[..]) else {
            continue;
        };
        if phase == "query" {
            let (_, seconds, times) = h.snapshot();
            out.push((index.to_string(), shard.to_string(), times, seconds));
        }
    }
    out
}

/// Writes down why a request failed with a status of the server's own fault: the client got the reason, and whoever looks
/// after the server has to find it too. At most one in a second: a broken disk fails every request.
pub fn failed_request(endpoint: &str, req: &crate::http::Request, r: &crate::http::Response) {
    use rdb_common::log::{Level, Module};
    static LAST: AtomicU64 = AtomicU64::new(0);
    static LEFT_OUT: AtomicU64 = AtomicU64::new(0);
    if r.status < 500 || endpoint.starts_with("internal") {
        return;
    }
    let now = (crate::util::now_ms() / 1000) as u64;
    if LAST.swap(now, Ordering::Relaxed) == now {
        LEFT_OUT.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let (left_out, body) = (LEFT_OUT.swap(0, Ordering::Relaxed), r.tree().unwrap_or_default());
    let of = |k: &str| body["error"][k].as_str().unwrap_or("").to_string();
    // (of a search the reason is that of its shards)
    let cause = body.pointer("/error/root_cause/0/reason").and_then(|c| c.as_str());
    let cause = crate::util::shortened(cause.unwrap_or(&of("reason"))).to_string();
    rdb_common::log!(Module::Core, Level::Warn, "a request failed";
        status = r.status, method = req.method.as_str(), path = crate::util::shortened(&req.path).to_string().as_str(),
        error = of("type").as_str(), reason = cause.as_str(), others_not_told = left_out);
}

/// Drops the series of an index that is gone.
pub fn forget_index(index: &str) {
    let of = |k: &Key| k.1.iter().any(|(l, v)| *l == "index" && v == index);
    if let Ok(mut m) = reg().counters.write() {
        m.retain(|k, _| !of(k));
    }
    if let Ok(mut m) = reg().hists.write() {
        m.retain(|k, _| !of(k));
    }
}

/// The name of an index whose series are dropped with it. (One that is made anew under the name before the old one is
/// let go begins its counts again.)
pub struct Series {
    of: String,
    listed: AtomicBool,
}

impl Series {
    pub fn new(of: String) -> Series {
        Series {
            of,
            listed: false.into(),
        }
    }
    /// The index is one that others see: until then the series of the name are not its own.
    pub fn listed(&self) {
        self.listed.store(true, Ordering::Relaxed);
    }
}

impl Drop for Series {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        if self.listed.load(Ordering::Relaxed) {
            forget_index(&self.of);
        }
    }
}

fn esc(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

fn labels_str(l: &[(&'static str, String)], extra: Option<(&str, &str)>) -> String {
    let mut parts: Vec<String> = l.iter().map(|(k, v)| format!("{k}=\"{}\"", esc(v))).collect();
    if let Some((k, v)) = extra {
        parts.push(format!("{k}=\"{v}\""));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!("{{{}}}", parts.join(","))
    }
}

/// Prometheus text for counters and histograms with labels; `gauges` — instantaneous values (name, labels, number).
pub fn render(out: &mut String, gauges: &[(&'static str, Vec<(&'static str, String)>, f64)]) {
    let mut last = "";
    if let Ok(m) = reg().counters.read() {
        for ((name, l), c) in m.iter() {
            if *name != last {
                let _ = writeln!(out, "# TYPE ryntar_{name} counter");
                last = name;
            }
            let _ = writeln!(
                out,
                "ryntar_{name}{} {}",
                labels_str(l, None),
                c.load(Ordering::Relaxed)
            );
        }
    }
    last = "";
    if let Ok(m) = reg().hists.read() {
        for ((name, l), h) in m.iter() {
            if *name != last {
                let _ = writeln!(out, "# TYPE ryntar_{name} histogram");
                last = name;
            }
            let (buckets, sum, cnt) = h.snapshot();
            let mut acc = 0;
            for (i, b) in buckets.iter().enumerate() {
                acc += b;
                // buckets are sparser: every second power of two (1 µs … 134 s) — fewer series
                if i % 2 == 0 || i + 1 == buckets.len() {
                    let le = format!("{}", (1u64 << i) as f64 / 1e6);
                    let _ = writeln!(out, "ryntar_{name}_bucket{} {acc}", labels_str(l, Some(("le", &le))));
                }
            }
            let _ = writeln!(out, "ryntar_{name}_bucket{} {cnt}", labels_str(l, Some(("le", "+Inf"))));
            let _ = writeln!(out, "ryntar_{name}_sum{} {sum}", labels_str(l, None));
            let _ = writeln!(out, "ryntar_{name}_count{} {cnt}", labels_str(l, None));
        }
    }
    last = "";
    let mut g: Vec<&(&'static str, Vec<(&'static str, String)>, f64)> = gauges.iter().collect();
    g.sort_by(|a, b| a.0.cmp(b.0));
    for (name, l, v) in g {
        if *name != last {
            let _ = writeln!(out, "# TYPE ryntar_{name} gauge");
            last = name;
        }
        let _ = writeln!(out, "ryntar_{name}{} {v}", labels_str(l, None));
    }
}

/// Request kind by path (a bounded set of values for the `endpoint` label).
pub fn endpoint(method: &str, path: &str) -> &'static str {
    let p: Vec<&str> = path.trim_matches('/').split('/').filter(|s| !s.is_empty()).collect();
    match p.as_slice() {
        ["_internal", rest @ ..] => match rest.first().copied() {
            Some("search" | "shard_search" | "query" | "fetch") => "internal_search",
            Some("raft") => "internal_raft",
            Some("shard") => match rest.get(1).copied() {
                Some("query" | "fetch" | "rows" | "dfs" | "suggest") => "internal_search",
                _ => "internal_shard",
            },
            _ => "internal_other",
        },
        [] => "root",
        [.., "_search"]
        | [.., "_search", "template"]
        | [.., "_msearch"]
        | [.., "_msearch", "template"]
        | [.., "_rank_eval"]
        | [_, "_mvt", ..] => "search",
        [.., "_eql", "search"] | [.., "_async_search"] | [.., "_knn_search"] | ["_sql"] | ["_query"] => "search",
        ["_sql", "translate"] => "search",
        [.., "_doc"] => "index_doc",
        ["_search", "scroll", ..] => "scroll",
        [.., "_count"] => "count",
        [.., "_bulk"] => "bulk",
        [.., "_doc", _] | [.., "_create", _] if method != "GET" && method != "HEAD" => "index_doc",
        [.., "_doc", _] | [.., "_source", _] => "get",
        [.., "_update", _] => "update",
        [.., "_mget"] => "mget",
        [.., "_refresh"] => "refresh",
        [.., "_reindex"] | [.., "_update_by_query"] | [.., "_delete_by_query"] => "by_query",
        [.., "_pit"] => "pit",
        ["_cat", ..] => "cat",
        ["_cluster", ..] | ["_nodes", ..] => "cluster",
        ["_snapshot", ..] => "snapshot",
        ["_aliases"] | [.., "_alias"] | [.., "_alias", _] | [.., "_aliases"] => "aliases",
        [.., "_mapping"] | [.., "_settings"] | [.., "_mapping", _] => "mapping_settings",
        ["_prometheus", ..] => "metrics",
        ["_dashboard", ..] => "dashboard",
        [i] if !i.starts_with('_') => "index_admin",
        _ => "other",
    }
}

/// Whether a client asks for a search with this request, in whatever language. Closing a scroll is none, nor is asking
/// for the answer of an async search or deleting it.
pub fn is_query(method: &str, path: &str) -> bool {
    if method == "DELETE" {
        return false;
    }
    let mut last = path.trim_end_matches('/').rsplit('/');
    match last.next() {
        Some(
            "_search" | "_msearch" | "_count" | "_async_search" | "_knn_search" | "_sql" | "_query" | "_rank_eval",
        ) => !path.starts_with("/_internal/"),
        // (`_eql` is `<index>/_eql/search`)
        Some("template" | "scroll") => matches!(last.next(), Some("_search" | "_msearch")),
        Some("search") => last.next() == Some("_eql"),
        Some("async") => last.next() == Some("_query"),
        _ => false,
    }
}

// ------------------------------------------------------------------ process

static DATA_DIR: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);
/// The last walk of the data directory ([`disk_used`]).
static DISK_USED: Mutex<Option<(Instant, u64)>> = Mutex::new(None);

pub fn set_data_dir(p: std::path::PathBuf) {
    if let Ok(mut last) = DISK_USED.lock() {
        *last = None;
    }
    if let Ok(mut d) = DATA_DIR.lock() {
        *d = Some(p);
    }
}

/// Bytes in the data directory (walked once every 30 s, between walks — the remembered value).
pub fn disk_used() -> Option<u64> {
    let mut l = DISK_USED.lock().ok()?;
    if let Some((t, v)) = *l {
        if t.elapsed() < Duration::from_secs(30) {
            return Some(v);
        }
    }
    *l = l.map(|(_, v)| (Instant::now(), v));
    drop(l); // (the others get the old value while the directory is walked)
    fn walk(p: &std::path::Path) -> u64 {
        let Ok(rd) = std::fs::read_dir(p) else { return 0 };
        rd.flatten()
            .map(|e| match e.metadata() {
                Ok(m) if m.is_dir() => walk(&e.path()),
                Ok(m) => m.len(),
                Err(_) => 0,
            })
            .sum()
    }
    let dir = DATA_DIR.lock().ok()?.clone()?;
    let v = walk(&dir);
    *DISK_USED.lock().ok()? = Some((Instant::now(), v));
    Some(v)
}

/// The size of the disk with the data directory and what is free on it.
pub fn disk_space() -> Option<(u64, u64)> {
    let dir = DATA_DIR.lock().ok()?.clone()?;
    space_at(&dir)
}

/// The size of the disk with this directory and what is free on it.
pub(crate) fn space_at(dir: &std::path::Path) -> Option<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let dir = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    // SAFETY: a structure of plain numbers, for which zeros are a value.
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: a path that ends with a zero and a structure of this function, both alive during the call.
    if unsafe { libc::statvfs(dir.as_ptr(), &mut s) } != 0 {
        return None;
    }
    #[allow(clippy::unnecessary_cast)] // (32 bits on macOS)
    let (all, free, unit) = (s.f_blocks as u64, s.f_bavail as u64, s.f_frsize as u64);
    Some((all.saturating_mul(unit), free.saturating_mul(unit)))
}

/// Processor time the process has used.
pub fn cpu_time() -> Duration {
    // SAFETY: as above.
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: a structure of this function, alive during the call.
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let of =
        |t: libc::timeval| Duration::from_secs(t.tv_sec.max(0) as u64) + Duration::from_micros(t.tv_usec.max(0) as u64);
    of(u.ru_utime) + of(u.ru_stime)
}

/// Resident memory of the process.
#[cfg(target_os = "macos")]
pub fn process_rss() -> Option<u64> {
    // SAFETY: a structure of plain numbers, for which zeros are a value.
    let mut t: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&t) as libc::c_int;
    let to = std::ptr::from_mut(&mut t).cast();
    // SAFETY: the system writes at most `size` bytes to the structure, which is alive during the call.
    let got = unsafe { libc::proc_pidinfo(libc::getpid(), libc::PROC_PIDTASKINFO, 0, to, size) };
    (got == size).then_some(t.pti_resident_size)
}

/// Resident memory of the process (Linux: /proc/self/statm).
#[cfg(not(target_os = "macos"))]
pub fn process_rss() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = s.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: a question to the system without a pointer.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Some(pages * u64::try_from(page).unwrap_or(4096))
}

/// Open file descriptors (Linux: /proc/self/fd).
pub fn open_fds() -> Option<usize> {
    std::fs::read_dir("/proc/self/fd").ok().map(|d| d.count())
}

// ------------------------------------------------------------------ slow log

static SLOW_MS: AtomicU64 = AtomicU64::new(u64::MAX);

/// Slow log threshold (ms); [`u64::MAX`] — disabled. Set by `--slowlog-ms` / `RYNTAR_SLOWLOG_MS`.
pub fn set_slowlog_ms(ms: u64) {
    SLOW_MS.store(ms, Ordering::Relaxed);
}

/// Write to the slow log if the request is slower than the threshold: a JSON line to stderr with a per-stage breakdown.
/// `took` — the handler's time (the threshold applies to it); `total` — from the first byte of the request read to
/// the last byte of the response written, when known. Every stage carries its `level`: the stages of level 0 follow
/// each other and add up to `total_ms` (less what no stage covers); deeper ones run inside them, possibly in
/// parallel (shards, segments).
pub fn slowlog(
    endpoint: &str,
    (method, path): (&str, &str),
    body: &[u8],
    took: Duration,
    total: Option<Duration>,
    status: u16,
    trace: Option<&Trace>,
) {
    let thr = SLOW_MS.load(Ordering::Relaxed);
    if thr == u64::MAX || (took.as_millis() as u64) < thr {
        return;
    }
    if is_query(method, path.split('?').next().unwrap_or(path)) {
        rdb_common::metrics::METRICS.slow_queries_total.inc();
    }
    count("slow_requests_total", &[("endpoint", endpoint)], 1);
    // (only what a search asks for: other bodies are documents, credentials or the forms of the program around)
    const SEARCH: [&str; 15] = [
        "_eql",
        "_search",
        "_msearch",
        "_async_search",
        "_count",
        "_sql",
        "_query",
        "_explain",
        "_validate",
        "_rank_eval",
        "_field_caps",
        "_terms_enum",
        "_delete_by_query",
        "_update_by_query",
        "_knn_search",
    ];
    let first = path.split(['/', '?']).find(|p| p.starts_with('_') && *p != "_all");
    let shown = endpoint != "app" && first.is_some_and(|p| SEARCH.contains(&p));
    let body = if shown { body } else { &[][..] };
    let src = String::from_utf8_lossy(&body[..body.len().min(4096)]).to_string();
    let stages: Vec<J> = trace
        .map(|t| {
            t.spans
                .lock()
                .map(|s| {
                    s.iter()
                        .map(|x| {
                            json!({"name": x.name, "level": x.level, "ms": (x.end_ns.saturating_sub(x.start_ns)) as f64 / 1e6,
                                   "at_ms": x.start_ns.saturating_sub(t.base_ns) as f64 / 1e6, "attrs": x.attrs})
                        })
                        .collect()
                })
                .unwrap_or_default()
        })
        .unwrap_or_default();
    let mut line = json!({
        "type": "slowlog", "ts": now_ns() / 1_000_000, "endpoint": endpoint, "path": crate::util::shortened(path), "status": status,
        "took_ms": took.as_secs_f64() * 1e3, "total_ms": total.map(|d| d.as_secs_f64() * 1e3),
        "trace_id": trace.map(|t| t.trace_id.clone()), "source": src, "stages": stages,
    });
    let dropped = trace.map_or(0, |t| t.dropped.load(Ordering::Relaxed));
    if dropped > 0 {
        line["stages_dropped"] = dropped.into();
    }
    log_line(line.to_string());
}

/// A message to the slow log writer thread: a line, or a flush request answered once every line queued before
/// it is written.
enum LogMsg {
    Line(String),
    Flush(rdb_common::sync::mpsc::Sender<()>),
}

/// The bytes of the lines that wait.
static LINES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

static LOG_TX: OnceLock<Option<rdb_common::sync::mpsc::SyncSender<LogMsg>>> = OnceLock::new();

/// Starts a writer thread that writes the queued lines to `out`, one per line, in order; `None` if the thread could
/// not be started.
fn log_writer<W: std::io::Write + Send + 'static>(
    mut out: W,
    cap: usize,
) -> Option<rdb_common::sync::mpsc::SyncSender<LogMsg>> {
    let (tx, rx) = rdb_common::sync::mpsc::sync_channel::<LogMsg>(cap);
    rdb_common::thread::Builder::new()
        .name("slowlog".into())
        .spawn(move || {
            for m in rx {
                match m {
                    LogMsg::Line(l) => {
                        let _ = writeln!(out, "{l}");
                        // (one that came another way was not counted)
                        let less = |n: usize| Some(n.saturating_sub(l.len()));
                        let _ = LINES.try_update(Ordering::Relaxed, Ordering::Relaxed, less);
                    }
                    LogMsg::Flush(done) => {
                        let _ = out.flush();
                        let _ = done.send(());
                    }
                }
            }
        })
        .ok()
        .map(|_| tx)
}

/// Waits until every line queued to `tx` before the call is written, at most `timeout`. True if drained.
fn log_drain(tx: &rdb_common::sync::mpsc::SyncSender<LogMsg>, timeout: Duration) -> bool {
    use rdb_common::sync::mpsc::TrySendError;
    let deadline = Instant::now() + timeout;
    let (done_tx, done_rx) = rdb_common::sync::mpsc::channel();
    let mut msg = LogMsg::Flush(done_tx);
    loop {
        match tx.try_send(msg) {
            Ok(()) => break,
            Err(TrySendError::Disconnected(_)) => return false,
            Err(TrySendError::Full(m)) => {
                if Instant::now() >= deadline {
                    return false;
                }
                msg = m;
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
    done_rx
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .is_ok()
}

/// Writes a slow log line to stderr on a background thread: the connection thread does not wait for the write
/// (stderr may be a file on a slow disk, and the next request of a kept-alive connection would wait behind it).
/// A full queue (4,096 lines, or [`most_waiting`]) makes the caller wait rather than drop lines. Lines still queued when the process
/// exits are lost unless [`flush_slowlog`] ran first (the server calls it on an orderly shutdown).
fn log_line(line: String) {
    match LOG_TX.get_or_init(|| log_writer(std::io::stderr(), 4096)) {
        Some(tx) => {
            let n = line.len();
            while LINES.load(Ordering::Relaxed) > most_waiting() {
                std::thread::sleep(Duration::from_millis(2));
            }
            LINES.fetch_add(n, Ordering::Relaxed);
            if let Err(e) = tx.send(LogMsg::Line(line)) {
                if let LogMsg::Line(l) = e.0 {
                    eprintln!("{l}");
                }
            }
        }
        None => eprintln!("{line}"),
    }
}

/// Waits until the slow log lines queued so far are written to stderr, at most `timeout`; true if they are.
/// Returns at once when no line was ever logged.
pub fn flush_slowlog(timeout: Duration) -> bool {
    match LOG_TX.get() {
        Some(Some(tx)) => log_drain(tx, timeout),
        _ => true,
    }
}

// ------------------------------------------------------------------ tracing

pub struct Span {
    pub name: String,
    /// 0: a stage of the request (stages of level 0 do not overlap); 1, 2: a part of an enclosing stage
    /// (a shard, a segment; parts may run in parallel)
    pub level: u8,
    pub span_id: String,
    pub parent: Option<String>,
    pub start_ns: u64,
    pub end_ns: u64,
    pub attrs: J,
}

/// Trace of a single request: stage spans (coordinator, shards, fetch, merge).
pub struct Trace {
    pub trace_id: String,
    pub root: String,
    pub parent: Option<String>,
    pub sampled: bool,
    /// (the first [`Trace::MOST`]: each part of a request adds some, and there may be tens of thousands of parts)
    pub spans: Mutex<Vec<Span>>,
    /// How many more there were.
    dropped: AtomicU64,
    /// The trace's clock origin: span times are `base_ns` + the monotonic time since `base`.
    base: Instant,
    base_ns: u64,
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn rand_hex(bytes: usize) -> String {
    use std::hash::{BuildHasher, Hasher};
    let mut s = String::new();
    while s.len() < bytes * 2 {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(now_ns());
        let _ = write!(s, "{:016x}", h.finish());
    }
    s.truncate(bytes * 2);
    s
}

static SAMPLE_PPM: AtomicU64 = AtomicU64::new(0);
/// The spans that wait to be sent, and about what they take.
static EXPORTER: OnceLock<Mutex<(Vec<J>, usize)>> = OnceLock::new();

/// How many bytes may wait: of spans for the collector, and of lines for the slow log.
fn most_waiting() -> usize {
    match crate::memgov::GOV.ceiling() {
        0 => 32 << 20,
        c => (c / 64).clamp(1 << 20, 32 << 20),
    }
}

/// Where the exporter thread sends traces (the endpoint and the service name); `None`: they are dropped.
static EXPORTING: AtomicBool = AtomicBool::new(false);
static EXPORT_TO: Mutex<Option<(String, String)>> = Mutex::new(None);

/// Enable export: `endpoint` — OTLP/HTTP (`http://collector:4318/v1/traces`), `ratio` — fraction of traces 0..1.
pub fn init_tracing(endpoint: Option<String>, ratio: f64, service: String) {
    SAMPLE_PPM.store((ratio.clamp(0.0, 1.0) * 1e6) as u64, Ordering::Relaxed);
    let to = endpoint.filter(|e| !e.is_empty()).map(|e| (e, service));
    let wanted = to.is_some();
    EXPORTING.store(wanted, Ordering::Relaxed);
    if let Ok(mut t) = EXPORT_TO.lock() {
        *t = to;
    }
    // (the thread is started with the first server that exports and serves the later ones of the process too)
    if !wanted || EXPORTER.set(Mutex::default()).is_err() {
        return;
    }
    rdb_common::thread::Builder::new()
        .name("otlp-export".into())
        .spawn(move || loop {
            std::thread::sleep(Duration::from_secs(2));
            let _one = SENDING.lock();
            export_waiting(Duration::from_secs(5));
        })
        .ok();
}

/// Held while a batch of traces is on its way to the collector.
static SENDING: Mutex<()> = Mutex::new(());

/// Sends the traces that wait, before the process ends; a collector that does not answer holds it up for `timeout` at
/// most.
pub fn flush_traces(timeout: Duration) {
    let end = Instant::now() + timeout;
    while exporting() {
        if let Ok(_one) = SENDING.try_lock() {
            let left = end.saturating_duration_since(Instant::now());
            return export_waiting(left.max(Duration::from_millis(100)));
        }
        if Instant::now() >= end {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Whether there is a collector.
fn exporting() -> bool {
    EXPORTING.load(Ordering::Relaxed)
}

/// Sends the traces that wait as one request, which may take `timeout`.
fn export_waiting(timeout: Duration) {
    let batch: Vec<J> = EXPORTER
        .get()
        .and_then(|q| q.lock().ok().map(|mut v| std::mem::take(&mut *v).0))
        .unwrap_or_default();
    if batch.is_empty() {
        return;
    }
    let Some((ep, service)) = EXPORT_TO.lock().ok().and_then(|t| t.clone()) else {
        return;
    };
    // (as text at once: a tree around the spans would be a copy of them)
    let made = crate::memgov::job(move || {
        let service = json!([{"key": "service.name", "value": {"stringValue": service}}]);
        let mut body = format!(
            r#"{{"resourceSpans":[{{"resource":{{"attributes":{service}}},"scopeSpans":[{{"scope":{{"name":"ryntar"}},"spans":"#
        )
        .into_bytes();
        serde_json::to_writer(&mut body, &batch).map_err(|e| crate::error::EsError::illegal(e.to_string()))?;
        body.extend_from_slice(b"}]}]}");
        Ok(body)
    });
    // (without the memory for it there is no trace)
    let Ok(body) = made else {
        count("otlp_exports_total", &[("result", "error")], 1);
        return;
    };
    let r = ureq::post(&ep)
        .timeout(timeout)
        .set("content-type", "application/json")
        .send_bytes(&body);
    count(
        "otlp_exports_total",
        &[("result", if r.is_ok() { "ok" } else { "error" })],
        1,
    );
}

/// Whether these are the parts of a `traceparent` (W3C Trace Context): version, ids that are not all zeros, flags.
fn is_traceparent(p: &[&str]) -> bool {
    let hex = |s: &str, n: usize| s.len() == n && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
    let id = |s: &str, n: usize| hex(s, n) && s.bytes().any(|c| c != b'0');
    let parts = p.len() == 4 || p.len() > 4 && p[0] != "00";
    parts && hex(p[0], 2) && p[0] != "ff" && id(p[1], 32) && id(p[2], 16) && hex(p[3], 2)
}

/// Whether one more trace a client asks for (the sampled flag of its `traceparent`) is taken: a few hundred a second, so
/// that clients cannot fill the queue and the collector. Of those beyond as many as `--trace-sample` says.
fn asked_for() -> bool {
    static LAST: Mutex<(u64, u32)> = Mutex::new((0, 0));
    let mut last = LAST.lock().unwrap_or_else(|p| p.into_inner());
    one_more(&mut last, crate::util::now_ms() as u64 / 1000)
}

/// Counts one in the second `now`; `last`: the second counted, and how many it had.
fn one_more(last: &mut (u64, u32), now: u64) -> bool {
    const PER_SECOND: u32 = 200;
    if last.0 != now {
        *last = (now, 0);
    }
    last.1 = last.1.saturating_add(1);
    last.1 <= PER_SECOND
}

impl Trace {
    const MOST: usize = 1_000;

    /// Start a request trace: continues an incoming `traceparent` (W3C) or starts a new one with the sampling probability.
    /// `node`: the request is of another node of the cluster, which has decided for the whole of it.
    /// Without a collector only the slow log needs one.
    pub fn start(traceparent: Option<&str>, node: bool) -> Option<Arc<Trace>> {
        Trace::begin(traceparent, node, exporting())
    }

    pub(crate) fn begin(traceparent: Option<&str>, node: bool, exported: bool) -> Option<Arc<Trace>> {
        let ppm = SAMPLE_PPM.load(Ordering::Relaxed);
        let drawn = || ppm != 0 && u64::from_str_radix(&rand_hex(4), 16).unwrap_or(0) % 1_000_000 < ppm;
        let (trace_id, parent, sampled) = match traceparent.map(|t| t.split('-').collect::<Vec<_>>()) {
            Some(p) if is_traceparent(&p) => (
                p[1].to_string(),
                Some(p[2].to_string()),
                u8::from_str_radix(p[3], 16).is_ok_and(|f| f & 1 == 1) && exported && (node || asked_for() || drawn()),
            ),
            _ => (rand_hex(16), None, !node && drawn()),
        };
        let sampled = sampled && exported;
        if !sampled && SLOW_MS.load(Ordering::Relaxed) == u64::MAX {
            return None;
        }
        Some(Arc::new(Trace {
            trace_id,
            root: rand_hex(8),
            parent,
            sampled,
            spans: Mutex::new(Vec::with_capacity(32)),
            dropped: AtomicU64::new(0),
            base: Instant::now(),
            base_ns: now_ns(),
        }))
    }

    /// Wall-clock nanoseconds of the monotonic instant `t` (before or after the trace's start).
    fn ns_of(&self, t: Instant) -> u64 {
        match t.checked_duration_since(self.base) {
            Some(d) => self.base_ns + d.as_nanos() as u64,
            None => self
                .base_ns
                .saturating_sub(self.base.duration_since(t).as_nanos() as u64),
        }
    }

    /// Record a finished stage of level 0 (a child of the root) that started at `start` and ends now.
    pub fn span(&self, name: &str, start: Instant, attrs: J) {
        self.span_at(0, name, start, Instant::now(), attrs);
    }

    /// Record a finished span of `level` from `start` to `end`.
    pub fn span_at(&self, level: u8, name: &str, start: Instant, end: Instant, attrs: J) {
        let (start_ns, end_ns) = (self.ns_of(start), self.ns_of(end));
        self.push(level, name, start_ns, end_ns, attrs);
    }

    /// Record a span of `level` that ends now and lasted `dur` in all (a time summed over pieces, e.g. over the
    /// hits of a page).
    pub fn span_dur(&self, level: u8, name: &str, dur: Duration, attrs: J) {
        let end_ns = self.ns_of(Instant::now());
        self.push(level, name, end_ns.saturating_sub(dur.as_nanos() as u64), end_ns, attrs);
    }

    fn push(&self, level: u8, name: &str, start_ns: u64, end_ns: u64, attrs: J) {
        if let Ok(mut s) = self.spans.lock() {
            // (the stages of the request itself, which are over last, say where its time went)
            let most = if level == 0 { 2 * Trace::MOST } else { Trace::MOST };
            if s.len() >= most {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                return;
            }
            s.push(Span {
                name: name.to_string(),
                level,
                span_id: rand_hex(8),
                parent: Some(self.root.clone()),
                start_ns,
                end_ns,
                attrs,
            });
        }
    }

    /// Header for outgoing internal requests (trace continuation on other nodes).
    pub fn traceparent(&self) -> String {
        format!(
            "00-{}-{}-{}",
            self.trace_id,
            self.root,
            if self.sampled { "01" } else { "00" }
        )
    }

    /// Finish: root span + children into the export queue (if the trace is sampled).
    pub fn finish(&self, name: &str, start: Instant, attrs: J) {
        if !self.sampled {
            return;
        }
        let Some(q) = EXPORTER.get() else { return };
        // (nobody waits for a trace: while the queue is full there is none)
        if q.lock().is_ok_and(|v| v.1 > most_waiting()) {
            return;
        }
        let dur = start.elapsed().as_nanos() as u64;
        let end = now_ns();
        let kv = |a: &J| -> Vec<J> {
            a.as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| {
                    json!({"key": k, "value": {"stringValue": match v.as_str() {
                        // (a path is as long as the client likes)
                        Some(s) => crate::util::shortened(s).into_owned(),
                        None => v.to_string(),
                    }}})
                })
                .collect()
        };
        let mut out = vec![json!({
            "traceId": self.trace_id, "spanId": self.root, "parentSpanId": self.parent.clone().unwrap_or_default(), "name": name, "kind": 2,
            "startTimeUnixNano": end.saturating_sub(dur).to_string(), "endTimeUnixNano": end.to_string(), "attributes": kv(&attrs),
        })];
        if let Ok(s) = self.spans.lock() {
            for x in s.iter() {
                out.push(json!({
                    "traceId": self.trace_id, "spanId": x.span_id, "parentSpanId": x.parent.clone().unwrap_or_default(), "name": x.name, "kind": 1,
                    "startTimeUnixNano": x.start_ns.to_string(), "endTimeUnixNano": x.end_ns.to_string(), "attributes": kv(&x.attrs),
                }));
            }
        }
        if let Ok(mut v) = q.lock() {
            v.1 += out.iter().map(crate::util::json_heap).sum::<usize>();
            v.0.extend(out);
        }
    }
}

thread_local! {
    static CURRENT: std::cell::RefCell<Option<Arc<Trace>>> = const { std::cell::RefCell::new(None) };
}

/// Trace of the current request (HTTP handler thread).
pub fn current() -> Option<Arc<Trace>> {
    CURRENT.with(|c| c.borrow().clone())
}

pub fn set_current(t: Option<Arc<Trace>>) {
    CURRENT.with(|c| *c.borrow_mut() = t);
}

/// `f` with `trace` as the current trace of this thread (a pool thread working for a request), the previous one
/// restored after.
pub fn with_current<R>(trace: &Option<Arc<Trace>>, f: impl FnOnce() -> R) -> R {
    if trace.is_none() && CURRENT.with(|c| c.borrow().is_none()) {
        return f();
    }
    let _back = crate::util::lend(&CURRENT, trace.clone());
    f()
}

// ------------------------------------------------------------------ stage timers
//
// Everything below reads the clock only when the request is traced: an untraced request (the default) pays a
// branch on `None`, no clock read and no allocation.

/// The clock now when `trace` is on, else `None`.
#[inline]
pub fn clock(trace: &Option<Arc<Trace>>) -> Option<Instant> {
    trace.as_ref().map(|_| Instant::now())
}

/// Records the stage `name` of `level` from `start` (taken by [`clock`]) to now; `attrs` are built only when
/// the request is traced.
#[inline]
pub fn stage(trace: &Option<Arc<Trace>>, level: u8, name: &str, start: Option<Instant>, attrs: impl FnOnce() -> J) {
    if let (Some(t), Some(s)) = (trace, start) {
        t.span_at(level, name, s, Instant::now(), attrs());
    }
}

/// A stage recorded when dropped (every exit of a scope counts): see [`timer`].
pub struct Timer<'a> {
    on: Option<(&'a Trace, Instant)>,
    level: u8,
    name: &'static str,
    attrs: J,
}

/// A timer of the stage `name` of `level` that ends when the returned guard is dropped; `attrs` are built only
/// when the request is traced.
#[inline]
pub fn timer<'a>(trace: &'a Option<Arc<Trace>>, level: u8, name: &'static str, attrs: impl FnOnce() -> J) -> Timer<'a> {
    match trace {
        None => Timer {
            on: None,
            level,
            name,
            attrs: J::Null,
        },
        Some(t) => Timer {
            on: Some((t, Instant::now())),
            level,
            name,
            attrs: attrs(),
        },
    }
}

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        if let Some((t, s)) = self.on {
            t.span_at(
                self.level,
                self.name,
                s,
                Instant::now(),
                std::mem::take(&mut self.attrs),
            );
        }
    }
}

/// Time summed over many short pieces (the hits of a page): one clock read per boundary, only when traced.
#[derive(Default)]
pub struct Acc {
    pub sum: Duration,
    pub n: u64,
}

impl Acc {
    /// Adds the time from `*at` to now and moves `*at` to now (no-op when `at` is `None`: not traced).
    #[inline]
    pub fn lap(&mut self, at: &mut Option<Instant>) {
        if let Some(a) = at {
            let now = Instant::now();
            self.sum += now - *a;
            self.n += 1;
            *a = now;
        }
    }
}

static NODE_ID: rdb_common::sync::OnceLock<String> = rdb_common::sync::OnceLock::new();

/// Identifier of this node as responses name it (`_node` of an explained hit, `_nodes`, `_cat/nodes`).
pub fn node_id() -> &'static str {
    NODE_ID.get().map_or("node-0", |s| s.as_str())
}

/// Sets the node identifier once at startup (cluster mode: the configured node id).
pub fn set_node_id(id: String) {
    let _ = NODE_ID.set(id);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_that_fails_is_in_the_log() {
        struct To(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for To {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let req = crate::http::Request {
            method: "GET".into(),
            path: "/of-the-log-test".into(),
            query: vec![],
            headers: vec![],
            body: vec![],
        };
        let of = |status: u16| {
            let e = json!({"error": {"type": "exception", "reason": "the disk is gone"}, "status": status});
            crate::http::Response::json(status, e.to_string().into_bytes())
        };
        let kept = Arc::new(Mutex::new(Vec::new()));
        rdb_common::log::set_sink(Some(Box::new(To(kept.clone()))));
        failed_request("search", &req, &of(404));
        (0..500).for_each(|_| failed_request("search", &req, &of(500)));
        rdb_common::log::set_sink(None);
        let log = String::from_utf8(kept.lock().unwrap().clone()).unwrap();
        let ours: Vec<&str> = log.lines().filter(|l| l.contains("/of-the-log-test")).collect();
        // (one in a second, and the second may have changed meanwhile)
        assert!((1..=3).contains(&ours.len()), "{log}");
        assert!(ours[0].contains("500") && ours[0].contains("the disk is gone"), "{log}");
    }

    #[test]
    fn closing_is_no_search() {
        for (method, path, want) in [
            ("DELETE", "/_search/scroll", false),
            ("POST", "/_search/scroll", true),
            ("POST", "/_query/async", true),
            ("GET", "/a/_search", true),
            ("GET", "/_query/async/abc", false),
        ] {
            assert_eq!(is_query(method, path), want, "{method} {path}");
        }
    }

    /// An index that was made for one request leaves the series of the real one with its name.
    #[test]
    fn a_passing_index_forgets_nothing_of_others() {
        let there = || total("t_passing", |_| true) > 0;
        count("t_passing", &[("index", "passing-by")], 1);
        drop(Series::new("passing-by".into()));
        assert!(there());
        let listed = Series::new("passing-by".into());
        listed.listed();
        drop(listed);
        assert!(!there());
    }

    #[test]
    fn the_requests_of_a_node_are_no_strangers() {
        let mut last = (0, 0);
        assert_eq!((0..1000).filter(|_| one_more(&mut last, 7)).count(), 200);
        assert!(one_more(&mut last, 8));
        // (what a node has decided for a request is not counted, however many shards it asks)
        let parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        assert!((0..1000).all(|_| Trace::begin(Some(parent), true, true).is_some_and(|t| t.sampled)));
        // (nobody to send it to: it is not taken)
        assert!(Trace::begin(Some(parent), true, false).is_none_or(|t| !t.sampled));
    }

    /// A sink that writes slowly into a shared buffer (a slow disk behind stderr).
    struct Slow(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Slow {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            std::thread::sleep(Duration::from_millis(2));
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A sink whose writes wait until the sender of `0` is dropped.
    struct Stuck(rdb_common::sync::mpsc::Receiver<()>);

    impl std::io::Write for Stuck {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            let _ = self.0.recv();
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The drain waits until every line queued before it is written (in order), and gives up after its timeout
    /// when the writer cannot keep up.
    #[test]
    fn slowlog_queue_drains() {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let tx = log_writer(Slow(buf.clone()), 8).unwrap();
        for i in 0..40 {
            tx.send(LogMsg::Line(format!("line {i}"))).unwrap();
        }
        assert!(log_drain(&tx, Duration::from_secs(30)));
        let text = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        let want: String = (0..40).map(|i| format!("line {i}\n")).collect();
        assert_eq!(text, want);

        // a writer that is stuck (until `release` drops): the drain returns false after its timeout instead of
        // hanging, also when the queue is full
        let (release, held) = rdb_common::sync::mpsc::channel::<()>();
        let tx = log_writer(Stuck(held), 2).unwrap();
        for i in 0..3 {
            tx.send(LogMsg::Line(format!("{i}"))).unwrap();
        }
        let t = Instant::now();
        assert!(!log_drain(&tx, Duration::from_millis(50)));
        assert!(t.elapsed() >= Duration::from_millis(50) && t.elapsed() < Duration::from_secs(5));
        drop(release);
        assert!(log_drain(&tx, Duration::from_secs(30)));
        // nothing was ever logged through the global queue in a fresh state, or it drains: never a hang
        let t = Instant::now();
        let _ = flush_slowlog(Duration::from_millis(200));
        assert!(t.elapsed() < Duration::from_secs(5));
    }
    #[test]
    fn labeled_metrics_render() {
        count("t_requests_total", &[("endpoint", "search"), ("status", "200")], 2);
        observe(
            "t_stage_seconds",
            &[("stage", "query"), ("index", "a\"b")],
            Duration::from_millis(3),
        );
        let mut s = String::new();
        render(&mut s, &[("t_gauge", vec![("x", "1".into())], 5.0)]);
        assert!(s.contains("ryntar_t_requests_total{endpoint=\"search\",status=\"200\"} 2"));
        assert!(s.contains("ryntar_t_stage_seconds_count{stage=\"query\",index=\"a\\\"b\"} 1"));
        assert!(s.contains("le=\"+Inf\""));
        assert!(s.contains("ryntar_t_gauge{x=\"1\"} 5"));
        for line in s.lines().filter(|l| !l.starts_with('#')) {
            assert!(line.rsplit_once(' ').unwrap().1.parse::<f64>().is_ok(), "{line}");
        }
    }
    #[test]
    fn endpoints() {
        assert_eq!(endpoint("POST", "/idx/_search"), "search");
        assert_eq!(endpoint("POST", "/_bulk"), "bulk");
        assert_eq!(endpoint("PUT", "/idx/_doc/1"), "index_doc");
        assert_eq!(endpoint("GET", "/idx/_doc/1"), "get");
        assert_eq!(endpoint("GET", "/_cluster/health"), "cluster");
        assert_eq!(endpoint("POST", "/_search/scroll"), "scroll");
    }
    #[test]
    fn traceparent_continues() {
        let t = Trace::begin(
            Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
            false,
            true,
        )
        .unwrap();
        assert_eq!(t.trace_id, "0af7651916cd43dd8448eb211c80319c");
        assert!(t.traceparent().starts_with("00-0af7651916cd43dd8448eb211c80319c-"));
    }
}
