//! Minimal thread-based HTTP/1.1 server: keep-alive, Content-Length and chunked, gzip for requests and responses,
//! body size limit, a limit on concurrently executing requests with a queue and 429 rejection.
//!
//! Why a custom one rather than hyper/tokio: request handlers are synchronous computations on the core pool (rayon);
//! an async runtime would only add context switches here. One thread per connection, bounded by `max_connections`.
use crate::tls::{self, Tls};
use rdb_common::log::{Level, Module};
use rdb_common::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    /// Path without the query string, with %XX decoded — except an encoded slash and percent sign, which
    /// stay as `%2F` and `%25` so that a segment (a document id) may contain a slash. `segments` gives the
    /// fully decoded segments.
    pub path: String,
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// A request read from a connection.
struct Read1 {
    req: Request,
    http10: bool,
    /// when its first byte arrived
    started: Instant,
    /// the room its body takes (`memgov`), until it is answered
    _room: Room,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
    /// Path segments, fully decoded.
    pub fn segments(&self) -> Vec<String> {
        self.path
            .trim_matches('/')
            .split('/')
            .filter(|s| !s.is_empty())
            .map(|s| {
                if s.contains('%') {
                    s.replace("%2F", "/").replace("%25", "%")
                } else {
                    s.to_string()
                }
            })
            .collect()
    }
    pub fn param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
    pub fn flag(&self, name: &str) -> bool {
        matches!(self.param(name), Some("" | "true"))
    }
}

pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
    pub content_type: &'static str,
    pub headers: Vec<(String, String)>,
    /// Called once the response is written, or the write failed (traced requests only: `None` costs nothing),
    /// with its timing. `write_response` is the only consumer: every response a handler returns goes through it.
    pub on_sent: Option<OnSent>,
}

impl Response {
    /// The body of an answer the server gave itself, as a tree; `null`: there is none, or it is no JSON.
    pub fn tree(&self) -> crate::error::EsResult<serde_json::Value> {
        match self.body.is_empty() || !self.content_type.contains("json") {
            true => Ok(serde_json::Value::Null),
            false => crate::util::read_back(&self.body, "the answer of a request of the server to itself"),
        }
    }
}

/// See [`Response::on_sent`].
pub type OnSent = Box<dyn FnOnce(Sent) + Send>;

/// Timing of a written response: `start` — the writer took it, `encoded` — compressed (gzip) and framed,
/// `done` — the last byte handed to the socket, or the write failed (`ok` false: the client went away, a write
/// timeout).
pub struct Sent {
    pub start: Instant,
    pub encoded: Instant,
    pub done: Instant,
    pub gzip: bool,
    /// Bytes of the framed response (head and body), written or not.
    pub bytes: usize,
    /// Whether the whole response was written and flushed.
    pub ok: bool,
}

/// Runs `on_sent` when dropped, so that every exit of `write_response` reports: a successful write, a failed
/// one (`?`), and an early return. Not during a panic: a panic in the callback then would abort the process.
struct SentGuard {
    f: Option<OnSent>,
    start: Instant,
    encoded: Option<Instant>,
    gzip: bool,
    bytes: usize,
    ok: bool,
}

impl Drop for SentGuard {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        if std::thread::panicking() {
            return;
        }
        if let Some(f) = self.f.take() {
            let done = Instant::now();
            f(Sent {
                start: self.start,
                encoded: self.encoded.unwrap_or(done),
                done,
                gzip: self.gzip,
                bytes: self.bytes,
                ok: self.ok,
            });
        }
    }
}

thread_local! {
    /// When the first byte of the request this connection thread is handling arrived.
    static READ_START: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

/// When the first byte of the request being handled on this thread arrived (`None` outside the HTTP server).
pub fn read_start() -> Option<Instant> {
    READ_START.with(|c| c.get())
}

impl Response {
    pub fn json(status: u16, body: Vec<u8>) -> Self {
        Response {
            status,
            body,
            content_type: "application/json",
            headers: Vec::new(),
            on_sent: None,
        }
    }
    pub fn text(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Response {
            status,
            body: body.into(),
            content_type: "text/plain; charset=UTF-8",
            headers: Vec::new(),
            on_sent: None,
        }
    }
}

/// Limits of the HTTP layer.
#[derive(Clone, Debug)]
pub struct Limits {
    /// Largest request body in bytes, before and after decompression.
    pub max_body: usize,
    /// Requests executing at once; further ones wait.
    pub max_inflight: usize,
    /// Requests waiting at once; further ones are answered with 429.
    pub max_queue: usize,
    /// How long a request may wait before it is answered with 429.
    pub queue_timeout: Duration,
    /// How long a keep-alive connection may sit with no request in progress.
    pub idle_timeout: Duration,
    pub max_connections: usize,
    /// Absolute time to receive the request line and all headers, counted from the first byte of the request.
    pub header_timeout: Duration,
    /// Base time to receive the body; extended by `body bytes / min_body_rate`, so large uploads are not cut off
    /// while a client that trickles bytes cannot hold a connection slot indefinitely.
    pub body_timeout: Duration,
    /// Minimum sustained upload rate, bytes per second.
    pub min_body_rate: usize,
    /// Time allowed for a single blocked write of the response (a client that stops reading).
    pub write_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_body: 100 << 20,
            max_inflight: 64,
            max_queue: 1000,
            queue_timeout: Duration::from_secs(30),
            // (Elasticsearch never closes one: a client that was busy elsewhere for some minutes finds its connection. Where
            // connections run short the idle ones go after `CROWDED_IDLE`)
            idle_timeout: Duration::from_secs(3600),
            max_connections: 4096,
            header_timeout: Duration::from_secs(30),
            body_timeout: Duration::from_secs(30),
            min_body_rate: 16 << 10,
            write_timeout: Duration::from_secs(60),
        }
    }
}

/// Longest request line / single header line (ES `http.max_initial_line_length` is 4 KiB; URLs with `q=` and
/// `filter_path` are routinely longer in practice).
const MAX_LINE: usize = 16 << 10;
/// All header lines of one request together (ES `http.max_header_size` is 16 KiB by default).
const MAX_HEADERS: usize = 64 << 10;
const MAX_HEADER_COUNT: usize = 200;
/// A body up to this size is reserved in one allocation; larger ones grow as bytes actually arrive, so a client
/// cannot make the server commit `max_body` of memory by merely announcing a Content-Length.
const BODY_RESERVE: usize = 16 << 20;

#[derive(Default)]
struct Places {
    running: usize,
    /// those that wait, the one that came first at the front, and what wakes each
    waiting: VecDeque<(u64, Arc<Condvar>)>,
    /// the number of the next that waits
    next: u64,
}

/// Semaphore with a queue: at most `max_inflight` executing requests, at most `max_queue` waiting. A place that gets free is
/// for the one that waits longest.
pub struct Gate {
    state: Mutex<Places>,
    limits: Limits,
    /// no request is admitted any more ([`Gate::close`]); changed under the lock of `state`
    closed: AtomicBool,
    /// requests read whose response is not written yet
    busy: AtomicUsize,
    /// open connections
    conns: AtomicUsize,
    /// requests that wait for the health of the cluster
    waits: AtomicUsize,
    /// refuses a request by its headers, before a long body is read
    door: OnceLock<Door>,
    slow_door: OnceLock<Door>,
}

/// The refusal of a request that has no body yet.
pub type Door = Box<dyn Fn(&Request) -> Option<Response> + Send + Sync>;

/// Connections over `max_connections` that are still served, each for a request at a time that has to come soon: those of
/// probes and of other nodes. A server whose clients have taken all others is not dead.
const SPARE: usize = 64;

/// How long a connection of those may wait for its request.
const SPARE_WAIT: Duration = Duration::from_secs(2);

/// How long a connection may stand idle where most of `max_connections` are taken.
const CROWDED_IDLE: Duration = Duration::from_secs(5);

/// Requests that may wait for the health of the cluster at a time: they hold a connection each and no place of the gate.
const MOST_WAITS: usize = 256;

/// Bodies up to this are read before the credentials of the request are looked at.
const SMALL_BODY: usize = 64 << 10;

/// One of [`MOST_WAITS`].
struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A request between its reading and the end of the write of its response, counted in [`Gate::busy`].
struct Busy<'a>(&'a Gate);

impl<'a> Busy<'a> {
    fn new(gate: &'a Gate) -> Self {
        gate.busy.fetch_add(1, Ordering::SeqCst);
        Busy(gate)
    }
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0.busy.fetch_sub(1, Ordering::SeqCst);
    }
}

pub enum Admit {
    Ok,
    /// why
    Rejected(String),
    /// the request has an answer already
    Refused,
    /// the server is shutting down
    Closed,
}

impl Gate {
    pub fn new(limits: Limits) -> Arc<Self> {
        Arc::new(Gate {
            state: Mutex::default(),
            limits,
            closed: AtomicBool::new(false),
            busy: AtomicUsize::new(0),
            conns: AtomicUsize::new(0),
            waits: AtomicUsize::new(0),
            door: OnceLock::new(),
            slow_door: OnceLock::new(),
        })
    }
    /// Sets what looks at the headers of a request before a long body is read.
    /// Asked before a request takes a place, about those whose credentials take long to check.
    pub fn set_slow_door(&self, door: Door) {
        let _ = self.slow_door.set(door);
    }

    pub fn set_door(&self, door: Door) {
        let _ = self.door.set(door);
    }
    /// Whether so many connections are open that the idle ones have to make room.
    fn crowded(&self) -> bool {
        self.conns.load(Ordering::Relaxed) >= self.limits.max_connections.div_ceil(4) * 3
    }
    /// What a full server still answers.
    fn vital(req: &Request) -> bool {
        let path = req.segments();
        let path: Vec<&str> = path.iter().map(String::as_str).collect();
        match path[..] {
            ["_health", "live" | "ready"] => true,
            ["_internal", ..] => req
                .header(crate::auth::CLUSTER_HEADER)
                .is_some_and(crate::auth::is_cluster_secret),
            _ => false,
        }
    }
    /// Admits no request from here on: those waiting and those to come are answered with 503 and their connections
    /// closed, idle connections are closed within [`TICK`]. Those executing go on (see [`Gate::busy`]).
    pub fn close(&self) {
        let s = self.state.lock();
        self.closed.store(true, Ordering::SeqCst);
        s.iter().flat_map(|s| &s.waiting).for_each(|w| w.1.notify_one());
    }
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
    /// Requests read whose response is not written yet.
    pub fn busy(&self) -> usize {
        self.busy.load(Ordering::SeqCst)
    }
    /// Whether a request has to wait its turn. Probes do not (a busy server is not a dead one), nor do the requests of
    /// other nodes: a client request there holds a place while it waits for this one, and two nodes full of client
    /// requests would wait for each other. The places of the clients bound them.
    /// A request that waits for the health of the cluster, or for a task, does nothing meanwhile: 64 of them would shut out
    /// all others.
    fn counts(req: &Request) -> bool {
        // (as the routes see it: `//_cluster/health` is the same request)
        let path = req.segments();
        let path: Vec<&str> = path.iter().map(String::as_str).collect();
        match path[..] {
            ["_internal", ..] | ["_health", "live" | "ready"] => false,
            _ => !Gate::idles(&path, req),
        }
    }
    /// Whether a request may do nothing but wait: for a status of the cluster, for an index that is not there yet (with no
    /// parameter that says so), for the end of a task.
    fn idles(path: &[&str], req: &Request) -> bool {
        let has = |name: &str| req.query.iter().any(|(k, _)| k == name);
        match path {
            ["_cluster", "health"] => has("wait_for_status"),
            ["_cluster", "health", ..] => true,
            ["_tasks", "_cancel"] | ["_tasks", _, "_cancel"] => has("wait_for_completion"),
            ["_tasks", _] => req.method == "GET" && has("wait_for_completion"),
            ["_async_search", _] | ["_sql", "async", _] | ["_eql", "search", _] => {
                req.method == "GET" && has("wait_for_completion_timeout")
            }
            _ => false,
        }
    }
    fn waits(req: &Request) -> bool {
        let path = req.segments();
        Gate::idles(&path.iter().map(String::as_str).collect::<Vec<_>>(), req)
    }
    /// A place among the requests that wait for the health of the cluster.
    fn wait(&self) -> Option<Waiting<'_>> {
        let w = Waiting(&self.waits);
        (self.waits.fetch_add(1, Ordering::SeqCst) < MOST_WAITS).then_some(w)
    }
    /// The refusal of one there is no place for.
    fn full(&self, s: &Places) -> String {
        format!(
            "rejected execution of request: {} requests in flight and {} queued (limits: max_inflight={}, max_queue={})",
            s.running,
            s.waiting.len(),
            self.limits.max_inflight,
            self.limits.max_queue
        )
    }
    fn enter(&self) -> Admit {
        use rdb_common::metrics::METRICS;
        let lock = || self.state.lock().unwrap_or_else(|p| p.into_inner());
        let mut s = lock();
        if self.is_closed() {
            return Admit::Closed;
        }
        let most = self.limits.max_inflight;
        if s.running < most && s.waiting.is_empty() {
            s.running += 1;
            METRICS.http_running.set(s.running as i64);
            return Admit::Ok;
        }
        if s.waiting.len() >= self.limits.max_queue {
            return Admit::Rejected(self.full(&s));
        }
        let (turn, wake) = (s.next, Arc::new(Condvar::new()));
        s.next += 1;
        s.waiting.push_back((turn, wake.clone()));
        METRICS.http_waiting.set(s.waiting.len() as i64);
        let deadline = Instant::now() + self.limits.queue_timeout;
        let mut slim = false;
        let admit = loop {
            if self.is_closed() {
                break Admit::Closed;
            }
            if s.running < most && s.waiting.front().is_some_and(|w| w.0 == turn) {
                s.running += 1;
                break Admit::Ok;
            }
            let now = Instant::now();
            if now >= deadline {
                let waited = self.limits.queue_timeout.as_millis();
                break Admit::Rejected(format!("{}; its turn did not come within {waited}ms", self.full(&s)));
            }
            // (one that is ended for what it holds does not wait for its turn, nor one whose client is gone)
            if rdb_common::holders::is_over() {
                let why = "rejected execution of request: it was ended while it waited for its turn, as the memory it held was needed";
                break Admit::Rejected(why.into());
            }
            let woken = wake.wait_timeout(s, (deadline - now).min(Duration::from_millis(250)));
            s = woken.unwrap_or_else(|p| p.into_inner()).0;
            if !slim && s.running >= most {
                slim = true;
                drop(s);
                rdb_common::thread::shed_stack(WAITS_WITH);
                s = lock();
            }
        };
        s.waiting.retain(|w| w.0 != turn);
        METRICS.http_waiting.set(s.waiting.len() as i64);
        METRICS.http_running.set(s.running as i64);
        self.wake(&s);
        admit
    }
    /// Wakes the one whose turn it is, if there is a place for it.
    fn wake(&self, s: &Places) {
        if let Some(w) = s.waiting.front().filter(|_| s.running < self.limits.max_inflight) {
            w.1.notify_one();
        }
    }
    fn leave(&self) {
        let mut s = self.state.lock().unwrap_or_else(|p| p.into_inner());
        s.running = s.running.saturating_sub(1);
        rdb_common::metrics::METRICS.http_running.set(s.running as i64);
        self.wake(&s);
    }
}

pub type Handler = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

/// Decodes a request path, leaving an encoded slash and percent sign encoded (see `Request::path`).
pub(crate) fn decode_path(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 3 <= b.len() {
            let h = std::str::from_utf8(&b[i + 1..i + 3])
                .ok()
                .and_then(|h| u8::from_str_radix(h, 16).ok());
            match h {
                Some(b'/') => out.extend_from_slice(b"%2F"),
                Some(b'%') => out.extend_from_slice(b"%25"),
                Some(v) => out.push(v),
                None => {
                    // a stray percent sign is taken literally
                    out.extend_from_slice(b"%25");
                    i += 1;
                    continue;
                }
            }
            i += 3;
            continue;
        }
        if b[i] == b'%' {
            out.extend_from_slice(b"%25");
        } else {
            out.push(b[i]);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn decode_pct(s: &str, plus_space: bool) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => {
                let h = std::str::from_utf8(&b[i + 1..i + 3])
                    .ok()
                    .and_then(|h| u8::from_str_radix(h, 16).ok());
                match h {
                    Some(v) => {
                        out.push(v);
                        i += 3;
                        continue;
                    }
                    None => out.push(b'%'),
                }
            }
            b'+' if plus_space => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

enum ReadErr {
    /// The peer closed the connection (or it sat idle past `idle_timeout`): nothing to answer.
    Closed,
    /// The request is in progress but the peer is too slow: answered with 408.
    Timeout,
    Bad(u16, String),
    /// No memory for the body: answered with the error (429); the body was read and dropped.
    Busy(Box<crate::error::EsError>),
    /// Refused by its headers, before the body was read.
    Refused(Box<Response>),
}

/// Socket reader with deadlines. The socket itself has a short read timeout (`tick`); every wake-up and every
/// completed read compares the clock with the current limit, so there is no `setsockopt` per request:
/// while idle the limit is `idle_until`, inside a request it is the absolute `deadline`.
struct Timed<S> {
    s: S,
    gate: Arc<Gate>,
    idle_until: Instant,
    /// the time it may be idle, which ends then
    idle: Duration,
    deadline: Option<Instant>,
    /// The request deadline passed (as opposed to the connection being idle or broken).
    expired: bool,
    /// Bytes that came for the request, as long as nothing else has counted them.
    taken: Option<usize>,
    /// They were more than one of many connections may hold while memory is short ([`rdb_common::holders`]).
    refused: bool,
    /// The reader of the request has been told so.
    told: bool,
    /// It has waited for this request, or for more of it, so long that its buffers are given back.
    slim: bool,
    /// The request is a HEAD: no answer has a body.
    head: bool,
}

/// The stack a connection keeps where it waits, whatever the requests before used of it: nobody counts it, and there may be
/// thousands of them. All waits of HTTP give it back: for bytes ([`Timed`]), for the client to take some ([`Sock`]), for a
/// turn ([`Gate::enter`]), for the health of the cluster.
pub(crate) const WAITS_WITH: usize = 32 << 10;

/// What a connection reads into. (Long bodies are read right to where they stay.)
const BUFFER: usize = 16 << 10;

/// A connection that can give back what it has only to read into.
pub trait Slim {
    fn slim(&mut self) {}

    /// The client is told that nothing follows; a read waits for it no longer than `wait` from now on.
    fn last(&mut self, wait: Duration);
}

impl<S: Slim> Timed<S> {
    /// The method an answer is written for, before there is a request.
    fn asked(&self) -> &'static str {
        match self.head {
            true => "HEAD",
            false => "GET",
        }
    }

    /// Before it waits for a request or the rest of one: the memory a connection does not need for that is given back, at
    /// once where memory is short, else after the first [`TICK`]. There may be thousands of them, for as long as they like.
    /// (`buf` is to be read into: nothing is in it.)
    fn rest(&mut self, buf: &mut [u8], waited: bool) {
        if !self.slim && (waited || crate::memgov::is_short()) {
            self.slim = true;
            rdb_common::thread::shed(buf);
            self.s.slim();
            rdb_common::thread::shed_stack(WAITS_WITH);
        }
    }
}

/// The socket of a client, which another thread may close.
#[derive(Clone)]
pub struct Sock(Arc<TcpStream>);

impl Sock {
    /// Whether the client has closed it, also when there is something from it that nobody has read.
    #[cfg(target_os = "linux")]
    fn is_closed(&self) -> bool {
        use std::os::fd::AsRawFd;
        let mut p = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLRDHUP,
            revents: 0,
        };
        // SAFETY: one entry, that of `p`; the socket is open as long as `self`
        let n = unsafe { libc::poll(&mut p, 1, 0) };
        n > 0 && p.revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
    }

    /// Whether the client has closed it. (Not where it has sent something that nobody has read.)
    #[cfg(all(unix, not(target_os = "linux")))]
    fn is_closed(&self) -> bool {
        use std::os::fd::AsRawFd;
        let mut b = 0u8;
        let how = libc::MSG_PEEK | libc::MSG_DONTWAIT;
        // SAFETY: writes at most the one byte there is room for; the socket is open as long as `self`
        let n = unsafe { libc::recv(self.0.as_raw_fd(), (&raw mut b).cast(), 1, how) };
        let waits = || std::io::Error::last_os_error().kind() == std::io::ErrorKind::WouldBlock;
        n == 0 || (n < 0 && !waits())
    }

    #[cfg(not(unix))]
    fn is_closed(&self) -> bool {
        false
    }
}

impl std::ops::Deref for Sock {
    type Target = TcpStream;
    fn deref(&self) -> &TcpStream {
        &self.0
    }
}

impl Read for Sock {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        (&*self.0).read(buf)
    }
}

impl Slim for Sock {
    fn last(&mut self, wait: Duration) {
        let _ = self.0.set_read_timeout(Some(wait));
        let _ = self.0.shutdown(std::net::Shutdown::Write);
    }
}

impl Write for Sock {
    /// (whether the client keeps it waiting is seen where it does)
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: the bytes of a slice are read for as long as the call lasts, and the socket is open
            let n = unsafe {
                libc::send(
                    self.0.as_raw_fd(),
                    buf.as_ptr().cast(),
                    buf.len(),
                    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                )
            };
            if n >= 0 {
                return Ok(n as usize);
            }
            let e = std::io::Error::last_os_error();
            if e.kind() != std::io::ErrorKind::WouldBlock {
                return Err(e);
            }
            rdb_common::thread::shed_stack(WAITS_WITH);
        }
        (&*self.0).write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<S: Read + Slim> Read for Timed<S> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.refused && !self.told {
            self.told = true;
            return Err(std::io::ErrorKind::OutOfMemory.into());
        }
        self.rest(buf, false);
        loop {
            match self.s.read(buf) {
                Ok(n) => {
                    if let Some(d) = self.deadline {
                        if n > 0 && Instant::now() > d {
                            self.expired = true;
                            return Err(std::io::ErrorKind::TimedOut.into());
                        }
                    }
                    // (the one place where a connection takes something in: whatever it waits for later, the rest of the
                    // request or its turn, it has that much meanwhile)
                    if let Some(t) = &mut self.taken {
                        *t += n;
                        if !rdb_common::holders::fits(*t, crate::memgov::is_short) {
                            // (these came and are given on: what is still to come is counted by them)
                            (self.refused, self.taken) = (true, None);
                        }
                    }
                    return Ok(n);
                }
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                    let closing = self.deadline.is_none() && self.gate.is_closed();
                    let idle_until = match self.gate.crowded() {
                        false => self.idle_until,
                        true => self.idle_until - self.idle.saturating_sub(CROWDED_IDLE),
                    };
                    if closing || Instant::now() >= self.deadline.unwrap_or(idle_until) {
                        self.expired = self.deadline.is_some();
                        return Err(e);
                    }
                    self.rest(buf, true);
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }
}

type Reader<S> = BufReader<Timed<S>>;

fn io_err<S: Read + Slim>(r: &Reader<S>) -> ReadErr {
    if r.get_ref().refused {
        ReadErr::Busy(Box::new(crate::memgov::too_much_held(0)))
    } else if r.get_ref().expired {
        ReadErr::Timeout
    } else {
        ReadErr::Closed
    }
}

/// Reads one line including its `\n` into `out` (cleared first); at most `max` bytes are ever buffered.
/// `Ok(false)` — clean end of stream before any byte of the line.
fn read_line<S: Read + Slim>(r: &mut Reader<S>, out: &mut Vec<u8>, max: usize, too_long: u16) -> Result<bool, ReadErr> {
    out.clear();
    loop {
        let buf = match r.fill_buf() {
            Ok(b) => b,
            Err(_) => return Err(io_err(r)),
        };
        if buf.is_empty() {
            return if out.is_empty() {
                Ok(false)
            } else {
                Err(ReadErr::Closed)
            };
        }
        let (take, done) = match buf.iter().position(|&c| c == b'\n') {
            Some(i) => (i + 1, true),
            None => (buf.len(), false),
        };
        if out.len() + take > max {
            return Err(ReadErr::Bad(too_long, format!("HTTP line is larger than {max} bytes")));
        }
        out.extend_from_slice(&buf[..take]);
        r.consume(take);
        if done {
            return Ok(true);
        }
    }
}

/// A line of the framing without its CRLF. A line that ends with a bare LF is refused: a proxy that takes it for a
/// part of the line would see other requests than this server.
fn crlf_line(line: &[u8]) -> Result<&[u8], ReadErr> {
    line.strip_suffix(b"\r\n").ok_or_else(|| {
        ReadErr::Bad(
            400,
            "a line of the request, of its headers or chunks does not end with CRLF".into(),
        )
    })
}

fn too_large(limits: &Limits) -> ReadErr {
    ReadErr::Bad(
        413,
        format!("request body is larger than the limit of [{}] bytes", limits.max_body),
    )
}

/// Appends exactly `n` body bytes to `body`. Memory is committed as bytes arrive, not up front.
fn read_body<S: Read + Slim>(r: &mut Reader<S>, body: &mut Vec<u8>, n: usize) -> Result<(), ReadErr> {
    body.reserve(n.min(BODY_RESERVE));
    let want = body.len() + n;
    match r.by_ref().take(n as u64).read_to_end(body) {
        Ok(_) if body.len() == want => Ok(()),
        Ok(_) => Err(ReadErr::Closed),
        Err(_) => Err(io_err(r)),
    }
}

/// The bytes of a body that are read before its deadline is looked at again.
const BODY_PIECE: usize = 64 << 10;
/// So long, and so many bytes, a client that has been refused is listened to.
const LINGER: Duration = Duration::from_secs(1);

/// The time a body has: from its first byte, and how long it waited for memory (which is not the client's).
struct Clock {
    start: Instant,
    waited: Duration,
    /// where the piece under way began, and when it must be there: pieces are of [`BODY_PIECE`] bytes, however small
    /// the chunks they come in are
    piece: Option<(usize, Instant)>,
}

impl Clock {
    fn deadline(&mut self, received: usize, limits: &Limits) -> Instant {
        let by = match self.piece {
            Some((from, by)) if received < from + BODY_PIECE => by,
            _ => {
                let by = Instant::now() + limits.body_timeout;
                self.piece = Some((received, by));
                by
            }
        };
        body_deadline(self.start + self.waited, received, limits).min(by)
    }
    /// The body waited for memory.
    fn wait(&mut self, t: Duration) {
        self.waited += t;
        if let Some((_, by)) = &mut self.piece {
            *by += t;
        }
    }
}

/// Reads the next `n` bytes of a body. What is announced counts for nothing: the room and the time a body has grow with
/// the bytes that came. `room`: none for a body that needs none.
fn receive<S: Read + Slim>(
    r: &mut Reader<S>,
    body: &mut Vec<u8>,
    n: usize,
    mut room: Option<&mut Room>,
    clock: &mut Clock,
    limits: &Limits,
) -> Result<(), ReadErr> {
    let end = body.len() + n;
    let mut counted = false;
    while body.len() < end {
        let piece = (end - body.len()).min(BODY_PIECE);
        if let Some(room) = room.as_deref_mut() {
            let t = Instant::now();
            let r = room.grow(body.len() + piece, limits.max_body);
            clock.wait(t.elapsed());
            r?;
            if room.held.is_some() {
                counted = true;
            }
        }
        if counted {
            r.get_mut().taken = None;
        }
        r.get_mut().deadline = Some(clock.deadline(body.len(), limits));
        read_body(r, body, piece)?;
    }
    Ok(())
}

/// Reads the rest of a chunked body and drops it, `left` bytes of the chunk it stands in first: at most as much as a
/// body may have.
fn skip_chunks<S: Read + Write + Slim>(r: &mut Reader<S>, mut left: usize, limits: &Limits) {
    let (start, mut got, mut line) = (Instant::now(), 0usize, Vec::new());
    loop {
        // (the end of the line after the chunk goes with it)
        left += 2;
        while left > 0 {
            r.get_mut().deadline = Some(piece_deadline(start, got, limits));
            match std::io::copy(&mut r.by_ref().take(left.min(BODY_PIECE) as u64), &mut std::io::sink()) {
                Ok(n) if n > 0 => {
                    left -= n as usize;
                    got += n as usize;
                }
                _ => return,
            }
        }
        if got > limits.max_body || !matches!(read_line(r, &mut line, 1024, 400), Ok(true)) {
            return;
        }
        match crlf_line(&line).ok().and_then(chunk_size) {
            Some(n) if n > 0 && n <= limits.max_body => left = n,
            _ => return,
        }
    }
}

/// When the next piece of a body must be there: what came earlier gives time, but not to a client that went silent (the
/// memory of its body is held meanwhile).
fn piece_deadline(start: Instant, received: usize, limits: &Limits) -> Instant {
    body_deadline(start, received, limits).min(Instant::now() + limits.body_timeout)
}

fn body_deadline(start: Instant, received: usize, limits: &Limits) -> Instant {
    start + limits.body_timeout + Duration::from_secs((received / limits.min_body_rate.max(1)) as u64)
}

/// Parses the size line of a chunk: 1–16 hex digits, optionally followed by `;extension`.
fn chunk_size(line: &[u8]) -> Option<usize> {
    if line.iter().any(|c| c.is_ascii_control() && *c != b'\t') {
        return None;
    }
    let hex = line.split(|&c| c == b';').next().unwrap_or_default();
    let hex = std::str::from_utf8(hex).ok()?.trim_matches([' ', '\t']);
    if hex.is_empty() || hex.len() > 16 || !hex.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    usize::try_from(u64::from_str_radix(hex, 16).ok()?).ok()
}

/// Reads one request. Framing is strict where leniency enables request smuggling behind a proxy
/// (RFC 9112 §6): a header name with whitespace, obsolete line folding, Transfer-Encoding other than `chunked`,
/// Transfer-Encoding together with Content-Length, and conflicting Content-Length values are all rejected.
fn read_request<S: Read + Write + Slim>(r: &mut Reader<S>, limits: &Limits) -> Result<Read1, ReadErr> {
    // idle phase: wait (up to idle_timeout) for the first byte of the next request
    {
        let t = r.get_mut();
        t.deadline = None;
        t.expired = false;
        t.idle_until = Instant::now() + limits.idle_timeout;
        (t.refused, t.told, t.slim) = (false, false, false);
        t.taken = Some(0);
        rdb_common::holders::is(0);
        // (a thread keeps the pages its stack once had, and thousands of them wait here)
        let keep = if crate::memgov::is_short() {
            WAITS_WITH
        } else {
            256 << 10
        };
        rdb_common::thread::shed_stack(keep);
    }
    match r.fill_buf() {
        Ok([]) | Err(_) => return Err(ReadErr::Closed),
        Ok(_) => {}
    }
    let started = Instant::now();
    r.get_mut().deadline = Some(started + limits.header_timeout);
    r.get_mut().head = false;

    let mut line = Vec::with_capacity(256);
    let mut blank = 0;
    loop {
        if !read_line(r, &mut line, MAX_LINE, 414)? {
            return Err(ReadErr::Closed);
        }
        if !crlf_line(&line)?.is_empty() {
            break;
        }
        // RFC 9112 §2.2: a server should ignore at least one empty line before the request line
        blank += 1;
        if blank > 4 {
            return Err(ReadErr::Bad(400, "empty request line".into()));
        }
    }
    let bad = |m: &str| ReadErr::Bad(400, m.to_string());
    let first = std::str::from_utf8(crlf_line(&line)?).map_err(|_| bad("request line is not valid UTF-8"))?;
    if first.bytes().any(|c| c.is_ascii_control()) {
        return Err(bad("malformed request line"));
    }
    let mut parts = first.split(' ').filter(|s| !s.is_empty());
    let (Some(method), Some(target), Some(version), None) = (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(bad("malformed request line"));
    };
    let http10 = match version {
        "HTTP/1.1" => false,
        "HTTP/1.0" => true,
        _ => return Err(ReadErr::Bad(505, format!("unsupported protocol version [{version}]"))),
    };
    let method = method.to_ascii_uppercase();
    r.get_mut().head = method == "HEAD";
    let target = target.to_string();

    let mut headers: Vec<(String, String)> = Vec::new();
    let mut header_bytes = 0usize;
    loop {
        if !read_line(r, &mut line, MAX_LINE, 431)? {
            return Err(ReadErr::Closed);
        }
        header_bytes += line.len();
        if header_bytes > MAX_HEADERS || headers.len() >= MAX_HEADER_COUNT {
            return Err(ReadErr::Bad(431, "request headers too large".into()));
        }
        let h = crlf_line(&line)?;
        if h.is_empty() {
            break;
        }
        let h = std::str::from_utf8(h).map_err(|_| bad("header is not valid UTF-8"))?;
        let Some((k, v)) = h.split_once(':') else {
            return Err(bad("malformed header line"));
        };
        if k.is_empty() || k.bytes().any(|c| c.is_ascii_whitespace() || c.is_ascii_control()) {
            return Err(bad("malformed header name"));
        }
        // (a bare CR ends the line for some who read it later)
        if v.bytes().any(|c| c.is_ascii_control() && c != b'\t') {
            return Err(bad("malformed header value"));
        }
        headers.push((k.to_string(), v.trim_matches([' ', '\t']).to_string()));
    }
    let all = |n: &'static str| {
        headers
            .iter()
            .filter(move |(k, _)| k.eq_ignore_ascii_case(n))
            .map(|(_, v)| v.as_str())
    };
    // (a write of another node was admitted there: refused here, the primary would give the replica up. And a state that is
    // too long for the masters that follow would leave the cluster without one)
    let node = target.starts_with("/_internal/")
        && all(crate::auth::CLUSTER_HEADER)
            .next()
            .is_some_and(crate::auth::is_cluster_secret);
    if node {
        rdb_common::holders::keep();
        // (what came with its first bytes was counted before it was known whose they are)
        let t = r.get_mut();
        (t.taken, t.refused, t.told) = (None, false, false);
    }
    let chunked = match all("transfer-encoding").collect::<Vec<_>>().as_slice() {
        [] => false,
        [v] if v.eq_ignore_ascii_case("chunked") => true,
        _ => return Err(ReadErr::Bad(501, "unsupported Transfer-Encoding".into())),
    };
    if chunked && http10 {
        return Err(bad("Transfer-Encoding is not part of HTTP/1.0"));
    }
    let mut content_length: Option<usize> = None;
    for v in all("content-length") {
        if v.is_empty() || !v.bytes().all(|c| c.is_ascii_digit()) {
            return Err(bad("bad content-length"));
        }
        // more digits than usize holds is certainly over the limit
        let n: usize = v.parse().map_err(|_| too_large(limits))?;
        if content_length.is_some_and(|p| p != n) {
            return Err(bad("conflicting content-length headers"));
        }
        content_length = Some(n);
    }
    if chunked && content_length.is_some() {
        return Err(bad("both Transfer-Encoding and Content-Length are present"));
    }
    let codings = all("content-encoding")
        .flat_map(|v| v.split(','))
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| !v.is_empty() && v != "identity")
        .collect::<Vec<_>>();
    let gzip = match codings.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [] => None,
        ["gzip" | "x-gzip"] => Some(true),
        ["deflate" | "x-deflate"] => Some(false),
        _ => {
            let why = format!(
                "Content-Encoding [{}] is not supported, only gzip and deflate are",
                codings.join(", ")
            );
            return Err(ReadErr::Bad(415, why));
        }
    };

    // (who may not ask at all is told so before a long body is read, and unpacked)
    if !node && (chunked || content_length.is_some_and(|n| n > SMALL_BODY) || all("content-encoding").next().is_some())
    {
        if let Some(door) = r.get_ref().gate.clone().door.get() {
            let (path, query) = parse_target(&target);
            let head = Request {
                method: method.clone(),
                path,
                query,
                headers: headers.clone(),
                body: Vec::new(),
            };
            if let Some(refusal) = door(&head) {
                return Err(ReadErr::Refused(Box::new(refusal)));
            }
        }
    }

    // a client that asks first (libcurl does for bodies over 1 MiB) waits up to a second for the answer
    match all("expect").next() {
        Some(v) if !http10 && !v.eq_ignore_ascii_case("100-continue") => {
            return Err(ReadErr::Bad(417, format!("unsupported expectation [{v}]")));
        }
        Some(_)
            if !http10
                && (chunked || content_length.is_some_and(|n| n > 0 && n <= limits.max_body))
                && r.buffer().is_empty() =>
        {
            let s = &mut r.get_mut().s;
            if s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                .and_then(|()| s.flush())
                .is_err()
            {
                return Err(ReadErr::Closed);
            }
        }
        _ => {}
    }

    let mut clock = Clock {
        start: Instant::now(),
        waited: Duration::ZERO,
        piece: None,
    };
    let mut body = Vec::new();
    let mut room = Room::default();
    if chunked {
        loop {
            r.get_mut().deadline = Some(clock.deadline(body.len(), limits));
            if !read_line(r, &mut line, 1024, 400)? {
                return Err(ReadErr::Closed);
            }
            let n = chunk_size(crlf_line(&line)?).ok_or_else(|| bad("bad chunk size"))?;
            if n == 0 {
                // trailer fields up to the empty line; they are not used and count against the header budget
                loop {
                    if !read_line(r, &mut line, MAX_LINE, 431)? {
                        return Err(ReadErr::Closed);
                    }
                    header_bytes += line.len();
                    if header_bytes > MAX_HEADERS {
                        return Err(ReadErr::Bad(431, "request headers too large".into()));
                    }
                    if crlf_line(&line)?.is_empty() {
                        break;
                    }
                }
                break;
            }
            if body.len().checked_add(n).is_none_or(|total| total > limits.max_body) {
                return Err(too_large(limits));
            }
            let end = body.len() + n;
            if let Err(e) = receive(r, &mut body, n, Some(&mut room), &mut clock, limits) {
                if let ReadErr::Busy(_) = e {
                    // (read to its end first, as below)
                    let got = body.len();
                    drop(std::mem::take(&mut body));
                    skip_chunks(r, end - got, limits);
                }
                return Err(e);
            }
            let mut crlf = [0u8; 2];
            if r.read_exact(&mut crlf).is_err() {
                return Err(io_err(r));
            }
            if &crlf != b"\r\n" {
                return Err(bad("chunk is not terminated by CRLF"));
            }
        }
    } else if let Some(n) = content_length {
        if n > limits.max_body && !node {
            // the body would have to be read to the end to keep the connection; it is closed instead
            return Err(too_large(limits));
        }
        // (a message of the masters is the heartbeat, too: without it the follower would stand for election)
        let masters = ["/_internal/raft/append", "/_internal/raft/vote"].contains(&target.as_str());
        if node && n >= crate::memgov::BODY_COUNTED && !masters {
            // (it does not wait for the room of bodies, only for memory there is none of. A command for the leader is
            // read into one of its own beside the body)
            let n = match target == "/_internal/raft/propose" {
                true => n.saturating_mul(2),
                false => n,
            };
            if let Err(e) = crate::memgov::check_room(n, "<http_request>") {
                let n = content_length.unwrap_or(0);
                std::io::copy(&mut r.by_ref().take(n as u64), &mut std::io::sink()).map_err(|_| ReadErr::Closed)?;
                return Err(ReadErr::Busy(Box::new(e)));
            }
        }
        if node {
            // (what the masters send is limited where it is sent)
            let copies = if target == "/_internal/raft/propose" { 2 } else { 1 };
            crate::memgov::granted(n.saturating_mul(copies));
            // (at once: it is there several times while it grows. The other node has the secret, and says how long it is:
            // that may still be more than there is)
            if body.try_reserve_exact(n).is_err() {
                return Err(ReadErr::Busy(Box::new(crate::memgov::too_much_held(n))));
            }
        }
        let held = if node { None } else { Some(&mut room) };
        if let Err(e) = receive(r, &mut body, n, held, &mut clock, limits) {
            if let ReadErr::Busy(_) = e {
                // the body is read to its end first: a client that is still sending would not see the answer
                let left = (n - body.len()) as u64;
                drop(std::mem::take(&mut body));
                let (start, mut got) = (Instant::now(), 0);
                while got < left {
                    r.get_mut().deadline = Some(piece_deadline(start, got as usize, limits));
                    let piece = (left - got).min(BODY_PIECE as u64);
                    match std::io::copy(&mut r.by_ref().take(piece), &mut std::io::sink()) {
                        Ok(n) if n > 0 => got += n,
                        _ => break,
                    }
                }
            }
            return Err(e);
        }
    }
    if let Some(gzip) = gzip.filter(|_| !body.is_empty()) {
        // (`deflate` is a zlib stream, and many send a bare one: the first two bytes tell)
        let zlib = body.len() > 1 && body[0] & 15 == 8 && (body[0] as u16 * 256 + body[1] as u16).is_multiple_of(31);
        let mut d: Box<dyn Read + '_> = match (gzip, zlib) {
            // (it may come in several parts, one after the other)
            (true, _) => Box::new(flate2::read::MultiGzDecoder::new(&body[..])),
            (false, true) => Box::new(flate2::read::ZlibDecoder::new(&body[..])),
            (false, false) => Box::new(flate2::read::DeflateDecoder::new(&body[..])),
        };
        let mut out = Vec::new();
        // (room for what it unpacks to, as it comes: some hundred times the bytes sent)
        // (with the packed bytes: both are here until the end)
        loop {
            let n = (&mut d)
                .take(128 << 10)
                .read_to_end(&mut out)
                .map_err(|_| ReadErr::Bad(400, "invalid compressed request body".into()))?;
            if n == 0 {
                break;
            }
            if out.len() > limits.max_body {
                return Err(too_large(limits));
            }
            room.grow(body.len() + out.len(), 2 * limits.max_body)?;
            if room.held.is_none()
                && !node
                && !rdb_common::holders::fits(body.len() + out.len(), crate::memgov::is_short)
            {
                return Err(ReadErr::Busy(Box::new(crate::memgov::too_much_held(out.len()))));
            }
        }
        drop(d);
        body = out;
    }
    // (from here on it waits for its turn, or for the cluster, with all of this. What it is taken apart into may be many
    // times the bytes that came: it is counted before it is made)
    let size = weight(&target, &headers) + body.capacity();
    if !node {
        rdb_common::holders::is(size);
        let refused = r.get_ref().refused || !rdb_common::holders::fits(size, crate::memgov::is_short);
        if refused && room.held.is_none() {
            return Err(ReadErr::Busy(Box::new(crate::memgov::too_much_held(size))));
        }
    }
    let (path, query) = parse_target(&target);
    Ok(Read1 {
        req: Request {
            method,
            path,
            query,
            headers,
            body,
        },
        http10,
        started,
        _room: room,
    })
}

/// The memory a body whose size is not known beforehand has room for.
#[derive(Default)]
struct Room {
    held: Option<crate::memgov::BodyRoom>,
    bytes: usize,
    /// (bodies have a limit of their own together: those let in are not ended)
    _busy: Option<rdb_common::holders::Busy>,
}

impl Room {
    /// Room for `total` bytes; taken in doubling steps, each time anew (a body does not wait for its own room).
    fn grow(&mut self, total: usize, max: usize) -> Result<(), ReadErr> {
        if total < crate::memgov::BODY_COUNTED || total <= self.bytes {
            return Ok(());
        }
        let want = total.max(self.bytes * 2).min(max.max(total));
        self.held = None;
        // (what is here already is held while it waits for more, in no room any more: it may be ended for that)
        let waits = rdb_common::holders::waits(self.bytes.min(total));
        let held = crate::memgov::admit_body(want).map_err(|e| ReadErr::Busy(Box::new(e)));
        drop(waits);
        self.held = held?;
        crate::memgov::granted(want);
        self._busy.get_or_insert_with(rdb_common::holders::busy);
        self.bytes = want;
        Ok(())
    }
}

/// The memory the parts of a request take, its body aside.
fn weight(target: &str, headers: &[(String, String)]) -> usize {
    // (two strings, each a piece of memory of its own of 16 bytes at least)
    const PAIR: usize = std::mem::size_of::<(String, String)>() + 32;
    let parts = |(_, q): (_, &str)| 1 + q.matches(['&', ';']).count();
    let params = target.split_once('?').map_or(0, parts);
    let text: usize = headers.iter().map(|(k, v)| k.len() + v.len()).sum();
    (params + headers.len()) * PAIR + 2 * target.len() + text
}

/// The path and the query parameters of a request target, decoded as [`Request`] has them.
pub fn parse_target(target: &str) -> (String, Vec<(String, String)>) {
    let (p, q) = target.split_once('?').unwrap_or((target, ""));
    let all = || q.split(['&', ';']).filter(|s| !s.is_empty());
    let mut query = Vec::with_capacity(all().count());
    query.extend(all().map(|kv| match kv.split_once('=') {
        Some((k, v)) => (decode_pct(k, true), decode_pct(v, true)),
        None => (decode_pct(kv, true), String::new()),
    }));
    (decode_path(p), query)
}

fn status_text(s: u16) -> &'static str {
    match s {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        421 => "Misdirected Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        401 => "Unauthorized",
        403 => "Forbidden",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        413 => "Request Entity Too Large",
        414 => "URI Too Long",
        406 => "Not Acceptable",
        415 => "Unsupported Media Type",
        417 => "Expectation Failed",
        422 => "Unprocessable Content",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        505 => "HTTP Version Not Supported",
        _ => "Unknown",
    }
}

/// The pool that compresses the parts of large responses (the search pool; unset: scoped threads).
static GZIP_POOL: RwLock<Option<Arc<rayon::ThreadPool>>> = RwLock::new(None);

pub fn set_gzip_pool(pool: Option<Arc<rayon::ThreadPool>>) {
    *GZIP_POOL.write().unwrap_or_else(|p| p.into_inner()) = pool;
}

/// Bodies from this size on are compressed in parallel parts ([`gzip_parallel`]).
const GZIP_PAR_MIN: usize = 192 << 10;
/// Uncompressed bytes per part of a parallel compression on scoped threads.
const GZIP_PART: usize = 64 << 10;
/// Uncompressed bytes per part of a parallel compression on the pool at least (it cuts one part per thread).
const GZIP_PART_MIN: usize = 32 << 10;

/// A gzip member of `body` compressed in parts on scoped threads (a large page of hits, task 4.6): each part is
/// a raw deflate stream ended by a sync flush (byte-aligned, not final) except the last, so that their
/// concatenation is one deflate stream; the CRC of the parts is combined. The decompressed bytes are `body`.
/// `None`: a part failed (the caller compresses the usual way).
fn gzip_parallel(body: &[u8]) -> Option<Vec<Vec<u8>>> {
    let pool = GZIP_POOL.read().unwrap_or_else(|p| p.into_inner()).clone();
    gzip_parts(body, pool.as_deref())
}

/// Raw deflate compressors kept for reuse, reset. `Compress::new` allocates about 320 KB of state and zeroes
/// most of it, more than the compression of a page of ten hits costs; a reset clears only the hash heads (128 KB).
static DEFLATERS: Mutex<Vec<flate2::Compress>> = Mutex::new(Vec::new());
/// Compressors used since their reset: a response puts back those it used, and resets them once it is written
/// ([`reset_used_deflaters`]), so that it does not wait for the reset.
static USED_DEFLATERS: Mutex<Vec<flate2::Compress>> = Mutex::new(Vec::new());
/// Compressors kept at most in each list (one per part being compressed at once).
const DEFLATERS_KEPT: usize = 32;

/// Runs `f` with a reset compressor (fast level, raw deflate): a kept one, a used one reset here, or a new one.
fn with_deflater<R>(f: impl FnOnce(&mut flate2::Compress) -> R) -> R {
    let kept = DEFLATERS.lock().ok().and_then(|mut v| v.pop());
    let mut c = match kept {
        Some(c) => c,
        None => match USED_DEFLATERS.lock().ok().and_then(|mut v| v.pop()) {
            Some(mut c) => {
                c.reset();
                c
            }
            None => flate2::Compress::new(flate2::Compression::fast(), false),
        },
    };
    let r = f(&mut c);
    if let Ok(mut v) = USED_DEFLATERS.lock() {
        if v.len() < DEFLATERS_KEPT {
            v.push(c);
        }
    }
    r
}

/// Resets the used compressors and keeps them (after a response is written).
fn reset_used_deflaters() {
    loop {
        let Some(mut c) = USED_DEFLATERS.lock().ok().and_then(|mut v| v.pop()) else {
            return;
        };
        c.reset();
        match DEFLATERS.lock() {
            Ok(mut v) if v.len() < DEFLATERS_KEPT => v.push(c),
            _ => return,
        }
    }
}

/// `data` as a raw deflate stream (`last`: final, else ended by a sync flush), with its CRC. `None`: failed.
fn deflate_part(data: &[u8], last: bool) -> Option<(Vec<u8>, flate2::Crc)> {
    use flate2::{Crc, FlushCompress, Status};
    let mut crc = Crc::new();
    crc.update(data);
    with_deflater(|c| {
        let mut out = Vec::with_capacity(data.len() / 3 + 1024);
        let flush = if last {
            FlushCompress::Finish
        } else {
            FlushCompress::Sync
        };
        loop {
            if out.len() == out.capacity() {
                out.reserve(out.capacity().max(4096));
            }
            let at = c.total_in() as usize;
            let before = (c.total_in(), c.total_out());
            let st = c.compress_vec(&data[at..], &mut out, flush).ok()?;
            let all_in = c.total_in() as usize == data.len();
            match st {
                Status::StreamEnd => break,
                // a sync flush is complete when the output did not fill up
                _ if !last && all_in && out.len() < out.capacity() => break,
                Status::BufError if (c.total_in(), c.total_out()) == before && out.len() < out.capacity() => {
                    return None
                }
                _ => {}
            }
        }
        Some((out, crc))
    })
}

/// `body` as one gzip member, compressed on this thread.
fn gzip_one(body: &[u8]) -> Option<Vec<Vec<u8>>> {
    Some(gzip_member(vec![deflate_part(body, true)?], body.len()))
}

/// [`gzip_parallel`] on `pool`, or on scoped threads.
fn gzip_parts(body: &[u8], pool: Option<&rayon::ThreadPool>) -> Option<Vec<Vec<u8>>> {
    use flate2::Crc;
    let part = deflate_part;
    if let Some(pool) = pool {
        // one part per pool thread (at least GZIP_PART_MIN bytes each); the calling thread compresses the
        // first part while the pool does the others
        let size = body
            .len()
            .div_ceil(pool.current_num_threads().max(1))
            .max(GZIP_PART_MIN);
        let mut parts: Vec<&[u8]> = body.chunks(size).collect();
        if parts.is_empty() {
            parts.push(body);
        }
        let n = parts.len();
        let done: Vec<Mutex<Option<(Vec<u8>, Crc)>>> = (0..n).map(|_| Mutex::new(None)).collect();
        pool.in_place_scope(|sc| {
            for (i, p) in parts.iter().enumerate().skip(1) {
                let slot = &done[i];
                sc.spawn(move |_| {
                    let done = crate::memgov::unstoppable(|| {
                        // (there was room for all parts, and a few compressors are kept)
                        crate::memgov::granted(p.len() / 2 * 3 + (1 << 20));
                        part(p, i + 1 == n)
                    });
                    *slot.lock().unwrap_or_else(|e| e.into_inner()) = done;
                });
            }
            if let Some(p) = parts.first() {
                *done[0].lock().unwrap_or_else(|e| e.into_inner()) = part(p, n == 1);
            }
        });
        let done: Option<Vec<(Vec<u8>, Crc)>> = done
            .into_iter()
            .map(|m| m.into_inner().unwrap_or_else(|e| e.into_inner()))
            .collect();
        return Some(gzip_member(done?, body.len()));
    }
    let mut parts: Vec<&[u8]> = body.chunks(GZIP_PART).collect();
    if parts.is_empty() {
        parts.push(body);
    }
    let n = parts.len();
    let threads = std::thread::available_parallelism()
        .map_or(4, |n| n.get())
        .clamp(1, 8)
        .min(parts.len());
    let per = parts.len().div_ceil(threads);
    let done: Vec<Option<Vec<(Vec<u8>, Crc)>>> = rdb_common::thread::scope(|sc| {
        let hs: Vec<_> = parts
            .chunks(per)
            .enumerate()
            .map(|(g, group)| {
                sc.spawn(move || {
                    group
                        .iter()
                        .enumerate()
                        .map(|(i, p)| part(p, g * per + i + 1 == n))
                        .collect()
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().ok().flatten()).collect()
    });
    let mut all = Vec::with_capacity(n);
    for group in done {
        all.extend(group?);
    }
    Some(gzip_member(all, body.len()))
}

/// A gzip member of compressed parts (see [`gzip_parallel`]) of a body of `len` bytes, in pieces: together they would be
/// a second copy.
fn gzip_member(parts: Vec<(Vec<u8>, flate2::Crc)>, len: usize) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(parts.len() + 2);
    out.push(vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff]);
    let mut crc = flate2::Crc::new();
    for (bytes, c) in parts {
        crc.combine(&c);
        out.push(bytes);
    }
    let mut end = crc.sum().to_le_bytes().to_vec();
    end.extend_from_slice(&(len as u32).to_le_bytes());
    out.push(end);
    out
}

fn write_response(
    w: &mut impl Write,
    req_method: &str,
    accept_gzip: bool,
    compat: Option<&str>,
    resp: Response,
    keep_alive: bool,
) -> std::io::Result<()> {
    let r = write_framed(w, req_method, accept_gzip, compat, resp, keep_alive);
    // (once the response is out and reported: the client does not wait for the reset)
    reset_used_deflaters();
    r
}

/// Answers up to this size go out in one write with their head.
const WRITE_WHOLE: usize = 64 << 10;
/// What a client has to read of a large answer in a second, after the first minute: the answer is in memory until then.
const MIN_READ_RATE: usize = 16 << 10;

/// Writes an answer to a client that keeps reading; a piece is freed once it is written.
fn write_paced(w: &mut impl Write, body: Vec<Vec<u8>>) -> std::io::Result<()> {
    let start = Instant::now();
    let mut before = 0;
    for body in body {
        let mut at = 0;
        while at < body.len() {
            match w.write(&body[at..body.len().min(at + (1 << 20))]) {
                Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
                Ok(n) => at += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
            if start.elapsed() > Duration::from_secs(60 + ((before + at) / MIN_READ_RATE) as u64) {
                return Err(std::io::ErrorKind::TimedOut.into());
            }
        }
        before += at;
    }
    Ok(())
}

/// [`write_response`] up to the last byte written.
fn write_framed(
    w: &mut impl Write,
    req_method: &str,
    accept_gzip: bool,
    compat: Option<&str>,
    mut resp: Response,
    keep_alive: bool,
) -> std::io::Result<()> {
    let whole = std::mem::take(&mut resp.body);
    let len = whole.len();
    let mut body = vec![whole];
    // (traced requests only: an untraced response takes no clock reads)
    let mut sent = resp.on_sent.take().map(|f| SentGuard {
        f: Some(f),
        start: Instant::now(),
        encoded: None,
        gzip: false,
        bytes: 0,
        ok: false,
    });
    let mut gz = false;
    // (the answer is there already, and may have filled the memory: without room for what a text that does not compress
    // takes, it goes out as it is)
    let room = len < GZIP_PAR_MIN || crate::memgov::fits(len / 2 * 3);
    if accept_gzip && len > 256 && room {
        crate::memgov::granted(len / 2 * 3);
        if len >= GZIP_PAR_MIN {
            if let Some(c) = gzip_parallel(&body[0]) {
                body = c;
                gz = true;
            }
        }
        if !gz {
            if let Some(c) = gzip_one(&body[0]) {
                body = c;
                gz = true;
            }
        }
    }
    let ctype = match (resp.content_type, compat) {
        (REFUSED_MEDIA, _) => "application/json".to_string(),
        ("application/json", Some(t)) => t.to_string(),
        (c, _) => c.to_string(),
    };
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nX-elastic-product: Elasticsearch\r\ncontent-type: {}\r\ncontent-length: {}\r\n",
        resp.status,
        status_text(resp.status),
        ctype,
        body.iter().map(Vec::len).sum::<usize>()
    );
    if resp.status == 204 && len == 0 {
        head.truncate(head.find("content-type").unwrap_or(head.len()));
    }
    if gz {
        head.push_str("content-encoding: gzip\r\n");
    }
    for (k, v) in &resp.headers {
        // (a value may quote what a user wrote: it must not end the header)
        let v = v.replace(|c: char| c.is_ascii_control() && c != '\t', " ");
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    if !keep_alive {
        head.push_str("connection: close\r\n");
    }
    head.push_str("\r\n");
    let mut out = head.into_bytes();
    if req_method == "HEAD" {
        body = Vec::new();
    }
    // (one write for a small answer; a large one is not copied)
    let mut sum = out.len();
    let fits = |b: &&Vec<u8>| {
        sum += b.len();
        sum <= 2 * WRITE_WHOLE
    };
    let small = body.iter().take_while(fits).count();
    for b in body.drain(..small) {
        out.extend_from_slice(&b);
    }
    if let Some(g) = &mut sent {
        g.encoded = Some(Instant::now());
        g.gzip = gz;
        g.bytes = out.len() + body.iter().map(Vec::len).sum::<usize>();
    }
    body.insert(0, out);
    write_paced(w, body)?;
    w.flush()?;
    if let Some(g) = &mut sent {
        g.ok = true;
    }
    // `sent` drops here (or at the `?` above, with `ok` false) and reports
    Ok(())
}

pub fn error_body(status: u16, typ: &str, reason: &str) -> Vec<u8> {
    let e = serde_json::json!({"type": typ, "reason": reason});
    crate::util_fmt::to_vec(
        &serde_json::json!({"error": {"root_cause": [e], "type": typ, "reason": reason}, "status": status}),
    )
}

/// The answer that tells of `e`. Its text may quote what was sent, and its causes quote it once more each: where there is
/// no room for that, the answer says so.
pub fn refusal(e: &crate::error::EsError) -> Response {
    let body = |e: &crate::error::EsError| Ok(crate::util_fmt::to_vec(&e.to_json()));
    match crate::api::guarded_reading(|| body(e)) {
        Ok(b) => Response::json(e.status, b),
        Err(short) => Response::json(short.status, body(&short).unwrap_or_default()),
    }
}

/// The answer to a request whose handler panicked, or was ended by [`crate::memgov::raise`].
pub fn panicked(p: Box<dyn std::any::Any + Send>) -> Response {
    if let Ok(e) = crate::memgov::raised(p) {
        return refusal(&e);
    }
    Response::json(
        500,
        error_body(500, "exception", "internal error while handling the request"),
    )
}

/// The members of a header that is a comma-separated list, which may go on in another line of its name (RFC 9110 §5.3).
fn listed<'a>(req: &'a Request, name: &'a str) -> impl Iterator<Item = &'a str> {
    let lines = req.headers.iter().filter(move |(k, _)| k.eq_ignore_ascii_case(name));
    lines.flat_map(|(_, v)| v.split(',')).map(str::trim)
}

fn connection_has(req: &Request, option: &str) -> bool {
    listed(req, "connection").any(|o| o.eq_ignore_ascii_case(option))
}

/// How long a connection sleeps in a read at most before it looks at the clock and at [`Gate::close`].
const TICK: Duration = Duration::from_secs(5);

fn handle_conn(stream: Sock, tls: Option<&Tls>, handler: Handler, gate: Arc<Gate>, limits: Limits, spare: bool) {
    let _ = stream.set_nodelay(true);
    // deadlines are enforced by `Timed` on every wake-up; the socket timeout is only its clock granularity
    let tick = limits
        .idle_timeout
        .min(limits.header_timeout)
        .min(TICK)
        .max(Duration::from_millis(10));
    let _ = stream.set_read_timeout(Some(tick));
    let _ = stream.set_write_timeout(Some(limits.write_timeout));
    let Some(tls) = tls else {
        return talk(stream, handler, gate, limits, spare);
    };
    let deadline = Instant::now() + limits.header_timeout.min(tls::HANDSHAKE);
    match tls::Conn::accept(stream, tls, deadline, &|| gate.is_closed()) {
        Ok(c) => talk(c, handler, gate, limits, spare),
        Err(e) => {
            crate::obs::count("tls_handshake_failures_total", &[], 1);
            rdb_common::log!(Module::Core, Level::Debug, "TLS handshake failed"; error = e.to_string().as_str());
        }
    }
}

/// After an answer that ends the connection: closed while the client is still sending, it would be reset, and the answer
/// lost.
/// (A client that goes on sending a body is read as long as it would be if the body were taken.)
fn linger<S: Read + Slim>(r: &mut Reader<S>, limits: &Limits) {
    let t = r.get_mut();
    t.taken = None;
    t.s.last(LINGER);
    let (start, mut got) = (Instant::now(), 0);
    while got <= limits.max_body {
        let rate = Duration::from_secs((got / limits.min_body_rate.max(1)) as u64);
        r.get_mut().deadline = Some((start + LINGER + rate).min(Instant::now() + LINGER));
        match r.fill_buf() {
            Ok(b) if !b.is_empty() => {
                let n = b.len();
                r.consume(n);
                got += n;
            }
            _ => return,
        }
    }
}

/// Serves the requests of a connection until it ends.
/// `spare`: the server has more connections than it should, and only what it cannot do without is answered.
fn talk<S: Read + Write + Slim>(stream: S, handler: Handler, gate: Arc<Gate>, limits: Limits, spare: bool) {
    let mut r = BufReader::with_capacity(
        BUFFER,
        Timed {
            s: stream,
            gate: gate.clone(),
            idle_until: Instant::now() + limits.idle_timeout,
            idle: limits.idle_timeout,
            deadline: None,
            expired: false,
            taken: None,
            refused: false,
            told: false,
            slim: false,
            head: false,
        },
    );
    loop {
        // (what follows on a connection of another node is of any client)
        crate::memgov::begin_other();
        let Read1 { req, http10, _room, .. } = match read_request(&mut r, &limits) {
            Ok(q) => {
                READ_START.with(|c| c.set(Some(q.started)));
                q
            }
            Err(ReadErr::Closed) => return,
            Err(e @ (ReadErr::Busy(_) | ReadErr::Refused(_))) => {
                let answer = match e {
                    ReadErr::Refused(r) => *r,
                    ReadErr::Busy(e) => Response::json(e.status, serde_json::to_vec(&e.to_json()).unwrap_or_default()),
                    _ => return,
                };
                let asked = r.get_ref().asked();
                let _ = write_response(&mut r.get_mut().s, asked, false, None, answer, false);
                linger(&mut r, &limits);
                return;
            }
            Err(e) => {
                let (code, typ, msg) = match e {
                    ReadErr::Timeout => (
                        408,
                        "timeout_exception",
                        "timed out while reading the request".to_string(),
                    ),
                    ReadErr::Bad(413, msg) => (413, "content_too_long_exception", msg),
                    ReadErr::Bad(code, msg) => (code, "illegal_argument_exception", msg),
                    ReadErr::Closed | ReadErr::Busy(_) | ReadErr::Refused(_) => return,
                };
                let asked = r.get_ref().asked();
                let _ = write_response(
                    &mut r.get_mut().s,
                    asked,
                    false,
                    None,
                    Response::json(code, error_body(code, typ, &msg)),
                    false,
                );
                linger(&mut r, &limits);
                return;
            }
        };
        // the handler runs without a read deadline; the next request gets a fresh one
        r.get_mut().deadline = None;
        let _busy = Busy::new(&gate);
        let mut keep_alive = if http10 {
            connection_has(&req, "keep-alive")
        } else {
            !connection_has(&req, "close")
        };
        // (`gzip;q=0` refuses it)
        let takes = |e: &str| e.contains("gzip") && !e.split_once("q=").is_some_and(|q| q.1.trim().parse() == Ok(0f32));
        let accept_gzip = listed(&req, "accept-encoding").any(|e| takes(&e.to_ascii_lowercase()));
        // (the content type of a JSON answer; read before the handler, which takes the request)
        let compat = json_type(&req);
        let counted = Gate::counts(&req);
        if spare && !Gate::vital(&req) {
            let _ = write_response(
                &mut r.get_mut().s,
                &req.method,
                false,
                None,
                too_many_connections(),
                false,
            );
            linger(&mut r, &limits);
            return;
        }
        // (one probe is all it is for: a client that sends them for ever would keep it from the nodes)
        if spare && !req.path.starts_with("/_internal/") {
            keep_alive = false;
        }
        let waits = !counted && Gate::waits(&req) && !Gate::vital(&req);
        let door = gate.slow_door.get().filter(|_| counted || waits);
        let refused = door.and_then(|door| door(&req));
        let place = waits.then(|| gate.wait());
        let admit = match counted {
            _ if refused.is_some() => Admit::Refused,
            true => gate.enter(),
            false if gate.is_closed() => Admit::Closed,
            false if matches!(place, Some(None)) => Admit::Rejected(format!(
                "rejected execution of request: {MOST_WAITS} requests wait for the health of the cluster or for a task already"
            )),
            false => Admit::Ok,
        };
        let mut resp = match admit {
            Admit::Refused => refused.unwrap_or_else(too_many_connections),
            Admit::Rejected(reason) => {
                rdb_common::metrics::METRICS.http_rejected_total.inc();
                Response::json(429, error_body(429, "es_rejected_execution_exception", &reason))
            }
            Admit::Closed => {
                keep_alive = false;
                Response::json(
                    503,
                    error_body(503, "node_closed_exception", "the server is shutting down"),
                )
            }
            Admit::Ok => {
                let h = handler.clone();
                let _busy = counted.then(rdb_common::holders::busy);
                let resp = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| h(&req))).unwrap_or_else(panicked);
                if counted {
                    gate.leave();
                }
                resp
            }
        };
        // (a node that has come to the wrong one, or to one of another cluster: over this connection it always will)
        if resp.status == crate::cluster::MISDIRECTED || resp.status == 401 && req.path.starts_with("/_internal/") {
            keep_alive = false;
        }
        // (such a client keeps the connection only when it is told so)
        if http10 && keep_alive {
            resp.headers.push(("connection".into(), "keep-alive".into()));
        }
        // (the client may take the answer as slowly as it likes: only that is held meanwhile)
        let method = req.method;
        drop((req.path, req.query, req.headers, req.body, _room));
        rdb_common::holders::is(resp.body.len());
        let w = &mut r.get_mut().s;
        if write_response(w, &method, accept_gzip, compat.as_deref(), resp, keep_alive).is_err() || !keep_alive {
            return;
        }
    }
}

fn too_many_connections() -> Response {
    rdb_common::metrics::METRICS.http_rejected_total.inc();
    let why = "too many open connections";
    Response::json(429, error_body(429, "es_rejected_execution_exception", why))
}

/// The connections that are open, and those that were since the start, for the statistics of the node.
pub(crate) static CONNECTIONS: (AtomicUsize, AtomicUsize) = (AtomicUsize::new(0), AtomicUsize::new(0));

/// One of `max_connections` slots, held for the lifetime of a connection thread.
struct ConnSlot(Arc<Gate>);

impl ConnSlot {
    fn take(gate: &Arc<Gate>) -> Self {
        gate.conns.fetch_add(1, Ordering::Relaxed);
        CONNECTIONS.0.fetch_add(1, Ordering::Relaxed);
        CONNECTIONS.1.fetch_add(1, Ordering::Relaxed);
        ConnSlot(gate.clone())
    }
}

impl Drop for ConnSlot {
    fn drop(&mut self) {
        self.0.conns.fetch_sub(1, Ordering::Relaxed);
        CONNECTIONS.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Tells a client that there is no room for its connection. For a moment what it is sending is read: closed before that, the
/// connection would be reset and the answer lost.
fn turn_away(mut s: Sock) {
    /// So many at a time; of more the answer may be lost.
    const MOST: usize = 16;
    static NOW: AtomicUsize = AtomicUsize::new(0);
    struct One;
    impl Drop for One {
        fn drop(&mut self) {
            NOW.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let _ = write_response(&mut s, "GET", false, None, too_many_connections(), false);
    let many = NOW.fetch_add(1, Ordering::SeqCst) >= MOST;
    let one = One;
    if many || crate::memgov::is_short() {
        return;
    }
    let work = move || {
        let _one = one;
        s.last(LINGER);
        let (end, mut b) = (Instant::now() + LINGER, [0u8; 4096]);
        while Instant::now() < end && matches!(s.read(&mut b), Ok(n) if n > 0) {}
    };
    // (without a thread it is closed at once)
    let _ = rdb_common::thread::Builder::new()
        .name("http-away".into())
        .stack_size(128 << 10)
        .spawn(work);
}

/// Counts a connection that could not be served, and says so in the log, every few seconds at most.
fn unserved(what: &str, e: &std::io::Error) {
    static SAID: Mutex<Option<Instant>> = Mutex::new(None);
    crate::obs::count("http_unserved_connections_total", &[], 1);
    let mut said = SAID.lock().unwrap_or_else(|p| p.into_inner());
    if said.is_none_or(|t| t.elapsed() > Duration::from_secs(5)) {
        *said = Some(Instant::now());
        rdb_common::log!(Module::Core, Level::Error, what; error = e.to_string().as_str());
    }
}

/// Accepts and serves connections on `listener` (a non-blocking one); returns when `stop` becomes true. The
/// connections open then are served on until `gate` is closed. With `tls` they speak TLS; the handshake is made on the
/// thread of the connection, which holds its slot from the accept on.
pub fn serve(listener: TcpListener, tls: Option<Arc<Tls>>, handler: Handler, gate: Arc<Gate>, stop: Arc<AtomicBool>) {
    let limits = gate.limits.clone();
    let mut new = rdb_common::holders::Newcomers::default();
    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = stream.set_nonblocking(false);
                let stream = Sock(Arc::new(stream));
                let (s, peer) = (stream.clone(), stream.clone());
                let end = move || {
                    let _ = s.shutdown(std::net::Shutdown::Both);
                };
                let holder = rdb_common::holders::Holder::of(end, move || peer.is_closed());
                let open = gate.conns.load(Ordering::Relaxed);
                let spare = open >= limits.max_connections;
                if open >= limits.max_connections.saturating_add(SPARE)
                    || !new.let_in(&holder, open, crate::memgov::is_short)
                {
                    if tls.is_some() {
                        // (an answer would need a handshake, which is what there is no room for)
                        continue;
                    }
                    turn_away(stream);
                    continue;
                }
                // the slot is released when the guard drops: on normal exit, on a panic in the connection thread,
                // and when the thread could not be spawned (the closure, with the guard in it, is dropped)
                let slot = ConnSlot::take(&gate);
                let (h, g, mut l, t) = (handler.clone(), gate.clone(), limits.clone(), tls.clone());
                if spare {
                    l.idle_timeout = l.idle_timeout.min(SPARE_WAIT);
                    l.header_timeout = l.header_timeout.min(SPARE_WAIT);
                    l.max_body = l.max_body.min(SMALL_BODY);
                }
                let served = rdb_common::thread::Builder::new()
                    .name("http-conn".into())
                    .stack_size(8 << 20)
                    .spawn(move || {
                        let _slot = slot;
                        let _holds = holder.serve();
                        handle_conn(stream, t.as_deref(), h, g, l, spare);
                    });
                if let Err(e) = served {
                    unserved("no thread for a connection, it is closed", &e);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => rdb_common::thread::wait_to_accept(&listener, 100),
            Err(e) => {
                unserved("a connection could not be accepted", &e);
                std::thread::sleep(Duration::from_millis(10))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One that is refused and says no more sees the end of the answer at once, and is let go soon.
    #[test]
    fn a_refused_client_sees_the_end() {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.set_nonblocking(true).unwrap();
        let addr = l.local_addr().unwrap();
        let handler: Handler = Arc::new(|_| Response::json(200, b"{}".to_vec()));
        let (gate, stop) = (Gate::new(Limits::default()), Arc::new(AtomicBool::new(false)));
        let (g, s) = (gate.clone(), stop.clone());
        let t = rdb_common::thread::spawn(move || serve(l, None, handler, g, s));
        let mut c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        c.write_all(b"POST /a HTTP/1.1\r\nContent-Length: 99999999999999\r\n\r\n")
            .unwrap();
        let (start, mut said) = (Instant::now(), String::new());
        c.read_to_string(&mut said).unwrap();
        assert!(said.starts_with("HTTP/1.1 413"), "{said}");
        assert!(start.elapsed() < Duration::from_millis(900), "{:?}", start.elapsed());
        // (the client has not closed: the server does)
        while start.elapsed() < Duration::from_secs(4) && c.write_all(b"x").is_ok() {
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(start.elapsed() < Duration::from_secs(4), "still open");
        stop.store(true, Ordering::SeqCst);
        drop(c);
        t.join().unwrap();
    }

    #[test]
    fn a_wait_ends_with_its_client() {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.set_nonblocking(true).unwrap();
        let addr = l.local_addr().unwrap();
        let handler: Handler = Arc::new(|_| {
            let end = Instant::now() + Duration::from_secs(60);
            while Instant::now() < end && !rdb_common::holders::is_over() {
                std::thread::sleep(Duration::from_millis(20));
            }
            Response::json(200, b"{}".to_vec())
        });
        let (gate, stop) = (Gate::new(Limits::default()), Arc::new(AtomicBool::new(false)));
        let (g, s) = (gate.clone(), stop.clone());
        let t = rdb_common::thread::spawn(move || serve(l, None, handler, g, s));
        let until = |busy: usize| {
            let start = Instant::now();
            while gate.busy() != busy {
                assert!(start.elapsed() < Duration::from_secs(10), "{} busy", gate.busy());
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        let mut open: Vec<TcpStream> = (0..2).map(|_| TcpStream::connect(addr).unwrap()).collect();
        for c in &mut open {
            c.write_all(b"GET /a HTTP/1.1\r\n\r\n").unwrap();
        }
        // (what one sends after it says that it is there)
        open[0].write_all(b"GET /b HTTP/1.1\r\n\r\n").unwrap();
        until(2);
        open.pop();
        until(1);
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(gate.busy(), 1);
        open.clear();
        // (elsewhere what it sent hides that it is gone)
        if cfg!(target_os = "linux") {
            until(0);
        }
        stop.store(true, Ordering::Relaxed);
        gate.close();
        t.join().unwrap();
    }

    /// A whole server with `limits`; its address, and what stops it.
    fn listening(limits: Limits, door: Option<Door>) -> (std::net::SocketAddr, Arc<Gate>, Arc<AtomicBool>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handler: Handler = Arc::new(|req: &Request| Response::text(200, format!("got {}", req.body.len())));
        let (gate, stop) = (Gate::new(limits), Arc::new(AtomicBool::new(false)));
        if let Some(d) = door {
            gate.set_door(d);
        }
        let (g, s) = (gate.clone(), stop.clone());
        rdb_common::thread::spawn(move || serve(listener, None, handler, g, s));
        (addr, gate, stop)
    }

    fn ask(addr: std::net::SocketAddr, raw: &[u8]) -> String {
        let mut c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let _ = c.write_all(raw);
        let mut out = String::new();
        let _ = c.read_to_string(&mut out);
        out
    }

    /// Clients that hold all connections do not make the server look dead, and idle ones make room.
    #[test]
    fn probes_are_answered_when_all_connections_are_taken() {
        let limits = Limits {
            max_connections: 2,
            ..Limits::default()
        };
        let (addr, gate, stop) = listening(limits, None);
        let held: Vec<TcpStream> = (0..2).map(|_| TcpStream::connect(addr).unwrap()).collect();
        while gate.conns.load(Ordering::Relaxed) < 2 {
            std::thread::sleep(Duration::from_millis(5));
        }
        let get = |path: &str| {
            ask(
                addr,
                format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
            )
        };
        assert_eq!(status(&get("/_health/live")), "200");
        assert_eq!(status(&get("/_health/ready")), "200");
        assert_eq!(status(&get("/a/_search")), "429");
        assert_eq!(status(&get("/_internal/raft/status")), "429");
        drop(held);
        let until = Instant::now() + Duration::from_secs(10);
        while status(&get("/a/_search")) != "200" {
            assert!(Instant::now() < until);
        }
        stop.store(true, Ordering::Relaxed);
    }

    #[test]
    fn idle_connections_make_room_when_most_are_taken() {
        let limits = Limits {
            max_connections: 4,
            ..Limits::default()
        };
        let (addr, _gate, stop) = listening(limits, None);
        let mut held: Vec<TcpStream> = (0..3).map(|_| TcpStream::connect(addr).unwrap()).collect();
        let began = Instant::now();
        for c in &held {
            c.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
        }
        // (any of them: once one is gone there is room, and the others may stay)
        let mut b = [0u8; 1];
        while !held.iter_mut().any(|c| matches!(c.read(&mut b), Ok(0))) {
            assert!(began.elapsed() < Duration::from_secs(30));
        }
        assert!((3..25).contains(&began.elapsed().as_secs()), "{:?}", began.elapsed());
        stop.store(true, Ordering::Relaxed);
    }

    /// Who may not ask is told so before the body is read; a small body is read first.
    #[test]
    fn a_long_body_waits_for_the_credentials() {
        let asked = Arc::new(AtomicUsize::new(0));
        let n = asked.clone();
        let door: Door = Box::new(move |req: &Request| {
            n.fetch_add(1, Ordering::Relaxed);
            assert!(req.body.is_empty());
            (req.header("authorization").is_none())
                .then(|| Response::json(401, error_body(401, "security_exception", "who")))
        });
        let (addr, _gate, stop) = listening(Limits::default(), Some(door));
        let head = "PUT /a/_doc/1 HTTP/1.1\r\nHost: x\r\nConnection: close\r\n";
        let big = format!("{head}Expect: 100-continue\r\nContent-Length: 50000000\r\n\r\n");
        let r = ask(addr, big.as_bytes());
        assert!(status(&r) == "401" && !r.contains("100 Continue"), "{r}");
        let chunked = format!("{head}Transfer-Encoding: chunked\r\n\r\n");
        assert_eq!(status(&ask(addr, chunked.as_bytes())), "401");
        assert_eq!(asked.load(Ordering::Relaxed), 2);
        let small = format!("{head}Content-Length: 3\r\n\r\nabc");
        assert!(ask(addr, small.as_bytes()).ends_with("got 3"));
        assert_eq!(asked.load(Ordering::Relaxed), 2);
        let body = "x".repeat(SMALL_BODY + 1);
        let known = format!("{head}Authorization: y\r\nContent-Length: {}\r\n\r\n{body}", body.len());
        assert!(ask(addr, known.as_bytes()).ends_with(&format!("got {}", body.len())));
        assert_eq!(asked.load(Ordering::Relaxed), 3);
        stop.store(true, Ordering::Relaxed);
    }

    /// Requests whose credentials take long to check wait for that without one of the places of the others.
    #[test]
    fn a_wrong_password_takes_no_place() {
        let limits = Limits {
            max_inflight: 1,
            max_queue: 0,
            ..Limits::default()
        };
        let (addr, gate, stop) = listening(limits, None);
        let (told, asked) = std::sync::mpsc::channel();
        let told = rdb_common::sync::Mutex::new(told);
        let (go, wait) = std::sync::mpsc::channel::<()>();
        let wait = rdb_common::sync::Mutex::new(wait);
        gate.set_slow_door(Box::new(move |req: &Request| {
            req.header("authorization")?;
            told.lock().unwrap().send(()).unwrap();
            let _ = wait.lock().unwrap().recv_timeout(Duration::from_secs(30));
            Some(Response::json(401, error_body(401, "security_exception", "who")))
        }));
        let head = "PUT /a/_doc/1 HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 3\r\n";
        let slow = format!("{head}Authorization: Basic eDp5\r\n\r\nabc");
        let wrong = rdb_common::thread::spawn(move || ask(addr, slow.as_bytes()));
        asked.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(ask(addr, format!("{head}\r\nabc").as_bytes()).ends_with("got 3"));
        go.send(()).unwrap();
        assert_eq!(status(&wrong.join().unwrap()), "401");
        stop.store(true, Ordering::Relaxed);
    }

    /// A place goes to the one that has waited longest, and not to one that has just come.
    #[test]
    fn places_go_round_in_the_order_of_coming() {
        let gate = Gate::new(Limits {
            max_inflight: 1,
            max_queue: 4,
            ..Limits::default()
        });
        assert!(matches!(gate.enter(), Admit::Ok));
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut all = Vec::new();
        for i in 0..4 {
            let (g, o) = (gate.clone(), order.clone());
            all.push(rdb_common::thread::spawn(move || {
                assert!(matches!(g.enter(), Admit::Ok));
                o.lock().unwrap().push(i);
                g.leave();
            }));
            while gate.state.lock().unwrap().waiting.len() != i + 1 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        let Admit::Rejected(why) = gate.enter() else { panic!() };
        assert!(why.contains("1 requests in flight and 4 queued"), "{why}");
        gate.leave();
        all.into_iter().for_each(|t| t.join().unwrap());
        assert_eq!(*order.lock().unwrap(), [0, 1, 2, 3]);
        assert_eq!(gate.state.lock().unwrap().running, 0);
    }

    #[test]
    fn bodies_come_packed_in_several_ways() {
        use flate2::{write, Compression};
        let pack = |kind: &str, text: &[u8]| {
            let level = Compression::fast();
            let mut out = Vec::new();
            match kind {
                "gzip" => write::GzEncoder::new(&mut out, level).write_all(text).unwrap(),
                "zlib" => write::ZlibEncoder::new(&mut out, level).write_all(text).unwrap(),
                _ => write::DeflateEncoder::new(&mut out, level).write_all(text).unwrap(),
            }
            out
        };
        let send = |coding: &str, body: &[u8]| {
            let mut c = connect(Limits::default());
            let n = body.len();
            let head = format!(
                "PUT /a HTTP/1.1\r\nConnection: close\r\nContent-Encoding: {coding}\r\nContent-Length: {n}\r\n\r\n"
            );
            c.write_all(&[head.as_bytes(), body].concat()).unwrap();
            let mut out = String::new();
            let _ = c.read_to_string(&mut out);
            out
        };
        let two = [pack("gzip", b"abc"), pack("gzip", b"de")].concat();
        for (coding, body) in [
            ("gzip", two.clone()),
            ("X-GZIP", two),
            ("deflate", pack("zlib", b"abcde")),
            ("deflate", pack("raw", b"abcde")),
            ("identity", b"abcde".to_vec()),
        ] {
            let r = send(coding, &body);
            assert!(r.ends_with("PUT /a 5"), "{coding}: {r}");
        }
        for coding in ["br", "gzip, gzip"] {
            let r = send(coding, b"abcde");
            assert!(status(&r) == "415" && r.contains(coding), "{r}");
        }
        assert_eq!(status(&send("gzip", b"abcde")), "400");
    }

    #[test]
    fn lists_of_headers_go_on_in_other_lines() {
        let two = "GET /a HTTP/1.1\r\nConnection: x\r\nConnection: close\r\n\r\n";
        assert_eq!(status(&exchange(Limits::default(), two.as_bytes())), "200");
        for bad in [
            "GET /a HTTP/1.1\n\r\n",
            "\nGET /a HTTP/1.1\r\n\r\n",
            "GET /a\u{1}b HTTP/1.1\r\n\r\n",
        ] {
            assert_eq!(status(&exchange(fast(), bad.as_bytes())), "400", "{bad:?}");
        }
        // (an early refusal of a HEAD has no body either)
        let r = exchange(fast(), b"HEAD /a HTTP/1.1\r\nbad header\r\n\r\n");
        assert!(status(&r) == "400" && r.ends_with("\r\n\r\n"), "{r}");
    }

    #[test]
    fn few_requests_wait_for_the_health() {
        let gate = Gate::new(Limits::default());
        let all: Vec<_> = (0..MOST_WAITS).map(|_| gate.wait().expect("room")).collect();
        assert!(gate.wait().is_none());
        drop(all);
        assert!(gate.wait().is_some());
    }

    #[test]
    fn probes_and_nodes_do_not_wait_for_clients() {
        let counts = |path: &str, query: &[(&str, &str)]| {
            Gate::counts(&Request {
                method: "GET".into(),
                path: path.into(),
                query: query.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                headers: vec![],
                body: vec![],
            })
        };
        assert!(counts("/idx/_search", &[]) && counts("/_internals", &[]) && counts("/_cluster/health", &[]));
        assert!(!counts("/_health/live", &[]) && !counts("/_internal/raft/vote", &[]));
        for p in ["/_cluster/health/i", "//_cluster/health", "/_cluster//health/"] {
            assert!(!counts(p, &[("wait_for_status", "green")]), "{p}");
        }
        // (one of an index waits for the index to be made)
        assert!(!counts("/_cluster/health/i", &[]) && !counts("/_tasks/n:1", &[("wait_for_completion", "true")]));
        assert!(counts("/_tasks/n:1", &[]) && counts("/_tasks", &[("wait_for_completion", "true")]));
    }

    /// Starts one connection handler on a loopback socket and returns the client end.
    fn connect(limits: Limits) -> TcpStream {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handler: Handler =
            Arc::new(|req: &Request| Response::text(200, format!("{} {} {}", req.method, req.path, req.body.len())));
        let gate = Gate::new(limits.clone());
        rdb_common::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            handle_conn(Sock(Arc::new(s)), None, handler, gate, limits, false);
        });
        let c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        c
    }

    fn fast() -> Limits {
        Limits {
            max_body: 1 << 20,
            header_timeout: Duration::from_millis(300),
            body_timeout: Duration::from_millis(300),
            ..Limits::default()
        }
    }

    /// Sends `raw` and returns everything the server answers until it closes the connection.
    fn exchange(limits: Limits, raw: &[u8]) -> String {
        let mut c = connect(limits);
        c.write_all(raw).unwrap();
        let mut out = String::new();
        let _ = c.read_to_string(&mut out);
        out
    }

    fn status(resp: &str) -> &str {
        resp.split(' ').nth(1).unwrap_or("")
    }

    /// `on_sent` is called after the write, with ordered times; the handler sees when the request's first
    /// byte arrived.
    #[test]
    fn on_sent_after_write() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = rdb_common::sync::mpsc::channel::<(bool, bool, usize, bool)>();
        let handler: Handler = Arc::new(move |_req: &Request| {
            let started = read_start();
            let mut r = Response::json(200, vec![b' '; 1000]);
            let tx = tx.clone();
            r.on_sent = Some(Box::new(move |s: Sent| {
                let ordered = started.is_some_and(|b| b <= s.start) && s.start <= s.encoded && s.encoded <= s.done;
                let _ = tx.send((ordered, s.gzip, s.bytes, s.ok));
            }));
            r
        });
        let limits = fast();
        let gate = Gate::new(limits.clone());
        rdb_common::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            handle_conn(Sock(Arc::new(s)), None, handler, gate, limits, false);
        });
        let mut c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        c.write_all(b"GET /a HTTP/1.1\r\nAccept-Encoding: gzip\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut out = Vec::new();
        let _ = c.read_to_end(&mut out);
        let (ordered, gzip, bytes, called) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(called && ordered && gzip);
        assert_eq!(bytes, out.len());
    }

    /// A write that fails (the client went away) still calls `on_sent`, with `ok` false and ordered times: the
    /// slow log line and the trace of such a request are not lost.
    #[test]
    fn on_sent_after_failed_write() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut srv, _) = listener.accept().unwrap();
        drop(client);
        std::thread::sleep(Duration::from_millis(50));
        let (tx, rx) = rdb_common::sync::mpsc::channel::<(bool, bool, usize)>();
        // larger than any socket buffer: the peer's reset fails the write
        let mut r = Response::json(200, vec![b' '; 32 << 20]);
        r.on_sent = Some(Box::new(move |s: Sent| {
            let _ = tx.send((s.ok, s.start <= s.encoded && s.encoded <= s.done, s.bytes));
        }));
        let res = write_response(&mut srv, "GET", false, None, r, false);
        assert!(res.is_err(), "the write to a closed peer must fail");
        let (ok, ordered, bytes) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(!ok && ordered);
        assert!(bytes > 32 << 20);
    }

    #[test]
    fn keep_alive_content_length_and_chunked() {
        let mut c = connect(fast());
        c.write_all(b"POST /a HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc")
            .unwrap();
        c.write_all(b"POST /b HTTP/1.1\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2;x=1\r\nab\r\n3\r\ncde\r\n0\r\nT: 1\r\n\r\n")
            .unwrap();
        let mut out = String::new();
        c.read_to_string(&mut out).unwrap();
        assert!(out.contains("POST /a 3"), "{out}");
        assert!(out.contains("POST /b 5"), "{out}");
        assert_eq!(out.matches("HTTP/1.1 200").count(), 2);
    }

    /// A client that announces its body waits for `100 Continue`; a body that is refused is refused at once.
    #[test]
    fn expect_continue() {
        let mut c = connect(fast());
        c.write_all(b"POST /a HTTP/1.1\r\nExpect: 100-continue\r\nContent-Length: 3\r\nConnection: close\r\n\r\n")
            .unwrap();
        let want = b"HTTP/1.1 100 Continue\r\n\r\n";
        let mut got = vec![0; want.len()];
        c.read_exact(&mut got).unwrap();
        assert_eq!(got, want);
        c.write_all(b"abc").unwrap();
        let mut out = String::new();
        c.read_to_string(&mut out).unwrap();
        assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("POST /a 3"), "{out}");
        for (head, code) in [
            ("Expect: 100-continue\r\nContent-Length: 2000000", "413"),
            ("Expect: a-miracle\r\nContent-Length: 1", "417"),
        ] {
            assert_eq!(
                status(&exchange(
                    fast(),
                    format!("POST / HTTP/1.1\r\n{head}\r\n\r\n").as_bytes()
                )),
                code
            );
        }
    }

    #[test]
    fn http10_closes_unless_keep_alive() {
        let out = exchange(fast(), b"GET /x HTTP/1.0\r\n\r\n");
        assert!(out.contains("connection: close"), "{out}");
        assert_eq!(status(&exchange(fast(), b"GET /x HTTP/2.0\r\n\r\n")), "505");
    }

    #[test]
    fn line_and_header_limits() {
        let long = "a".repeat(MAX_LINE + 10);
        assert_eq!(
            status(&exchange(fast(), format!("GET /{long} HTTP/1.1\r\n\r\n").as_bytes())),
            "414"
        );
        assert_eq!(
            status(&exchange(
                fast(),
                format!("GET / HTTP/1.1\r\nX: {long}\r\n\r\n").as_bytes()
            )),
            "431"
        );
        // a line that never ends must not be buffered without bound: the server answers after MAX_LINE bytes
        let mut c = connect(fast());
        let chunk = [b'a'; 4096];
        let mut sent = 0;
        while sent < MAX_LINE * 4 && c.write_all(&chunk).is_ok() {
            sent += chunk.len();
        }
        let mut out = String::new();
        let _ = c.read_to_string(&mut out);
        assert_eq!(status(&out), "414");
        let many = "X: 1\r\n".repeat(MAX_HEADER_COUNT + 1);
        assert_eq!(
            status(&exchange(fast(), format!("GET / HTTP/1.1\r\n{many}\r\n").as_bytes())),
            "431"
        );
    }

    #[test]
    fn smuggling_vectors_are_rejected() {
        for raw in [
            &b"POST / HTTP/1.1\r\nContent-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"[..],
            b"POST / HTTP/1.1\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabcd",
            b"POST / HTTP/1.1\r\nContent-Length: +3\r\n\r\nabc",
            b"POST / HTTP/1.1\r\nContent-Length : 3\r\n\r\nabc",
            b"POST / HTTP/1.1\r\nX: 1\r\n folded\r\n\r\n",
            b"POST / HTTP/1.1\r\nno-colon\r\n\r\n",
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n+2\r\nab\r\n0\r\n\r\n",
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nabXX0\r\n\r\n",
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n2;x\nab\r\n0\r\n\r\n",
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\n",
            b"POST / HTTP/1.1\r\nX: 1\nY: 2\r\n\r\n",
            b"POST / HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        ] {
            assert_eq!(
                status(&exchange(fast(), raw)),
                "400",
                "{}",
                String::from_utf8_lossy(raw)
            );
        }
        assert_eq!(
            status(&exchange(
                fast(),
                b"POST / HTTP/1.1\r\nTransfer-Encoding: gzip, chunked\r\n\r\n"
            )),
            "501"
        );
    }

    #[test]
    fn body_limits_do_not_overflow() {
        // 2^64-1: `len + n` must not wrap around the limit check
        let raw = b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\n";
        assert_eq!(status(&exchange(fast(), raw)), "413");
        let raw = b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\nffffffffffffffff\r\n";
        assert_eq!(status(&exchange(fast(), raw)), "413");
        assert_eq!(
            status(&exchange(
                fast(),
                b"POST / HTTP/1.1\r\nContent-Length: 99999999999999999999999\r\n\r\n"
            )),
            "413"
        );
        assert_eq!(
            status(&exchange(fast(), b"POST / HTTP/1.1\r\nContent-Length: 2000000\r\n\r\n")),
            "413"
        );
    }

    #[test]
    fn slow_requests_time_out() {
        // headers that never finish
        let t = Instant::now();
        assert_eq!(status(&exchange(fast(), b"GET / HTTP/1.1\r\nX: 1\r\n")), "408");
        assert!(t.elapsed() < Duration::from_secs(5));
        // an announced body that never arrives
        assert_eq!(
            status(&exchange(fast(), b"POST / HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc")),
            "408"
        );
        // (the time a body gets does not follow from the size it announces)
        let t = Instant::now();
        let big = b"POST / HTTP/1.1\r\nContent-Length: 1000000\r\n\r\nabc";
        let slow = Limits {
            max_body: 2_000_000,
            min_body_rate: 16 << 10,
            ..fast()
        };
        assert_eq!(status(&exchange(slow, big)), "408");
        assert!(t.elapsed() < Duration::from_secs(5));
        // what came gives time for the rest, but not to a client that sends no more
        let quiet = Limits {
            min_body_rate: 1000,
            ..fast()
        };
        let at = Instant::now();
        let mut part = b"POST / HTTP/1.1\r\nContent-Length: 500000\r\n\r\n".to_vec();
        part.resize(200_000, b'x');
        assert_eq!(status(&exchange(quiet, &part)), "408");
        assert!(at.elapsed() < Duration::from_secs(5), "{:?}", at.elapsed());

        // a trickle keeps resetting the socket timeout but not the absolute deadline
        let mut c = connect(fast());
        c.write_all(b"GET / HTTP/1.1\r\n").unwrap();
        let t = Instant::now();
        while t.elapsed() < Duration::from_secs(3) {
            if c.write_all(b"X: 1\r\n").is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let mut out = String::new();
        let _ = c.read_to_string(&mut out);
        assert_eq!(status(&out), "408");
    }

    #[test]
    fn idle_connection_is_closed_silently() {
        let limits = Limits {
            idle_timeout: Duration::from_millis(100),
            ..fast()
        };
        assert_eq!(exchange(limits, b""), "");
    }

    #[test]
    fn connection_slot_is_released_on_panic() {
        let gate = Gate::new(fast());
        let slot = ConnSlot::take(&gate);
        assert_eq!(gate.conns.load(Ordering::Relaxed), 1);
        let _ = rdb_common::thread::spawn(move || {
            let _slot = slot;
            panic!("connection thread died");
        })
        .join();
        assert_eq!(gate.conns.load(Ordering::Relaxed), 0);
    }
}

#[cfg(test)]
mod gzip_tests {
    use super::gzip_parts;
    use std::io::Read;

    #[test]
    fn parallel_gzip_decompresses_to_the_body() {
        let pool = rayon::ThreadPoolBuilder::new().num_threads(3).build().expect("pool");
        let wide = rayon::ThreadPoolBuilder::new().num_threads(12).build().expect("pool");
        for len in [
            0usize,
            1,
            1000,
            32 << 10,
            (32 << 10) + 1,
            64 << 10,
            (64 << 10) + 1,
            200_000,
            1_000_003,
        ] {
            let body: Vec<u8> = (0..len).map(|i| (i * 7 % 251) as u8 ^ (i / 997) as u8).collect();
            for p in [None, Some(&pool), Some(&wide)] {
                let gz = gzip_parts(&body, p).expect("compressed").concat();
                let mut d = flate2::read::GzDecoder::new(&gz[..]);
                let mut back = Vec::new();
                d.read_to_end(&mut back).expect("valid gzip");
                assert_eq!(back, body, "len {len}, pool {}", p.is_some());
            }
        }
    }

    /// Compressors taken from the kept ones start from a reset state: bodies compressed one after another
    /// (and the parts of one compressed side by side) decompress to themselves.
    #[test]
    fn kept_compressors_give_valid_gzip() {
        let pool = rayon::ThreadPoolBuilder::new().num_threads(4).build().expect("pool");
        for round in 0..20usize {
            let len = [300usize, 5000, 70_000, 250_000][round % 4] + round;
            let body: Vec<u8> = (0..len).map(|i| (i * 13 % 241) as u8 ^ (round as u8)).collect();
            let one = super::gzip_one(&body).expect("compressed").concat();
            let par = gzip_parts(&body, Some(&pool)).expect("compressed").concat();
            for gz in [one, par] {
                let mut back = Vec::new();
                flate2::read::GzDecoder::new(&gz[..])
                    .read_to_end(&mut back)
                    .expect("valid gzip");
                assert_eq!(back, body, "round {round}");
            }
        }
    }

    /// Compressors put back unreset ([`super::reset_used_deflaters`] not called, called between some bodies)
    /// are reset before their next use: every body decompresses to itself, and to the bytes a fresh compressor
    /// gives.
    #[test]
    fn used_compressors_are_reset_before_reuse() {
        let pool = rayon::ThreadPoolBuilder::new().num_threads(3).build().expect("pool");
        for round in 0..40usize {
            let len = [700usize, 9000, 90_000, 260_000][round % 4] + 3 * round;
            let body: Vec<u8> = (0..len).map(|i| (i * 31 % 239) as u8 ^ (round as u8)).collect();
            let fresh = {
                let mut c = flate2::Compress::new(flate2::Compression::fast(), false);
                let mut out = Vec::with_capacity(len + 1024);
                c.compress_vec(&body, &mut out, flate2::FlushCompress::Finish)
                    .expect("deflate");
                out
            };
            let one = super::gzip_one(&body).expect("compressed").concat();
            // (the deflate stream of one part: between the 10-byte header and the 8-byte trailer)
            assert_eq!(&one[10..one.len() - 8], &fresh[..], "round {round}");
            let par = gzip_parts(&body, Some(&pool)).expect("compressed").concat();
            for gz in [one, par] {
                let mut back = Vec::new();
                flate2::read::GzDecoder::new(&gz[..])
                    .read_to_end(&mut back)
                    .expect("valid gzip");
                assert_eq!(back, body, "round {round}");
            }
            if round % 3 == 0 {
                super::reset_used_deflaters();
            }
        }
    }

    #[test]
    #[ignore]
    fn bench_gzip() {
        use std::time::Instant;
        let dir = std::env::var("BENCH_DIR").unwrap_or("/src/.bench".into());
        let pool = rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool");
        for (name, n) in [("p10.json", 20000usize), ("p1000.json", 300)] {
            let body = std::fs::read(format!("{dir}/{name}")).expect("body");
            let _ = super::gzip_one(&body);
            let t = Instant::now();
            let mut sz = 0;
            for _ in 0..n {
                sz = super::gzip_one(&body).unwrap().concat().len();
            }
            eprintln!("{name} one: {:?}/iter, {} -> {sz}", t.elapsed() / n as u32, body.len());
            let t = Instant::now();
            for _ in 0..n {
                sz = gzip_parts(&body, Some(&pool)).unwrap().concat().len();
            }
            eprintln!("{name} par2: {:?}/iter -> {sz}", t.elapsed() / n as u32);
            let t = Instant::now();
            let mut c = flate2::Crc::new();
            for _ in 0..n {
                c.update(&body);
            }
            eprintln!("{name} crc: {:?}/iter", t.elapsed() / n as u32);
            let mut c = flate2::Compress::new(flate2::Compression::fast(), false);
            let t = Instant::now();
            for _ in 0..n {
                c.reset();
            }
            eprintln!("{name} reset: {:?}/iter", t.elapsed() / n as u32);
        }
    }
}

/// The content type of the answer of [`media_error`]: JSON, whatever version the client asked for.
const REFUSED_MEDIA: &str = "application/json; refused media";

/// What Elasticsearch answers before routing a request whose `Accept` or `Content-Type` it cannot use: a header
/// it cannot parse, compatible versions it does not serve or that do not agree (400, `RestRequest` and
/// `RestCompatibleVersionHelper`), or a body of a type it cannot read (406, `RestController`).
pub fn media_error(req: &Request) -> Option<Response> {
    // (the nodes send each other more than texts)
    if req.path.starts_with("/_internal/") {
        return None;
    }
    let header_error = |names: &str, cause: serde_json::Value| {
        let reason = format!("Invalid media-type value on headers [{names}]");
        let typ = "media_type_header_exception";
        let body = serde_json::json!({
            "error": {"root_cause": [{"type": typ, "reason": reason}], "type": typ, "reason": reason, "caused_by": cause},
            "status": 400
        });
        let mut r = Response::json(400, crate::util_fmt::to_vec(&body));
        r.content_type = REFUSED_MEDIA;
        Some(r)
    };
    let illegal = |r: String| serde_json::json!({"type": "illegal_argument_exception", "reason": r});
    let mut parsed: [Option<Media>; 2] = [None, None];
    for (i, name) in ["Accept", "Content-Type"].into_iter().enumerate() {
        let values: Vec<&str> = req
            .headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
            .collect();
        let Some(v) = values.first() else { continue };
        let found = if values.len() > 1 {
            Err(format!("Incorrect header [{name}]. Only one value should be provided"))
        } else if v.trim().is_empty() {
            Err(format!("Header [{name}] cannot be empty."))
        } else {
            Media::parse(v)
        };
        match found {
            Ok(m) => parsed[i] = m,
            Err(r) => return header_error(name, illegal(r)),
        }
    }
    let [accept, ctype] = parsed;
    let has_content = !req.body.is_empty();
    // (a value that is not a number ends the connection in Elasticsearch; here it is a bad parameter)
    let version = |m: &Option<Media>, raw: &str| -> Result<Option<i64>, serde_json::Value> {
        match m.as_ref().and_then(|m| m.compatible.as_deref()) {
            None => Ok(None),
            Some(v) => v
                .parse::<i8>()
                .map(|v| Some(v as i64))
                .map_err(|_| illegal(format!("invalid parameters for header [{raw}]"))),
        }
    };
    let raw = |m: &Option<Media>| m.as_ref().map_or("null".to_string(), |m| m.raw.clone());
    let status = |r: String| serde_json::json!({"type": "status_exception", "reason": r});
    let a = match version(&accept, &raw(&accept)) {
        Ok(v) => v,
        Err(c) => return header_error("Accept", c),
    };
    let c = match version(&ctype, &raw(&ctype)) {
        Ok(v) => v,
        Err(c) => return header_error("Content-Type", c),
    };
    let both = "Content-Type, Accept";
    let (av, cv) = (a.unwrap_or(9), c.unwrap_or(9));
    if !(8..=9).contains(&av) {
        return header_error(
            both,
            status(format!(
                "Accept version must be either version 9 or 8, but found {av}. Accept={}",
                raw(&accept)
            )),
        );
    }
    if has_content {
        if !(8..=9).contains(&cv) {
            return header_error(
                both,
                status(format!(
                    "Content-Type version must be either version 9 or 8, but found {cv}. Content-Type={}",
                    raw(&ctype)
                )),
            );
        }
        let required = "A compatible version is required on both Content-Type and Accept headers if either one has requested a compatible version";
        if cv != av {
            return header_error(
                both,
                status(format!(
                    "{required} and the compatible versions must match. Accept={}, Content-Type={}",
                    raw(&accept),
                    raw(&ctype)
                )),
            );
        }
        if a.is_some() != c.is_some() {
            return header_error(
                both,
                status(format!(
                    "{required}. Accept={}, Content-Type={}",
                    raw(&accept),
                    raw(&ctype)
                )),
            );
        }
        if !ctype.as_ref().is_some_and(|m| m.readable()) {
            let given = req.header("content-type").unwrap_or("");
            let body =
                serde_json::json!({"error": format!("Content-Type header [{given}] is not supported"), "status": 406});
            let mut r = Response::json(406, crate::util_fmt::to_vec(&body));
            r.content_type = REFUSED_MEDIA;
            return Some(r);
        }
    }
    None
}

/// The JSON family `Accept` asks for: `Some(false)` plain JSON, `Some(true)` the vendor type of Elasticsearch,
/// `None` neither (absent, a list, another type).
fn accept_json(req: &Request) -> Option<(bool, Media)> {
    json_family(req, "accept")
}

fn json_family(req: &Request, header: &str) -> Option<(bool, Media)> {
    let m = Media::parse(req.header(header)?).ok()??;
    match m.name.as_str() {
        "application/json" | "application/x-ndjson" | "application/*" => Some((false, m)),
        "application/vnd.elasticsearch+json" | "application/vnd.elasticsearch+x-ndjson" => Some((true, m)),
        _ => None,
    }
}

/// Whether a `_cat` table is answered as JSON: `format=json`, or no `format` and an `Accept` of JSON.
pub fn wants_json(req: &Request) -> bool {
    match req.param("format") {
        Some(f) => f == "json",
        None => accept_json(req).is_some(),
    }
}

/// The content type of a JSON answer, as Elasticsearch writes it: the type of `format=json` or that of the
/// JSON family of `Accept`, then every parameter of `Accept`. `None` for plain `application/json`.
pub fn json_type(req: &Request) -> Option<String> {
    let accept = || Media::parse(req.header("accept")?).ok()?;
    let (base, m) = match req.param("format") {
        Some("json") => ("application/json", accept()),
        Some(_) => return None,
        None => match accept_json(req) {
            Some((false, m)) => ("application/json", Some(m)),
            Some((true, m)) => ("application/vnd.elasticsearch+json", Some(m)),
            // (without a JSON `Accept`, the vendor type of the body of the request, with its version; the
            // recordings show no other case)
            None => {
                let (vendor, m) = json_family(req, "content-type")?;
                let v = m.compatible.filter(|_| vendor)?;
                return Some(format!("application/vnd.elasticsearch+json;compatible-with={v}"));
            }
        },
    };
    let params = m.map(|m| m.params).unwrap_or_default();
    if base == "application/json" && params.is_empty() {
        return None;
    }
    Some(params.iter().fold(base.to_string(), |t, (k, v)| format!("{t};{k}={v}")))
}

/// A media type as Elasticsearch's `ParsedMediaType` reads it.
struct Media {
    raw: String,
    /// `type/subtype`, lower case
    name: String,
    compatible: Option<String>,
    /// the parameters, lower case, in order
    params: Vec<(String, String)>,
}

impl Media {
    /// `None` for a media range (a list, `*/*`), which Elasticsearch does not read.
    fn parse(v: &str) -> Result<Option<Media>, String> {
        if v.contains(',') || v == "*/*" {
            return Ok(None);
        }
        let lower = v.to_ascii_lowercase();
        let mut elements = lower.split(';');
        let first = elements.next().unwrap_or("");
        let tchar = |s: &str| {
            !s.is_empty()
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        };
        let parts: Vec<&str> = first.split('/').collect();
        if !(parts.len() == 2 && tchar(parts[0].trim()) && tchar(parts[1].trim())) {
            return Err(format!("invalid media-type [{v}]"));
        }
        let mut compatible = None;
        let mut params = Vec::new();
        for p in elements {
            let p = p.trim();
            if p.is_empty() {
                continue;
            }
            let kv: Vec<&str> = p.split('=').filter(|s| !s.is_empty()).collect();
            let split_ok = p.split('=').count() == 2 && kv.len() == 2;
            if !split_ok || kv[0].ends_with(' ') || kv[1].starts_with(' ') {
                return Err(format!("invalid parameters for header [{v}]"));
            }
            if kv[0] == "compatible-with" {
                compatible = Some(kv[1].to_string());
            }
            params.push((kv[0].to_string(), kv[1].to_string()));
        }
        Ok(Some(Media {
            raw: v.to_string(),
            name: format!("{}/{}", parts[0].trim(), parts[1].trim()),
            compatible,
            params,
        }))
    }

    /// A type of body Elasticsearch reads (its `XContentType` registry).
    fn readable(&self) -> bool {
        matches!(
            self.name.as_str(),
            "application/json"
                | "application/x-ndjson"
                | "application/*"
                | "application/smile"
                | "application/cbor"
                | "application/yaml"
                | "application/vnd.elasticsearch+json"
                | "application/vnd.elasticsearch+x-ndjson"
                | "application/vnd.elasticsearch+smile"
                | "application/vnd.elasticsearch+cbor"
                | "application/vnd.elasticsearch+yaml"
        )
    }
}

#[cfg(test)]
mod media_tests {
    use super::*;

    fn ask(headers: &[(&str, &str)], body: &str) -> Option<(u16, String)> {
        let req = Request {
            method: "POST".into(),
            path: "/i/_search".into(),
            query: vec![],
            headers: headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            body: body.as_bytes().to_vec(),
        };
        media_error(&req).map(|r| (r.status, String::from_utf8(r.body).unwrap()))
    }

    #[test]
    fn headers_as_elasticsearch_reads_them() {
        let json = ("Content-Type", "application/json");
        assert_eq!(ask(&[json], "{}"), None);
        assert_eq!(
            ask(&[("Content-Type", "application/x-ndjson; charset=UTF-8")], "{}"),
            None
        );
        assert_eq!(ask(&[], ""), None);
        let (s, b) = ask(&[("Accept", ""), json], "{}").unwrap();
        assert_eq!(s, 400);
        assert!(
            b.contains("headers [Accept]") && b.contains("Header [Accept] cannot be empty."),
            "{b}"
        );
        let (_, b) = ask(&[("Content-Type", "nonsense")], "{}").unwrap();
        assert!(b.contains("invalid media-type [nonsense]"), "{b}");
        let v9 = "application/vnd.elasticsearch+json; compatible-with=9";
        assert_eq!(ask(&[("Accept", v9), ("Content-Type", v9)], "{}"), None);
        assert_eq!(ask(&[("Accept", v9)], ""), None);
        let (_, b) = ask(&[("Content-Type", v9)], "{}").unwrap();
        assert!(
            b.contains("required on both Content-Type and Accept headers if either one has requested a compatible version. Accept=null"),
            "{b}"
        );
        let v8 = "application/vnd.elasticsearch+json; compatible-with=8";
        let (_, b) = ask(&[("Accept", v9), ("Content-Type", v8)], "{}").unwrap();
        assert!(b.contains("must match"), "{b}");
        let (_, b) = ask(
            &[("Accept", "application/vnd.elasticsearch+json; compatible-with=7")],
            "",
        )
        .unwrap();
        assert!(
            b.contains("but found 7") && b.contains("headers [Content-Type, Accept]"),
            "{b}"
        );
        let (s, b) = ask(&[], "{}").unwrap();
        assert_eq!(
            (s, b.as_str()),
            (
                406,
                r#"{"error":"Content-Type header [] is not supported","status":406}"#
            )
        );
        assert_eq!(ask(&[("Content-Type", "text/plain")], "{}").unwrap().0, 406);
        let of_a_node = Request {
            method: "POST".into(),
            path: "/_internal/shard/replicate".into(),
            query: vec![],
            headers: vec![("Content-Type".into(), "application/octet-stream".into())],
            body: vec![0],
        };
        assert!(media_error(&of_a_node).is_none());
        // a list in Accept is not read
        assert_eq!(ask(&[("Accept", "text/plain, application/json"), json], "{}"), None);
    }
}
