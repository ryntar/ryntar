//! Minimal thread-based HTTP/1.1 server: keep-alive, Content-Length and chunked, gzip for requests and responses,
//! body size limit, a limit on concurrently executing requests with a queue and 429 rejection.
//!
//! Why a custom one rather than hyper/tokio: request handlers are synchronous computations on the core pool (rayon);
//! an async runtime would only add context switches here. One thread per connection, bounded by `max_connections`.
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct Request {
    pub method: String,
    /// Path without the query string, with %XX decoded.
    pub path: String,
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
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
}

impl Response {
    pub fn json(status: u16, body: Vec<u8>) -> Self {
        Response {
            status,
            body,
            content_type: "application/json",
            headers: Vec::new(),
        }
    }
    pub fn text(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Response {
            status,
            body: body.into(),
            content_type: "text/plain; charset=UTF-8",
            headers: Vec::new(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Limits {
    pub max_body: usize,
    pub max_inflight: usize,
    pub max_queue: usize,
    pub queue_timeout: Duration,
    pub idle_timeout: Duration,
    pub max_connections: usize,
}

/// Semaphore with a queue: at most `max_inflight` executing requests, at most `max_queue` waiting.
pub struct Gate {
    state: Mutex<(usize, usize)>, // (executing, waiting)
    cv: Condvar,
    limits: Limits,
}

pub enum Admit {
    Ok,
    Rejected,
}

impl Gate {
    pub fn new(limits: Limits) -> Arc<Self> {
        Arc::new(Gate {
            state: Mutex::new((0, 0)),
            cv: Condvar::new(),
            limits,
        })
    }
    fn enter(&self) -> Admit {
        let Ok(mut s) = self.state.lock() else {
            return Admit::Rejected;
        };
        if s.0 < self.limits.max_inflight {
            s.0 += 1;
            return Admit::Ok;
        }
        if s.1 >= self.limits.max_queue {
            return Admit::Rejected;
        }
        s.1 += 1;
        let deadline = Instant::now() + self.limits.queue_timeout;
        while s.0 >= self.limits.max_inflight {
            let now = Instant::now();
            if now >= deadline {
                s.1 -= 1;
                return Admit::Rejected;
            }
            match self.cv.wait_timeout(s, deadline - now) {
                Ok((g, _)) => s = g,
                Err(_) => return Admit::Rejected,
            }
        }
        s.1 -= 1;
        s.0 += 1;
        Admit::Ok
    }
    fn leave(&self) {
        if let Ok(mut s) = self.state.lock() {
            s.0 = s.0.saturating_sub(1);
        }
        self.cv.notify_one();
    }
}

pub type Handler = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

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
    Closed,
    Bad(u16, String),
}

fn read_request(r: &mut BufReader<TcpStream>, limits: &Limits) -> Result<Request, ReadErr> {
    let mut line = String::new();
    loop {
        line.clear();
        match r.read_line(&mut line) {
            Ok(0) => return Err(ReadErr::Closed),
            Ok(_) => {}
            Err(_) => return Err(ReadErr::Closed),
        }
        if !line.trim().is_empty() {
            break;
        }
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let target = parts.next().unwrap_or("/").to_string();
    let mut headers = Vec::new();
    let mut header_bytes = 0usize;
    loop {
        let mut h = String::new();
        match r.read_line(&mut h) {
            Ok(0) | Err(_) => return Err(ReadErr::Closed),
            Ok(n) => header_bytes += n,
        }
        if header_bytes > 64 * 1024 {
            return Err(ReadErr::Bad(431, "request headers too large".into()));
        }
        let h = h.trim_end_matches(['\r', '\n']);
        if h.is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    let get = |n: &str| {
        headers
            .iter()
            .find(|(k, _): &&(String, String)| k.eq_ignore_ascii_case(n))
            .map(|(_, v)| v.clone())
    };
    let mut body = Vec::new();
    if get("transfer-encoding").is_some_and(|v| v.to_ascii_lowercase().contains("chunked")) {
        loop {
            let mut sz = String::new();
            if r.read_line(&mut sz).unwrap_or(0) == 0 {
                return Err(ReadErr::Closed);
            }
            let n = usize::from_str_radix(sz.trim().split(';').next().unwrap_or("0"), 16)
                .map_err(|_| ReadErr::Bad(400, "bad chunk size".into()))?;
            if n == 0 {
                // trailing headers up to the empty line
                loop {
                    let mut t = String::new();
                    if r.read_line(&mut t).unwrap_or(0) == 0 || t.trim().is_empty() {
                        break;
                    }
                }
                break;
            }
            if body.len() + n > limits.max_body {
                return Err(ReadErr::Bad(
                    413,
                    format!("request body is larger than the limit of [{}] bytes", limits.max_body),
                ));
            }
            let start = body.len();
            body.resize(start + n, 0);
            r.read_exact(&mut body[start..]).map_err(|_| ReadErr::Closed)?;
            let mut crlf = [0u8; 2];
            let _ = r.read_exact(&mut crlf);
        }
    } else if let Some(cl) = get("content-length") {
        let n: usize = cl.parse().map_err(|_| ReadErr::Bad(400, "bad content-length".into()))?;
        if n > limits.max_body {
            // the body must be read to the end or the connection closed; we close
            return Err(ReadErr::Bad(
                413,
                format!("request body is larger than the limit of [{}] bytes", limits.max_body),
            ));
        }
        body.resize(n, 0);
        r.read_exact(&mut body).map_err(|_| ReadErr::Closed)?;
    }
    if get("content-encoding").is_some_and(|v| v.eq_ignore_ascii_case("gzip")) && !body.is_empty() {
        let mut d = flate2::read::GzDecoder::new(&body[..]).take(limits.max_body as u64 + 1);
        let mut out = Vec::new();
        d.read_to_end(&mut out)
            .map_err(|_| ReadErr::Bad(400, "invalid gzip request body".into()))?;
        if out.len() > limits.max_body {
            return Err(ReadErr::Bad(
                413,
                format!("request body is larger than the limit of [{}] bytes", limits.max_body),
            ));
        }
        body = out;
    }
    let (p, q) = target.split_once('?').unwrap_or((&target, ""));
    let query = q
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|kv| match kv.split_once('=') {
            Some((k, v)) => (decode_pct(k, true), decode_pct(v, true)),
            None => (decode_pct(kv, true), String::new()),
        })
        .collect();
    Ok(Request {
        method,
        path: decode_pct(p, false),
        query,
        headers,
        body,
    })
}

fn status_text(s: u16) -> &'static str {
    match s {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        413 => "Request Entity Too Large",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Unknown",
    }
}

fn write_response(
    w: &mut TcpStream,
    req_method: &str,
    accept_gzip: bool,
    compat: Option<&str>,
    mut resp: Response,
    keep_alive: bool,
) -> std::io::Result<()> {
    let mut body = std::mem::take(&mut resp.body);
    let mut gz = false;
    if accept_gzip && body.len() > 256 {
        let mut e = flate2::write::GzEncoder::new(Vec::with_capacity(body.len() / 4), flate2::Compression::fast());
        if e.write_all(&body).is_ok() {
            if let Ok(c) = e.finish() {
                body = c;
                gz = true;
            }
        }
    }
    let ctype = match (resp.content_type, compat) {
        ("application/json", Some(v)) => format!("application/vnd.elasticsearch+json;compatible-with={v}"),
        (c, _) => c.to_string(),
    };
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nX-elastic-product: Elasticsearch\r\ncontent-type: {}\r\ncontent-length: {}\r\n",
        resp.status,
        status_text(resp.status),
        ctype,
        body.len()
    );
    if gz {
        head.push_str("content-encoding: gzip\r\n");
    }
    for (k, v) in &resp.headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    if !keep_alive {
        head.push_str("connection: close\r\n");
    }
    head.push_str("\r\n");
    let mut out = head.into_bytes();
    if req_method != "HEAD" {
        out.extend_from_slice(&body);
    }
    w.write_all(&out)?;
    w.flush()
}

pub fn error_body(status: u16, typ: &str, reason: &str) -> Vec<u8> {
    let e = serde_json::json!({"type": typ, "reason": reason});
    serde_json::to_vec(
        &serde_json::json!({"error": {"root_cause": [e.clone()], "type": typ, "reason": reason}, "status": status}),
    )
    .unwrap_or_default()
}

fn handle_conn(stream: TcpStream, handler: Handler, gate: Arc<Gate>, limits: Limits) {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(limits.idle_timeout));
    let Ok(mut w) = stream.try_clone() else { return };
    let mut r = BufReader::with_capacity(64 * 1024, stream);
    loop {
        let req = match read_request(&mut r, &limits) {
            Ok(q) => q,
            Err(ReadErr::Closed) => return,
            Err(ReadErr::Bad(code, msg)) => {
                let typ = if code == 413 {
                    "content_too_long_exception"
                } else {
                    "illegal_argument_exception"
                };
                let _ = write_response(
                    &mut w,
                    "GET",
                    false,
                    None,
                    Response::json(code, error_body(code, typ, &msg)),
                    false,
                );
                return;
            }
        };
        let http10 = false;
        let keep_alive = !http10
            && !req
                .header("connection")
                .is_some_and(|c| c.eq_ignore_ascii_case("close"));
        let accept_gzip = req
            .header("accept-encoding")
            .is_some_and(|v| v.to_ascii_lowercase().contains("gzip"));
        let compat = req
            .header("accept")
            .and_then(|a| a.split("compatible-with=").nth(1))
            .map(|v| v.trim().trim_end_matches(';').to_string());
        let resp = match gate.enter() {
            Admit::Rejected => {
                let reason = format!(
                    "rejected execution of request: {} requests in flight and {} queued (limits: max_inflight={}, max_queue={})",
                    limits.max_inflight, limits.max_queue, limits.max_inflight, limits.max_queue
                );
                Response::json(429, error_body(429, "es_rejected_execution_exception", &reason))
            }
            Admit::Ok => {
                let h = handler.clone();
                let resp = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| h(&req))).unwrap_or_else(|_| {
                    Response::json(
                        500,
                        error_body(500, "exception", "internal error while handling the request"),
                    )
                });
                gate.leave();
                resp
            }
        };
        if write_response(&mut w, &req.method, accept_gzip, compat.as_deref(), resp, keep_alive).is_err() || !keep_alive
        {
            return;
        }
    }
}

/// Start the server; returns when `stop` becomes true.
pub fn serve(addr: &str, handler: Handler, limits: Limits, stop: Arc<AtomicBool>) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    let gate = Gate::new(limits.clone());
    let conns = Arc::new(AtomicUsize::new(0));
    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = stream.set_nonblocking(false);
                if conns.load(Ordering::Relaxed) >= limits.max_connections {
                    let mut s = stream;
                    let _ = write_response(
                        &mut s,
                        "GET",
                        false,
                        None,
                        Response::json(
                            429,
                            error_body(429, "es_rejected_execution_exception", "too many open connections"),
                        ),
                        false,
                    );
                    continue;
                }
                conns.fetch_add(1, Ordering::Relaxed);
                let (h, g, l, c) = (handler.clone(), gate.clone(), limits.clone(), conns.clone());
                let spawned = std::thread::Builder::new()
                    .name("http-conn".into())
                    .stack_size(8 << 20)
                    .spawn(move || {
                        handle_conn(stream, h, g, l);
                        c.fetch_sub(1, Ordering::Relaxed);
                    });
                if spawned.is_err() {
                    conns.fetch_sub(1, Ordering::Relaxed);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => std::thread::sleep(Duration::from_millis(2)),
            Err(_) => std::thread::sleep(Duration::from_millis(10)),
        }
    }
    Ok(())
}
