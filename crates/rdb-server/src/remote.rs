//! The source of a `_reindex` that is in another cluster (`source.remote`): Elasticsearch, or a ryntar.
//!
//! The documents are read from a point in time, page by page, so a page that got lost on its way, or was too large, is
//! asked for again. A source that has none (before 7.12, OpenSearch) is read with a scroll, where a lost page is the end.
//!
//! Who may write could otherwise make this server call any address it reaches: only hosts the operator names are
//! called, a redirect is not followed, and what comes is limited in size and not trusted to be what was asked for.
use crate::error::{EsError, EsResult};
use base64::Engine;
use rdb_common::sync::{Arc, RwLock};
use serde_json::{json, Map, Value as J};
use std::cell::Cell;
use std::io::Read;
use std::path::Path;
use std::time::Duration;

/// The largest answer that is read.
const MOST: usize = 100 << 20;
/// The seconds before a request is sent again.
const WAITS: [u64; 8] = [1, 2, 4, 8, 15, 15, 15, 15];
const TIMEOUT: Duration = Duration::from_secs(30);

// ------------------------------------------------------------------ what the operator allows

#[derive(Default)]
struct Allowed {
    /// `host:port`, with `*` for any characters
    hosts: Vec<String>,
    /// the authorities that sign the certificates of the sources; none: the built-in list
    tls: Option<Arc<rustls::ClientConfig>>,
}

static ALLOWED: RwLock<Option<Allowed>> = RwLock::new(None);

/// The hosts the operator lets this server call by the option `name`, each as `host:port`; `*` stands for any characters.
pub(crate) fn hosts_of(name: &str, hosts: &[String]) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for h in hosts.iter().map(|h| h.trim()).filter(|h| !h.is_empty()) {
        let port =
            |p: &str| p.contains('*') || p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok_and(|p| p > 0);
        let parts = h.rsplit_once(':').filter(|(host, p)| {
            // (the colons of an IPv6 address stand in brackets)
            let bare = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
            !host.is_empty() && port(p) && (bare.is_some() || !host.contains(':'))
        });
        if h.contains("://") || parts.is_none() {
            return Err(format!(
                "{name}: [{h}] is not of the form host:port (`*` stands for any characters)"
            ));
        }
        if ["nobody.has.this.name.invalid:1", "192.0.2.7:65535"]
            .iter()
            .all(|any| crate::util::stars(h, any))
        {
            return Err(format!(
                "{name}: [{h}] allows every address: who may write could make this server call any of them"
            ));
        }
        out.push(h.to_ascii_lowercase());
    }
    Ok(out)
}

/// Sets what sources may be read; called once at the start.
pub(crate) fn configure(hosts: &[String], ca: Option<&Path>) -> Result<(), String> {
    let mut allowed = Allowed {
        hosts: hosts_of("reindex.remote.whitelist", hosts)?,
        tls: None,
    };
    if let Some(ca) = ca {
        allowed.tls = Some(crate::tls::trusting(ca)?);
    }
    *ALLOWED.write().unwrap_or_else(|p| p.into_inner()) = Some(allowed);
    Ok(())
}

// ------------------------------------------------------------------ the definition

/// The `source.remote` of a request.
pub(crate) struct Remote {
    /// `scheme://host:port/path`, without a `/` at the end
    base: String,
    /// `host:port`
    at: String,
    headers: Vec<(String, String)>,
    socket_timeout: Duration,
    connect_timeout: Duration,
    /// how often a request was sent again
    pub(crate) retries: Cell<u64>,
    /// the documents the source has found
    pub(crate) found: Cell<u64>,
}

/// What is wrong with the definition, as Elasticsearch says it.
fn wrong(why: impl Into<String>) -> EsError {
    let what = "[reindex] failed to parse field [source]".to_string();
    EsError::because(400, "x_content_parse_exception", what, EsError::illegal(why))
}

fn invalid(why: &str) -> EsError {
    let typ = "action_request_validation_exception";
    EsError::new(400, typ, format!("Validation Failed: 1: {why};"))
}

/// The scheme, `host:port` and path of an address. Nothing else may be in it: a name and password, or signs that one
/// program reads as the end of the host and another does not.
pub(crate) fn address(host: &str) -> Option<(&str, &str, &str)> {
    let (scheme, rest) = host.split_once("://")?;
    let (at, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let (name, port) = at.rsplit_once(':')?;
    let is_name = match name.strip_prefix('[').and_then(|n| n.strip_suffix(']')) {
        Some(v6) => v6.parse::<std::net::Ipv6Addr>().is_ok(),
        None => !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
    };
    let is_port = port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok_and(|p| p != 0);
    let is_path = path.bytes().all(|b| b.is_ascii_graphic() && !b"?#\\".contains(&b));
    (is_name && is_port && is_path).then_some((scheme, at, path.trim_end_matches('/')))
}

/// The remote of the `source`, if it has one.
pub(crate) fn of(source: &J) -> EsResult<Option<Remote>> {
    let def = match source.get("remote") {
        None | Some(J::Null) => return Ok(None),
        Some(J::Object(def)) => def,
        Some(_) => return Err(wrong("Expected [remote] to be an object")),
    };
    const KEYS: [&str; 7] = [
        "host",
        "username",
        "password",
        "api_key",
        "headers",
        "socket_timeout",
        "connect_timeout",
    ];
    let text = |k: &str| match def.get(k) {
        None | Some(J::Null) => Ok(None),
        Some(J::String(s)) => Ok(Some(s.as_str())),
        // (the value may be a password in the wrong place)
        Some(_) => Err(wrong(format!("Expected [{k}] to be a string"))),
    };
    let host = text("host")?.ok_or_else(|| wrong("[host] must be specified to reindex from a remote cluster"))?;
    let (scheme, at, path) = address(host).ok_or_else(|| {
        // (who writes a password into the address does not want it in an answer)
        let shown = if host.contains('@') {
            "an address with a user"
        } else {
            host
        };
        wrong(format!(
            "[host] must be of the form [scheme]://[host]:[port](/[pathPrefix])? but was [{shown}]"
        ))
    })?;
    let mut unknown: Vec<&str> = def.keys().map(String::as_str).filter(|k| !KEYS.contains(k)).collect();
    if !unknown.is_empty() {
        unknown.sort_unstable();
        return Err(wrong(format!(
            "Unsupported fields in [remote]: [{}]",
            unknown.join(",")
        )));
    }
    let time = |k: &str| -> EsResult<Duration> {
        let Some(t) = text(k)? else { return Ok(TIMEOUT) };
        // (no limit there; a source that says nothing for an hour has gone)
        let t = crate::ixsettings::time(k, t).map_err(|e| wrong(e.reason))?;
        Ok(t.filter(|t| !t.is_zero())
            .map_or(LONGEST, |t| t.clamp(Duration::from_millis(1), LONGEST)))
    };
    let (socket_timeout, connect_timeout) = (time("socket_timeout")?, time("connect_timeout")?);
    let mut headers = Vec::new();
    match def.get("headers") {
        None | Some(J::Null) => {}
        Some(J::Object(o)) => {
            for (k, v) in o {
                let Some(v) = v.as_str() else {
                    return Err(wrong("Expected [headers] to be an object containing strings"));
                };
                headers.push((k.clone(), v.to_string()));
            }
        }
        Some(_) => return Err(wrong("Expected [headers] to be an object containing strings")),
    }
    for (k, v) in &headers {
        let ours = [
            "host",
            "connection",
            "content-length",
            "content-type",
            "transfer-encoding",
            "expect",
            "te",
            "upgrade",
        ];
        let is_name = !k.is_empty()
            && k.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b));
        if !is_name || ours.contains(&k.to_ascii_lowercase().as_str()) || !v.bytes().all(|b| (32..127).contains(&b)) {
            return Err(wrong(format!("[headers] cannot have [{k}]")));
        }
    }
    let is_authorization = |(k, _): &(String, String)| k.eq_ignore_ascii_case("authorization");
    if let Some(key) = text("api_key")? {
        if headers.iter().any(is_authorization) {
            return Err(wrong(
                "Cannot specify both [api_key] and [headers] including [Authorization] key",
            ));
        }
        if !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(wrong("[api_key] is not one"));
        }
        headers.push(("Authorization".into(), format!("ApiKey {key}")));
    }
    match (text("username")?, text("password")?) {
        (None, None) => {}
        (Some(user), Some(password)) => {
            // (an api key comes before them)
            if !headers.iter().any(is_authorization) {
                let both = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
                headers.push(("Authorization".into(), format!("Basic {both}")));
            }
        }
        (Some(_), None) => return Err(invalid("reindex from remote source included username but not password")),
        (None, Some(_)) => return Err(invalid("reindex from remote source included password but not username")),
    }
    let scheme = scheme.to_ascii_lowercase();
    if !matches!(scheme.as_str(), "http" | "https") {
        return Err(wrong(format!("{scheme} protocol is not supported")));
    }
    Ok(Some(Remote {
        base: format!("{scheme}://{at}{path}"),
        at: at.to_string(),
        headers,
        socket_timeout,
        connect_timeout,
        retries: Cell::new(0),
        found: Cell::new(0),
    }))
}

// ------------------------------------------------------------------ requests

/// Why a request has no answer.
pub(crate) enum Failed {
    /// the answer is larger than the limit
    TooLarge,
    Status(u16, String),
    /// no connection, or it broke; `sent`: the source may have got the request
    Lost {
        why: String,
        sent: bool,
    },
    Here(EsError),
}

impl From<EsError> for Failed {
    fn from(e: EsError) -> Failed {
        Failed::Here(e)
    }
}

impl Failed {
    fn error(self, at: &str) -> EsError {
        match self {
            Failed::TooLarge => {
                EsError::illegal("Remote responded with a chunk that was too large. Use a smaller batch size.")
            }
            Failed::Status(status, body) => {
                // (a redirect is none of ours)
                let status = if status >= 400 { status } else { 502 };
                EsError::new(status, "status_exception", format!("[{at}] answered: body={body}"))
            }
            Failed::Lost { why, .. } => EsError::new(500, "connect_exception", format!("[{at}]: {why}")),
            Failed::Here(e) => e,
        }
    }

    /// Whether the same request may have more luck later.
    pub(crate) fn may_pass(&self, twice: bool) -> bool {
        match self {
            // (these say that nothing was done)
            Failed::Status(429 | 503, _) => true,
            Failed::Status(502 | 504, _) => twice,
            Failed::Lost { sent, .. } => twice || !sent,
            _ => false,
        }
    }
}

/// Whether a request that fails is sent again.
#[derive(Clone, Copy, PartialEq)]
enum Again {
    Never,
    /// only one that was not carried out
    Unsent,
    Yes,
}

/// The longest wait for a source, for its silence and for the whole of an answer.
const LONGEST: Duration = Duration::from_secs(3600);
/// For the text of an error, and for a source to forget a search that is over.
const MOST_FOR_WHY: Duration = Duration::from_secs(5);

/// What calls a server the operator allows.
/// It reads and writes each part within `socket`; with `whole`, all of a request and its answer have that time together.
pub(crate) fn agent(
    connect: Duration,
    socket: Duration,
    whole: bool,
    tls: Option<&Arc<rustls::ClientConfig>>,
) -> ureq::Agent {
    let mut agent = ureq::AgentBuilder::new()
        .timeout_connect(connect)
        .timeout_read(socket)
        .timeout_write(socket)
        // (it could lead to a host that is not allowed)
        .redirects(0)
        // (ureq takes the timeouts off a connection it keeps: a source that stands still would keep us for ever)
        .max_idle_connections(0)
        .user_agent("ryntar");
    if whole {
        // (an answer that comes byte by byte would never let a read wait too long)
        agent = agent.timeout(socket);
    }
    if let Some(tls) = tls {
        agent = agent.tls_config(tls.clone());
    }
    agent.build()
}

/// One request and its answer, which may have `limit` bytes; `label` is what the memory is asked for.
pub(crate) fn exchange(
    agent: &ureq::Agent,
    method: &str,
    url: &str,
    headers: &[(String, String)],
    body: Option<&J>,
    limit: usize,
    label: &str,
) -> Result<Vec<u8>, Failed> {
    let mut r = agent.request(method, url);
    for (k, v) in headers {
        r = r.set(k, v);
    }
    let sent = match body {
        None => r.call(),
        Some(b) => r
            .set("Content-Type", "application/json")
            .send_bytes(&crate::util_fmt::to_vec(b)),
    };
    let r = match sent {
        Ok(r) if r.status() < 300 => r,
        Ok(r) | Err(ureq::Error::Status(_, r)) => {
            let status = r.status();
            // (a source that sends it byte by byte is not waited for)
            let until = std::time::Instant::now() + MOST_FOR_WHY;
            let mut from = r.into_reader().take(4096);
            let (mut text, mut part) = (Vec::new(), [0u8; 512]);
            while let Ok(n @ 1..) = from.read(&mut part) {
                text.extend_from_slice(&part[..n]);
                if std::time::Instant::now() >= until {
                    break;
                }
            }
            return Err(Failed::Status(status, String::from_utf8_lossy(&text).into_owned()));
        }
        Err(ureq::Error::Transport(t)) => {
            let unsent = matches!(t.kind(), ureq::ErrorKind::ConnectionFailed | ureq::ErrorKind::Dns);
            return Err(Failed::Lost {
                why: t.to_string(),
                sent: !unsent,
            });
        }
    };
    if r.header("content-length")
        .and_then(|l| l.parse().ok())
        .is_some_and(|l: usize| l > limit)
    {
        return Err(Failed::TooLarge);
    }
    let mut from = r.into_reader();
    let (mut all, mut part) = (Vec::new(), vec![0u8; 64 << 10]);
    let until = std::time::Instant::now() + LONGEST;
    loop {
        if std::time::Instant::now() >= until {
            let why = "the answer did not come to its end within an hour".to_string();
            return Err(Failed::Lost { why, sent: true });
        }
        let n = from.read(&mut part).map_err(|e| Failed::Lost {
            why: e.to_string(),
            sent: true,
        })?;
        if n == 0 {
            return Ok(all);
        }
        if all.len() + n > limit {
            return Err(Failed::TooLarge);
        }
        crate::memgov::check_growth(&all, n, label)?;
        crate::search::check_time("an answer was not read to its end")?;
        all.extend_from_slice(&part[..n]);
    }
}

struct Client<'r> {
    remote: &'r Remote,
    agent: ureq::Agent,
    /// ends what was opened at the source
    closing: ureq::Agent,
    /// see [`Wanted::keep`]
    keep: std::cell::RefCell<String>,
}

#[derive(serde::Deserialize)]
struct Page {
    _scroll_id: Option<String>,
    pit_id: Option<String>,
    #[serde(default)]
    timed_out: bool,
    #[serde(default)]
    _shards: J,
    hits: Hits,
}

#[derive(serde::Deserialize)]
struct Hits {
    #[serde(default)]
    total: J,
    hits: Vec<Hit>,
}

#[derive(serde::Deserialize)]
struct Hit {
    _index: Option<String>,
    _id: String,
    _routing: Option<String>,
    _source: Option<Box<serde_json::value::RawValue>>,
    sort: Option<J>,
}

/// What is asked of the source.
pub(crate) struct Wanted<'a> {
    pub index: &'a str,
    pub query: Option<&'a J>,
    pub source: Option<&'a J>,
    /// documents in a page
    pub size: usize,
    /// how long the source keeps what we read from, between two pages
    pub keep: &'a dyn Fn() -> String,
    pub max_docs: Option<u64>,
    /// a `_source` is given as its text (see [`crate::util::raw_json`])
    pub as_written: bool,
}

/// Where the next page comes from.
enum Place {
    Pit { id: String, after: Option<J> },
    Scroll { id: Option<String> },
}

/// How many requests read from other clusters now, and how many may.
static READING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static MOST_READING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(32);

/// Half of the requests the server takes at once may wait for other clusters: the rest of them is for its own work.
pub(crate) fn limit_to(max_inflight: usize) {
    MOST_READING.store((max_inflight / 2).max(1), std::sync::atomic::Ordering::Relaxed);
}

struct Reading;

impl Reading {
    fn start() -> EsResult<Reading> {
        use std::sync::atomic::Ordering;
        let reading = Reading;
        if READING.fetch_add(1, Ordering::SeqCst) >= MOST_READING.load(Ordering::Relaxed) {
            return Err(EsError::new(
                429,
                "es_rejected_execution_exception",
                "too many requests read from other clusters",
            ));
        }
        Ok(reading)
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        READING.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Remote {
    /// For the list of tasks: nothing of the credentials.
    pub(crate) fn shown(&self) -> String {
        let (host, port) = self.at.rsplit_once(':').unwrap_or((&self.at, ""));
        format!("host={host} port={port}")
    }

    /// Hands the documents of the source to `batch`, page by page, until it returns `false`.
    pub(crate) fn scan(&self, want: &Wanted, batch: impl FnMut(&[J]) -> EsResult<bool>) -> EsResult<()> {
        let _one = Reading::start()?;
        let c = Client::new(self)?;
        c.keep.replace((want.keep)());
        c.scan(want, batch)
    }
}

impl<'r> Client<'r> {
    fn new(remote: &'r Remote) -> EsResult<Client<'r>> {
        let allowed = ALLOWED.read().unwrap_or_else(|p| p.into_inner());
        let at = remote.at.to_ascii_lowercase();
        let Some(a) = allowed
            .as_ref()
            .filter(|a| a.hosts.iter().any(|h| crate::util::stars(h, &at)))
        else {
            return Err(EsError::illegal(format!(
                "[{}] not whitelisted in reindex.remote.whitelist: the server has to be started with it in \
                 --reindex-remote-whitelist",
                remote.at
            )));
        };
        Ok(Client {
            remote,
            agent: agent(remote.connect_timeout, remote.socket_timeout, false, a.tls.as_ref()),
            closing: agent(
                remote.connect_timeout.min(MOST_FOR_WHY),
                remote.socket_timeout.min(MOST_FOR_WHY),
                true,
                a.tls.as_ref(),
            ),
            keep: std::cell::RefCell::new("5m".into()),
        })
    }

    fn once(&self, method: &str, path: &str, body: Option<&J>, limit: usize) -> Result<Vec<u8>, Failed> {
        self.by(&self.agent, method, path, body, limit)
    }

    fn by(
        &self,
        agent: &ureq::Agent,
        method: &str,
        path: &str,
        body: Option<&J>,
        limit: usize,
    ) -> Result<Vec<u8>, Failed> {
        let url = format!("{}{path}", self.remote.base);
        exchange(agent, method, &url, &self.remote.headers, body, limit, "<reindex>")
    }

    fn call(&self, again: Again, method: &str, path: &str, body: Option<&J>, limit: usize) -> Result<Vec<u8>, Failed> {
        let mut waits = WAITS.iter();
        loop {
            let failed = match self.once(method, path, body, limit) {
                Ok(b) => return Ok(b),
                Err(f) => f,
            };
            let Some(wait) = waits
                .next()
                .filter(|_| again != Again::Never && failed.may_pass(again == Again::Yes))
            else {
                return Err(failed);
            };
            self.remote.retries.set(self.remote.retries.get() + 1);
            let until = std::time::Instant::now() + Duration::from_secs(*wait);
            while std::time::Instant::now() < until {
                std::thread::sleep(Duration::from_millis(100));
                crate::search::check_time("the source could not be reached")?;
                crate::tasks::go_on()?;
                crate::util::in_time();
            }
        }
    }

    fn json(&self, bytes: &[u8]) -> EsResult<J> {
        crate::api::guarded_reading(|| crate::jsonin::from_slice(bytes).map_err(|_| self.stranger()))
    }

    fn stranger(&self) -> EsError {
        let why = format!("[{}] did not answer as Elasticsearch does", self.remote.at);
        EsError::new(502, "illegal_state_exception", why)
    }

    /// Whether the source leaves vectors out of a `_source` unless it is told not to: since 9.2.
    fn hides_vectors(&self) -> EsResult<bool> {
        let about = self
            .call(Again::Yes, "GET", "/", None, 1 << 20)
            .map_err(|f| f.error(&self.remote.at))?;
        let about = self.json(&about)?;
        let v = &about["version"];
        let number = v["number"].as_str().ok_or_else(|| self.stranger())?;
        let mut parts = number.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
        let version = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));
        Ok(v["distribution"].is_null() && (version >= (9, 2) || v["build_flavor"] == "serverless"))
    }

    fn open(&self, index: &str) -> EsResult<Place> {
        let path = format!("/{}/_pit?keep_alive={}", named(index)?, self.keep.borrow());
        match self.call(Again::Yes, "POST", &path, None, 1 << 20) {
            Ok(b) => match self.json(&b)?["id"].as_str() {
                Some(id) => Ok(Place::Pit {
                    id: id.to_string(),
                    after: None,
                }),
                None => Err(self.stranger()),
            },
            // (it knows none, or the user may not: what is wrong with the index the search will say)
            Err(Failed::Status(400..=405, _)) => Ok(Place::Scroll { id: None }),
            Err(f) => Err(f.error(&self.remote.at)),
        }
    }

    fn close(&self, from: &Place) {
        let (path, body) = match from {
            Place::Pit { id, .. } => ("/_pit", json!({"id": id})),
            Place::Scroll { id: Some(id) } => ("/_search/scroll", json!({"scroll_id": id})),
            Place::Scroll { id: None } => return,
        };
        // (it would end by itself)
        let _ = self.by(&self.closing, "DELETE", path, Some(&body), 1 << 20);
    }

    fn page(&self, from: &Place, search: &J, index: &str, size: usize, limit: usize) -> Result<Page, Failed> {
        let mut body = search.clone();
        body["size"] = json!(size);
        let whole = "allow_partial_search_results=false";
        let (again, path) = match from {
            Place::Pit { id, after } => {
                body["pit"] = json!({"id": id, "keep_alive": *self.keep.borrow()});
                body["sort"] = json!(["_shard_doc"]);
                body["track_total_hits"] = json!(after.is_none());
                if let Some(after) = after {
                    body["search_after"] = after.clone();
                }
                (Again::Yes, format!("/_search?{whole}"))
            }
            Place::Scroll { id: None } => {
                body["sort"] = json!(["_doc"]);
                body["track_total_hits"] = json!(true);
                let index = named(index).map_err(|e| Failed::Status(400, e.reason))?;
                (
                    Again::Yes,
                    format!("/{index}/_search?scroll={}&{whole}", self.keep.borrow()),
                )
            }
            // (one that was carried out has gone on to the next page)
            Place::Scroll { id: Some(id) } => {
                body = json!({"scroll": *self.keep.borrow(), "scroll_id": id});
                (Again::Unsent, "/_search/scroll".to_string())
            }
        };
        let bytes = self.call(again, "POST", &path, Some(&body), limit)?;
        let page: Page = crate::api::guarded_reading(|| {
            crate::memgov::check_room(bytes.len(), "<reindex>")?;
            crate::jsonin::from_slice(&bytes).map_err(|_| self.stranger())
        })?;
        let failed = page._shards["failed"].as_u64().unwrap_or(0);
        if failed > 0 || page.timed_out {
            let why = page._shards["failures"][0]["reason"]["reason"].as_str();
            let why = format!(
                "[{}]: the documents of [{failed}] shards could not be read: {}",
                self.remote.at,
                why.unwrap_or("the search timed out")
            );
            return Err(EsError::new(503, "search_phase_execution_exception", why).into());
        }
        Ok(page)
    }

    fn scan(&self, want: &Wanted, mut batch: impl FnMut(&[J]) -> EsResult<bool>) -> EsResult<()> {
        let mut search = json!({"query": want.query.cloned().unwrap_or_else(|| json!({"match_all": {}}))});
        let mut filter = match want.source {
            None | Some(J::Null | J::Bool(true)) => Map::new(),
            Some(J::Object(o)) => o.clone(),
            Some(names) => Map::from_iter([("includes".to_string(), names.clone())]),
        };
        if self.hides_vectors()? {
            filter.entry("exclude_vectors").or_insert(J::Bool(false));
        }
        if !filter.is_empty() {
            search["_source"] = J::Object(filter);
        }
        let mut from = self.open(want.index)?;
        let r = crate::memgov::guarded(|| self.pages(want, &search, &mut from, &mut batch));
        self.close(&from);
        r
    }

    fn pages(
        &self,
        want: &Wanted,
        search: &J,
        from: &mut Place,
        batch: &mut impl FnMut(&[J]) -> EsResult<bool>,
    ) -> EsResult<()> {
        // (a page is there several times for a moment: as it came, its documents, what is written)
        let limit = (crate::memgov::sizes().bodies / 4).clamp(1 << 20, MOST);
        let (mut size, mut seen) = (want.size, 0u64);
        // a smaller page is made larger again after so many that fitted; each that did not fit was read for nothing
        let (mut fitted, mut patience) = (0, 4);
        loop {
            crate::memgov::check_search("<reindex>")?;
            crate::search::check_time("the documents from here on were not read")?;
            let left = want.max_docs.map_or(u64::MAX, |m| m.saturating_sub(seen));
            self.keep.replace((want.keep)());
            let ask = size.min(usize::try_from(left).unwrap_or(usize::MAX)).max(1);
            let page = match self.page(from, search, want.index, ask, if ask == 1 { MOST } else { limit }) {
                Ok(p) => p,
                // half of it may fit; a scroll that has begun cannot be asked again
                Err(Failed::TooLarge) if ask > 1 && !matches!(from, Place::Scroll { id: Some(_) }) => {
                    size = ask / 2;
                    (fitted, patience) = (0, (patience * 2).min(256));
                    continue;
                }
                // a source with points in time that cannot sort by the place of a document (7.10, 7.11)
                Err(Failed::Status(400, _)) if matches!(from, Place::Pit { after: None, .. }) => {
                    self.close(from);
                    *from = Place::Scroll { id: None };
                    continue;
                }
                Err(f) => return Err(f.error(&self.remote.at)),
            };
            // (a number before 7.0)
            let total = &page.hits.total;
            if let Some(n) = total["value"].as_u64().or_else(|| total.as_u64()) {
                self.remote.found.set(n.min(want.max_docs.unwrap_or(u64::MAX)));
            }
            let last = page.hits.hits.last().map(|h| h.sort.clone().unwrap_or(J::Null));
            match from {
                Place::Pit { id, after } => {
                    if let Some(new) = page.pit_id {
                        *id = new;
                    }
                    // (without a new place the same page would come for ever)
                    if last
                        .as_ref()
                        .is_some_and(|l| !l.is_array() || after.as_ref() == Some(l))
                    {
                        return Err(self.stranger());
                    }
                    *after = last.clone();
                }
                Place::Scroll { id } => {
                    if page._scroll_id.is_some() {
                        *id = page._scroll_id;
                    }
                    if id.is_none() && last.is_some() {
                        return Err(self.stranger());
                    }
                }
            }
            if last.is_none() {
                return Ok(());
            }
            seen += page.hits.hits.len() as u64;
            // (documents that are too large together may stand beside small ones)
            fitted += 1;
            if size < want.size && fitted >= patience && matches!(from, Place::Pit { .. }) {
                (size, fitted) = ((2 * size).min(want.size), 0);
            }
            let docs = page.hits.hits;
            let hits = crate::api::guarded_reading(|| {
                docs.into_iter()
                    .map(|h| self.hit(h, want))
                    .collect::<EsResult<Vec<J>>>()
            })?;
            if !batch(&hits)? {
                return Ok(());
            }
        }
    }

    /// A document as the loop over local ones has it.
    fn hit(&self, h: Hit, want: &Wanted) -> EsResult<J> {
        let Some(source) = h._source else {
            let index = h._index.unwrap_or_default();
            return Err(EsError::illegal(format!("[{index}][{}] didn't store _source", h._id)));
        };
        let text = source.get();
        crate::memgov::try_made(text.len(), "<reindex>")?;
        let source = if !want.as_written {
            self.json(text.as_bytes())?
        } else if text.contains(['\n', '\r']) {
            // (between two values: in a string they are escaped. A bulk has a document in a line)
            crate::util::raw_json(&text.replace(['\n', '\r'], " "))
        } else {
            crate::util::raw_json(text)
        };
        let mut hit = json!({"_id": h._id, "_source": source});
        if let Some(r) = h._routing {
            hit["_routing"] = J::String(r);
        }
        Ok(hit)
    }
}

/// The name of an index in the path of a request: nothing in it ends the path or makes another one of it.
fn named(index: &str) -> EsResult<String> {
    if index.split(',').any(|n| matches!(n, "" | "." | "..")) {
        return Err(EsError::illegal(format!("invalid name of a remote index [{index}]")));
    }
    let mut out = String::with_capacity(index.len());
    for b in index.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b',' | b'*' => out.push(b as char),
            b => out.push_str(&format!("%{b:02X}")),
        }
    }
    Ok(out)
}
