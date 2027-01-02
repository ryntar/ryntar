//! A small client for Ryntar search.
//!
//! The response body is kept as received and read once, straight into the caller's structs: no JSON tree is
//! built. Strings can be borrowed from the body instead of copied, and a part the caller only passes on can
//! stay unparsed as [`RawValue`].
//!
//! ```no_run
//! # async fn demo() -> Result<(), rdb_client::Error> {
//! use serde::Deserialize;
//! use std::borrow::Cow;
//!
//! #[derive(Deserialize)]
//! struct City<'a> {
//!     #[serde(borrow)]
//!     name: Cow<'a, str>,
//!     population: u64,
//! }
//!
//! let ryntar = rdb_client::Client::new("http://127.0.0.1:9200")?;
//! let resp = ryntar
//!     .search("cities", &serde_json::json!({"size": 10, "_source": ["name", "population"]}))
//!     .await?;
//! let page = resp.hits::<City>()?;
//! for hit in &page.hits {
//!     println!("{} {}", hit.source.name, hit.source.population);
//! }
//! # Ok(()) }
//! ```
//!
//! Borrowed strings: use `Cow<'a, str>` with `#[serde(borrow)]`. It borrows when the JSON string has no escape
//! sequences and copies only when it has. A plain `&'a str` fails on a string with an escape (`\"`, `\n`,
//! `\u00e9`).

use bytes::{Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

/// The HTTP client in the signatures of [`Client::send`] and [`Client::with_http`], in the version they take.
pub use reqwest;
pub use serde_json::value::RawValue;

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The request did not complete: connection, timeout, a malformed address.
    Http(reqwest::Error),
    /// The server answered with an error status. `kind` and `reason` are `error.type` and `error.reason` of
    /// the body when it has them; a different first root cause is appended to `reason`, because the top
    /// level of a failed search only says "all shards failed".
    Server { status: u16, kind: String, reason: String },
    /// The body is not what the caller's types describe.
    Parse(serde_json::Error),
    /// The call cannot work as written (the message says why).
    Usage(&'static str),
    /// A [`Client::before`] or [`Client::after`] function refused the request (the message says why).
    Rejected(String),
    /// The body of the response is larger than this many bytes ([`Client::max_response`]).
    TooLarge(usize),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // (reqwest says the cause, refused or timed out, only in the sources)
            Error::Http(e) => std::iter::successors(std::error::Error::source(e), |c| c.source())
                .fold(write!(f, "request failed: {e}"), |r, c| r.and(write!(f, ": {c}"))),
            Error::Server { status, kind, reason } => write!(f, "server error {status} [{kind}]: {reason}"),
            Error::Parse(e) => write!(f, "unexpected response: {e}"),
            Error::Usage(m) => f.write_str(m),
            Error::Rejected(m) => write!(f, "rejected: {m}"),
            Error::TooLarge(n) => write!(f, "the response is larger than {n} bytes"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Http(e) => Some(e),
            Error::Parse(e) => Some(e),
            _ => None,
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(e: reqwest::Error) -> Self {
        Error::Http(e)
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::Parse(e)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// What a [`Client::before`], [`Client::after`] or [`Client::on_error`] function is told about the search it runs on.
pub struct Call<'a> {
    /// The index expression of the search.
    pub index: &'a str,
    context: Option<&'a (dyn Any + Send + Sync)>,
}

impl Call<'_> {
    /// The value given to [`Client::with`] for this request, when it is a `T`: usually the signed-in user.
    pub fn get<T: 'static>(&self) -> Option<&T> {
        self.context.and_then(|c| c.downcast_ref())
    }
}

type Before = Arc<dyn Fn(&Call<'_>, &mut serde_json::Value) -> Result<()> + Send + Sync>;
type After = Arc<dyn Fn(&Call<'_>, &Response) -> Result<()> + Send + Sync>;
type OnError = Arc<dyn Fn(&Call<'_>, &Error) + Send + Sync>;

#[derive(Clone, Default)]
struct Hooks {
    before: Vec<Before>,
    after: Vec<After>,
    on_error: Vec<OnError>,
}

/// Who the client is.
enum Auth {
    Basic(String, String),
    ApiKey(String),
}

/// What a response may hold when nothing else is said.
const MAX_RESPONSE: usize = 512 << 20;
/// What is read of a response that is an error.
const MAX_ERROR: usize = 1 << 20;

/// A connection pool to one server address. Cheap to clone; make one and share it.
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    base: Arc<str>,
    auth: Option<Arc<Auth>>,
    max_response: usize,
    hooks: Arc<Hooks>,
    context: Option<Arc<dyn Any + Send + Sync>>,
}

/// `part` with all of it escaped that would end a part of a path or mean something in it, but for what is in `kept`.
fn escaped(part: &str, kept: &[u8]) -> Result<String> {
    if part.is_empty() || matches!(part, "." | "..") {
        return Err(Error::Usage("a part of a path is not empty, `.` or `..`"));
    }
    let mut out = String::with_capacity(part.len());
    for c in part.bytes() {
        if c.is_ascii_alphanumeric() || b"-_.~".contains(&c) || kept.contains(&c) {
            out.push(c as char);
        } else {
            out.push_str(&format!("%{c:02X}"));
        }
    }
    Ok(out)
}

/// One part of a path for [`Client::send`]: the id of a document, the name of an index. Without it an id from a browser
/// such as `../../other/_doc/1` names another document.
///
/// ```
/// # fn demo(id: &str) -> Result<(), rdb_client::Error> {
/// let path = format!("/orders/_doc/{}", rdb_client::path_part(id)?);
/// # Ok(()) }
/// ```
pub fn path_part(part: &str) -> Result<String> {
    escaped(part, b"")
}

/// The path of a search in `index`.
fn search_path(index: &str) -> Result<String> {
    Ok(format!("/{}/_search", escaped(index, b",*+:<>{}")?))
}

impl Client {
    /// `base_url` like `http://127.0.0.1:9200`. Connections are kept open and reused. A connection has to be made
    /// within 10 seconds and a request answered within 2 minutes; [`Client::with_http`] for other limits.
    /// The proxy that the environment names (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`) is used, except for the hosts in
    /// `NO_PROXY`: it sees the requests and, without TLS, the password. For none: `with_http` and `no_proxy()`.
    pub fn new(base_url: &str) -> Result<Client> {
        let http = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(120))
            // (one that is followed may turn a search into a GET without its body, and so without the filters in it)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Client::with_http(base_url, http)
    }

    /// [`Client::new`] with an HTTP client of your own (time limits, proxies, certificates). It must not follow redirects
    /// (`reqwest::redirect::Policy::none()`): a search that is sent on may lose its body, and the filters in it.
    pub fn with_http(base_url: &str, http: reqwest::Client) -> Result<Client> {
        // (without a host the name of an index would become one, and get the password)
        http.get(base_url).build()?;
        Ok(Client {
            http,
            base: base_url.trim_end_matches('/').into(),
            auth: None,
            max_response: MAX_RESPONSE,
            hooks: Arc::default(),
            context: None,
        })
    }

    /// Sends `Authorization: Basic` with every request (a line `name:role:secret` of the server's credentials
    /// file).
    pub fn basic_auth(mut self, name: &str, secret: &str) -> Client {
        self.auth = Some(Arc::new(Auth::Basic(name.to_string(), secret.to_string())));
        self
    }

    /// Sends `Authorization: ApiKey` with every request, in place of a name and a secret. `encoded` is the field of this
    /// name in the answer that made the key (`POST /_security/api_key`).
    pub fn api_key(mut self, encoded: &str) -> Client {
        self.auth = Some(Arc::new(Auth::ApiKey(encoded.to_string())));
        self
    }

    /// The largest response in bytes: one that is longer is the error [`Error::TooLarge`], and no more than this of it is
    /// held in memory. 512 MiB unless it is set.
    pub fn max_response(mut self, bytes: usize) -> Client {
        self.max_response = bytes;
        self
    }

    /// Registers a function that runs on every search request before it is sent, in the order of
    /// registration. It may change the request (add a filter, cap `size`, name the fields of `_source`) or
    /// refuse it with [`Error::Rejected`]. Rules written here hold for every page of the site.
    ///
    /// Prefer this to changing the response: a filter added here means the documents are never sent.
    pub fn before(
        mut self,
        f: impl Fn(&Call<'_>, &mut serde_json::Value) -> Result<()> + Send + Sync + 'static,
    ) -> Client {
        Arc::make_mut(&mut self.hooks).before.push(Arc::new(f));
        self
    }

    /// Registers a function that runs on every search response before the caller sees it. It reads the
    /// response as received, without copying it (for a log, a counter, an audit record), and may refuse it
    /// with [`Error::Rejected`]. It does not change the response: rows are changed where they are read into
    /// structs, by ordinary functions over [`Page`]. A search that fails has no response: see [`Client::on_error`].
    pub fn after(mut self, f: impl Fn(&Call<'_>, &Response) -> Result<()> + Send + Sync + 'static) -> Client {
        Arc::make_mut(&mut self.hooks).after.push(Arc::new(f));
        self
    }

    /// Registers a function that is told of every search that fails: refused by a function, not answered, answered with an
    /// error, or a page of a scan that is not whole. With [`Client::after`] a log has every search.
    pub fn on_error(mut self, f: impl Fn(&Call<'_>, &Error) + Send + Sync + 'static) -> Client {
        Arc::make_mut(&mut self.hooks).on_error.push(Arc::new(f));
        self
    }

    /// Tells the functions of an error of a search.
    fn told<T>(&self, index: &str, r: Result<T>) -> Result<T> {
        if let Err(e) = &r {
            let call = self.call(index);
            self.hooks.on_error.iter().for_each(|f| f(&call, e));
        }
        r
    }

    /// A client for one request of the site: the same connections and functions, plus `context` — usually
    /// the signed-in user — which the `before` and `after` functions read with [`Call::get`].
    pub fn with<T: Any + Send + Sync>(&self, context: T) -> Client {
        let mut c = self.clone();
        c.context = Some(Arc::new(context));
        c
    }

    fn call<'a>(&'a self, index: &'a str) -> Call<'a> {
        Call {
            index,
            context: self.context.as_deref(),
        }
    }

    /// The request body as sent: `body` after the `before` functions.
    fn prepare(&self, index: &str, body: &impl Serialize) -> Result<Vec<u8>> {
        if self.hooks.before.is_empty() {
            return Ok(serde_json::to_vec(body)?);
        }
        let mut value = serde_json::to_value(body)?;
        if !value.is_object() && !value.is_null() {
            return Err(Error::Usage("search: the body must be a JSON object"));
        }
        self.run_before(index, &mut value)?;
        Ok(serde_json::to_vec(&value)?)
    }

    fn run_before(&self, index: &str, body: &mut serde_json::Value) -> Result<()> {
        let call = self.call(index);
        self.hooks.before.iter().try_for_each(|f| f(&call, body))
    }

    /// Sends a body the `before` functions have already seen to `path`, and runs the `after` functions.
    async fn search_prepared(&self, index: &str, path: &str, body: Vec<u8>) -> Result<Response> {
        let bytes = self
            .send(reqwest::Method::POST, path, Some(body), "application/json")
            .await?;
        let resp = Response { body: bytes };
        let call = self.call(index);
        self.hooks.after.iter().try_for_each(|f| f(&call, &resp))?;
        Ok(resp)
    }

    /// `POST /{index}/_search` with `body` as the request.
    pub async fn search(&self, index: &str, body: &impl Serialize) -> Result<Response> {
        let found = async {
            let body = self.prepare(index, body)?;
            self.search_prepared(index, &search_path(index)?, body).await
        };
        let found = found.await;
        self.told(index, found)
    }

    /// Any other request: the path starts with `/`, and what comes from outside goes into it through [`path_part`]; the body, when given, is sent with `content_type`. Returns
    /// the response body of a successful status.
    pub async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Vec<u8>>,
        content_type: &str,
    ) -> Result<Bytes> {
        // (anything else could name another host, which would get the password)
        if !path.starts_with('/') {
            return Err(Error::Usage("send: the path must start with `/`"));
        }
        let mut req = self.http.request(method, format!("{}{}", self.base, path));
        if let Some(auth) = &self.auth {
            req = match &**auth {
                Auth::Basic(name, secret) => req.basic_auth(name, Some(secret)),
                Auth::ApiKey(key) => req.header("authorization", format!("ApiKey {key}")),
            };
        }
        if let Some(body) = body {
            req = req.header("content-type", content_type).body(body);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if status.is_success() {
            let (bytes, whole) = body_of(resp, self.max_response).await?;
            return whole.then_some(bytes).ok_or(Error::TooLarge(self.max_response));
        }
        let (bytes, _) = body_of(resp, MAX_ERROR.min(self.max_response)).await?;
        Err(server_error(status.as_u16(), &bytes))
    }

    /// Reads all matches page by page with `search_after`, so memory is bounded by one page.
    ///
    /// `body` must have a `sort` whose values identify a document uniquely (end it with a unique field), or
    /// pages may skip or repeat documents. `size` in `body` is replaced by `page_size`, which a `before` function may
    /// lower. The `before` functions run once, here; the `after` functions run on every page.
    ///
    /// Every page sees the index as it is then: a document whose sort values change meanwhile may be missed or come
    /// twice. Where that matters, [`Client::scan_frozen`].
    pub fn scan(&self, index: &str, body: serde_json::Value, page_size: usize) -> Result<Scan<'_>> {
        let scan = self.pages(index, body, page_size);
        self.told(index, scan)
    }

    /// [`Client::scan`] of the index as it is now, whatever is written meanwhile: all pages are read at one point in time.
    /// The server keeps it for `keep_alive` (`"1m"`) after each page, which has to be enough for the work between two of
    /// them, and lets it go after the last one; [`Scan::close`] where the rest is not read.
    pub async fn scan_frozen(
        &self,
        index: &str,
        body: serde_json::Value,
        page_size: usize,
        keep_alive: &str,
    ) -> Result<Scan<'_>> {
        let opened = async {
            let mut scan = self.pages(index, body, page_size)?;
            let index = escaped(index, b",*+:<>{}")?;
            let path = format!("/{index}/_pit?keep_alive={}", path_part(keep_alive)?);
            let pit = self.send(reqwest::Method::POST, &path, None, "").await?;
            let pit: WirePit = serde_json::from_slice(&pit)?;
            scan.body["pit"] = serde_json::json!({"id": pit.id, "keep_alive": keep_alive});
            scan.path = "/_search".into();
            Ok(scan)
        };
        let opened = opened.await;
        self.told(index, opened)
    }

    fn pages(&self, index: &str, mut body: serde_json::Value, page_size: usize) -> Result<Scan<'_>> {
        const NOT_AN_OBJECT: Error = Error::Usage("scan: the request body must be an object");
        body.as_object_mut()
            .ok_or(NOT_AN_OBJECT)?
            .insert("size".into(), page_size.into());
        self.run_before(index, &mut body)?;
        let obj = body.as_object_mut().ok_or(NOT_AN_OBJECT)?;
        if obj.get("terminate_after").is_some_and(|t| t.as_u64() != Some(0)) {
            return Err(Error::Usage("scan: [terminate_after] would leave documents out"));
        }
        if obj.get("from").is_some_and(|f| !f.is_null() && f.as_u64() != Some(0)) {
            return Err(Error::Usage("scan: [from] would leave documents out of every page"));
        }
        if obj.contains_key("pit") {
            return Err(Error::Usage("scan: [pit] is made by `scan_frozen`"));
        }
        if !obj.contains_key("sort") {
            return Err(Error::Usage(
                "scan: the request body needs a [sort] with a unique last field",
            ));
        }
        let page_size = obj
            .get("size")
            .and_then(|s| s.as_u64())
            .and_then(|s| usize::try_from(s).ok())
            .ok_or(Error::Usage("scan: a [before] function made [size] no number"))?;
        if page_size == 0 {
            return Err(Error::Usage("scan: the page size must be at least 1"));
        }
        Ok(Scan {
            client: self,
            index: index.to_string(),
            path: search_path(index)?,
            body,
            page_size,
            done: false,
        })
    }
}

/// The body of a response as far as `most` bytes, and whether that is all of it.
async fn body_of(mut resp: reqwest::Response, most: usize) -> Result<(Bytes, bool)> {
    let Some(first) = resp.chunk().await? else {
        return Ok((Bytes::new(), true));
    };
    let long = |n: usize| n > most;
    let mut next = resp.chunk().await?;
    if next.is_none() && !long(first.len()) {
        return Ok((first, true));
    }
    let said = resp.content_length().and_then(|n| usize::try_from(n).ok()).unwrap_or(0);
    let mut all = BytesMut::with_capacity(said.min(most));
    all.extend_from_slice(&first[..first.len().min(most)]);
    let mut whole = !long(first.len());
    while let Some(chunk) = next.filter(|_| whole) {
        whole = !long(all.len() + chunk.len());
        all.extend_from_slice(&chunk[..chunk.len().min(most - all.len())]);
        next = resp.chunk().await?;
    }
    Ok((all.freeze(), whole))
}

fn server_error(status: u16, body: &[u8]) -> Error {
    #[derive(Deserialize)]
    struct Body<'a> {
        #[serde(borrow)]
        error: Inner<'a>,
    }
    #[derive(Deserialize)]
    struct Inner<'a> {
        #[serde(borrow, rename = "type", default)]
        kind: Cow<'a, str>,
        #[serde(borrow, default)]
        reason: Cow<'a, str>,
        #[serde(borrow, default)]
        root_cause: Vec<Cause<'a>>,
    }
    #[derive(Deserialize)]
    struct Cause<'a> {
        #[serde(borrow, rename = "type", default)]
        kind: Cow<'a, str>,
        #[serde(borrow, default)]
        reason: Cow<'a, str>,
    }
    match serde_json::from_slice::<Body>(body) {
        Ok(b) => {
            let mut reason = b.error.reason.into_owned();
            if let Some(c) = b.error.root_cause.first().filter(|c| c.reason != reason) {
                reason = format!("{reason} (caused by [{}]: {})", c.kind, c.reason);
            }
            Error::Server {
                status,
                kind: b.error.kind.into_owned(),
                reason,
            }
        }
        Err(_) => Error::Server {
            status,
            kind: String::new(),
            reason: String::from_utf8_lossy(&body[..body.len().min(500)]).into_owned(),
        },
    }
}

/// A search response as received. Read it with [`Response::hits`] and [`Response::aggs`]; what they return
/// may borrow from it.
pub struct Response {
    body: Bytes,
}

/// One page of hits.
#[derive(Debug)]
pub struct Page<'a, T> {
    pub took_ms: u64,
    pub timed_out: bool,
    /// Shards that failed: the page lacks their documents.
    pub failed_shards: u64,
    /// Whether [`Page::total`] is the number of all matches. Counting stops at 10,000 unless the request has
    /// `"track_total_hits": true`: `total` is then only what there is at least.
    pub total_is_exact: bool,
    /// `hits.total.value`; `None` when the request turned total counting off.
    pub total: Option<u64>,
    pub hits: Vec<Hit<'a, T>>,
}

#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
pub struct Hit<'a, T> {
    #[serde(borrow, rename = "_id", default)]
    pub id: Cow<'a, str>,
    #[serde(rename = "_score", default)]
    pub score: Option<f32>,
    #[serde(rename = "_source")]
    pub source: T,
    /// The sort values of the hit, unparsed (what `search_after` takes).
    #[serde(borrow, default)]
    pub sort: Option<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct WireSearch<'a, T> {
    #[serde(default)]
    took: u64,
    #[serde(default)]
    timed_out: bool,
    #[serde(rename = "_shards", default)]
    shards: WireShards,
    #[serde(borrow, default = "WireHits::empty")]
    hits: WireHits<'a, T>,
}

#[derive(Deserialize, Default)]
struct WireShards {
    #[serde(default)]
    failed: u64,
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct WireHits<'a, T> {
    #[serde(default)]
    total: Option<WireTotal>,
    #[serde(borrow, default = "Vec::new")]
    hits: Vec<Hit<'a, T>>,
}

impl<T> WireHits<'_, T> {
    fn empty() -> Self {
        WireHits {
            total: None,
            hits: Vec::new(),
        }
    }
}

#[derive(Deserialize)]
struct WireTotal {
    value: u64,
    #[serde(default)]
    relation: String,
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "A: Deserialize<'de>"))]
struct WireAggs<A> {
    aggregations: A,
}

#[derive(Deserialize)]
struct WireWhole {
    #[serde(default)]
    timed_out: bool,
    #[serde(rename = "_shards", default)]
    shards: WireShards,
}

/// The error of an answer that lacks what some shards did not say, or say in time.
fn whole(what: &str, timed_out: bool, failed: u64) -> Result<()> {
    if !timed_out && failed == 0 {
        return Ok(());
    }
    Err(Error::Server {
        status: 503,
        kind: "partial_result".into(),
        reason: format!("{what} ({failed} failed shards, timed out: {timed_out})"),
    })
}

impl Response {
    /// A response from bytes obtained elsewhere (a test, a cache).
    pub fn from_bytes(body: impl Into<Bytes>) -> Response {
        Response { body: body.into() }
    }

    /// The body as received: to pass the whole response on without reading it.
    pub fn bytes(&self) -> &Bytes {
        &self.body
    }

    /// The hits, each `_source` read into `T`. Fields of `_source` that `T` does not name are skipped without
    /// being built. Use `&RawValue` as `T` (or as a field) for a part that is only passed on.
    pub fn hits<'a, T: Deserialize<'a>>(&'a self) -> Result<Page<'a, T>> {
        let w: WireSearch<'a, T> = serde_json::from_slice(&self.body)?;
        Ok(Page {
            took_ms: w.took,
            timed_out: w.timed_out,
            failed_shards: w.shards.failed,
            total_is_exact: w.hits.total.as_ref().is_some_and(|t| t.relation != "gte"),
            total: w.hits.total.map(|t| t.value),
            hits: w.hits.hits,
        })
    }

    /// The `aggregations` object read into `A`: a struct with one field per aggregation name.
    ///
    /// Totals that lack a shard, or stopped at the `timeout`, look like whole ones: they are the error `partial_result`
    /// (503), as in [`Scan::next`]. ([`Response::bytes`] has them all the same.)
    pub fn aggs<'a, A: Deserialize<'a>>(&'a self) -> Result<A> {
        let w: WireWhole = serde_json::from_slice(&self.body)?;
        whole("the aggregations are incomplete", w.timed_out, w.shards.failed)?;
        let w: WireAggs<A> = serde_json::from_slice(&self.body)?;
        Ok(w.aggregations)
    }
}

/// The result of a `terms` (or other bucket) aggregation; `B` is the caller's bucket struct.
#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "B: Deserialize<'de>"))]
pub struct Buckets<B> {
    pub buckets: Vec<B>,
    /// Documents of the terms that are not among `buckets`: more than 0, and a `terms` aggregation was cut.
    #[serde(default)]
    pub sum_other_doc_count: u64,
}

/// The result of a single-value metric aggregation (`sum`, `avg`, `min`, `max`, `value_count`).
#[derive(Debug, Deserialize)]
pub struct Metric {
    /// `None` when no document had a value (`avg`, `min`, `max` of nothing).
    pub value: Option<f64>,
}

/// What [`Scan::next`] reads of a page.
#[derive(Deserialize)]
struct WirePage<'a> {
    /// The point in time has this name from now on.
    #[serde(borrow, default)]
    pit_id: Option<Cow<'a, str>>,
    #[serde(default)]
    timed_out: bool,
    #[serde(rename = "_shards", default)]
    shards: WireShards,
    #[serde(borrow, default)]
    hits: WireSorts<'a>,
}

#[derive(Deserialize, Default)]
struct WireSorts<'a> {
    #[serde(borrow, default)]
    hits: Vec<WireSort<'a>>,
}

#[derive(Deserialize)]
struct WireSort<'a> {
    #[serde(borrow, default)]
    sort: Option<&'a RawValue>,
}

/// The answer that opens a point in time.
#[derive(Deserialize)]
struct WirePit {
    id: String,
}

/// Pages of a [`Client::scan`].
pub struct Scan<'c> {
    client: &'c Client,
    index: String,
    path: String,
    body: serde_json::Value,
    page_size: usize,
    done: bool,
}

impl Scan<'_> {
    /// The next page, or `None` after the last one.
    pub async fn next(&mut self) -> Result<Option<Response>> {
        if self.done {
            return Ok(None);
        }
        let page = self.page().await;
        let page = self.client.told(&self.index, page);
        if self.done {
            // (what the server keeps would go by itself: no error of a scan that has everything)
            let _ = self.close().await;
        }
        page
    }

    /// Ends the scan. Only one of [`Client::scan_frozen`] that is not read to its end needs it: the server keeps what it
    /// reads until then, or as long as was said there.
    pub async fn close(&mut self) -> Result<()> {
        self.done = true;
        let pit = self.body.as_object_mut().and_then(|b| b.remove("pit"));
        if let Some(pit) = pit {
            let body = serde_json::to_vec(&serde_json::json!({"id": pit["id"]}))?;
            let sent = self
                .client
                .send(reqwest::Method::DELETE, "/_pit", Some(body), "application/json");
            sent.await?;
        }
        Ok(())
    }

    async fn page(&mut self) -> Result<Option<Response>> {
        let body = serde_json::to_vec(&self.body)?;
        let sent = self.client.search_prepared(&self.index, &self.path, body);
        let resp = sent.await?;
        let after = {
            // (only the sort values are read: the request may leave out `_source`)
            let page: WirePage = serde_json::from_slice(&resp.body)?;
            // (documents would be left out without a word)
            whole("scan: a page is incomplete", page.timed_out, page.shards.failed)?;
            if let Some(id) = page.pit_id {
                self.body["pit"]["id"] = id.into();
            }
            if page.hits.hits.len() < self.page_size {
                self.done = true;
            }
            match page.hits.hits.last() {
                None => return Ok(None),
                Some(last) => match last.sort {
                    Some(raw) => serde_json::from_str::<serde_json::Value>(raw.get())?,
                    None => return Err(Error::Usage("scan: the hits carry no [sort] values")),
                },
            }
        };
        self.body["search_after"] = after;
        Ok(Some(resp))
    }
}

/// The part of a search that a filter in its `query` does not reach, if it has one: `knn`, `retriever`, `suggest`, a
/// `global` aggregation, and `runtime_mappings`, which may give the field of the filter other values. A function
/// [`before`](Client::before) the search that adds such a filter as an access rule has to refuse these.
pub fn beside_query(body: &serde_json::Value) -> Option<&'static str> {
    const PARTS: [&str; 4] = ["knn", "retriever", "suggest", "runtime_mappings"];
    let there = |k: &&str| body.get(k).is_some_and(|v| !v.is_null());
    if let Some(part) = PARTS.into_iter().find(there) {
        return Some(part);
    }
    // (it stands at the top only)
    let mut aggs = ["aggs", "aggregations"]
        .iter()
        .filter_map(|k| body.get(k)?.as_object())
        .flat_map(|a| a.values());
    aggs.any(|a| a.get("global").is_some()).then_some("global")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_beside_the_query_are_told() {
        let of = |b: serde_json::Value| beside_query(&b);
        assert_eq!(of(serde_json::json!({"query": {"match_all": {}}, "size": 1})), None);
        assert_eq!(of(serde_json::json!({"knn": {}})), Some("knn"));
        assert_eq!(of(serde_json::json!({"suggest": {}})), Some("suggest"));
        assert_eq!(of(serde_json::json!({"aggs": {"a": {"terms": {"field": "f"}}}})), None);
        assert_eq!(
            of(serde_json::json!({"aggregations": {"a": {"global": {}}}})),
            Some("global")
        );
    }

    #[derive(Deserialize, Debug)]
    struct City<'a> {
        #[serde(borrow)]
        name: Cow<'a, str>,
        population: u64,
    }

    const BODY: &str = r#"{"took":3,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},
        "hits":{"total":{"value":2,"relation":"eq"},"max_score":null,"hits":[
        {"_index":"cities","_id":"1","_score":null,"_source":{"name":"Berlin","population":3677000,"extra":{"a":[1,2]}},"sort":[3677000,"1"]},
        {"_index":"cities","_id":"2","_score":1.5,"_source":{"name":"Köln \"Cologne\"","population":1084000},"sort":[1084000,"2"]}]},
        "aggregations":{"by_country":{"doc_count_error_upper_bound":0,"sum_other_doc_count":0,"buckets":[
        {"key":"DE","doc_count":1,"people":{"value":3677000.0}},{"key":"FR","doc_count":1,"people":{"value":1.084E6}}]}}}"#;

    #[test]
    fn hits_borrow_from_the_body() {
        let resp = Response::from_bytes(BODY);
        let page = resp.hits::<City>().unwrap();
        assert_eq!((page.took_ms, page.timed_out, page.total), (3, false, Some(2)));
        assert_eq!(page.hits.len(), 2);
        let first = &page.hits[0];
        assert_eq!((first.id.as_ref(), first.source.population), ("1", 3677000));
        assert!(matches!(first.source.name, Cow::Borrowed("Berlin")));
        assert_eq!(first.score, None);
        assert_eq!(first.sort.unwrap().get(), r#"[3677000,"1"]"#);
        // a string with escapes cannot be borrowed: it is copied, and decoded
        let second = &page.hits[1];
        assert!(matches!(&second.source.name, Cow::Owned(s) if s == "Köln \"Cologne\""));
        assert_eq!(second.score, Some(1.5));
    }

    #[test]
    fn source_can_stay_unparsed() {
        let resp = Response::from_bytes(BODY);
        let page = resp.hits::<&RawValue>().unwrap();
        assert_eq!(
            page.hits[0].source.get(),
            r#"{"name":"Berlin","population":3677000,"extra":{"a":[1,2]}}"#
        );
    }

    #[test]
    fn aggregations_into_structs() {
        #[derive(Deserialize)]
        struct Aggs<'a> {
            #[serde(borrow)]
            by_country: Buckets<Row<'a>>,
        }
        #[derive(Deserialize)]
        struct Row<'a> {
            #[serde(borrow)]
            key: Cow<'a, str>,
            doc_count: u64,
            people: Metric,
        }
        let resp = Response::from_bytes(BODY);
        let a: Aggs = resp.aggs().unwrap();
        let rows: Vec<_> = a
            .by_country
            .buckets
            .iter()
            .map(|b| (b.key.as_ref(), b.doc_count, b.people.value))
            .collect();
        assert_eq!(rows, [("DE", 1, Some(3677000.0)), ("FR", 1, Some(1084000.0))]);
    }

    #[test]
    fn totals_that_lack_a_shard_are_an_error() {
        #[derive(Deserialize, Debug)]
        struct Aggs {
            s: Metric,
        }
        let of = |more: &str| {
            let r = Response::from_bytes(format!(r#"{{"took":1{more},"aggregations":{{"s":{{"value":2.0}}}}}}"#));
            r.aggs::<Aggs>().map(|a| a.s.value)
        };
        assert_eq!(of("").unwrap(), Some(2.0));
        assert_eq!(of(r#","timed_out":false,"_shards":{"failed":0}"#).unwrap(), Some(2.0));
        for bad in [
            r#","timed_out":true"#,
            r#","_shards":{"total":2,"successful":1,"failed":1}"#,
        ] {
            let e = of(bad).unwrap_err();
            assert!(
                matches!(&e, Error::Server { status: 503, kind, .. } if kind == "partial_result"),
                "{e}"
            );
        }
    }

    #[test]
    fn a_response_without_hits_is_an_empty_page() {
        let resp = Response::from_bytes(r#"{"took":1}"#);
        let page = resp.hits::<City>().unwrap();
        assert!(page.hits.is_empty() && page.total.is_none());
        let resp = Response::from_bytes(r#"{"took":1,"hits":{"hits":[]}}"#);
        assert!(resp.hits::<City>().unwrap().hits.is_empty());
    }

    #[test]
    fn server_errors_keep_type_and_reason() {
        let e = server_error(
            404,
            br#"{"error":{"root_cause":[],"type":"index_not_found_exception","reason":"no such index [x]"},"status":404}"#,
        );
        assert!(matches!(e, Error::Server { status: 404, ref kind, ref reason }
            if kind == "index_not_found_exception" && reason == "no such index [x]"));
        let e = server_error(
            400,
            br#"{"error":{"root_cause":[{"type":"illegal_argument_exception","reason":"no field [x]"}],"type":"search_phase_execution_exception","reason":"all shards failed"},"status":400}"#,
        );
        assert!(matches!(e, Error::Server { ref reason, .. }
            if reason == "all shards failed (caused by [illegal_argument_exception]: no field [x])"));
        let e = server_error(502, b"bad gateway");
        assert!(matches!(e, Error::Server { status: 502, ref reason, .. } if reason == "bad gateway"));
    }

    struct User {
        countries: &'static [&'static str],
    }

    fn rules() -> Client {
        Client::new("http://127.0.0.1:1")
            .unwrap()
            .before(|call, body| {
                let user = call
                    .get::<User>()
                    .ok_or_else(|| Error::Rejected("sign in first".into()))?;
                let query = body
                    .get("query")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({"match_all": {}}));
                body["query"] = serde_json::json!({"bool": {
                    "must": [query], "filter": [{"terms": {"country": user.countries}}]}});
                Ok(())
            })
            .before(|call, body| {
                body["tag"] = call.index.into();
                Ok(())
            })
    }

    #[test]
    fn before_functions_change_the_request_in_order() {
        let c = rules().with(User {
            countries: &["DE", "FR"],
        });
        let sent: serde_json::Value =
            serde_json::from_slice(&c.prepare("cities", &serde_json::json!({"size": 5})).unwrap()).unwrap();
        assert_eq!(
            sent,
            serde_json::json!({"size": 5, "tag": "cities", "query": {"bool": {
                "must": [{"match_all": {}}], "filter": [{"terms": {"country": ["DE", "FR"]}}]}}})
        );
        // without functions the body goes out as given
        let plain = Client::new("http://127.0.0.1:1").unwrap();
        assert_eq!(
            plain.prepare("i", &serde_json::json!({"size": 5})).unwrap(),
            br#"{"size":5}"#
        );
    }

    #[test]
    fn a_before_function_can_refuse_and_context_is_typed() {
        // no context, and a context of another type: the rule finds no user
        for c in [rules(), rules().with("not a user")] {
            let e = c.prepare("cities", &serde_json::json!({})).unwrap_err();
            assert!(matches!(e, Error::Rejected(ref m) if m == "sign in first"));
            assert!(matches!(
                c.scan("cities", serde_json::json!({"sort": ["id"]}), 10),
                Err(Error::Rejected(_))
            ));
        }
    }

    #[test]
    fn scan_runs_before_functions_once() {
        let c = rules().with(User { countries: &["DE"] });
        let scan = c.scan("cities", serde_json::json!({"sort": ["id"]}), 10).unwrap();
        assert_eq!(
            scan.body["query"]["bool"]["must"],
            serde_json::json!([{"match_all": {}}])
        );
        assert_eq!(scan.body["size"], 10);
    }

    #[test]
    fn an_index_is_one_part_of_the_path() {
        assert_eq!(search_path("logs-*,a").unwrap(), "/logs-*,a/_search");
        assert_eq!(search_path("<logs-{now/d}>").unwrap(), "/<logs-{now%2Fd}>/_search");
        assert_eq!(search_path("a/_doc/1?x#%").unwrap(), "/a%2F_doc%2F1%3Fx%23%25/_search");
        assert!(["", ".", ".."].iter().all(|i| search_path(i).is_err()));
    }

    #[test]
    fn a_part_of_a_path_stays_one() {
        assert_eq!(path_part("../../x").unwrap(), "..%2F..%2Fx");
        assert_eq!(path_part("a b,ä?#%*").unwrap(), "a%20b%2C%C3%A4%3F%23%25%2A");
        assert_eq!(path_part("A-z_0.9~").unwrap(), "A-z_0.9~");
        assert!(["", ".", ".."].iter().all(|i| path_part(i).is_err()));
    }

    #[test]
    fn scan_needs_a_sort() {
        let c = Client::new("http://127.0.0.1:1").unwrap();
        assert!(matches!(c.scan("i", serde_json::json!({}), 10), Err(Error::Usage(_))));
        assert!(c.scan("i", serde_json::json!({"sort": ["id"]}), 10).is_ok());
    }
}
