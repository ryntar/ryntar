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
//! `é`).

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

/// The HTTP client in the signatures of [`Client::send`] and [`Client::with_http`], in the version they take.
pub use reqwest;
pub use serde_json::value::RawValue;

#[derive(Debug)]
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

/// What a [`Client::before`] or [`Client::after`] function is told about the search it runs on.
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

#[derive(Clone, Default)]
struct Hooks {
    before: Vec<Before>,
    after: Vec<After>,
}

/// A connection pool to one server address. Cheap to clone; make one and share it.
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    base: Arc<str>,
    auth: Option<Arc<(String, String)>>,
    hooks: Arc<Hooks>,
    context: Option<Arc<dyn Any + Send + Sync>>,
}

/// The path of a search in `index`.
fn search_path(index: &str) -> Result<String> {
    // (the index is one part of the path: what would end that part, or mean something in it, is escaped)
    if index.is_empty() || matches!(index, "." | "..") {
        return Err(Error::Usage("an index name is not empty, `.` or `..`"));
    }
    let mut path = String::from("/");
    for c in index.bytes() {
        if c.is_ascii_alphanumeric() || b"-_.~,*+:<>{}".contains(&c) {
            path.push(c as char);
        } else {
            path.push_str(&format!("%{c:02X}"));
        }
    }
    path.push_str("/_search");
    Ok(path)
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
            hooks: Arc::default(),
            context: None,
        })
    }

    /// Sends `Authorization: Basic` with every request (a line `name:role:secret` of the server's credentials
    /// file).
    pub fn basic_auth(mut self, name: &str, secret: &str) -> Client {
        self.auth = Some(Arc::new((name.to_string(), secret.to_string())));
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
    /// structs, by ordinary functions over [`Page`].
    pub fn after(mut self, f: impl Fn(&Call<'_>, &Response) -> Result<()> + Send + Sync + 'static) -> Client {
        Arc::make_mut(&mut self.hooks).after.push(Arc::new(f));
        self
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

    /// Sends a body the `before` functions have already seen, and runs the `after` functions.
    async fn search_prepared(&self, index: &str, body: Vec<u8>) -> Result<Response> {
        let path = search_path(index)?;
        let bytes = self
            .send(reqwest::Method::POST, &path, Some(body), "application/json")
            .await?;
        let resp = Response { body: bytes };
        let call = self.call(index);
        self.hooks.after.iter().try_for_each(|f| f(&call, &resp))?;
        Ok(resp)
    }

    /// `POST /{index}/_search` with `body` as the request.
    pub async fn search(&self, index: &str, body: &impl Serialize) -> Result<Response> {
        let body = self.prepare(index, body)?;
        self.search_prepared(index, body).await
    }

    /// Any other request: the path starts with `/`; the body, when given, is sent with `content_type`. Returns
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
            req = req.basic_auth(&auth.0, Some(&auth.1));
        }
        if let Some(body) = body {
            req = req.header("content-type", content_type).body(body);
        }
        let resp = req.send().await?;
        let status = resp.status();
        let bytes = resp.bytes().await?;
        if status.is_success() {
            Ok(bytes)
        } else {
            Err(server_error(status.as_u16(), &bytes))
        }
    }

    /// Reads all matches page by page with `search_after`, so memory is bounded by one page.
    ///
    /// `body` must have a `sort` whose values identify a document uniquely (end it with a unique field), or
    /// pages may skip or repeat documents. `size` in `body` is replaced by `page_size`, which a `before` function may
    /// lower. The `before` functions run once, here; the `after` functions run on every page.
    pub fn scan(&self, index: &str, mut body: serde_json::Value, page_size: usize) -> Result<Scan<'_>> {
        const NO_SIZE: Error = Error::Usage("scan: the page size must be at least 1");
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
            return Err(NO_SIZE);
        }
        Ok(Scan {
            client: self,
            index: index.to_string(),
            body,
            page_size,
            done: false,
        })
    }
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

/// Pages of a [`Client::scan`].
pub struct Scan<'c> {
    client: &'c Client,
    index: String,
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
        let body = serde_json::to_vec(&self.body)?;
        let resp = self.client.search_prepared(&self.index, body).await?;
        let after = {
            // (only the sort values are read: the request may leave out `_source`)
            let page: WirePage = serde_json::from_slice(&resp.body)?;
            // (documents would be left out without a word)
            whole("scan: a page is incomplete", page.timed_out, page.shards.failed)?;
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
    fn scan_needs_a_sort() {
        let c = Client::new("http://127.0.0.1:1").unwrap();
        assert!(matches!(c.scan("i", serde_json::json!({}), 10), Err(Error::Usage(_))));
        assert!(c.scan("i", serde_json::json!({"sort": ["id"]}), 10).is_ok());
    }
}
