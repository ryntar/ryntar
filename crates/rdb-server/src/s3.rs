//! S3 as an object store for snapshot repositories: requests signed with Signature Version 4, over the HTTP
//! client (and its TLS) the GCS store uses.
//!
//! * Objects up to one part are written with one `PUT`, larger ones as a multipart upload. A part is read into a
//!   buffer first: its SHA-256 is signed, so the service refuses a body damaged on the way, and the part can be
//!   sent again after a failure. That buffer is all the memory an upload takes.
//! * Network errors, 429 and 5xx (S3 throttles with 503 `SlowDown`) are retried with a backoff; a download that
//!   breaks off goes on from where it stopped, on the same version of the object (`If-Match`).
//! * `put_if_absent` is a `PUT` with `If-None-Match: *`. The repository protocol rests on it, so a service that
//!   ignores the header is refused when the repository is verified (`snaprepo::verify`).
//! * Credentials come from the environment or from files of the server ([`client_conf`]), never from the
//!   repository settings. They are not logged and not part of any error.
use crate::error::{EsError, EsResult};
use crate::objstore::{validate_name, validate_prefix, ObjectStore, STATS};
use rdb_common::sync::{Arc, LazyLock, Mutex};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Read;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// The smallest part S3 takes (but for the last one of an upload).
pub const MIN_PART: usize = 5 << 20;
/// The default size of a part, and the largest object written with a single request.
pub const DEFAULT_PART: usize = 8 << 20;
/// The largest part accepted as a setting: each upload holds one part in memory.
pub const MAX_PART: usize = 64 << 20;
const MAX_PARTS: u64 = 10_000;
/// How long the credentials are kept before the files are read again (rotated keys).
const CREDS_TTL: Duration = Duration::from_secs(60);
const EMPTY_SHA: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

// ------------------------------------------------------------------ client configuration

/// A key pair; deliberately without `Debug`.
#[derive(Clone)]
pub struct Creds {
    pub access: String,
    secret: String,
    token: Option<String>,
}

/// What the operator configured for a client name (`client` of the repository settings, by default `default`).
#[derive(Clone, Default)]
pub struct ClientConf {
    pub creds: Option<Creds>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub path_style: Option<bool>,
    pub read_timeout: Option<Duration>,
    pub max_retries: Option<u32>,
}

#[cfg(test)]
pub static TEST_CLIENTS: Mutex<Vec<(String, ClientConf)>> = Mutex::new(Vec::new());

/// The configurations, and when each was read (`None`: it is to be read again).
static CONFS: LazyLock<Mutex<HashMap<String, (Option<Instant>, ClientConf)>>> = LazyLock::new(Default::default);

impl Creds {
    pub fn new(access: &str, secret: &str, token: Option<String>) -> Creds {
        Creds {
            access: access.into(),
            secret: secret.into(),
            token,
        }
    }
}

/// `RYNTAR_S3_CLIENT_<NAME>_` for a client name.
pub fn env_prefix(client: &str) -> String {
    let name: String = client
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("RYNTAR_S3_CLIENT_{name}_")
}

/// The configuration of a client from the environment: `RYNTAR_S3_CLIENT_<NAME>_ACCESS_KEY`, `_SECRET_KEY`,
/// `_SESSION_TOKEN` (each also as `..._FILE`, a path to a file that holds the value), `_ENDPOINT`, `_REGION`,
/// `_PATH_STYLE_ACCESS`, `_READ_TIMEOUT`, `_MAX_RETRIES`. The client `default` falls back to the variables of
/// the AWS tools.
fn conf_from(client: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<ClientConf, String> {
    let prefix = env_prefix(client);
    let get = |k: &str| env(&format!("{prefix}{k}")).filter(|v| !v.trim().is_empty());
    let secret = |k: &str, aws: &str| -> Result<Option<String>, String> {
        if let Some(file) = get(&format!("{k}_FILE")) {
            let v = std::fs::read_to_string(file.trim()).map_err(|e| format!("{prefix}{k}_FILE: {e}"))?;
            return Ok(Some(v.trim().to_string()).filter(|v| !v.is_empty()));
        }
        Ok(get(k)
            .or_else(|| (client == "default").then(|| env(aws)).flatten())
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty()))
    };
    let access = secret("ACCESS_KEY", "AWS_ACCESS_KEY_ID")?;
    let key = secret("SECRET_KEY", "AWS_SECRET_ACCESS_KEY")?;
    let token = secret("SESSION_TOKEN", "AWS_SESSION_TOKEN")?;
    let creds = match (access, key) {
        (Some(access), Some(secret)) => Some(Creds::new(&access, &secret, token)),
        (None, None) => None,
        _ => {
            return Err(format!(
                "{prefix}ACCESS_KEY and {prefix}SECRET_KEY must be set together"
            ))
        }
    };
    let path_style = match get("PATH_STYLE_ACCESS").as_deref().map(str::trim) {
        None => None,
        Some("true") => Some(true),
        Some("false") => Some(false),
        Some(_) => return Err(format!("{prefix}PATH_STYLE_ACCESS must be true or false")),
    };
    let read_timeout = match get("READ_TIMEOUT") {
        None => None,
        Some(v) if crate::util::parse_duration(v.trim()) == Some(Duration::ZERO) => {
            return Err(format!("{prefix}READ_TIMEOUT must be more than zero"))
        }
        Some(v) => Some(crate::util::parse_duration(v.trim()).ok_or(format!("{prefix}READ_TIMEOUT is not a time"))?),
    };
    let max_retries = match get("MAX_RETRIES") {
        None => None,
        Some(v) => Some(
            v.trim()
                .parse::<u32>()
                .map_err(|_| format!("{prefix}MAX_RETRIES is not a number"))?
                .min(50),
        ),
    };
    let set = |k: &str| env(k).filter(|v| !v.trim().is_empty());
    Ok(ClientConf {
        creds,
        endpoint: get("ENDPOINT").map(|v| v.trim().to_string()),
        region: get("REGION")
            .or_else(|| {
                (client == "default")
                    .then(|| set("AWS_REGION").or_else(|| set("AWS_DEFAULT_REGION")))
                    .flatten()
            })
            .map(|v| v.trim().to_string()),
        path_style,
        read_timeout,
        max_retries,
    })
}

/// [`conf_from`] of the process environment, kept for [`CREDS_TTL`].
pub fn client_conf(client: &str) -> EsResult<ClientConf> {
    #[cfg(test)]
    if let Some((_, c)) = TEST_CLIENTS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .find(|(n, _)| n == client)
    {
        return Ok(c.clone());
    }
    kept_conf(client, &|k| std::env::var(k).ok())
}

fn kept_conf(client: &str, env: &dyn Fn(&str) -> Option<String>) -> EsResult<ClientConf> {
    let mut m = CONFS.lock().unwrap_or_else(|p| p.into_inner());
    if let Some((Some(at), c)) = m.get(client) {
        if at.elapsed() < CREDS_TTL {
            return Ok(c.clone());
        }
    }
    let c = match (conf_from(client, env), m.get(client)) {
        (Ok(c), _) => c,
        // (a file that is being replaced: the keys known so far are good for a while yet)
        (Err(e), Some((_, held))) => {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "the s3 client goes on with the keys it has"; client = client, error = e.as_str());
            held.clone()
        }
        (Err(e), None) => {
            return Err(EsError::new(
                500,
                "repository_exception",
                format!("s3 client [{client}]: {e}"),
            ))
        }
    };
    if c.creds.is_some() {
        m.insert(client.to_string(), (Some(Instant::now()), c.clone()));
    }
    Ok(c)
}

/// Has the next request read the configuration of the client again.
fn read_again(client: &str) {
    if let Some(c) = CONFS.lock().unwrap_or_else(|p| p.into_inner()).get_mut(client) {
        c.0 = None;
    }
}

/// A validated S3 repository target (`objstore::resolve_repo`).
#[derive(Clone)]
pub struct Target {
    /// `scheme://host[:port]` of the service, without the bucket
    pub origin: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub path_style: bool,
    pub client: String,
    /// further headers of every new object (server-side encryption, ACL, storage class)
    pub put_headers: Vec<(&'static str, String)>,
    pub part: usize,
    pub read_timeout: Duration,
    pub retries: u32,
}

// ------------------------------------------------------------------ signature

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub(crate) fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let pad = |x: u8| -> Vec<u8> { k.iter().map(|b| b ^ x).collect() };
    let inner = Sha256::new().chain_update(pad(0x36)).chain_update(data).finalize();
    Sha256::new()
        .chain_update(pad(0x5c))
        .chain_update(inner)
        .finalize()
        .into()
}

/// RFC 3986 encoding of everything but the unreserved characters (and `/` in a path), as S3 signs it.
pub fn encode(s: &str, keep_slash: bool) -> String {
    let mut o = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) || (keep_slash && b == b'/') {
            o.push(b as char);
        } else {
            o.push_str(&format!("%{b:02X}"));
        }
    }
    o
}

/// The canonical query string: names and values encoded, sorted.
pub fn canonical_query(q: &[(&str, &str)]) -> String {
    let mut v: Vec<String> = q
        .iter()
        .map(|(k, x)| format!("{}={}", encode(k, false), encode(x, false)))
        .collect();
    v.sort();
    v.join("&")
}

/// `YYYYMMDDTHHMMSSZ`
pub fn amz_date(ms: u128) -> String {
    let s = (ms / 1000) as i64;
    let (y, m, d) = crate::util_fmt::civil_from_days(s.div_euclid(86_400));
    let t = s.rem_euclid(86_400);
    format!("{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z", t / 3600, t / 60 % 60, t % 60)
}

/// The `Authorization` header of a request. `headers`: every header to sign, names in lower case.
#[allow(clippy::too_many_arguments)]
pub fn authorization(
    creds: &Creds,
    region: &str,
    method: &str,
    path: &str,
    query: &str,
    headers: &[(String, String)],
    payload_sha: &str,
    date: &str,
) -> String {
    let mut h: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (k.as_str(), v.trim())).collect();
    h.sort();
    let names = h.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(";");
    let canon: String = h.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let request = format!("{method}\n{path}\n{query}\n{canon}\n{names}\n{payload_sha}");
    let day = &date[..8];
    let scope = format!("{day}/{region}/s3/aws4_request");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        hex(&Sha256::digest(request.as_bytes()))
    );
    let mut k = hmac(format!("AWS4{}", creds.secret).as_bytes(), day.as_bytes());
    for part in [region, "s3", "aws4_request"] {
        k = hmac(&k, part.as_bytes());
    }
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope},SignedHeaders={names},Signature={}",
        creds.access,
        hex(&hmac(&k, to_sign.as_bytes()))
    )
}

// ------------------------------------------------------------------ answers

fn unescape(s: &str) -> String {
    if !s.contains('&') {
        return s.to_string();
    }
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#34;", "\"")
        .replace("&apos;", "'")
        .replace("&#39;", "'")
        .replace("&amp;", "&")
}

/// The contents of the elements `<name>` of an answer, in order. (The answers of S3 read here have no attributes
/// on these elements, no CDATA, and never an element inside one of the same name.)
fn elements<'a>(xml: &'a str, name: &str) -> Vec<&'a str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(i) = rest.find(&open) {
        rest = &rest[i + open.len()..];
        let Some(j) = rest.find(&close) else { break };
        out.push(&rest[..j]);
        rest = &rest[j + close.len()..];
    }
    out
}

fn element(xml: &str, name: &str) -> Option<String> {
    elements(xml, name).first().map(|s| unescape(s))
}

/// `%XX` decoding of a key (the listings are asked for with `encoding-type=url`).
fn decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let pair = (b[i] == b'%')
            .then(|| b.get(i + 1..i + 3))
            .flatten()
            .and_then(|h| std::str::from_utf8(h).ok())
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match pair {
            Some(x) => {
                out.push(x);
                i += 3;
            }
            None => {
                out.push(if b[i] == b'+' { b' ' } else { b[i] });
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

enum Fail {
    /// the network or the service, for now
    Retry(String),
    /// the answer: HTTP status, S3 error code, message
    Status(u16, String, String),
}

impl Fail {
    fn text(&self) -> String {
        match self {
            Fail::Retry(m) => m.clone(),
            Fail::Status(status, code, msg) if code.is_empty() => format!("HTTP {status} {msg}").trim().to_string(),
            Fail::Status(status, code, msg) => format!("HTTP {status} {code}: {msg}"),
        }
    }
}

/// A failed answer. Only the code and the message of an error document are kept: the rest of it repeats parts of
/// the signed request.
fn failed(status: u16, resp: ureq::Response) -> Fail {
    let mut body = Vec::new();
    let _ = resp.into_reader().take(64 << 10).read_to_end(&mut body);
    let xml = String::from_utf8_lossy(&body);
    let code = element(&xml, "Code").unwrap_or_default();
    let msg = element(&xml, "Message").unwrap_or_default();
    let transient = status == 429
        || (status >= 500 && status != 501)
        || matches!(
            code.as_str(),
            "RequestTimeout" | "SlowDown" | "ConditionalRequestConflict"
        );
    if transient {
        Fail::Retry(Fail::Status(status, code, msg).text())
    } else {
        Fail::Status(status, code, msg)
    }
}

// ------------------------------------------------------------------ the store

struct Inner {
    t: Target,
    agent: ureq::Agent,
    fresh: ureq::Agent,
    /// where requests go: the origin, with the bucket in the host name unless `path_style`
    base: String,
    host: String,
}

#[derive(Clone)]
pub struct S3Store(Arc<Inner>);

/// One HTTP client for each read timeout, whose connections are kept from request to request (`true`), and one that makes
/// a new one for each object that is read, see [`crate::objstore::has_no_end`].
static AGENTS: LazyLock<Mutex<HashMap<(Duration, bool), ureq::Agent>>> = LazyLock::new(Default::default);

/// Drops the kept connections and the configurations of the clients: the server has stopped.
pub fn reset() {
    AGENTS.lock().unwrap_or_else(|p| p.into_inner()).clear();
    CONFS.lock().unwrap_or_else(|p| p.into_inner()).clear();
}

fn agent(read_timeout: Duration, keep: bool) -> ureq::Agent {
    let mut m = AGENTS.lock().unwrap_or_else(|p| p.into_inner());
    m.entry((read_timeout, keep))
        .or_insert_with(|| {
            ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(10))
                .timeout_read(read_timeout)
                .timeout_write(read_timeout)
                .max_idle_connections(if keep { 100 } else { 0 })
                .max_idle_connections_per_host(16)
                // a signed request is good for its own host only: a redirect is an error that names the region
                .redirects(0)
                .build()
        })
        .clone()
}

fn unavailable(msg: String) -> EsError {
    EsError::new(503, "storage_exception", msg)
}

impl S3Store {
    pub fn new(t: Target) -> S3Store {
        let (scheme, authority) = t.origin.split_once("://").unwrap_or(("https", t.origin.as_str()));
        // (the HTTP client leaves the default port out of the `Host` header, which is signed)
        let default = if scheme == "http" { ":80" } else { ":443" };
        let authority = authority.strip_suffix(default).unwrap_or(authority);
        let host = if t.path_style {
            authority.to_string()
        } else {
            format!("{}.{authority}", t.bucket)
        };
        S3Store(Arc::new(Inner {
            agent: agent(t.read_timeout, true),
            fresh: agent(t.read_timeout, false),
            base: format!("{scheme}://{host}"),
            host,
            t,
        }))
    }

    fn full(&self, name: &str) -> String {
        let p = &self.0.t.prefix;
        if p.is_empty() {
            name.to_string()
        } else {
            format!("{p}/{name}")
        }
    }

    /// One signed request. `key`: the whole object key, empty for a request to the bucket.
    fn send(
        &self,
        method: &str,
        key: &str,
        query: &[(&str, &str)],
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<ureq::Response, Fail> {
        let i = &*self.0;
        // (looked up for every request: the files are read again after a while, so keys can be rotated)
        let creds = client_conf(&i.t.client)
            .map_err(|e| Fail::Status(403, "NoCredentials".into(), e.reason))?
            .creds
            .ok_or_else(|| Fail::Status(403, "NoCredentials".into(), no_credentials(&i.t.client)))?;
        let path = match i.t.path_style {
            true if key.is_empty() => format!("/{}", encode(&i.t.bucket, true)),
            true => format!("/{}/{}", encode(&i.t.bucket, true), encode(key, true)),
            false => format!("/{}", encode(key, true)),
        };
        let q = canonical_query(query);
        let date = amz_date(crate::util::now_ms());
        let sha = if body.is_empty() {
            EMPTY_SHA.to_string()
        } else {
            hex(&Sha256::digest(body))
        };
        let mut signed: Vec<(String, String)> = vec![
            ("host".into(), i.host.clone()),
            ("x-amz-content-sha256".into(), sha.clone()),
            ("x-amz-date".into(), date.clone()),
        ];
        if let Some(t) = &creds.token {
            signed.push(("x-amz-security-token".into(), t.clone()));
        }
        signed.extend(headers.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let auth = authorization(&creds, &i.t.region, method, &path, &q, &signed, &sha, &date);
        let url = if q.is_empty() {
            format!("{}{path}", i.base)
        } else {
            format!("{}{path}?{q}", i.base)
        };
        // (an object may be of any size)
        let mut r = if method == "GET" && !key.is_empty() && crate::objstore::has_no_end() {
            i.fresh.get(&url)
        } else {
            crate::objstore::ending(i.agent.request(method, &url), i.t.read_timeout, body.len())
        };
        r = r.set("Authorization", &auth);
        for (k, v) in signed.iter().filter(|(k, _)| k != "host") {
            r = r.set(k, v);
        }
        let sent = if matches!(method, "PUT" | "POST") {
            r.send_bytes(body)
        } else {
            r.call()
        };
        match sent {
            Ok(resp) if resp.status() >= 300 => {
                let region = resp.header("x-amz-bucket-region").map(String::from);
                match failed(resp.status(), resp) {
                    Fail::Status(s, c, m) => Err(Fail::Status(
                        s,
                        c,
                        match region {
                            Some(r) => format!("{m} (the bucket is in region [{r}])"),
                            None => m,
                        },
                    )),
                    f => Err(f),
                }
            }
            Ok(resp) => Ok(resp),
            Err(ureq::Error::Status(code, resp)) => Err(failed(code, resp)),
            Err(e) => Err(Fail::Retry(e.to_string())),
        }
    }

    /// Runs `f` until it succeeds, is refused, or the retries are used up. `None` from `f` after a status the
    /// caller gave a meaning to is a success here.
    fn retry<T>(
        &self,
        what: &'static str,
        key: &str,
        mut f: impl FnMut(u32) -> Result<T, Fail>,
    ) -> Result<T, (Option<u16>, EsError)> {
        let t0 = Instant::now();
        let name = || format!("s3 {what} [{}/{key}]", self.0.t.bucket);
        let mut last = String::new();
        let mut renewed = false;
        let mut n = 0;
        while n <= self.0.t.retries {
            match f(n) {
                Ok(v) => {
                    crate::obs::count("storage_ops_total", &[("op", what), ("result", "ok")], 1);
                    crate::obs::observe("storage_op_seconds", &[("op", what)], t0.elapsed());
                    return Ok(v);
                }
                Err(Fail::Retry(m)) => {
                    last = m;
                    STATS.retries.fetch_add(1, Ordering::Relaxed);
                    crate::obs::count("storage_retries_total", &[("op", what)], 1);
                    if crate::objstore::too_late() {
                        break;
                    }
                    if n < self.0.t.retries {
                        std::thread::sleep(backoff(n));
                    }
                    n += 1;
                }
                // (once: the files of the two keys are replaced one after the other, and the pair may be of an old and a
                // new one. An answer to HEAD does not say why it was refused)
                Err(Fail::Status(403, code, _)) if !renewed && code != "NoCredentials" => {
                    renewed = true;
                    read_again(&self.0.t.client);
                    std::thread::sleep(backoff(2));
                }
                Err(e @ Fail::Status(status, ..)) => {
                    STATS.errors.fetch_add(1, Ordering::Relaxed);
                    crate::obs::count("storage_ops_total", &[("op", what), ("result", "error")], 1);
                    return Err((Some(status), unavailable(format!("{}: {}", name(), e.text()))));
                }
            }
        }
        STATS.errors.fetch_add(1, Ordering::Relaxed);
        crate::obs::count("storage_ops_total", &[("op", what), ("result", "unavailable")], 1);
        Err((
            None,
            unavailable(format!(
                "{}: unavailable after {} attempts: {last}",
                name(),
                n.min(self.0.t.retries) + 1
            )),
        ))
    }

    fn put_headers(&self) -> Vec<(&str, &str)> {
        self.0.t.put_headers.iter().map(|(k, v)| (*k, v.as_str())).collect()
    }

    fn sent(&self, bytes: usize) {
        STATS.puts.fetch_add(1, Ordering::Relaxed);
        STATS.bytes_up.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn put_full(&self, key: &str, data: &[u8]) -> EsResult<()> {
        self.retry("put", key, |_| self.send("PUT", key, &[], &self.put_headers(), data))
            .map_err(|e| e.1)?;
        self.sent(data.len());
        Ok(())
    }

    fn multipart(&self, key: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        let started = self
            .retry("multipart_start", key, |_| {
                let resp = self.send("POST", key, &[("uploads", "")], &self.put_headers(), &[])?;
                let xml = resp.into_string().map_err(|e| Fail::Retry(e.to_string()))?;
                element(&xml, "UploadId").ok_or_else(|| Fail::Retry("no UploadId in the answer".into()))
            })
            .map_err(|e| e.1)?;
        let res = self.upload_parts(key, &started, r, len);
        if res.is_err() {
            // (the parts of an upload that is neither completed nor aborted stay in the bucket, unseen)
            let _ = self.retry("multipart_abort", key, |_| {
                self.send("DELETE", key, &[("uploadId", &started)], &[], &[])
            });
        }
        res
    }

    fn upload_parts(&self, key: &str, id: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        let part = part_of(self.0.t.part, len);
        // (the thread that copies has reserved room for a part of the usual size)
        match part.saturating_sub(self.0.t.part as u64) {
            0 => {}
            more => crate::memgov::check_room(more as usize, "<snapshot>")?,
        }
        let mut buf = Vec::new();
        let (mut done, mut xml, mut n) = (0u64, String::from("<CompleteMultipartUpload>"), 0u32);
        while done < len {
            buf.clear();
            read_part(r, part.min(len - done), &mut buf)?;
            n += 1;
            let number = n.to_string();
            let etag = self
                .retry("multipart_part", key, |_| {
                    let resp = self.send("PUT", key, &[("partNumber", &number), ("uploadId", id)], &[], &buf)?;
                    resp.header("etag")
                        .map(String::from)
                        .ok_or_else(|| Fail::Retry("no ETag in the answer".into()))
                })
                .map_err(|e| e.1)?;
            done += buf.len() as u64;
            xml.push_str(&format!(
                "<Part><PartNumber>{n}</PartNumber><ETag>{}</ETag></Part>",
                etag.replace('&', "&amp;").replace('<', "&lt;")
            ));
        }
        drop(buf);
        xml.push_str("</CompleteMultipartUpload>");
        let mut tries = 0;
        let res = self.retry("multipart_complete", key, |n| {
            tries = n;
            let resp = self.send("POST", key, &[("uploadId", id)], &[], xml.as_bytes())?;
            let body = resp.into_string().map_err(|e| Fail::Retry(e.to_string()))?;
            // the status was sent before the parts were put together: a failure after that is in the body
            if body.contains("<Error>") || !body.contains("CompleteMultipartUploadResult") {
                return Err(Fail::Retry(format!(
                    "{}: {}",
                    element(&body, "Code").unwrap_or_else(|| "unexpected answer".into()),
                    element(&body, "Message").unwrap_or_default()
                )));
            }
            Ok(())
        });
        match res {
            Ok(()) => {}
            // an attempt whose answer was lost had completed the upload
            Err((Some(404), _)) if tries > 0 && self.head_full(key)? == Some(len) => {}
            Err((_, e)) => return Err(e),
        }
        self.sent(len as usize);
        Ok(())
    }

    fn head_full(&self, key: &str) -> EsResult<Option<u64>> {
        self.retry("head", key, |_| match self.send("HEAD", key, &[], &[], &[]) {
            Ok(resp) => resp
                .header("content-length")
                .and_then(|v| v.parse().ok())
                .map(Some)
                .ok_or_else(|| Fail::Retry("no Content-Length in the answer".into())),
            Err(Fail::Status(404, ..)) => Ok(None),
            Err(e) => Err(e),
        })
        .map_err(|e| e.1)
    }

    /// The object from byte `from` on: (length of the whole object, its ETag, the stream).
    #[allow(clippy::type_complexity)]
    fn get_from(
        &self,
        key: &str,
        from: u64,
        etag: Option<&str>,
    ) -> Result<Option<(u64, String, Box<dyn Read + Send>)>, Fail> {
        let range = format!("bytes={from}-");
        let mut h: Vec<(&str, &str)> = Vec::new();
        if from > 0 {
            h.push(("range", &range));
        }
        if let Some(e) = etag {
            h.push(("if-match", e));
        }
        match self.send("GET", key, &[], &h, &[]) {
            Ok(resp) => {
                let len: u64 = resp
                    .header("content-length")
                    .and_then(|v| v.parse().ok())
                    .ok_or_else(|| Fail::Retry("no Content-Length in the answer".into()))?;
                if from > 0 && resp.status() != 206 {
                    return Err(Fail::Status(
                        resp.status(),
                        String::new(),
                        "the range was ignored".into(),
                    ));
                }
                let tag = resp.header("etag").unwrap_or_default().to_string();
                Ok(Some((from + len, tag, Box::new(resp.into_reader()))))
            }
            Err(Fail::Status(404, code, _)) if code != "NoSuchBucket" => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn list_entries(&self, prefix: &str) -> EsResult<Vec<(String, u64)>> {
        validate_prefix(prefix)?;
        let full = self.full(prefix);
        let strip = self.full("");
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let xml = self
                .retry("list", &full, |_| {
                    let mut q = vec![
                        ("list-type", "2"),
                        ("encoding-type", "url"),
                        ("max-keys", "1000"),
                        ("prefix", full.as_str()),
                    ];
                    if let Some(t) = &token {
                        q.push(("continuation-token", t));
                    }
                    let resp = self.send("GET", "", &q, &[], &[])?;
                    let mut b = Vec::new();
                    resp.into_reader()
                        .take(64 << 20)
                        .read_to_end(&mut b)
                        .map_err(|e| Fail::Retry(e.to_string()))?;
                    let s = String::from_utf8(b).map_err(|e| Fail::Retry(e.to_string()))?;
                    // (a listing cut short must not pass for a complete one: blobs would look unreferenced or gone)
                    if !s.trim_end().ends_with("</ListBucketResult>") {
                        return Err(Fail::Retry("incomplete listing".into()));
                    }
                    Ok(s)
                })
                .map_err(|e| e.1)?;
            for c in elements(&xml, "Contents") {
                let key = element(c, "Key").map(|k| decode(&k));
                let size = element(c, "Size").and_then(|s| s.parse::<u64>().ok());
                let (Some(key), Some(size)) = (key, size) else {
                    return Err(unavailable(format!(
                        "s3 list [{}/{full}]: an entry without key or size",
                        self.0.t.bucket
                    )));
                };
                if let Some(n) = key.strip_prefix(&strip) {
                    out.push((n.to_string(), size));
                }
            }
            if element(&xml, "IsTruncated").as_deref() != Some("true") {
                break;
            }
            let next = element(&xml, "NextContinuationToken");
            if next.is_none() || next == token {
                return Err(unavailable(format!(
                    "s3 list [{}/{full}]: a truncated listing without a new continuation token",
                    self.0.t.bucket
                )));
            }
            token = next;
        }
        out.sort();
        Ok(out)
    }
}

pub fn no_credentials(client: &str) -> String {
    let p = env_prefix(client);
    format!(
        "no credentials for the s3 client [{client}]: set {p}ACCESS_KEY and {p}SECRET_KEY (or {p}ACCESS_KEY_FILE and \
         {p}SECRET_KEY_FILE) in the environment of the server"
    )
}

/// 100 ms, doubled with every attempt up to 10 s, and a random half of it off so that clients spread out.
fn backoff(n: u32) -> Duration {
    let full = (100u64 << n.min(7)).min(10_000);
    #[cfg(test)]
    let full = full / 50;
    let r = crate::util::now_ms() as u64 ^ (std::process::id() as u64).wrapping_mul(0x9E37_79B9);
    Duration::from_millis(full / 2 + r % (full / 2 + 1))
}

/// The size of the parts of an object of `len` bytes, of which there may be [`MAX_PARTS`].
fn part_of(usual: usize, len: u64) -> u64 {
    (usual as u64).max(len.div_ceil(MAX_PARTS))
}

/// Exactly `want` bytes of `r`, after what `buf` holds.
fn read_part(r: &mut dyn Read, want: u64, buf: &mut Vec<u8>) -> EsResult<()> {
    // (`want` is at most a part, unless the object is larger than 10,000 of them)
    buf.reserve_exact(want.min(MAX_PART as u64) as usize);
    let got = r
        .take(want)
        .read_to_end(buf)
        .map_err(|e| unavailable(format!("reading the source: {e}")))? as u64;
    if got != want {
        return Err(unavailable(format!("the source ended early: {got} of {want} bytes")));
    }
    Ok(())
}

/// A download that goes on from where it stopped when the connection breaks.
struct Resuming {
    st: S3Store,
    key: String,
    etag: String,
    pos: u64,
    len: u64,
    cur: Option<Box<dyn Read + Send>>,
    fails: u32,
}

impl Read for Resuming {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() || self.pos >= self.len {
            return Ok(0);
        }
        loop {
            let why = match &mut self.cur {
                Some(r) => match r.read(buf) {
                    Ok(n) if n > 0 => {
                        self.pos += n as u64;
                        self.fails = 0;
                        STATS.bytes_down.fetch_add(n as u64, Ordering::Relaxed);
                        return Ok(n);
                    }
                    Ok(_) => "the connection was closed early".to_string(),
                    Err(e) => e.to_string(),
                },
                None => "not connected".to_string(),
            };
            self.cur = None;
            self.fails += 1;
            STATS.retries.fetch_add(1, Ordering::Relaxed);
            crate::obs::count("storage_retries_total", &[("op", "get")], 1);
            if self.fails > self.st.0.t.retries {
                return Err(std::io::Error::other(format!(
                    "download broken off at byte {} of {}: {why}",
                    self.pos, self.len
                )));
            }
            std::thread::sleep(backoff(self.fails - 1));
            match self.st.get_from(&self.key, self.pos, Some(&self.etag)) {
                Ok(Some((_, _, r))) => self.cur = Some(r),
                Ok(None) => return Err(std::io::Error::other("the object was deleted during the download")),
                Err(Fail::Retry(_)) => {}
                Err(Fail::Status(403, ..)) if self.fails < self.st.0.t.retries.min(3) => {
                    read_again(&self.st.0.t.client)
                }
                Err(e) => return Err(std::io::Error::other(e.text())),
            }
        }
    }
}

impl ObjectStore for S3Store {
    fn put(&self, name: &str, data: &[u8]) -> EsResult<()> {
        validate_name(name)?;
        self.put_full(&self.full(name), data)
    }

    fn put_if_absent(&self, name: &str, data: &[u8]) -> EsResult<bool> {
        validate_name(name)?;
        let key = self.full(name);
        let mut h = self.put_headers();
        h.push(("if-none-match", "*"));
        let mut tries = 0;
        let created = self
            .retry("put", &key, |n| {
                tries = n;
                match self.send("PUT", &key, &[], &h, data) {
                    Ok(_) => Ok(true),
                    Err(Fail::Status(412, ..)) => Ok(false),
                    Err(Fail::Status(501, c, m)) => Err(Fail::Status(
                        501,
                        c,
                        format!("{m} (the service must support conditional writes, If-None-Match)"),
                    )),
                    Err(e) => Err(e),
                }
            })
            .map_err(|e| e.1)?;
        if created {
            self.sent(data.len());
            return Ok(true);
        }
        // an attempt that was applied but whose answer was lost: the object is ours if it holds what was sent
        Ok(tries > 0 && self.get(name)?.as_deref() == Some(data))
    }

    fn head(&self, name: &str) -> EsResult<Option<u64>> {
        validate_name(name)?;
        self.head_full(&self.full(name))
    }

    fn open(&self, name: &str) -> EsResult<Option<(u64, Box<dyn Read + Send>)>> {
        validate_name(name)?;
        let key = self.full(name);
        let got = self
            .retry("get", &key, |_| self.get_from(&key, 0, None))
            .map_err(|e| e.1)?;
        Ok(got.map(|(len, etag, r)| {
            STATS.gets.fetch_add(1, Ordering::Relaxed);
            let r = Resuming {
                st: self.clone(),
                key,
                etag,
                pos: 0,
                len,
                cur: Some(r),
                fails: 0,
            };
            (len, Box::new(r) as Box<dyn Read + Send>)
        }))
    }

    fn open_part(&self, name: &str, from: u64, len: u64) -> EsResult<Option<Box<dyn Read + Send>>> {
        validate_name(name)?;
        let key = self.full(name);
        let range = crate::objstore::part_range(from, len);
        let get = |_| match self.send("GET", &key, &[], &[("range", &range)], &[]) {
            Ok(r) if r.status() == 206 => Ok(Some(Box::new(r.into_reader().take(len)) as Box<dyn Read + Send>)),
            Ok(r) => Err(Fail::Status(r.status(), String::new(), "the range was ignored".into())),
            Err(Fail::Status(404, code, _)) if code != "NoSuchBucket" => Ok(None),
            Err(e) => Err(e),
        };
        let got = self.retry("get", &key, get).map_err(|e| e.1)?;
        STATS.gets.fetch_add(u64::from(got.is_some()), Ordering::Relaxed);
        Ok(got)
    }

    fn get(&self, name: &str) -> EsResult<Option<Vec<u8>>> {
        let Some((_, mut r)) = self.open(name)? else {
            return Ok(None);
        };
        let mut b = Vec::new();
        r.read_to_end(&mut b)
            .map_err(|e| unavailable(format!("s3 get [{}/{name}]: {e}", self.0.t.bucket)))?;
        Ok(Some(b))
    }

    fn put_stream(&self, name: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        validate_name(name)?;
        let key = self.full(name);
        if len > self.0.t.part as u64 {
            return self.multipart(&key, r, len);
        }
        let mut buf = Vec::new();
        read_part(r, len, &mut buf)?;
        self.put_full(&key, &buf)
    }

    fn list(&self, prefix: &str) -> EsResult<Vec<String>> {
        Ok(self.list_entries(prefix)?.into_iter().map(|e| e.0).collect())
    }

    fn list_sized(&self, prefix: &str) -> EsResult<Vec<(String, u64)>> {
        self.list_entries(prefix)
    }

    fn delete(&self, name: &str) -> EsResult<()> {
        validate_name(name)?;
        let key = self.full(name);
        self.retry("delete", &key, |_| match self.send("DELETE", &key, &[], &[], &[]) {
            Ok(_) => Ok(()),
            Err(Fail::Status(404, code, _)) if code != "NoSuchBucket" => Ok(()),
            Err(e) => Err(e),
        })
        .map_err(|e| e.1)
    }

    /// Aborts the multipart uploads of this repository started before `older` ago (their server died).
    fn sweep_abandoned(&self, older: Duration) -> EsResult<u64> {
        // (a bucket may hold more than the repository: only what is copied from files is written in parts)
        let mut found = Vec::new();
        for dir in ["blobs/", "kv/"] {
            let full = self.full(dir);
            let mut after: Option<(String, String)> = None;
            loop {
                let xml = self
                    .retry("multipart_list", &full, |_| {
                        let mut q = vec![("uploads", ""), ("prefix", full.as_str())];
                        if let Some((key, id)) = &after {
                            q.extend([("key-marker", key.as_str()), ("upload-id-marker", id.as_str())]);
                        }
                        let resp = self.send("GET", "", &q, &[], &[])?;
                        resp.into_string().map_err(|e| Fail::Retry(e.to_string()))
                    })
                    .map_err(|e| e.1)?;
                for u in elements(&xml, "Upload") {
                    let parts = (element(u, "Key"), element(u, "UploadId"), element(u, "Initiated"));
                    if let (Some(key), Some(id), Some(at)) = parts {
                        // (some services take the prefix for a whole name)
                        if key.starts_with(&full) {
                            found.push((key, id, at));
                        }
                    }
                }
                let next = (element(&xml, "NextKeyMarker"), element(&xml, "NextUploadIdMarker"));
                let more = element(&xml, "IsTruncated").as_deref() == Some("true");
                after = match next {
                    (Some(key), id) if more => {
                        Some((key, id.unwrap_or_default())).filter(|n| after.as_ref() != Some(n))
                    }
                    _ => None,
                };
                if after.is_none() {
                    break;
                }
            }
        }
        let before = crate::util_fmt::date_string((crate::util::now_ms() - older.as_millis()) as i64);
        let mut n = 0;
        for (key, id, at) in found {
            // (both are ISO 8601 in UTC: the order of the text is the order of time)
            if at < before {
                self.retry("multipart_abort", &key, |_| {
                    match self.send("DELETE", &key, &[("uploadId", &id)], &[], &[]) {
                        Ok(_) | Err(Fail::Status(404, ..)) => Ok(()),
                        Err(e) => Err(e),
                    }
                })
                .map_err(|e| e.1)?;
                n += 1;
            }
        }
        Ok(n)
    }

    fn buffer_bytes(&self) -> usize {
        self.0.t.part
    }

    fn describe(&self) -> String {
        let t = &self.0.t;
        format!("s3:{}/{}/{}", t.origin, t.bucket, t.prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_that_are_being_replaced() {
        let dir = std::env::temp_dir().join(format!("s3keys-{}", crate::util::new_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let client = dir.file_name().unwrap().to_string_lossy().to_string();
        let file = |k: &str| dir.join(k).to_string_lossy().to_string();
        let prefix = env_prefix(&client);
        let env = |k: &str| k.strip_prefix(&prefix)?.strip_suffix("_FILE").map(file);
        let keys = || {
            let c = kept_conf(&client, &env).ok()?.creds?;
            Some((c.access, c.secret))
        };
        let write = |k: &str, v: &str| std::fs::write(file(k), v).unwrap();
        let pair = |a: &str, s: &str| Some((a.to_string(), s.to_string()));
        assert_eq!(keys(), None);
        write("SESSION_TOKEN", "t");
        write("ACCESS_KEY", "a1");
        write("SECRET_KEY", "s1");
        assert_eq!(keys(), pair("a1", "s1"));
        // one file is gone for a moment
        std::fs::remove_file(file("SECRET_KEY")).unwrap();
        read_again(&client);
        assert_eq!(keys(), pair("a1", "s1"));
        write("ACCESS_KEY", "a2");
        write("SECRET_KEY", "s2");
        assert_eq!(keys(), pair("a1", "s1"), "it is read once in a while");
        read_again(&client);
        assert_eq!(keys(), pair("a2", "s2"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_huge_object_has_larger_parts() {
        assert_eq!(part_of(MIN_PART, 100 << 20), MIN_PART as u64);
        let huge = 100u64 << 30;
        assert!(part_of(MIN_PART, huge) > MIN_PART as u64 && huge.div_ceil(part_of(MIN_PART, huge)) <= MAX_PARTS);
    }

    /// A listing of two pages is read to its end, and one whose service gives the same page again and again is an error.
    #[test]
    fn a_listing_that_does_not_go_on_ends() {
        use std::io::{BufRead, Write};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", l.local_addr().unwrap());
        rdb_common::thread::spawn(move || {
            for c in l.incoming() {
                let Ok(mut c) = c else { return };
                let mut lines = std::io::BufReader::new(c.try_clone().unwrap()).lines();
                let first = lines.next().unwrap().unwrap();
                lines.map_while(Result::ok).take_while(|l| !l.is_empty()).for_each(drop);
                let (again, second) = (first.contains("again"), first.contains("continuation-token=t1"));
                let key = format!("{}/{}", if again { "again" } else { "two" }, u8::from(second));
                let more = match again || !second {
                    true => "<IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken>",
                    false => "<IsTruncated>false</IsTruncated>",
                };
                let body = format!(
                    "<ListBucketResult><Contents><Key>{key}</Key><Size>3</Size></Contents>{more}</ListBucketResult>"
                );
                let n = body.len();
                let _ = write!(
                    c,
                    "HTTP/1.1 200 OK\r\nContent-Length: {n}\r\nConnection: close\r\n\r\n{body}"
                );
            }
        });
        let client = format!("listing{}", crate::util::uuid());
        let prefix = env_prefix(&client);
        // (kept from here on)
        let keys = |k: &str| match k.strip_prefix(&prefix)? {
            "ACCESS_KEY" | "SECRET_KEY" => Some("k".to_string()),
            _ => None,
        };
        kept_conf(&client, &keys).unwrap();
        let s = S3Store::new(Target {
            origin,
            region: "us-east-1".into(),
            bucket: "b".into(),
            prefix: String::new(),
            path_style: true,
            client,
            put_headers: vec![],
            part: MIN_PART,
            read_timeout: Duration::from_secs(5),
            retries: 0,
        });
        let found = s.list_entries("two/").unwrap();
        assert_eq!(found, [("two/0".to_string(), 3), ("two/1".to_string(), 3)]);
        let e = s.list_entries("again/").unwrap_err();
        assert!(e.reason.contains("without a new continuation token"), "{}", e.reason);
    }

    /// The examples of the Amazon S3 documentation ("Signature Calculations for the Authorization Header"), whose
    /// keys are published there as examples.
    #[test]
    fn signatures_match_the_published_examples() {
        let creds = Creds::new("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", None);
        let sign = |method: &str, path: &str, query: &str, extra: &[(&str, &str)], sha: &str| {
            let mut h: Vec<(String, String)> = vec![
                ("host".into(), "examplebucket.s3.amazonaws.com".into()),
                ("x-amz-content-sha256".into(), sha.into()),
                ("x-amz-date".into(), "20130524T000000Z".into()),
            ];
            h.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
            let a = authorization(&creds, "us-east-1", method, path, query, &h, sha, "20130524T000000Z");
            a.rsplit_once("Signature=").unwrap().1.to_string()
        };
        assert_eq!(
            sign("GET", "/test.txt", "", &[("range", "bytes=0-9")], EMPTY_SHA),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        assert_eq!(
            sign(
                "PUT",
                &format!("/{}", encode("test$file.text", true)),
                "",
                &[
                    ("date", "Fri, 24 May 2013 00:00:00 GMT"),
                    ("x-amz-storage-class", "REDUCED_REDUNDANCY")
                ],
                &hex(&Sha256::digest(b"Welcome to Amazon S3.")),
            ),
            "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
        );
        assert_eq!(
            sign("GET", "/", &canonical_query(&[("lifecycle", "")]), &[], EMPTY_SHA),
            "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"
        );
        assert_eq!(
            sign(
                "GET",
                "/",
                &canonical_query(&[("prefix", "J"), ("max-keys", "2")]),
                &[],
                EMPTY_SHA
            ),
            "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
        );
    }

    #[test]
    fn dates_keys_and_answers() {
        assert_eq!(amz_date(1_369_353_600_000), "20130524T000000Z");
        assert_eq!(encode("a b/c+d~", true), "a%20b/c%2Bd~");
        assert_eq!(encode("a/b", false), "a%2Fb");
        assert_eq!(decode("a%20b%2Fc+d%"), "a b/c d%");
        let xml = "<R><C><Key>a&amp;lt;</Key></C><C><Key>b</Key></C><X>";
        assert_eq!(elements(xml, "Key"), vec!["a&amp;lt;", "b"]);
        assert_eq!(element(xml, "Key").unwrap(), "a&lt;");
        assert_eq!(element(xml, "X"), None);
    }

    #[test]
    fn client_configuration_from_the_environment() {
        let dir = std::env::temp_dir().join(format!("s3conf-{}", crate::util::new_id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("sk"), "from-file\n").unwrap();
        let file = dir.join("sk").to_string_lossy().to_string();
        let vars: HashMap<&str, &str> = [
            ("RYNTAR_S3_CLIENT_MY_BACKUP_ACCESS_KEY", "ak"),
            ("RYNTAR_S3_CLIENT_MY_BACKUP_SECRET_KEY_FILE", file.as_str()),
            ("RYNTAR_S3_CLIENT_MY_BACKUP_ENDPOINT", "http://minio:9000"),
            ("RYNTAR_S3_CLIENT_MY_BACKUP_PATH_STYLE_ACCESS", "true"),
            ("RYNTAR_S3_CLIENT_MY_BACKUP_READ_TIMEOUT", "5s"),
            ("AWS_ACCESS_KEY_ID", "aws-ak"),
            ("AWS_SECRET_ACCESS_KEY", "aws-sk"),
            ("AWS_REGION", "eu-west-1"),
            ("RYNTAR_S3_CLIENT_HALF_ACCESS_KEY", "ak"),
        ]
        .into_iter()
        .collect();
        let env = |k: &str| vars.get(k).map(|v| v.to_string());
        let c = conf_from("my-backup", &env).unwrap();
        let k = c.creds.unwrap();
        assert_eq!((k.access.as_str(), k.secret.as_str()), ("ak", "from-file"));
        assert_eq!(c.endpoint.as_deref(), Some("http://minio:9000"));
        assert_eq!(
            (c.path_style, c.read_timeout, c.region),
            (Some(true), Some(Duration::from_secs(5)), None)
        );
        let c = conf_from("default", &env).unwrap();
        assert_eq!(c.creds.unwrap().access, "aws-ak");
        assert_eq!(c.region.as_deref(), Some("eu-west-1"));
        // the variables of the AWS tools are for the default client only
        assert!(conf_from("other", &env).unwrap().creds.is_none());
        assert!(conf_from("half", &env).is_err());
        let _ = std::fs::remove_dir_all(dir);
    }
}
