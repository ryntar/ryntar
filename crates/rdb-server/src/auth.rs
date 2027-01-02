//! Authentication and authorization.
//!
//! Two independent layers:
//!
//! * **Cluster transport.** Everything under `/_internal/` (Raft, cluster state, shard replication, shard-level
//!   search) is node-to-node traffic. It shares the HTTP port with the client API, so every such request must
//!   carry the cluster secret in [`CLUSTER_HEADER`]; without a configured secret the routes do not exist.
//!   Cluster mode refuses to start without a secret.
//! * **Clients.** Optional. When credentials are configured, every client request must authenticate with
//!   `Authorization: Basic base64(name:secret)` or `Authorization: ApiKey base64(name:secret)` — the two schemes
//!   Elasticsearch clients send — and the credential's role must cover the request.
//!
//! `/_health/live` and `/_health/ready` are always open: they carry no data and are what orchestrator probes hit. They
//! are answered before [`check`] (`embed::respond`), which knows no open path: a prefix would open `/_health/_bulk`.
//!
//! The secret travels in a header, exactly like Basic credentials: it authenticates peers, it does not protect
//! the wire. Confidentiality on an untrusted network is the job of the transport below (mesh mTLS, WireGuard).
use crate::http::{error_body, Request, Response};
use std::sync::atomic::{AtomicPtr, Ordering};
use std::sync::Arc;

pub const CLUSTER_HEADER: &str = "x-ryntar-cluster-auth";
/// Secrets shorter than this are refused at startup: the cluster secret guards cluster-state writes.
pub const MIN_CLUSTER_SECRET: usize = 16;

/// What a credential may do. Ordered: each role includes the ones before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    /// Nothing but to connect: for a credential with rights on some indices only ([`Credential::indices`]).
    None,
    /// What concerns the whole cluster and shows no documents: health, nodes, statistics, settings of the cluster.
    Monitor,
    /// Search, get, counts, `_cat`, monitoring.
    Read,
    /// `Read` + document writes: index, bulk, update, delete, by-query, refresh.
    Write,
    /// Everything: index and alias management, mappings, settings, snapshots, cluster APIs.
    Admin,
}

impl Role {
    fn parse(s: &str) -> Option<Role> {
        match s {
            "none" => Some(Role::None),
            "monitor" => Some(Role::Monitor),
            "read" => Some(Role::Read),
            "write" => Some(Role::Write),
            "admin" => Some(Role::Admin),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Role::None => "none",
            Role::Monitor => "monitor",
            Role::Read => "read",
            Role::Write => "write",
            Role::Admin => "admin",
        }
    }
}

/// A role on the indices, aliases and data streams whose names match one of the patterns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexRole {
    pub role: Role,
    /// names, with `*` for any characters and `?` for one
    pub patterns: Vec<String>,
    /// also on [`is_restricted`] names
    pub restricted: bool,
}

/// The names of the indices that a product keeps its own data in: a role made by a request reaches them only with
/// `allow_restricted_indices`, whatever its patterns match.
pub(crate) fn is_restricted(name: &str) -> bool {
    const BEGUN: [&str; 21] = [
        ".apm-agent-configuration",
        ".apm-custom-link",
        ".apm-source-map",
        ".async-search",
        ".enrich-",
        ".fleet-",
        ".geoip_databases",
        ".inference",
        ".secrets-inference",
        ".kibana",
        ".logstash",
        ".ml-",
        ".reporting-",
        ".security",
        ".snapshot-blob-cache",
        ".synonyms",
        ".tasks",
        ".transform-internal-",
        ".triggered_watches",
        ".watches",
        ".workflows",
    ];
    name.starts_with('.') && BEGUN.iter().any(|b| name.starts_with(b))
}

/// A client that may use the server, by `Authorization: Basic` or `ApiKey` with `base64(name:secret)`.
#[derive(Clone)]
pub struct Credential {
    pub name: String,
    pub secret: String,
    /// What it may do everywhere.
    pub role: Role,
    /// What more it may do on some indices; empty: `role` is all there is.
    pub indices: Vec<IndexRole>,
}

impl Credential {
    /// A credential with one role everywhere.
    pub fn new(name: impl Into<String>, secret: impl Into<String>, role: Role) -> Credential {
        Credential {
            name: name.into(),
            secret: secret.into(),
            role,
            indices: Vec::new(),
        }
    }

    /// A user with the roles [`Credential::roles_text`] gave, and nothing if they cannot be read.
    pub(crate) fn of_roles(name: &str, text: &str) -> Credential {
        let (role, indices) = parse_roles(text).unwrap_or((Role::None, Vec::new()));
        Credential {
            indices,
            ..Credential::new(name, "", role)
        }
    }

    /// Adds `role` on the indices, aliases and data streams that match `patterns`.
    pub fn on<S: Into<String>>(mut self, role: Role, patterns: impl IntoIterator<Item = S>) -> Credential {
        self.indices.push(IndexRole {
            role,
            patterns: patterns.into_iter().map(Into::into).collect(),
            restricted: true,
        });
        self
    }

    /// Whether what it may do depends on the index.
    pub(crate) fn limited(&self) -> bool {
        !self.indices.is_empty() || self.role < Role::Read
    }

    /// What it may do on an index, alias or data stream, by the patterns.
    pub(crate) fn role_on(&self, name: &str) -> Role {
        let own = is_restricted(name);
        self.indices
            .iter()
            .filter(|i| i.restricted || !own)
            .filter(|i| i.patterns.iter().any(|p| crate::util::wildcard(p, name)))
            .map(|i| i.role)
            .fold(self.role, Role::max)
    }

    /// Whether it has `need` on whatever the name or the pattern `expr` stands for, now and later.
    fn role_on_all(&self, need: Role, expr: &str) -> bool {
        // (a pattern may meet the indices that are kept apart)
        let own = is_restricted(expr) || expr.contains(['*', '?']) && expr.starts_with(['*', '?', '.']);
        let of = |i: &&IndexRole| i.role >= need && (i.restricted || !own);
        let mut patterns = self.indices.iter().filter(of).flat_map(|i| &i.patterns);
        self.role >= need || patterns.any(|p| crate::rights::covers(p, expr))
    }

    /// Whether it has `need` on some index.
    pub(crate) fn grants(&self, need: Role) -> bool {
        self.role >= need || self.indices.iter().any(|i| i.role >= need)
    }

    /// The roles as the auth file writes them.
    pub(crate) fn roles_text(&self) -> String {
        let mut out = Vec::new();
        if self.role > Role::None || self.indices.is_empty() {
            out.push(self.role.name().to_string());
        }
        out.extend(
            self.indices
                .iter()
                .map(|i| format!("{}={}", i.role.name(), i.patterns.join(","))),
        );
        out.join(";")
    }
}

/// Who a request comes from: a user, or a user by one of its API keys.
pub(crate) struct Caller {
    /// The name of the user; of a key, that of the user who made it.
    pub(crate) name: String,
    /// What it may do everywhere.
    pub(crate) role: Role,
    rights: Credential,
    pub(crate) key: Option<ByKey>,
    /// A service account, and no user of that name.
    pub(crate) service: Option<ByToken>,
    /// Its roles, as an error names them.
    roles: String,
    /// What scrolls, points in time and the results of asynchronous searches belong to.
    owner: Arc<str>,
}

/// The API key a request came with.
pub(crate) struct ByKey {
    pub(crate) id: String,
    pub(crate) name: String,
    /// The rights of the user who made it, beyond which the key gives none; `None`: they are all it has.
    limit: Option<Credential>,
}

/// The token of a service account a request came with.
pub(crate) struct ByToken {
    /// Its name; empty: the account goes on with work it began, without a request.
    pub(crate) token: String,
}

impl Caller {
    pub(crate) fn user(rights: Credential) -> Caller {
        Caller {
            name: rights.name.clone(),
            role: rights.role,
            roles: format!("[{}]", rights.roles_text()),
            owner: rights.name.as_str().into(),
            rights,
            key: None,
            service: None,
        }
    }

    /// The service account `rights` is named after, by its token.
    pub(crate) fn service(rights: Credential, token: &str) -> Caller {
        Caller {
            // (neither a user of that name nor one of its keys: see `with_key`)
            owner: format!("{}\n/service", rights.name).into(),
            service: Some(ByToken { token: token.into() }),
            ..Caller::user(rights)
        }
    }

    /// The caller with the key `id`: what both `rights` and `limit` allow.
    pub(crate) fn with_key(id: &str, name: &str, rights: Credential, limit: Option<Credential>) -> Caller {
        Caller {
            name: rights.name.clone(),
            role: limit.as_ref().map_or(rights.role, |l| l.role.min(rights.role)),
            roles: String::new(),
            // (no user has a line break in the name: a key is not taken for a user, nor for another key)
            owner: format!("{}\n{id}", rights.name).into(),
            rights,
            key: Some(ByKey {
                id: id.to_string(),
                name: name.to_string(),
                limit,
            }),
            service: None,
        }
    }

    pub(crate) fn with_roles(self, roles: String) -> Caller {
        Caller { roles, ..self }
    }

    fn limit(&self) -> Option<&Credential> {
        self.key.as_ref()?.limit.as_ref()
    }

    /// Whether what it may do depends on the index.
    pub(crate) fn limited(&self) -> bool {
        self.rights.limited() || self.limit().is_some_and(Credential::limited)
    }

    /// What it may do on an index, alias or data stream, by the patterns.
    pub(crate) fn role_on(&self, name: &str) -> Role {
        let own = self.rights.role_on(name);
        self.limit().map_or(own, |l| own.min(l.role_on(name)))
    }

    /// Whether it has `need` on whatever the name or the pattern `expr` stands for, now and later.
    pub(crate) fn role_on_all(&self, need: Role, expr: &str) -> bool {
        self.rights.role_on_all(need, expr) && self.limit().is_none_or(|l| l.role_on_all(need, expr))
    }

    /// Whether it may have `need` on some index (a key: each of the two sides gives it somewhere).
    pub(crate) fn grants(&self, need: Role) -> bool {
        self.rights.grants(need) && self.limit().is_none_or(|l| l.grants(need))
    }

    pub(crate) fn owner(&self) -> &Arc<str> {
        &self.owner
    }

    /// Who is refused, as Elasticsearch names it.
    pub(crate) fn described(&self) -> String {
        match &self.key {
            None if self.service.is_some() => format!("service account [{}]", self.name),
            None => format!("user [{}] with effective roles {}", self.name, self.roles),
            Some(k) => format!("API key id [{}] of user [{}]", k.id, self.name),
        }
    }
}

/// Where the users and the API keys are that the auth file does not have.
pub(crate) trait Accounts {
    fn user(&self, name: &[u8], secret: &[u8]) -> Option<Arc<Caller>>;
    /// The error: why the key is not taken.
    fn key(&self, id: &str, secret: &[u8]) -> Result<Arc<Caller>, String>;
    /// The service account (`namespace/service`) whose token `token` has this secret.
    fn service(&self, account: &str, token: &str, secret: &[u8]) -> Option<Arc<Caller>>;
}

/// The role field of the auth file: `role`, or parts separated by `;`, each a role that holds everywhere or
/// `role=pattern,pattern`.
fn parse_roles(text: &str) -> Result<(Role, Vec<IndexRole>), String> {
    const KNOWN: &str = "role must be none, monitor, read, write or admin";
    let mut everywhere = None;
    let mut indices = Vec::new();
    for part in text.split(';').map(str::trim) {
        let Some((role, patterns)) = part.split_once('=') else {
            let role = Role::parse(part).ok_or(KNOWN)?;
            if everywhere.replace(role).is_some() {
                return Err("more than one role without index patterns".into());
            }
            continue;
        };
        let role = Role::parse(role.trim()).ok_or(KNOWN)?;
        if role < Role::Read {
            return Err("only read, write and admin can be given on indices".into());
        }
        let patterns: Vec<String> = patterns.split(',').map(|p| p.trim().to_string()).collect();
        // (a name like `-x` or `_x` is no index; taking it as one would hide a mistake)
        if let Some(p) = patterns.iter().find(|p| {
            p.is_empty() || p.starts_with(['-', '_', '+']) || p.contains([' ', '/', '\\', '"', '<', '>', '|'])
        }) {
            return Err(format!("[{p}] is not an index pattern"));
        }
        indices.push(IndexRole {
            role,
            patterns,
            restricted: true,
        });
    }
    Ok((everywhere.unwrap_or(Role::None), indices))
}

/// (The secret stays out of debug output.)
impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credential")
            .field("name", &self.name)
            .field("role", &self.role)
            .field("indices", &self.indices)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
pub struct Auth {
    pub cluster_secret: Option<String>,
    /// (what requests hold of them: see [`Auth::new`])
    credentials: Vec<(Credential, Arc<Caller>)>,
}

impl Auth {
    pub fn new(cluster_secret: Option<String>, credentials: Vec<Credential>) -> Auth {
        let caller = |c: Credential| (c.clone(), Arc::new(Caller::user(c)));
        Auth {
            cluster_secret,
            credentials: credentials.into_iter().map(caller).collect(),
        }
    }
}

static AUTH: AtomicPtr<Auth> = AtomicPtr::new(std::ptr::null_mut());

/// Installs the process-wide configuration. Called at the start of a server, before its listener is opened. The
/// configuration is never freed: requests hold references to it without counting them, and a process starts a
/// server once, or a few times (an embedding program that restarts it).
pub fn init(auth: Auth) {
    AUTH.store(Box::into_raw(Box::new(auth)), Ordering::Release);
}

fn get() -> &'static Auth {
    static NONE: Auth = Auth {
        cluster_secret: None,
        credentials: Vec::new(),
    };
    // SAFETY: null, or a pointer from `Box::into_raw` in `init` that is never freed nor written through
    unsafe { AUTH.load(Ordering::Acquire).as_ref() }.unwrap_or(&NONE)
}

pub fn clients_enabled() -> bool {
    !get().credentials.is_empty()
}

/// Parses a credentials file: one `name:role:secret` per line (`role`: see [`parse_roles`]), `#` comments.
/// The secret is everything after the second colon, so it may itself contain colons. Blanks around a name or at the end of a
/// secret are refused: they are not seen, and nobody could sign in.
pub fn parse_credentials(text: &str) -> Result<Vec<Credential>, String> {
    let mut out: Vec<Credential> = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim_start();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut it = line.splitn(3, ':');
        let (Some(name), Some(role), Some(secret)) = (it.next(), it.next(), it.next()) else {
            return Err(format!("line {}: expected name:role:secret", i + 1));
        };
        let (role, indices) = parse_roles(role).map_err(|e| format!("line {}: {e}", i + 1))?;
        if name.is_empty() || secret.is_empty() {
            return Err(format!("line {}: empty name or secret", i + 1));
        }
        if name.trim() != name {
            return Err(format!("line {}: a blank beside the name [{name}]", i + 1));
        }
        if secret.trim_end() != secret {
            return Err(format!("line {}: a blank at the end of the secret of [{name}]", i + 1));
        }
        if out.iter().any(|c| c.name == name) {
            return Err(format!("line {}: duplicate name [{name}]", i + 1));
        }
        out.push(Credential {
            name: name.to_string(),
            secret: secret.to_string(),
            role,
            indices,
        });
    }
    Ok(out)
}

/// Comparison whose duration does not depend on where the inputs differ.
pub(crate) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The cluster secret, when there is one.
pub(crate) fn cluster_secret() -> Option<String> {
    get().cluster_secret.clone()
}

pub(crate) fn is_cluster_secret(got: &str) -> bool {
    let want = &get().cluster_secret;
    want.as_ref().is_some_and(|w| ct_eq(w.as_bytes(), got.as_bytes()))
}

/// Adds the cluster secret to an outgoing node-to-node request.
pub fn sign(r: ureq::Request) -> ureq::Request {
    match &get().cluster_secret {
        Some(s) => r.set(CLUSTER_HEADER, s),
        None => r,
    }
}

/// A mark that `data` was issued by this cluster to the client `name`.
pub(crate) fn seal(name: &str, data: &str) -> String {
    // (a node of its own needs to know only what it issued itself since it started)
    static OWN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let key = match get().cluster_secret.as_deref() {
        Some(k) => k,
        None => OWN.get_or_init(crate::rights::random),
    };
    crate::s3::hex(&crate::s3::hmac(
        key.as_bytes(),
        format!("context\0{name}\0{data}").as_bytes(),
    ))
}

/// Whether `mark` is the [`seal`] of `data` for `name`.
pub(crate) fn sealed(name: &str, data: &str, mark: &str) -> bool {
    ct_eq(seal(name, data).as_bytes(), mark.as_bytes())
}

pub(crate) fn base64_encode(b: &[u8]) -> String {
    const CHARS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for c in b.chunks(3) {
        let n = c.iter().fold(0u32, |n, x| (n << 8) | *x as u32) << (8 * (3 - c.len()));
        for i in 0..4 {
            out.push(match i <= c.len() {
                true => CHARS[(n >> (18 - 6 * i) & 63) as usize] as char,
                false => '=',
            });
        }
    }
    out
}

pub(crate) fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let s = s.trim_end_matches('=');
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0u32);
    for c in s.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        acc = (acc << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

/// The role a client request needs. Unknown write-method endpoints fall to `Admin`: a new management API
/// must be opened to lower roles deliberately, not by omission.
pub fn required_role(method: &str, parts: &[&str]) -> Role {
    // The endpoint is the first `_`-prefixed segment (index names cannot start with `_`; `_all` is an
    // index expression). Later segments are user-chosen ids and names, so they never decide the role.
    let Some(endpoint) = parts.iter().copied().find(|p| p.starts_with('_') && *p != "_all") else {
        return if matches!(method, "GET" | "HEAD") {
            Role::Read
        } else {
            Role::Admin
        };
    };
    // The router reads `/<x>/_<endpoint>` with `<x>` in the index position even when `<x>` itself starts with
    // `_` (`POST /_search/_bulk` is a bulk into "index" `_search`). Such a path needs the stronger of both
    // readings, so a read endpoint name in front cannot carry a write through.
    if let [first, second, ..] = parts {
        if first.starts_with('_') && *first != "_all" && second.starts_with('_') && *second != "_all" {
            let as_index = required_role(method, &parts[1..]);
            let as_endpoint = required_role_of(method, parts, first);
            return as_index.max(as_endpoint);
        }
    }
    required_role_of(method, parts, endpoint)
}

fn required_role_of(method: &str, parts: &[&str], endpoint: &str) -> Role {
    if endpoint == "_security" {
        // who one is and what one may do is open to everyone, all else, reading included, to administrators
        // (these methods only: another one of the same path would be a user of that name)
        return match (method, parts) {
            ("GET" | "HEAD", ["_security", "_authenticate"])
            | ("GET" | "POST", ["_security", "user", "_has_privileges"])
            | ("GET", ["_security", "user", "_privileges"])
            | ("PUT" | "POST", ["_security", "user", "_password"]) => Role::None,
            // (what of the keys one may see and change is decided by the privileges: `apikeys`)
            _ if crate::apikeys::is_path(parts) => Role::None,
            _ => Role::Admin,
        };
    }
    const READ_POST: &[&str] = &[
        "_search",
        "_async_search",
        "_msearch",
        "_count",
        "_mget",
        "_pit",
        "_analyze",
        "_field_caps",
        "_validate",
        "_explain",
        "_termvectors",
        "_mtermvectors",
        "_rank_eval",
        "_mvt",
        "_terms_enum",
        "_search_shards",
        "_query",
        "_sql",
        "_eql",
        "_render",
    ];
    const WRITE: &[&str] = &[
        "_bulk",
        "_doc",
        "_create",
        "_update",
        "_delete_by_query",
        "_update_by_query",
        "_reindex",
        "_refresh",
        "_flush",
    ];
    // (runs a pipeline the request brings along, whatever the method)
    if endpoint == "_ingest" && parts.last() == Some(&"_simulate") {
        return Role::Admin;
    }
    // (the same: a script)
    if parts == ["_scripts", "painless", "_execute"] {
        return Role::Admin;
    }
    // (the work of somebody else)
    if parts.last() == Some(&"_rethrottle") || matches!(parts, ["_reindex", _, "_cancel"]) {
        return Role::Admin;
    }
    // (the same: the pipeline of its destination)
    if endpoint == "_transform" && parts.last() == Some(&"_preview") {
        return Role::Admin;
    }
    if matches!(method, "GET" | "HEAD") {
        // refresh and flush change what searches see and what is on disk, so they are writes on every method
        return if matches!(endpoint, "_reload_search_analyzers" | "_cache") {
            Role::Admin
        } else if matches!(endpoint, "_refresh" | "_flush") {
            Role::Write
        } else {
            Role::Read
        };
    }
    if method == "DELETE" {
        // DELETE closes a scroll or a point in time; deleting a document is a write
        return match endpoint {
            "_search" if parts.len() <= 3 && parts[0] == "_search" && parts.get(1) == Some(&"scroll") => Role::Read,
            "_pit" if parts.len() == 1 => Role::Read,
            "_async_search" if parts.len() == 2 => Role::Read,
            "_query" if parts.len() == 3 && parts[1] == "async" => Role::Read,
            "_eql" if parts.len() == 3 && parts[1] == "search" => Role::Read,
            "_sql" if parts.len() == 4 && parts[1] == "async" && parts[2] == "delete" => Role::Read,
            "_doc" => Role::Write,
            _ => Role::Admin,
        };
    }
    // POST bodies for reads
    if endpoint == "_application" && parts.len() == 4 && matches!(parts[3], "_search" | "_render_query") {
        return Role::Read;
    }
    if let ["_cluster", "allocation", "explain"] | [_, "_lifecycle", "explain"] = parts {
        return Role::Read;
    }
    // (what a view says is for all who read it)
    if parts.starts_with(&["_query", "view"]) {
        return Role::Admin;
    }
    if READ_POST.contains(&endpoint) {
        return Role::Read;
    }
    if WRITE.contains(&endpoint) {
        return Role::Write;
    }
    Role::Admin
}

fn security_error(status: u16, reason: &str) -> Response {
    Response::json(status, error_body(status, "security_exception", reason))
}

/// What makes a browser ask for a name and a password.
pub(crate) fn ask_for_password() -> (String, String) {
    (
        "WWW-Authenticate".into(),
        "Basic realm=\"security\", charset=\"UTF-8\"".into(),
    )
}

fn unauthorized(reason: &str, why: Option<&str>) -> Response {
    let e = refused_credentials(reason, why);
    let mut r = Response::json(401, crate::util_fmt::to_vec(&e.to_json()));
    r.headers.push(ask_for_password());
    r.headers.push(("WWW-Authenticate".into(), "ApiKey".into()));
    r
}

/// The user a request with basic authentication names.
fn basic_name(req: &Request) -> Option<String> {
    let (scheme, value) = req.header("authorization")?.split_once(' ')?;
    let decoded = base64_decode(value.trim()).filter(|_| scheme.eq_ignore_ascii_case("basic"))?;
    let name = decoded.split(|c| *c == b':').next()?;
    Some(String::from_utf8_lossy(name).into_owned())
}

/// The user of the auth file with this name and secret.
fn client_of_file(name: &[u8], secret: &[u8]) -> Option<Arc<Caller>> {
    // every candidate is compared, so timing does not reveal which names exist
    let mut found = None;
    for (c, caller) in &get().credentials {
        if ct_eq(c.name.as_bytes(), name) & ct_eq(c.secret.as_bytes(), secret) {
            found = Some(caller);
        }
    }
    found.cloned()
}

/// The user of the auth file with this name.
pub(crate) fn of_file(name: &str) -> Option<&'static Credential> {
    get().credentials.iter().map(|(c, _)| c).find(|c| c.name == name)
}

/// Who has this name and password, in the auth file or among `accounts`.
pub(crate) fn signed_in(name: &[u8], secret: &[u8], accounts: &dyn Accounts) -> Option<Arc<Caller>> {
    let native = || {
        let taken = std::str::from_utf8(name).is_ok_and(in_file);
        // (a name of the file is refused in the time any other takes: a name nobody has derives a key as well)
        accounts.user(if taken { b"" } else { name }, secret).filter(|_| !taken)
    };
    client_of_file(name, secret).or_else(native)
}

/// The error for a name and a password that nobody has.
pub(crate) fn unauthenticated(reason: &str) -> crate::error::EsError {
    refused_credentials(reason, None)
}

/// [`unauthenticated`], with why the credentials were not taken.
pub(crate) fn refused_credentials(reason: &str, why: Option<&str>) -> crate::error::EsError {
    let mut e = crate::error::EsError::new(401, "security_exception", reason);
    e.extra = why
        .map(|w| ("additional_unsuccessful_credentials".into(), w.into()))
        .into_iter()
        .collect();
    e.extra.push((
        "header".into(),
        serde_json::json!({"WWW-Authenticate": ["Basic realm=\"security\", charset=\"UTF-8\"", "ApiKey"]}),
    ));
    e
}

fn client_credential(req: &Request) -> Option<Arc<Caller>> {
    let h = req.header("authorization")?;
    let (scheme, value) = h.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") && !scheme.eq_ignore_ascii_case("apikey") {
        return None;
    }
    let decoded = base64_decode(value.trim())?;
    let split = decoded.iter().position(|&c| c == b':')?;
    client_of_file(&decoded[..split], &decoded[split + 1..])
}

/// The role of a user and its password, for clients of the kv module (constant-time over all users).
pub fn verify(name: &str, secret: &str) -> Option<Role> {
    let mut found = None;
    for (c, _) in &get().credentials {
        if ct_eq(c.name.as_bytes(), name.as_bytes()) & ct_eq(c.secret.as_bytes(), secret.as_bytes()) {
            found = Some(c.role);
        }
    }
    found
}

/// Whether the auth file has a user with this name.
pub(crate) fn in_file(name: &str) -> bool {
    get().credentials.iter().any(|(c, _)| c.name == name)
}

/// The name and the password of basic authentication.
fn basic(req: &Request) -> Option<(Vec<u8>, Vec<u8>)> {
    let (scheme, value) = req.header("authorization")?.split_once(' ')?;
    let mut name = base64_decode(value.trim()).filter(|_| scheme.eq_ignore_ascii_case("basic"))?;
    let at = name.iter().position(|c| *c == b':')?;
    let secret = name.split_off(at + 1);
    name.truncate(at);
    Some((name, secret))
}

/// The name and the password of a request that only the users made in the cluster can answer for.
pub(crate) fn password_of_cluster(req: &Request) -> Option<(Vec<u8>, Vec<u8>)> {
    if req.header("authorization").is_none() || !clients_enabled() || client_credential(req).is_some() {
        return None;
    }
    basic(req)
}

/// The id and the secret of an API key: `base64(id:secret)`. `None`: it is not one.
pub(crate) fn api_key(text: &str) -> Option<(String, Vec<u8>)> {
    let mut id = base64_decode(text.trim())?;
    let at = id.iter().position(|c| *c == b':')?;
    let secret = id.split_off(at + 1);
    id.truncate(at);
    Some((String::from_utf8(id).ok()?, secret))
}

/// Why credentials are not taken.
enum Refused {
    /// they are none, or of a scheme that is not known
    Unknown,
    /// told beside the general reason
    Why(String),
    /// the reason itself
    Reason(String),
}

/// Who asks with `Authorization: ApiKey`, `Bearer` or a scheme that is not known.
fn by_key(req: &Request, accounts: &dyn Accounts) -> Result<Arc<Caller>, Refused> {
    let (scheme, value) = req
        .header("authorization")
        .and_then(|h| h.split_once(' '))
        .ok_or(Refused::Unknown)?;
    if scheme.eq_ignore_ascii_case("bearer") {
        // (the only tokens there are)
        let Some((account, token, secret)) = crate::service::parse(value) else {
            return Err(Refused::Why("oauth2 token: invalid token".into()));
        };
        return accounts.service(&account, &token, &secret).ok_or_else(|| {
            Refused::Reason(format!(
                "failed to authenticate service account [{account}] with token name [{token}]"
            ))
        });
    }
    if !scheme.eq_ignore_ascii_case("apikey") {
        return Err(Refused::Unknown);
    }
    let of = |why: String| Refused::Why(format!("API key: {why}"));
    let (id, secret) = api_key(value).ok_or_else(|| of("invalid ApiKey value".into()))?;
    accounts.key(&id, &secret).map_err(of)
}

/// Decides whether the request may proceed: who it comes from (`None`: client authentication is off, or
/// a node-to-node request), or the rejection to send. `need` is the role the request needs when that is not
/// decided by its path (a route of the embedding program).
pub(crate) fn check(
    req: &Request,
    need: Option<Role>,
    accounts: &dyn Accounts,
) -> Result<Option<Arc<Caller>>, Response> {
    let path = req.path.trim_start_matches('/');
    let first = path.split('/').next().unwrap_or("");
    if first == "_internal" {
        let ok = req.header(CLUSTER_HEADER).is_some_and(is_cluster_secret);
        return if ok { Ok(None) } else { Err(transport_denied()) };
    }
    if !clients_enabled() {
        return Ok(None);
    }
    let native = || {
        let (name, secret) = basic(req)?;
        signed_in(&name, &secret, accounts)
    };
    let cred = match client_credential(req).or_else(native) {
        Some(c) => c,
        None => by_key(req, accounts).map_err(|refused| {
            let why = match refused {
                Refused::Reason(r) => return unauthorized(&r, None),
                Refused::Why(w) => Some(w),
                Refused::Unknown => None,
            };
            let reason = if let Some(name) = basic_name(req) {
                format!("unable to authenticate user [{name}] for REST request [{}]", req.path)
            } else if why.is_some() {
                "unable to authenticate with provided credentials and anonymous access is not allowed for this request"
                    .to_string()
            } else if req.header("authorization").is_some() {
                "unable to authenticate: invalid credentials".to_string()
            } else {
                format!("missing authentication credentials for REST request [{}]", req.path)
            };
            unauthorized(&reason, why.as_deref())
        })?,
    };
    // what a credential with roles on indices may do is decided where the names are known (`scope::gate`)
    let by_index = need.is_none() && cred.limited() && first != "_prometheus";
    let need = need.unwrap_or_else(|| match first {
        // (names of indices and their sizes, no documents)
        "_prometheus" if path == "_prometheus/metrics" => Role::Monitor,
        _ => {
            let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
            required_role(&req.method, &parts)
        }
    });
    if cred.role < need && !by_index {
        return Err(role_denied(req, &cred.name, need));
    }
    Ok(Some(cred))
}

fn transport_denied() -> Response {
    security_error(
        403,
        "cluster transport endpoints require the cluster secret and are not part of the client API",
    )
}

fn role_denied(req: &Request, name: &str, need: Role) -> Response {
    security_error(
        403,
        &format!(
            "action [{} {}] is unauthorized for [{name}]: it requires the [{}] role",
            req.method,
            req.path,
            need.name()
        ),
    )
}

/// [`check`] for a request made inside the process on behalf of `name` with the role `role`: the same roles, and
/// node-to-node endpoints are refused always. `by_index`: the rest is decided by `scope::gate`. `None`: it may proceed.
pub fn check_internal(req: &Request, name: &str, role: Role, by_index: bool) -> Option<Response> {
    let parts: Vec<&str> = req.path.split('/').filter(|s| !s.is_empty()).collect();
    if parts.first() == Some(&"_internal") {
        return Some(transport_denied());
    }
    let need = required_role(&req.method, &parts);
    (role < need && !by_index).then(|| role_denied(req, name, need))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roles_by_endpoint() {
        assert_eq!(required_role("GET", &["i", "_search"]), Role::Read);
        for m in ["GET", "POST"] {
            assert_eq!(required_role(m, &["_scripts", "painless", "_execute"]), Role::Admin);
            assert_eq!(required_role(m, &["_transform", "_preview"]), Role::Admin);
            assert_eq!(required_role(m, &["_transform", "t", "_preview"]), Role::Admin);
        }
        let kv = crate::kvglue::required_role;
        assert_eq!(kv("POST", &["_kv", "_command"]), Role::Read);
        assert_eq!(kv("PUT", &["_kv", "_index", "i"]), Role::Admin);
        assert_eq!(kv("POST", &["_queue", "_command"]), Role::Write);
        assert_eq!(kv("POST", &["_queue", "_command", "_pop"]), Role::Write);
        assert_eq!(required_role("POST", &["i", "_search"]), Role::Read);
        assert_eq!(required_role("POST", &["_search", "scroll"]), Role::Read);
        assert_eq!(required_role("DELETE", &["_search", "scroll"]), Role::Read);
        assert_eq!(required_role("DELETE", &["_pit"]), Role::Read);
        assert_eq!(required_role("POST", &["i", "_validate", "query"]), Role::Read);
        assert_eq!(required_role("POST", &["_bulk"]), Role::Write);
        assert_eq!(required_role("PUT", &["i", "_doc", "1"]), Role::Write);
        assert_eq!(required_role("DELETE", &["i", "_doc", "1"]), Role::Write);
        assert_eq!(required_role("POST", &["i", "_delete_by_query"]), Role::Write);
        assert_eq!(required_role("PUT", &["i"]), Role::Admin);
        assert_eq!(required_role("DELETE", &["i"]), Role::Admin);
        assert_eq!(required_role("DELETE", &["_all"]), Role::Admin);
        assert_eq!(required_role("PUT", &["i", "_mapping"]), Role::Admin);
        assert_eq!(required_role("PUT", &["_snapshot", "r"]), Role::Admin);
        assert_eq!(required_role("POST", &["_aliases"]), Role::Admin);
        assert_eq!(required_role("POST", &["i", "_some_future_api"]), Role::Admin);
        assert_eq!(required_role("DELETE", &["_search", "scroll", "abc"]), Role::Read);
        assert_eq!(required_role("POST", &["_query"]), Role::Read);
        // user-chosen ids and names never pick the role
        assert_eq!(required_role("PUT", &["i", "_doc", "_search"]), Role::Write);
        assert_eq!(required_role("DELETE", &["i", "_doc", "_count"]), Role::Write);
        assert_eq!(required_role("PUT", &["_ingest", "pipeline", "_search"]), Role::Admin);
        assert_eq!(required_role("PUT", &["_scripts", "_count"]), Role::Admin);
        assert_eq!(required_role("DELETE", &["_index_template", "_search"]), Role::Admin);
        assert_eq!(required_role("PUT", &["i", "_alias", "_search"]), Role::Admin);
        assert_eq!(required_role("DELETE", &["i", "_search"]), Role::Admin);
        // a read endpoint name in the index position does not carry a write through
        assert_eq!(required_role("POST", &["_search", "_bulk"]), Role::Write);
        assert_eq!(required_role("PUT", &["_count", "_doc", "1"]), Role::Write);
        assert_eq!(required_role("POST", &["_query", "_delete_by_query"]), Role::Write);
        // refresh and flush are writes on GET too
        assert_eq!(required_role("GET", &["_refresh"]), Role::Write);
        assert_eq!(required_role("GET", &["i", "_flush"]), Role::Write);
        assert_eq!(required_role("GET", &["i"]), Role::Read);
    }

    #[test]
    fn credentials_file() {
        let c = parse_credentials("# users\napp:write:s3:cr:et\n\nops:admin:x\n").unwrap();
        assert_eq!(c.len(), 2);
        assert_eq!(
            (c[0].name.as_str(), c[0].secret.as_str(), c[0].role),
            ("app", "s3:cr:et", Role::Write)
        );
        assert!(parse_credentials("a:root:x").is_err());
        assert!(!c[0].limited() && !c[1].limited());
        let c = parse_credentials(
            "a:read=logs-*,metrics;write=orders-?:s;e=c:ret\nb:monitor;admin=b*:x\nc:read;write=c:x\nd:monitor:x\ne:none:x",
        )
        .unwrap();
        assert_eq!(c[0].secret, "s;e=c:ret");
        assert_eq!(
            ["logs-1", "metrics", "metrics2", "orders-1", "orders-12"].map(|n| c[0].role_on(n)),
            [Role::Read, Role::Read, Role::None, Role::Write, Role::None]
        );
        assert_eq!((c[1].role, c[1].role_on("bx")), (Role::Monitor, Role::Admin));
        assert_eq!((c[2].role_on("c"), c[2].role_on("d")), (Role::Write, Role::Read));
        assert!(c.iter().all(Credential::limited));
        assert_eq!(c[0].roles_text(), "read=logs-*,metrics;write=orders-?");
        assert_eq!(c[2].roles_text(), "read;write=c");
        for bad in [
            "a::x",
            "a:read;write:x",
            "a:monitor=x:y",
            "a:read=:x",
            "a:read=a,,b:x",
            "a:read=-a:x",
            "a:root=a:x",
            "a:read=a b:x",
            "a:read=a;:x",
            // (blanks nobody sees, with which nobody could sign in)
            "a :read:x",
            "a:read:x ",
        ] {
            assert!(parse_credentials(bad).is_err(), "{bad}");
        }
        assert!(parse_credentials("a:read").is_err());
        assert!(parse_credentials("a:read:x\na:write:y").is_err());
    }

    #[test]
    fn base64_and_compare() {
        assert_eq!(base64_decode("ZWxhc3RpYzpjaGFuZ2VtZQ==").unwrap(), b"elastic:changeme");
        assert_eq!(base64_decode("YQ").unwrap(), b"a");
        assert!(base64_decode("a b").is_none());
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"abcd"));
    }
}
