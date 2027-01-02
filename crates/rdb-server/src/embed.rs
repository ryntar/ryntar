//! A server inside a process: start, the handling of a request from authentication to the slow log, shutdown.
use crate::auth::{self, Caller, Credential, Role};
use crate::routes::{self, Database, Found, Request, Response, Route, Routes};
use crate::settings::{check_cluster_secret, hostname, Config, Error, Memory};
use crate::{
    api, asyncs, cluster, http, ilmrun, index, memgov, merge_policy, objstore, obs, s3, search, snaprestore, snapshot,
    tasks, tls, util, vectors, ES_VERSION,
};
use rdb_common::log::{Level, Module};
use rdb_common::sync::{Arc, Condvar, Mutex};
use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Whether a server runs in this process. Caches (`index::STRUCTS`, `search::REQ_CACHE`, the open segments), the
/// credentials, the repository policy, the tasks and several limits are statics shared by all code of the process,
/// keyed by names that are unique within one data directory only.
#[derive(Clone, Copy, PartialEq)]
enum Slot {
    Free,
    Running,
    /// A server has run that left threads or data behind: a cluster node, or one that did not shut down cleanly.
    Spent,
}

static SLOT: Mutex<Slot> = Mutex::new(Slot::Free);

fn slot() -> rdb_common::sync::MutexGuard<'static, Slot> {
    SLOT.lock().unwrap_or_else(|p| p.into_inner())
}

/// What the handling of requests needs; shared by the connections and the [`Database`] handles.
pub(crate) struct Core {
    api: Arc<api::Server>,
    routes: Routes,
    /// requests being executed through [`Database`] handles
    calls: AtomicUsize,
    /// such requests are refused: the server has shut down
    closed: AtomicBool,
    /// the MCP endpoint `/_mcp` (`mcp.rs`); None: off
    pub(crate) mcp: Option<crate::settings::McpConfig>,
    /// see [`Config::allowed_origins`]
    origins: Vec<String>,
    /// only programs of this machine reach the HTTP listener
    loopback: bool,
    /// the kv module is on; its keys are loaded after the first requests are answered
    with_kv: bool,
}

/// Whether the page of a browser may send this request. A page of any site can send a POST to a server in the reach
/// of its reader (without being able to read the answer), and with the name of its own site pointed at the server's
/// address it is even taken for a page of the server. The Elasticsearch API is safe by its content type; `/_mcp`, `/_kv`
/// and `/_queue` take any body.
fn origin_allowed(req: &http::Request, allowed: &[String], users: bool, loopback: bool) -> bool {
    let origin = req.header("origin");
    if origin.is_some_and(|o| allowed.iter().any(|a| a.eq_ignore_ascii_case(o))) {
        return true;
    }
    let Some(host) = req.header("host") else {
        return origin.is_none();
    };
    let port = |h: &str| {
        h.rsplit_once(':')
            .is_some_and(|(_, p)| p.bytes().all(|b| b.is_ascii_digit()))
    };
    let name = match host.rsplit_once(':') {
        Some((n, _)) if port(host) => n,
        _ => host,
    };
    let own =
        name.eq_ignore_ascii_case("localhost") || name.trim_matches(['[', ']']).parse::<std::net::IpAddr>().is_ok();
    let Some(origin) = origin else {
        // (not a browser, or a GET of a page of the server: of one whose name was pointed at this machine too, which
        // could read the answer. Who listens on this machine only is called by a name of it)
        let named = || {
            allowed
                .iter()
                .any(|a| a.split_once("://").is_some_and(|(_, s)| s.eq_ignore_ascii_case(host)))
        };
        return own || users || !loopback || named();
    };
    let Some((_, site)) = origin.split_once("://") else {
        return false;
    };
    // (with users a page of another site has no password to send)
    site.eq_ignore_ascii_case(host) && (own || users)
}

impl Core {
    pub(crate) fn api(&self) -> &Arc<api::Server> {
        &self.api
    }

    pub(crate) fn set_kv(&self, kv: Arc<rdb_kv::Kv>) -> Result<(), Arc<rdb_kv::Kv>> {
        self.api.kv.set(kv)
    }

    /// The kv module, when it is on (`/_kv`, `/_queue`).
    pub(crate) fn kv(&self) -> Option<Arc<rdb_kv::Kv>> {
        self.api.kv.get().cloned()
    }

    /// A request of the program ([`Database::request`], which has checked the role).
    pub fn execute(&self, req: &http::Request) -> http::Response {
        struct Call<'a>(&'a AtomicUsize);
        impl Drop for Call<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        let _call = Call(&self.calls);
        if self.closed.load(Ordering::SeqCst) {
            return http::Response::json(
                503,
                http::error_body(503, "node_closed_exception", "the server has shut down"),
            );
        }
        if let Err(r) = self.joined(req) {
            return r;
        }
        let _one = crate::rewrite::OneRequest::new();
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.sound(|| self.api.handle(req))))
            .unwrap_or_else(http::panicked)
    }

    /// Waits until the node has the state of the cluster; what this is and how it does is told at any time.
    fn joined(&self, req: &http::Request) -> Result<(), http::Response> {
        let early = matches!(req.path.as_str(), "/" | "/_prometheus/metrics") || crate::dashboard::is_early(&req.path);
        match self.api.node.get().filter(|_| !early) {
            Some(n) => n.wait_joined().map_err(|e| http::refusal(&e)),
            None => Ok(()),
        }
    }

    /// Runs a request. If a mapped file could not be read meanwhile, by this request or another, its answer may be
    /// made of zeros: it is an error, and the index of the file is closed.
    fn sound(&self, f: impl FnOnce() -> http::Response) -> http::Response {
        let unread = rdb_format::faults::count();
        let r = f();
        if !self.api.has_unread(unread) {
            return r;
        }
        http::refusal(&index::unreadable())
    }

    /// A request that came over HTTP.
    fn respond(self: &Arc<Self>, req: &http::Request) -> http::Response {
        // orchestrator probes: open to everyone, carry no data
        match req.path.as_str() {
            "/_health/live" => return http::Response::json(200, b"{\"live\":true}".to_vec()),
            "/_health/ready" => {
                // (a roll-out replaces the next node when this one is ready: it has to have the keys then)
                let kv = !self.with_kv || self.kv().is_some_and(|kv| kv.has_caught_up.load(Ordering::Relaxed));
                let ready = kv && self.api.node.get().is_none_or(|n| n.probe_ready());
                return http::Response::json(
                    if ready { 200 } else { 503 },
                    format!("{{\"ready\":{ready}}}").into_bytes(),
                );
            }
            _ => {}
        }
        // (a message of another node may be a part of a write that has begun: its handler says itself what may end)
        // (the whole of the first part, as `auth::check` has it: `/_internal*,x/_search` asks for indices)
        if req.path.split('/').find(|p| !p.is_empty()) == Some("_internal") {
            return self.sound(|| self.answer(req));
        }
        if let Err(r) = self.joined(req) {
            return r;
        }
        // whatever a client asks for may end at any allocation, until it changes something: also what is done around
        // the handler, and endpoints that have never heard of it
        let _one = crate::rewrite::OneRequest::new();
        crate::memgov::guarded(|| Ok(crate::memgov::request(|| self.sound(|| self.answer(req)))))
            .unwrap_or_else(|e| http::refusal(&e))
    }

    /// Who asks, where that has to be known; the refusal of who may not.
    fn caller(&self, req: &http::Request, own: &Found<'_>, mcp: bool) -> Result<Option<Arc<Caller>>, http::Response> {
        let need = match own {
            Found::Route(r, _) => Some(r.role),
            // (the kv module checks the role of each operation itself)
            Found::Nothing if crate::kvglue::is_kv_path(&req.path) => Some(Role::None),
            // (each operation of a script is checked with the caller's permissions)
            Found::Nothing if mcp => Some(Role::None),
            _ => None,
        };
        auth::check(req, need, &*self.api).inspect_err(|denied| {
            obs::count(
                "http_requests_total",
                &[("endpoint", "denied"), ("status", &denied.status.to_string())],
                1,
            );
        })
    }

    /// The refusal of a request whose body has not come yet.
    fn denied(&self, req: &http::Request) -> Option<http::Response> {
        let own = if self.routes.is_empty() {
            Found::Nothing
        } else {
            self.routes.find(req)
        };
        let mcp = matches!(own, Found::Nothing) && crate::mcp::is_mcp_path(&req.path);
        self.caller(req, &own, mcp).err()
    }

    /// The refusal of a request with a password that takes long to check, before the request takes one of the places that
    /// others wait for: any number of wrong passwords would hold them all.
    fn denied_slowly(&self, req: &http::Request) -> Option<http::Response> {
        let (name, secret) = auth::password_of_cluster(req)?;
        match crate::rights::takes_long(&self.api, &name, &secret) {
            true => self.denied(req),
            false => None,
        }
    }

    fn answer(self: &Arc<Self>, req: &http::Request) -> http::Response {
        let own = if self.routes.is_empty() {
            Found::Nothing
        } else {
            self.routes.find(req)
        };
        // (the headers are checked as Elasticsearch checks them for its API, not for the routes of the program)
        // (bodies of /_kv and /_queue are raw values, of any media type)
        let mcp = matches!(own, Found::Nothing) && crate::mcp::is_mcp_path(&req.path);
        if matches!(own, Found::Nothing) && !crate::kvglue::is_kv_path(&req.path) && !mcp {
            if let Some(refused) = http::media_error(req) {
                return refused;
            }
        }
        let raw = mcp || matches!(own, Found::Nothing) && crate::kvglue::is_kv_path(&req.path);
        if raw && !origin_allowed(req, &self.origins, auth::clients_enabled(), self.loopback) {
            let why = "pages of this origin may not call the server (--allowed-origins)";
            return http::Response::json(403, http::error_body(403, "security_exception", why));
        }
        if mcp && req.method == "POST" {
            let json = req.header("content-type").is_some_and(|t| {
                let t = t.split(';').next().unwrap_or_default().trim();
                t.eq_ignore_ascii_case("application/json")
            });
            if !json {
                let why = "the messages of [/_mcp] are of the content type [application/json]";
                return http::Response::json(415, http::error_body(415, "media_type_header_exception", why));
            }
        }
        let caller = match self.caller(req, &own, mcp) {
            Ok(c) => c,
            Err(denied) => return crate::dashboard::denied(req, denied),
        };
        if matches!(own, Found::Nothing) {
            if let Some(r) = crate::kvglue::http(self, req, caller.as_ref().map_or(Role::Admin, |c| c.role)) {
                return r;
            }
        }
        if req.path == "/_prometheus/metrics" {
            let mut out = String::new();
            rdb_common::metrics::METRICS
                .memory_used_bytes
                .set(self.api.budget.used() as i64);
            rdb_common::metrics::METRICS.render_prometheus(&mut out);
            obs::render(&mut out, &self.api.metric_gauges());
            return http::Response::text(200, out);
        }
        // request metrics by kind and status, trace (OpenTelemetry), slow log
        let t0 = Instant::now();
        let ep = match &own {
            _ if mcp => "mcp",
            Found::Nothing => obs::endpoint(&req.method, &req.path),
            _ => "app",
        };
        let trace = {
            let node = req.header(auth::CLUSTER_HEADER).is_some_and(auth::is_cluster_secret);
            obs::Trace::start(req.header("traceparent"), node)
        };
        // (the read of the request: from its first byte to here, the admission queue included)
        let read_start = trace.as_ref().and_then(|_| http::read_start());
        if let (Some(t), Some(r)) = (&trace, read_start) {
            t.span_at(0, "http.read", r, t0, serde_json::json!({"bytes": req.body.len()}));
        }
        struct Untraced;
        impl Drop for Untraced {
            fn drop(&mut self) {
                obs::set_current(None);
            }
        }
        obs::set_current(trace.clone());
        let traced = Untraced;
        let _scope = crate::scope::enter(caller.clone());
        let mut resp = match own {
            _ if mcp => crate::mcp::http(self, req, caller),
            Found::Nothing => crate::dashboard::denied(req, self.api.handle(req)),
            Found::Route(route, path) => {
                // without authentication every client may do everything, as over HTTP
                let role = caller.as_ref().map_or(Role::Admin, |c| c.role);
                // (code of the program: nothing is thrown through it. Its requests to the server may end)
                crate::memgov::unstoppable(|| route.call(req, &path, Database::new(self.clone(), caller, role)))
            }
            Found::OtherMethods(allowed) => routes::wrong_method(req, &allowed),
        };
        drop(traced);
        let took = t0.elapsed();
        obs::count(
            "http_requests_total",
            &[("endpoint", ep), ("status", &resp.status.to_string())],
            1,
        );
        obs::observe("http_request_seconds", &[("endpoint", ep)], took);
        obs::failed_request(ep, req, &resp);
        if let Some(t) = trace {
            // the slow log line and the trace are finished once the response is written (or its write failed:
            // `http.write` then has `ok` false): compression and the socket write are stages too, and the total
            // runs to the last byte
            let (method, path, status) = (req.method.clone(), req.path.clone(), resp.status);
            // (a program may have secrets in it, and is no search)
            let body = match mcp {
                true => Vec::new(),
                false => req.body[..req.body.len().min(4096)].to_vec(),
            };
            let first = read_start.unwrap_or(t0);
            resp.on_sent = Some(Box::new(move |sent: http::Sent| {
                t.span_at(
                    0,
                    "http.encode",
                    sent.start,
                    sent.encoded,
                    serde_json::json!({"gzip": sent.gzip}),
                );
                t.span_at(
                    0,
                    "http.write",
                    sent.encoded,
                    sent.done,
                    serde_json::json!({"bytes": sent.bytes, "ok": sent.ok}),
                );
                let total = sent.done.saturating_duration_since(first);
                if !ep.starts_with("internal") {
                    obs::slowlog(ep, (&method, &path), &body, took, Some(total), status, Some(&t));
                }
                let name = if ep.starts_with("internal") {
                    format!("internal {path}")
                } else {
                    format!("{method} {ep}")
                };
                t.finish(&name, first, serde_json::json!({"http.method": method, "http.target": path, "http.status_code": status, "ryntar.endpoint": ep}));
            }));
        } else if !ep.starts_with("internal") {
            obs::slowlog(ep, (&req.method, &req.path), &req.body, took, None, resp.status, None);
        }
        resp
    }
}

/// A flag another thread can wait for.
#[derive(Default)]
struct Event {
    set: Mutex<bool>,
    cv: Condvar,
}

impl Event {
    fn set(&self) {
        *self.set.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.cv.notify_all();
    }
    fn wait(&self) {
        let mut s = self.set.lock().unwrap_or_else(|p| p.into_inner());
        while !*s {
            s = self.cv.wait(s).unwrap_or_else(|p| p.into_inner());
        }
    }
}

/// Settings and routes of a server to be started: [`Server::builder`].
pub struct Builder {
    config: Config,
    routes: Vec<Result<Route, Error>>,
}

impl Builder {
    /// Registers a route: `handler` answers the requests with the method `method` (in upper case) whose path
    /// matches `pattern`.
    ///
    /// A pattern is made of segments, each a literal (letters, digits, `_ - . ~`) or a parameter `{name}`, which
    /// matches one segment ([`Request::path_param`]). A trailing slash of a request path is ignored; a literal
    /// goes before a parameter (`/shop/new` before `/shop/{id}`).
    ///
    /// The Elasticsearch API keeps all its paths. [`Builder::start`] fails with [`Error::Route`] for a pattern that
    /// * starts with a parameter, or with an endpoint of the API (`/_search`, `/_cat/...`);
    /// * is one segment without a leading underscore (`/shop` is the index `shop`);
    /// * has an underscore at the start of its second segment (`/shop/_search`, an endpoint of an index);
    /// * matches the same paths as another route of the same method.
    ///
    /// For the same reason a parameter in the second segment does not match a value that starts with an underscore.
    /// `/shop/products/{id}` and `/_shop/top` are examples of patterns that are free. A path with routes is
    /// answered with 405 for other methods.
    ///
    /// With authentication on, the client needs the role `read` for `GET` and `HEAD` and `admin` for the other
    /// methods; [`Builder::route_for`] sets another role.
    pub fn route(
        self,
        method: &str,
        pattern: &str,
        handler: impl Fn(&Request<'_>) -> Response + Send + Sync + 'static,
    ) -> Builder {
        self.add(method, pattern, None, Box::new(handler))
    }

    /// [`Builder::route`] for clients with the role `role` or a higher one. The role opens the route only: what
    /// the handler asks of [`Request::database`] is still checked against the client's own permissions. A
    /// client whose role holds on some indices only needs [`Role::None`] here.
    pub fn route_for(
        self,
        role: Role,
        method: &str,
        pattern: &str,
        handler: impl Fn(&Request<'_>) -> Response + Send + Sync + 'static,
    ) -> Builder {
        self.add(method, pattern, Some(role), Box::new(handler))
    }

    fn add(mut self, method: &str, pattern: &str, role: Option<Role>, handler: routes::Handler) -> Builder {
        self.routes.push(Route::new(method, pattern, role, handler));
        self
    }

    /// Opens the data and starts serving; returns once the address is listened on.
    pub fn start(self) -> Result<Server, Error> {
        let routes = Routes::new(self.routes.into_iter().collect::<Result<_, _>>()?)?;
        {
            let mut s = slot();
            match *s {
                Slot::Free => *s = Slot::Running,
                Slot::Running => {
                    return Err(Error::AlreadyRunning(
                        "a server already runs in this process, and a process runs one at a time: shut it down first, \
                         or use another process"
                            .into(),
                    ))
                }
                Slot::Spent => {
                    return Err(Error::AlreadyRunning(
                        "a server that ran in this process in cluster mode, or did not shut down cleanly, cannot be \
                         followed by another one: use another process"
                            .into(),
                    ))
                }
            }
        }
        // (a panic below leaves the slot taken)
        let mut reached = Slot::Free;
        crate::memgov::end_requests();
        let r = start(self.config, routes, &mut reached);
        if r.is_err() {
            *slot() = reached;
        }
        r
    }
}

/// Installs the credentials and the cluster secret, checked as the command line checks them.
fn init_auth(cfg: &mut Config) -> Result<(), Error> {
    check_cluster_secret(cfg.cluster_secret.as_deref(), cfg.cluster.is_some())?;
    let credentials = std::mem::take(&mut cfg.credentials);
    for (i, c) in credentials.iter().enumerate() {
        // (a colon ends the name in the Authorization header: such a name could never sign in)
        if c.name.is_empty() || c.secret.is_empty() || c.name.contains(':') {
            return Err(Error::Config(format!(
                "credential [{}]: the name and the secret must not be empty, and the name must not contain a colon",
                c.name
            )));
        }
        if credentials[..i].iter().any(|o| o.name == c.name) {
            return Err(Error::Config(format!("credential [{}] is given twice", c.name)));
        }
    }
    let open = credentials.is_empty();
    auth::init(auth::Auth::new(cfg.cluster_secret.take(), credentials));
    let addr = cfg.http_addr.as_str();
    let loopback = addr
        .rsplit_once(':')
        .map(|(h, _)| h.trim_matches(['[', ']']))
        .is_some_and(|h| h == "localhost" || h.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback()));
    if open && !loopback {
        rdb_common::log!(Module::Core, Level::Warn,
            "client API is open without authentication on a non-loopback address: restrict network access or configure credentials (RYNTAR_AUTH_FILE / RYNTAR_PASSWORD)";
            addr = addr);
    }
    Ok(())
}

/// Runs a step of a background thread: a panic in it is an error of this step, not the end of the thread. As a request it
/// may be ended for want of memory until it begins to change something: nobody waits for it, and it is done again later.
pub(crate) fn unpanicked<T>(f: impl FnOnce() -> crate::error::EsResult<T>) -> crate::error::EsResult<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| crate::memgov::job(f))).unwrap_or_else(|p| {
        let why = p
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| p.downcast_ref::<&str>().copied())
            .unwrap_or("no message");
        Err(crate::error::EsError::new(500, "exception", format!("panic: {why}")))
    })
}

/// A thread that has to be there as long as the server: a panic of one of its rounds does not end it.
fn spawn_kept(name: &'static str, rounds: impl Fn() + Send + 'static) -> Result<JoinHandle<()>, Error> {
    spawn(name, move || {
        rdb_common::thread::kept(&rounds, |why| {
            rdb_common::log!(Module::Core, Level::Error, "a background thread panicked and goes on"; thread = name, error = why);
        })
    })
}

fn spawn(name: &str, f: impl FnOnce() + Send + 'static) -> Result<JoinHandle<()>, Error> {
    rdb_common::thread::Builder::new()
        .name(name.into())
        .spawn(f)
        .map_err(|e| Error::Start(format!("cannot start the thread [{name}]: {e}")))
}

/// Sleeps for `time`, or until `end` is raised; whether it is. A shutdown waits for the background threads.
pub(crate) fn nap(time: Duration, end: &AtomicBool) -> bool {
    let until = Instant::now() + time;
    while !end.load(Ordering::Relaxed) {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        std::thread::sleep(left.min(Duration::from_millis(50)));
    }
    true
}

/// Says that others on this machine can read the data directory. (One that the server makes is closed to them.)
fn tell_open_dir(dir: &std::path::Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir).map_or(0, |m| m.permissions().mode() & 0o777);
        if mode & 0o005 != 0 {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "every user of this machine can read the data directory";
                dir = dir.display().to_string().as_str(), mode = format!("{mode:o}").as_str());
        }
    }
}

/// How long a server waits for the data directory to be released by the process before it.
const NODE_LOCK_WAIT: Duration = Duration::from_secs(300);

/// One process per data directory, as Elasticsearch's `node.lock`: in Kubernetes a pod deleted with
/// `--force --grace-period=0` is replaced at once while its process is still draining on the same volume, and two
/// processes over one directory lost acknowledged writes (prod-test kill_two_nodes). The new process waits for the
/// old one to exit.
fn lock_data_dir(
    storage: &dyn rdb_format::storage::Storage,
    data: &std::path::Path,
    stop: Option<&AtomicBool>,
) -> Result<Box<dyn std::any::Any + Send + Sync>, Error> {
    let end = Instant::now() + NODE_LOCK_WAIT;
    let mut said = None::<Instant>;
    loop {
        match storage.lock_exclusive("node.lock") {
            Ok(l) => return Ok(l),
            Err(rdb_common::Error::Unavailable(_)) if Instant::now() < end => {
                if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
                    return Err(Error::Start(format!(
                        "stopped while it waited for the data dir {}",
                        data.display()
                    )));
                }
                if said.is_none_or(|t| t.elapsed() >= Duration::from_secs(5)) {
                    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "data directory is locked by another process, waiting"; dir = data.display().to_string().as_str());
                    said = Some(Instant::now());
                }
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => {
                let whose = match e {
                    rdb_common::Error::Unavailable(_) => " (another ryntar-server uses it)",
                    _ => "",
                };
                return Err(Error::Start(format!("data dir {}: {e}{whose}", data.display())));
            }
        }
    }
}

/// `reached`: the state of the process if the start fails.
fn start(mut cfg: Config, routes: Routes, reached: &mut Slot) -> Result<Server, Error> {
    crate::kvglue::carve_memory(&mut cfg)?;
    let memory = Memory::of(&cfg)?;
    init_auth(&mut cfg)?;
    let tls = tls::start(cfg.tls.as_ref(), cfg.cluster.is_some())?;
    // where snapshot repositories may live (ES `path.repo`) and which storage endpoints besides those of
    // Google and Amazon are trusted with repository traffic; all are empty by default
    objstore::configure_repo_policy(&cfg.path_repo, &cfg.gcs_endpoints, &cfg.s3_endpoints)
        .map_err(|e| Error::Config(format!("repository policy: {}", e.reason)))?;
    crate::remote::configure(&cfg.reindex_remote_whitelist, cfg.reindex_ssl_ca.as_deref()).map_err(Error::Config)?;
    crate::inference::configure(&cfg.inference_hosts, cfg.http.max_inflight).map_err(Error::Config)?;
    crate::analysis_files::configure(cfg.path_conf.as_deref()).map_err(|e| Error::Config(e.reason))?;
    crate::iploc::configure(cfg.geoip_dir.as_deref()).map_err(|e| Error::Config(e.reason))?;

    // buffer sizes and parallelism for this much memory, before anything is opened or built
    let sizes = memgov::init(memory.limit, rdb_common::sysinfo::total_memory() as usize);
    // the cache pool holds the block cache and the structure cache (index::STRUCTS, capped below)
    let budget = rdb_common::mem::MemoryBudget::new(
        memory.limit,
        memory.block_cache + memory.limit * 45 / 100,
        memory.query,
        memory.ingest,
    );
    rdb_common::metrics::METRICS.memory_limit_bytes.set(memory.limit as i64);
    let data = cfg.data_dir.join("server");
    obs::set_data_dir(cfg.data_dir.clone());
    obs::set_slowlog_ms(cfg.slowlog_ms.unwrap_or(u64::MAX));
    obs::init_tracing(cfg.otlp_endpoint.take(), cfg.trace_sample, cfg.service_name.clone());
    // data persists across restarts: catalog + shard manifests (ADR-0027)
    // (the part files of a segment are packed in one file: `rdb_format::pack`)
    let storage: Arc<dyn rdb_format::storage::Storage> = Arc::new(rdb_format::pack::PackFs::new(
        rdb_format::storage::LocalFs::new(&data).map_err(|e| Error::Start(format!("data dir: {e}")))?,
    ));
    tell_open_dir(&cfg.data_dir);
    let node_lock = lock_data_dir(storage.as_ref(), &data, cfg.stop_waiting.as_deref())?;
    // server memory quotas (ADR-0030): the structure cache (columns, text indices) gets 45% of the limit,
    // the raw block cache at most 15% (it is needed mainly for _source and one-off decoding)
    index::STRUCTS.cap.store(memory.limit * 45 / 100, Ordering::Relaxed);
    index::STRUCTS.set_budget(budget.clone());
    // indexing buffers of all shards: 10% of the memory limit
    index::PENDING_BUDGET.store(sizes.pending, Ordering::Relaxed);
    let cache = rdb_format::BlockCache::new(memory.block_cache, budget.clone());
    let threads = if cfg.threads == 0 {
        std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
    } else {
        cfg.threads
    };
    let pool = Arc::new(
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("search-{i}"))
            // (as the connections have: a search is parsed on one of those and may run on one of these)
            .stack_size(8 << 20)
            .start_handler(|_| crate::memgov::always_stoppable())
            .build()
            .map_err(|e| Error::Start(format!("thread pool: {e}")))?,
    );
    let conf = api::ServerConf {
        version: ES_VERSION.into(),
        cluster_name: cfg.cluster_name.clone(),
        node_name: cfg.node_name.clone(),
    };
    util::PRESSURE.limit.store(memory.limit * 15 / 100, Ordering::Relaxed);
    if let Ok(mut c) = search::REQ_CACHE.lock() {
        // results cache: 2% of the memory limit, at least 16 MB
        c.cap = (memory.limit / 50).max(16 << 20);
    }
    // large responses are compressed in parallel parts on the search pool
    http::set_gzip_pool(Some(pool.clone()));
    let core = Arc::new(Core {
        api: Arc::new(api::Server::new(conf, storage, cache, pool, budget)),
        routes,
        calls: AtomicUsize::new(0),
        closed: AtomicBool::new(false),
        mcp: cfg.mcp.clone(),
        origins: cfg.allowed_origins.clone(),
        loopback: cfg.http_addr.rsplit_once(':').is_some_and(|(h, _)| {
            let ip = h.trim_matches(['[', ']']).parse::<std::net::IpAddr>();
            h.eq_ignore_ascii_case("localhost") || ip.is_ok_and(|ip| ip.is_loopback())
        }),
        with_kv: cfg.kv.is_some(),
    });
    let _ = core.api.me.set(Arc::downgrade(&core.api));
    let mut server = Server {
        core,
        addr: SocketAddr::from(([0, 0, 0, 0], 0)),
        gate: http::Gate::new(cfg.http.clone()),
        term: Arc::new(Event::default()),
        served: Arc::new(Event::default()),
        stop: Arc::new(AtomicBool::new(false)),
        quit: Arc::new(AtomicBool::new(false)),
        threads: Vec::new(),
        // (a day at most: a time too far away cannot be told)
        grace: cfg.drain_timeout.min(Duration::from_secs(86_400)),
        leaving: Default::default(),
        clustered: cfg.cluster.is_some(),
        open: true,
        kv: None,
        _node_lock: node_lock,
    };
    let started = server.run(&cfg, memory.limit, tls).and_then(|()| match &cfg.kv {
        Some(k) => crate::kvglue::start(k, &cfg, &server.core).map(|r| server.kv = Some(r)),
        None => Ok(()),
    });
    if let Err(e) = started {
        // nothing was served: there is nothing to write out
        if server.close(false).is_err() || server.clustered {
            *reached = Slot::Spent;
        }
        return Err(e);
    }
    Ok(server)
}

/// A running server. Dropping it shuts it down as [`Server::shutdown`] does.
pub struct Server {
    core: Arc<Core>,
    addr: SocketAddr,
    gate: Arc<http::Gate>,
    /// a shutdown was asked for
    term: Arc<Event>,
    /// connections are no longer accepted
    served: Arc<Event>,
    /// the node has left the cluster, the buffers are written out: serving and the background work stop
    stop: Arc<AtomicBool>,
    /// the server closes: the catalog is no longer saved in the background
    quit: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
    grace: Duration,
    /// When it was asked to stop.
    leaving: Arc<std::sync::OnceLock<Instant>>,
    clustered: bool,
    open: bool,
    /// the kv module (stopped first when the server closes)
    kv: Option<crate::kvglue::Running>,
    /// held while the server lives (dropped after `Drop::drop`, when everything is written out)
    _node_lock: Box<dyn std::any::Any + Send + Sync>,
}

/// Stops a server from another thread, a signal handler's for example: [`Server::stop_handle`].
#[derive(Clone)]
pub struct StopHandle(Arc<Event>);

impl StopHandle {
    /// Asks the server to stop, and returns at once; [`Server::wait`] returns when it has stopped.
    pub fn stop(&self) {
        self.0.set();
    }
}

impl Server {
    /// A server to be started with these settings.
    pub fn builder(config: Config) -> Builder {
        Builder {
            config,
            routes: Vec::new(),
        }
    }

    /// The address listened on, with the port chosen if port 0 was asked for.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The address of the kv module (the Redis protocol), when it is on.
    pub fn kv_addr(&self) -> Option<SocketAddr> {
        self.kv.as_ref().map(|k| k.addr())
    }

    /// The database for work of the program that no client asked for (setting up indices, periodic jobs), with
    /// the permissions of `role`, whether or not authentication is on.
    ///
    /// Handlers of routes should use [`Request::database`], which has the permissions of their client.
    pub fn database(&self, role: Role) -> Database {
        // below `read` the endpoints decide, as for a client with such a role
        static LOW: rdb_common::sync::LazyLock<[Arc<Caller>; 2]> = rdb_common::sync::LazyLock::new(|| {
            [Role::None, Role::Monitor].map(|r| Arc::new(Caller::user(Credential::new("embedding program", "", r))))
        });
        let caller = LOW.iter().find(|c| c.role == role).cloned();
        Database::new(self.core.clone(), caller, role)
    }

    /// A handle that stops this server.
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle(self.term.clone())
    }

    /// Waits until the server was asked to stop ([`StopHandle::stop`]), what was buffered is written out (in a
    /// cluster: the shards have moved to other nodes) and connections are no longer accepted. Requests may still
    /// be running then: [`Server::shutdown`] waits for those too.
    pub fn wait(&self) {
        self.served.wait();
        // the slow log lines still queued to its writer thread are written before the process exits; a stuck
        // stderr delays the exit by at most the timeout; the traces of the last requests go the same way
        obs::flush_traces(Duration::from_secs(2));
        obs::flush_slowlog(Duration::from_secs(2));
    }

    /// Stops the server: no more connections are accepted, running requests and background work are finished, for
    /// at most `drain_timeout`, all data is written out and everything is closed. Another server may be started
    /// in the process then, except after one in cluster mode.
    pub fn shutdown(mut self) -> Result<(), Error> {
        self.end()
    }

    /// [`Server::shutdown`] once somebody else asked the server to stop ([`StopHandle::stop`]).
    pub fn shutdown_at_stop(mut self) -> Result<(), Error> {
        self.wait();
        self.end()
    }

    fn end(&mut self) -> Result<(), Error> {
        self.term.set();
        self.wait();
        let r = self.close(true);
        *slot() = match r {
            Ok(()) if !self.clustered => Slot::Free,
            _ => Slot::Spent,
        };
        r
    }

    /// Loads the data and starts the threads, the accepting one last.
    fn run(
        &mut self,
        cfg: &Config,
        memory_limit: usize,
        tls: Option<(Arc<tls::Tls>, tls::Follower)>,
    ) -> Result<(), Error> {
        crate::attachment::read_with(cfg.read_files_with.clone());
        // what is measured from here on keeps the process under its memory
        if let Some(governor) = memgov::Governor::new(cfg.release_memory) {
            let (relief, quit) = (Relief(Arc::downgrade(&self.core)), self.quit.clone());
            self.threads
                .push(spawn("memory", move || governor.stay(&relief, &quit))?);
        }
        let (tls, follow) = tls.unzip();
        if let Some(follow) = follow {
            let stop = self.stop.clone();
            self.threads.push(spawn("tls-files", move || follow.run(&stop))?);
        }
        let core = &self.core;
        let single = cfg.cluster.is_none();
        if single {
            let t0 = Instant::now();
            core.api.journaled.store(true, Ordering::SeqCst);
            let n = core
                .api
                .load_catalog()
                .map_err(|e| Error::Start(format!("load catalog: {}", e.reason)))?;
            rdb_common::log!(Module::Core, Level::Info, "catalog loaded"; indices = n as u64, ms = t0.elapsed().as_millis() as u64);
            // files of a restore that was cut short (before the first write of the catalog)
            if let Err(e) = snaprestore::sweep_local(&core.api) {
                snapshot::warn("cleaning up broken-off restores failed", &e);
            }
            crate::percolate::sweep(&core.api);
            let (core, quit) = (core.clone(), self.quit.clone());
            self.threads.push(spawn_kept("catalog-saver", move || {
                while !nap(Duration::from_millis(500), &quit) {
                    if let Err(e) = core.api.save_catalog() {
                        rdb_common::log!(Module::Core, Level::Warn, "catalog save failed"; error = e.reason.as_str());
                    }
                }
            })?);
        }
        let core = &self.core;
        ilmrun::RUNNER.store(true, Ordering::Relaxed);
        let node = match &cfg.cluster {
            None => None,
            Some(c) => {
                // cluster mode: replication buffers and recoveries need headroom — the structure cache gets 30% of
                // the limit
                index::STRUCTS.cap.store(memory_limit * 30 / 100, Ordering::Relaxed);
                if c.store.is_none() && c.masters.iter().any(|(name, _)| *name != c.node_id) {
                    return Err(Error::Config(
                        "a cluster of several nodes needs --store (RYNTAR_STORE), an object store that all of them reach: \
                         gcs://bucket/prefix, or file:///a/shared/folder. Shards that lose their nodes are read from there"
                            .into(),
                    ));
                }
                crate::settings::check_roles(&c.roles)?;
                let has = |role: &str| crate::settings::has_role(&c.roles, role);
                let port = cfg.http_addr.rsplit(':').next().unwrap_or("9200").to_string();
                obs::set_node_id(c.node_id.clone());
                let conf = cluster::NodeConf {
                    id: c.node_id.clone(),
                    addr: c.advertise.clone().unwrap_or_else(|| format!("{}:{port}", hostname())),
                    zone: c.zone.clone(),
                    master: has("master"),
                    data: has("data"),
                    coordinator: has("coordinator"),
                    masters: c.masters.clone(),
                    store_url: c
                        .store
                        .clone()
                        .unwrap_or_else(|| format!("file://{}/objects", cfg.data_dir.display())),
                    wal: c.wal,
                };
                let n = cluster::Node::start(conf, core.api.clone(), cfg.data_dir.join("cluster"), self.stop.clone())
                    .map_err(|e| Error::Start(format!("cluster: {}", e.reason)))?;
                let _ = core.api.node.set(n.clone());
                rdb_common::log!(Module::Core, Level::Info, "cluster node started"; id = c.node_id.as_str(), roles = c.roles.as_str());
                Some(n)
            }
        };
        if single {
            // (in a cluster the leader sees to it. Without it the loop below tries again)
            let _ = crate::slmrun::ensure_owner(&self.core.api);
            self.background()?;
        }
        let (server, stop) = (self.core.api.clone(), self.stop.clone());
        self.threads
            .push(spawn("dashboard", move || crate::dashboard::watch(&server, &stop))?);
        // index lifecycle policies (in a cluster, the leader runs them)
        let (server, stop) = (self.core.api.clone(), self.stop.clone());
        self.threads.push(spawn("ilm", move || ilmrun::runner(server, stop))?);
        let (server, stop) = (self.core.api.clone(), self.stop.clone());
        self.threads
            .push(spawn("transforms", move || crate::transform::runner(server, stop))?);
        snapshot::start(&self.core.api, self.stop.clone());
        let (server, stop) = (self.core.api.clone(), self.stop.clone());
        self.threads
            .push(spawn("slm", move || crate::slmrun::runner(server, stop))?);
        let (core, stop) = (self.core.clone(), self.stop.clone());
        self.threads
            .push(spawn("snapshot-janitor", move || snapshot::janitor(&core.api, &stop))?);
        rdb_common::log!(Module::Core, Level::Info, "ryntar-server listening"; addr = cfg.http_addr.as_str(), tls = cfg.tls.is_some(), version = ES_VERSION);
        let listen = |e: std::io::Error| Error::Listen(format!("listen {}: {e}", cfg.http_addr));
        let listener = TcpListener::bind(&cfg.http_addr).map_err(listen)?;
        listener.set_nonblocking(true).map_err(listen)?;
        self.addr = listener.local_addr().map_err(listen)?;
        let told = cfg.cluster.as_ref().and_then(|c| c.advertise.clone());
        let bound = self.addr.to_string();
        let _ = crate::admin::HTTP_AT.set((bound.clone(), told.unwrap_or(bound)));

        // once asked to stop, the server goes on serving until the node has left the cluster
        let (core, term, stop, grace) = (self.core.clone(), self.term.clone(), self.stop.clone(), self.grace);
        let leaving = self.leaving.clone();
        self.threads.push(spawn("stopper", move || {
            term.wait();
            let _ = leaving.set(Instant::now());
            if let Some(n) = node {
                rdb_common::log!(Module::Core, Level::Info, "SIGTERM: draining node before exit");
                let end = Instant::now() + grace;
                // (whatever becomes of it, `stop` has to be set)
                let left = unpanicked(|| {
                    n.drain(grace, || {
                        if let Some(kv) = core.kv() {
                            crate::kvglue::leave(&kv, &n, end);
                        }
                    });
                    Ok(())
                });
                if let Err(e) = left {
                    rdb_common::log!(Module::Core, Level::Error, "draining the node failed"; error = e.reason.as_str());
                }
            } else {
                // single-node mode: flush buffers into segments and save the catalog
                if let Err(e) = core.flush() {
                    rdb_common::log!(Module::Core, Level::Warn, "flush on shutdown failed"; error = e.as_str());
                }
            }
            stop.store(true, Ordering::Relaxed);
        })?);
        let core = self.core.clone();
        let door = core.clone();
        self.gate
            .set_door(Box::new(move |req: &http::Request| door.denied(req)));
        let door = core.clone();
        self.gate
            .set_slow_door(Box::new(move |req: &http::Request| door.denied_slowly(req)));
        let handler: http::Handler = Arc::new(move |req: &http::Request| core.respond(req));
        let (gate, stop, served) = (self.gate.clone(), self.stop.clone(), self.served.clone());
        self.threads.push(spawn("http-accept", move || {
            http::serve(listener, tls, handler, gate, stop);
            served.set();
        })?);
        Ok(())
    }

    /// The background work of a single node (a cluster node has loops of its own).
    fn background(&mut self) -> Result<(), Error> {
        // the journals that are synced by the time: a refresh of another index may take longer than their interval
        let (core, stop) = (self.core.clone(), self.stop.clone());
        self.threads.push(spawn_kept("journals", move || {
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
                for i in core.api.indices() {
                    if let Err(e) = unpanicked(|| i.sync_in_time()) {
                        rdb_common::log!(Module::Ingest, Level::Warn, "the journal cannot be written"; index = i.name.as_str(), error = e.reason.as_str());
                    }
                }
            }
        })?);
        // refresh by index.refresh_interval
        let (core, stop) = (self.core.clone(), self.stop.clone());
        self.threads.push(spawn_kept("refresher", move || {
            let server = &core.api;
            let mut last: HashMap<String, Instant> = HashMap::new();
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
                // expired scrolls and points in time release the segments they pin
                server.expire_contexts();
                for i in server.indices() {
                    if let Err(e) = unpanicked(|| i.tend_journal()) {
                        rdb_common::log!(Module::Ingest, Level::Warn, "the journal cannot be written"; index = i.name.as_str(), error = e.reason.as_str());
                    }
                    // (without a refresh of its own an index is written out all the same: what is acknowledged is in the
                    // memory only until then)
                    let every = i.settings.read().ok().and_then(|s| s.refresh_every());
                    let iv = every.unwrap_or(index::WRITTEN_OUT).min(index::WRITTEN_OUT);
                    let t = last.entry(i.name.clone()).or_insert_with(Instant::now);
                    if t.elapsed() >= iv {
                        *t = Instant::now();
                        if let Err(e) = unpanicked(|| i.refresh_scheduled()) {
                            rdb_common::log!(Module::Ingest, Level::Warn, "background refresh failed"; index = i.name.as_str(), error = e.reason.as_str());
                        }
                    }
                }
                // (deleted indices leave the map)
                let cat = server.cat();
                last.retain(|name, _| cat.indices.contains_key(name));
            }
        })?);

        // merges by the merge policy
        if !merge_policy::enabled() {
            return Ok(());
        }
        let (core, stop) = (self.core.clone(), self.stop.clone());
        self.threads.push(spawn_kept("merger", move || {
            let server = &core.api;
            while !stop.load(Ordering::Relaxed) {
                // the shards over their budget now: two of them are merged side by side (two merges each);
                // a single one runs four merges. (One shard at a time fell behind a bulk load: its merges
                // were left to the force-merge at the end.)
                let due: Vec<(Arc<index::Index>, u32)> = server
                    .indices()
                    .iter()
                    .flat_map(|i| (0..i.shard_count()).filter(|s| i.merge_wanted(*s, false)).map(|s| (i.clone(), s)))
                    .collect();
                let alone = due.len() == 1;
                let next = AtomicUsize::new(0);
                let merged = AtomicBool::new(false);
                let work = || {
                    while let Some((i, shard)) = due.get(next.fetch_add(1, Ordering::SeqCst)) {
                        // a merge of an index deleted meanwhile is dropped, not published
                        let exists = || server.catalog.read().is_ok_and(|c| c.indices.get(&i.name).is_some_and(|x| Arc::ptr_eq(x, i)));
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                        if !exists() {
                            continue;
                        }
                        match unpanicked(|| i.merge_background(*shard, &exists, alone)) {
                            Ok(m) => {
                                merged.fetch_or(m, Ordering::Relaxed);
                            }
                            Err(e) => rdb_common::log!(Module::Ingest, Level::Warn, "background merge failed"; index = i.name.as_str(), error = e.reason.as_str()),
                        }
                    }
                };
                if due.len() > 1 && memgov::sizes().merge_shards > 1 {
                    rdb_common::thread::scope(|sc| {
                        sc.spawn(work);
                        work();
                    });
                } else {
                    work();
                }
                // the next round starts at once while shards are over their budget
                if !merged.load(Ordering::Relaxed) {
                    nap(merge_policy::IDLE, &stop);
                }
            }
        })?);
        Ok(())
    }

    /// Ends all work and lets go of the data, after `served` (or after a failed start: `flush` false). On an error
    /// the data that could be written out is, and the rest of the server stays in memory.
    fn close(&mut self, flush: bool) -> Result<(), Error> {
        if !std::mem::replace(&mut self.open, false) {
            return Ok(());
        }
        if let Some(k) = self.kv.take() {
            k.stop();
        }
        // (what leaving the cluster took is off the same time: a container is killed when it is over)
        let deadline = (self.leaving.get()).map_or_else(
            || Instant::now() + self.grace,
            |t| (*t + self.grace).max(Instant::now() + self.grace.min(Duration::from_secs(10))),
        );
        let mut left: Vec<String> = Vec::new();
        let mut settle = |what: &str, running: &dyn Fn() -> usize| {
            while running() > 0 {
                if Instant::now() >= deadline {
                    left.push(format!("{} {what}", running()));
                    return;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        };
        self.stop.store(true, Ordering::Relaxed);
        self.gate.close();
        if let Some(n) = self.core.api.node.get() {
            n.sm.close();
        }
        settle("requests", &|| self.gate.busy());
        self.core.closed.store(true, Ordering::SeqCst);
        settle("requests of the program", &|| self.core.calls.load(Ordering::SeqCst));
        settle("tasks", &tasks::running);
        // (nobody can come for their answers any more)
        asyncs::clear();
        settle("async searches", &asyncs::running);
        settle("snapshots and restores", &|| snapshot::in_flight(&self.core.api));
        self.quit.store(true, Ordering::Relaxed);
        if self.clustered {
            if let Some(r) = self.core.api.node.get().and_then(|n| n.raft.as_ref()) {
                r.close();
            }
            // (the threads of a cluster node are not joined: the process does not start another server)
            return self.unfinished(left, None);
        }
        // (the stopper of a server that failed to start waits for this)
        self.term.set();
        let running = || self.threads.iter().filter(|t| !t.is_finished());
        settle("background threads", &|| running().count());
        // what was written since the flush before `stop`
        let failed = if flush { self.core.flush().err() } else { None };
        vectors::forget_waiting();
        settle("vector graph builds", &vectors::graphs_pending);
        // (which ones: nothing else tells it afterwards)
        left.extend(running().map(|t| format!("the thread [{}]", t.thread().name().unwrap_or("?"))));
        if !left.is_empty() || failed.is_some() {
            return self.unfinished(left, failed);
        }
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
        self.core.api.close_data();
        index::STRUCTS.reset();
        vectors::clear_fresh();
        tasks::clear();
        asyncs::clear();
        s3::reset();
        http::set_gzip_pool(None);
        if let Ok(mut c) = search::REQ_CACHE.lock() {
            c.clear();
        }
        obs::flush_traces(Duration::from_secs(2));
        obs::flush_slowlog(Duration::from_secs(2));
        Ok(())
    }

    /// The end of a server whose data stays open: a dropped segment would delete its files.
    fn unfinished(&self, left: Vec<String>, failed: Option<String>) -> Result<(), Error> {
        std::mem::forget(self.core.clone());
        let mut what = Vec::new();
        if let Some(e) = failed {
            what.push(format!("data was not written out: {e}"));
        }
        if !left.is_empty() {
            what.push(format!(
                "still running after {} s: {}",
                self.grace.as_secs(),
                left.join(", ")
            ));
        }
        if what.is_empty() {
            return Ok(());
        }
        Err(Error::Shutdown(what.join("; ")))
    }
}

impl Core {
    /// Writes the buffers of all indices into segments and saves the catalog; the first error after trying all.
    fn flush(&self) -> Result<(), String> {
        let mut first = None;
        for i in self.api.indices() {
            // (a panic of one index must not keep the others from the disk, nor the server from its end)
            if let Err(e) = unpanicked(|| i.refresh()) {
                first.get_or_insert(format!("index [{}]: {}", i.name, e.reason));
            }
        }
        if let Err(e) = unpanicked(|| self.api.save_catalog()) {
            first.get_or_insert(format!("catalog: {}", e.reason));
        }
        first.map_or(Ok(()), Err)
    }
}

/// What the memory governor may ask of the server.
struct Relief(rdb_common::sync::Weak<Core>);

impl memgov::Relief for Relief {
    fn held(&self) -> usize {
        let Some(core) = self.0.upgrade() else { return 0 };
        core.api.cache.bytes() + index::STRUCTS.held() + index::PENDING_TOTAL.load(Ordering::Relaxed)
    }

    fn evict(&self, bytes: usize) -> usize {
        let Some(core) = self.0.upgrade() else { return 0 };
        // (the expressions of a pipeline are needed again with the next document, and take long to make: they go when
        // writes have to wait anyway)
        let last = |n: usize, f: fn(usize) -> usize| if memgov::GOV.writes_wait() { f(n) } else { 0 };
        let caches: [&dyn Fn(usize) -> usize; 7] = [
            &|n| core.api.cache.shrink(n),
            &|n| index::STRUCTS.shrink(n),
            &crate::uagent::shrink,
            &crate::iploc::shrink,
            &crate::enrich::shrink,
            &|n| last(n, crate::ingest::shrink_regexes),
            &|n| last(n, crate::grok::shrink),
        ];
        let mut free = 0;
        for shrink in caches {
            if free < bytes {
                free += shrink(bytes - free);
            }
        }
        free
    }

    fn flush(&self) {
        let Some(core) = self.0.upgrade() else { return };
        // (never waits for the catalog: the thread has to go on measuring)
        let list: Vec<_> = match core.api.catalog.try_read() {
            Ok(c) => c.indices.values().cloned().collect(),
            Err(_) => return,
        };
        list.iter().for_each(|i| i.flush_for_memory());
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.open {
            if let Err(e) = self.end() {
                rdb_common::log!(Module::Core, Level::Error, "shutdown is not clean"; error = e.to_string().as_str());
            }
        }
    }
}

#[cfg(test)]
mod node_lock_tests {
    use super::*;

    #[test]
    fn a_second_server_waits_for_the_data_directory() {
        let dir = std::env::temp_dir().join(format!("ryntar-node-lock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let st = rdb_format::storage::LocalFs::new(&dir).unwrap();
        let first = lock_data_dir(&st, &dir, None).unwrap();
        // (only another server is one that uses it)
        std::fs::create_dir_all(dir.join("no/node.lock")).unwrap();
        let other = rdb_format::storage::LocalFs::new(dir.join("no")).unwrap();
        let e = lock_data_dir(&other, &dir, None).map(|_| ()).unwrap_err();
        assert!(!e.to_string().contains("another ryntar-server"), "{e}");
        // (a signal to stop ends the wait)
        let stop = AtomicBool::new(true);
        let e = lock_data_dir(&st, &dir, Some(&stop)).map(|_| ()).unwrap_err();
        assert!(e.to_string().contains("stopped while it waited"), "{e}");
        let (tx, rx) = rdb_common::sync::mpsc::channel();
        let d = dir.clone();
        let t = rdb_common::thread::spawn(move || {
            let st = rdb_format::storage::LocalFs::new(&d).unwrap();
            let l = lock_data_dir(&st, &d, None);
            tx.send(()).unwrap();
            l.map(|_| ())
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(700)).is_err(),
            "the second lock did not wait"
        );
        drop(first);
        rx.recv_timeout(Duration::from_secs(5))
            .expect("the second lock after the first was released");
        t.join().unwrap().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod origin_tests {
    use super::*;

    #[test]
    fn pages_of_other_sites_are_refused() {
        let req = |host: &str, origin: Option<&str>| http::Request {
            method: "POST".into(),
            path: "/_mcp".into(),
            query: vec![],
            headers: [("Host", Some(host)), ("Origin", origin)]
                .into_iter()
                .filter_map(|(k, v)| Some((k.to_string(), v?.to_string())))
                .collect(),
            body: vec![],
        };
        let ok = |host, origin, users| origin_allowed(&req(host, origin), &["https://app.example".into()], users, true);
        assert!(ok("localhost:9200", None, false));
        // (a page of a name that was pointed at this machine; one that is allowed; a listener others reach)
        assert!(!ok("evil.example:9200", None, false));
        assert!(ok("evil.example:9200", None, true));
        assert!(ok("app.example", None, false));
        assert!(origin_allowed(&req("db.svc:9200", None), &[], false, false));
        assert!(ok("localhost:9200", Some("http://localhost:9200"), false));
        assert!(ok("127.0.0.1:9200", Some("http://127.0.0.1:9200"), false));
        assert!(ok("[::1]:9200", Some("http://[::1]:9200"), false));
        assert!(ok("localhost:9200", Some("https://app.example"), false));
        assert!(!ok("localhost:9200", Some("https://evil.example"), true));
        assert!(!ok("localhost:9200", Some("null"), true));
        // (a name of another site that points here)
        assert!(!ok("evil.example:9200", Some("http://evil.example:9200"), false));
        assert!(ok("db.example:9200", Some("http://db.example:9200"), true));
    }
}
