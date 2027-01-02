//! Routes of an embedding program next to the Elasticsearch API, and the handle its code reaches the database by.
//!
//! What a route may be is decided when it is registered, from its pattern alone: the paths the API serves are told
//! apart by their first two segments ([`API_ROOTS`], `/{index}`, `/{index}/_endpoint`), so a pattern outside them
//! never takes a request away from the API, whatever indices exist.
use crate::auth::{self, Caller, Role};
use crate::embed::Core;
use crate::http;
use crate::settings::Error;
use rdb_common::sync::Arc;

/// First path segments the API serves (`route_local` in `api.rs`, `route` in `cluster.rs` and `snapshot.rs`, and
/// the probes, metrics and node-to-node endpoints). A test compares the list with the sources.
const API_ROOTS: &[&str] = &[
    "_alias",
    "_aliases",
    "_all",
    "_analyze",
    "_application",
    "_async_search",
    "_bulk",
    "_cache",
    "_cat",
    "_close",
    "_cluster",
    "_component_template",
    "_count",
    "_dashboard",
    "_data_stream",
    "_enrich",
    "_eql",
    "_field_caps",
    "_flush",
    "_forcemerge",
    "_health",
    "_health_report",
    "_ilm",
    "_index_template",
    "_inference",
    "_info",
    "_ingest",
    "_internal",
    "_kv",
    "_license",
    "_lifecycle",
    "_mapping",
    "_mcp",
    "_mget",
    "_monitoring",
    "_msearch",
    "_mtermvectors",
    "_nodes",
    "_open",
    "_pit",
    "_prometheus",
    "_query",
    "_query_rules",
    "_queue",
    "_rank_eval",
    "_recovery",
    "_refresh",
    "_reindex",
    "_remote",
    "_render",
    "_resolve",
    "_ryntar",
    "_script_context",
    "_script_language",
    "_scripts",
    "_search",
    "_search_shards",
    "_security",
    "_segments",
    "_settings",
    "_shard_stores",
    "_slm",
    "_snapshot",
    "_sql",
    "_ssl",
    "_stats",
    "_streams",
    "_synonyms",
    "_tasks",
    "_template",
    "_transform",
    "_validate",
    "_xpack",
];

pub(crate) type Handler = Box<dyn Fn(&Request<'_>) -> Response + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Segment {
    Literal(String),
    Param(String),
}

pub(crate) struct Route {
    method: String,
    segments: Vec<Segment>,
    /// The role a client needs to call the route.
    pub role: Role,
    handler: Handler,
}

impl Route {
    pub fn new(method: &str, pattern: &str, role: Option<Role>, handler: Handler) -> Result<Route, Error> {
        let fail = |why: &str| {
            Err(Error::Route(format!(
                "cannot register route [{method} {pattern}]: {why}"
            )))
        };
        if method.is_empty() || !method.bytes().all(|c| c.is_ascii_uppercase()) {
            return fail("the method must be in upper-case letters");
        }
        let Some(path) = pattern.strip_prefix('/') else {
            return fail("the path must start with a slash");
        };
        let mut segments: Vec<Segment> = Vec::new();
        for s in path.split('/') {
            let name = s.strip_prefix('{').and_then(|s| s.strip_suffix('}'));
            let text = name.unwrap_or(s);
            let plain = |c: u8| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.' | b'~');
            if text.is_empty() || !text.bytes().all(plain) {
                return fail("a segment must be {name} or consist of letters, digits and [_ - . ~]");
            }
            let segment = match name {
                Some(n) => Segment::Param(n.into()),
                None => Segment::Literal(s.into()),
            };
            if name.is_some() && segments.contains(&segment) {
                return fail("two parameters have the same name");
            }
            segments.push(segment);
        }
        match segments.as_slice() {
            [Segment::Param(_), ..] => return fail("the first segment must not be a parameter: it names an index"),
            [Segment::Literal(a), ..] if API_ROOTS.contains(&a.as_str()) => {
                return fail(&format!("the Elasticsearch API serves [/{a}]"));
            }
            [Segment::Literal(a)] if !a.starts_with('_') => {
                return fail(&format!(
                    "the Elasticsearch API serves [/{a}] as the index [{a}]; use a path of two segments or more, \
                     or one that starts with an underscore"
                ));
            }
            [Segment::Literal(a), Segment::Literal(b), ..] if b.starts_with('_') => {
                return fail(&format!(
                    "the Elasticsearch API serves [/{a}/{b}] as an endpoint of the index [{a}]"
                ));
            }
            _ => {}
        }
        let role = role.unwrap_or(match method {
            "GET" | "HEAD" => Role::Read,
            _ => Role::Admin,
        });
        Ok(Route {
            method: method.into(),
            segments,
            role,
            handler,
        })
    }

    /// Two routes of one method that match the same paths.
    fn same(&self, other: &Route) -> bool {
        self.method == other.method
            && self.segments.len() == other.segments.len()
            && self.segments.iter().zip(&other.segments).all(|p| match p {
                (Segment::Literal(a), Segment::Literal(b)) => a == b,
                (Segment::Param(_), Segment::Param(_)) => true,
                _ => false,
            })
    }

    fn matches(&self, path: &[String]) -> bool {
        self.segments.len() == path.len()
            && self.segments.iter().zip(path).enumerate().all(|(i, (s, p))| match s {
                Segment::Literal(l) => l == p,
                // `/{index}/_endpoint` stays with the API
                Segment::Param(_) => i != 1 || !p.starts_with('_'),
            })
    }

    /// The value of the parameter `name` in a path this route matches.
    fn param<'a>(&self, path: &'a [String], name: &str) -> Option<&'a str> {
        let at = self
            .segments
            .iter()
            .position(|s| matches!(s, Segment::Param(n) if n == name))?;
        path.get(at).map(String::as_str)
    }

    /// Runs the handler; a panic in it is answered with 500, as one in a handler of the API.
    pub fn call(&self, req: &http::Request, path: &[String], db: Database) -> http::Response {
        let req = Request {
            raw: req,
            path,
            route: self,
            db,
        };
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (self.handler)(&req).into_http()))
            .unwrap_or_else(http::panicked)
    }
}

/// What the routes of the program have for a request.
pub(crate) enum Found<'a> {
    /// Nothing: the request is the API's.
    Nothing,
    /// The route and the decoded segments of the path.
    Route(&'a Route, Vec<String>),
    /// Routes with this path, for these methods only.
    OtherMethods(String),
}

#[derive(Default)]
pub(crate) struct Routes(Vec<Route>);

impl Routes {
    pub fn new(mut routes: Vec<Route>) -> Result<Routes, Error> {
        for (i, r) in routes.iter().enumerate() {
            if routes[..i].iter().any(|o| o.same(r)) {
                let path: String = r
                    .segments
                    .iter()
                    .map(|s| match s {
                        Segment::Literal(l) => format!("/{l}"),
                        Segment::Param(p) => format!("/{{{p}}}"),
                    })
                    .collect();
                return Err(Error::Route(format!(
                    "cannot register route [{} {path}]: another route matches the same paths",
                    r.method
                )));
            }
        }
        // a literal segment goes before a parameter: `/shop/new` before `/shop/{id}`
        routes.sort_by_key(|r| {
            r.segments
                .iter()
                .map(|s| matches!(s, Segment::Param(_)))
                .collect::<Vec<bool>>()
        });
        Ok(Routes(routes))
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn find(&self, req: &http::Request) -> Found<'_> {
        let first = req.path.trim_matches('/').split('/').next().unwrap_or_default();
        // (the first segment is always a literal without escapes: most requests of the API end here)
        let starts = |r: &&Route| matches!(r.segments.first(), Some(Segment::Literal(l)) if l == first);
        if !self.0.iter().any(|r| starts(&r)) {
            return Found::Nothing;
        }
        let path = req.segments();
        let mut methods: Vec<&str> = Vec::new();
        for r in self.0.iter().filter(starts).filter(|r| r.matches(&path)) {
            if r.method == req.method {
                return Found::Route(r, path);
            }
            methods.push(&r.method);
        }
        if methods.is_empty() {
            return Found::Nothing;
        }
        methods.sort_unstable();
        Found::OtherMethods(methods.join(", "))
    }
}

/// The answer to a request whose path has routes for `allowed` only.
pub(crate) fn wrong_method(req: &http::Request, allowed: &str) -> http::Response {
    let reason = format!(
        "Incorrect HTTP method for uri [{}] and method [{}], allowed: [{allowed}]",
        req.path, req.method
    );
    let mut r = http::Response::json(405, http::error_body(405, "illegal_argument_exception", &reason));
    r.headers.push(("Allow".into(), allowed.into()));
    r
}

/// A request to a route of the program.
pub struct Request<'a> {
    raw: &'a http::Request,
    path: &'a [String],
    route: &'a Route,
    db: Database,
}

impl Request<'_> {
    pub fn method(&self) -> &str {
        &self.raw.method
    }
    /// The path without the query string, decoded except `%2F` and `%25`.
    pub fn path(&self) -> &str {
        &self.raw.path
    }
    /// The decoded value of `{name}` in the pattern of the route.
    pub fn path_param(&self, name: &str) -> Option<&str> {
        self.route.param(self.path, name)
    }
    /// The decoded value of a query parameter; the last one if it is given more than once.
    pub fn query_param(&self, name: &str) -> Option<&str> {
        self.raw.param(name)
    }
    /// All query parameters, decoded, in the order of the request.
    pub fn query(&self) -> &[(String, String)] {
        &self.raw.query
    }
    /// The value of a header; the case of its name does not matter.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.raw.header(name)
    }
    /// All headers in the order of the request.
    pub fn headers(&self) -> &[(String, String)] {
        &self.raw.headers
    }
    /// The body, decompressed.
    pub fn body(&self) -> &[u8] {
        &self.raw.body
    }
    /// The name of the client's credential; `None` when the server runs without authentication.
    pub fn user(&self) -> Option<&str> {
        self.db.caller.as_ref().map(|c| c.name.as_str())
    }
    /// The database with the permissions of the client that sent this request.
    pub fn database(&self) -> &Database {
        &self.db
    }
}

/// A response: of a route of the program, or of the API to a request made through a [`Database`].
#[derive(Clone, Debug)]
pub struct Response {
    status: u16,
    content_type: &'static str,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Response {
    pub fn new(status: u16, content_type: &'static str, body: impl Into<Vec<u8>>) -> Response {
        Response {
            status,
            content_type,
            headers: Vec::new(),
            body: body.into(),
        }
    }
    /// A response with a JSON body (the bytes are sent as they are).
    pub fn json(status: u16, body: impl Into<Vec<u8>>) -> Response {
        Response::new(status, "application/json", body)
    }
    pub fn text(status: u16, body: impl Into<Vec<u8>>) -> Response {
        Response::new(status, "text/plain; charset=UTF-8", body)
    }
    /// An error in the shape of the Elasticsearch API.
    pub fn error(status: u16, kind: &str, reason: &str) -> Response {
        Response::json(status, http::error_body(status, kind, reason))
    }
    /// Adds a header. The server sets `content-type`, `content-length`, `content-encoding` and `connection`.
    pub fn header(mut self, name: &str, value: &str) -> Response {
        self.headers.push((name.into(), value.into()));
        self
    }
    pub fn status(&self) -> u16 {
        self.status
    }
    /// The status is 2xx.
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
    pub fn body(&self) -> &[u8] {
        &self.body
    }
    pub fn into_body(self) -> Vec<u8> {
        self.body
    }
    pub(crate) fn content_type(&self) -> &str {
        self.content_type
    }

    fn from_http(r: http::Response) -> Response {
        Response {
            status: r.status,
            content_type: r.content_type,
            headers: r.headers,
            body: r.body,
        }
    }

    /// A response the HTTP layer cannot send as it is (a status out of range, a header that would break the framing
    /// or add another one) becomes an error.
    fn into_http(self) -> http::Response {
        let token = |n: &str| {
            !n.is_empty()
                && n.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c))
        };
        let own = [
            "content-type",
            "content-length",
            "content-encoding",
            "connection",
            "transfer-encoding",
        ];
        let bad = self.headers.iter().find(|(k, v)| {
            !token(k) || v.chars().any(char::is_control) || own.iter().any(|o| k.eq_ignore_ascii_case(o))
        });
        let wrong = if !(200..=599).contains(&self.status) {
            Some(format!("status [{}]", self.status))
        } else if matches!(self.status, 204 | 304) && !self.body.is_empty() {
            Some(format!("body: status [{}] has none", self.status))
        } else {
            bad.map(|(k, _)| format!("header [{}]", k.escape_debug()))
        };
        if let Some(what) = wrong {
            let reason = format!("the handler of the route returned a response with an invalid {what}");
            return http::Response::json(500, http::error_body(500, "exception", &reason));
        }
        let mut r = http::Response::json(self.status, self.body);
        r.content_type = self.content_type;
        r.headers = self.headers;
        r
    }
}

/// `s` as one segment of a path given to [`Database::request`] (a document id or an index name from outside).
pub fn encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The database inside the process: requests of the Elasticsearch API without a connection, with fixed
/// permissions: those of the client of a route ([`Request::database`]), or those of a role the program names
/// ([`crate::Server::database`]).
#[derive(Clone)]
pub struct Database {
    core: Arc<Core>,
    /// `None`: authentication is off, or the program's own handle
    caller: Option<Arc<Caller>>,
    role: Role,
}

impl Database {
    pub(crate) fn new(core: Arc<Core>, caller: Option<Arc<Caller>>, role: Role) -> Database {
        Database { core, caller, role }
    }

    /// Executes a request of the Elasticsearch API and returns its response. `target` is the path with an optional
    /// query string, escaped as in a URL ([`encode_segment`]); an empty body is no body.
    ///
    /// The request is handled as one that came over HTTP, with these differences: it needs no `Authorization`,
    /// the permissions of this handle decide instead (a request that needs more is answered with 403); it takes no place
    /// in the admission queue and is not checked against the body size limit; the probes, the metrics endpoint,
    /// the node-to-node endpoints and the routes of the program are not reachable. It runs on the calling thread,
    /// and within a route its stages are part of the trace and the slow log line of the route's request.
    pub fn request(&self, method: &str, target: &str, body: impl Into<Vec<u8>>) -> Response {
        // (the caller may be in work of which nothing is refused, and nothing but its own memory limits a target)
        let made = crate::api::guarded_reading(|| {
            let (path, query) = http::parse_target(target);
            Ok(http::Request {
                method: method.to_ascii_uppercase(),
                path,
                query,
                headers: Vec::new(),
                body: body.into(),
            })
        });
        let req = match made {
            Ok(req) => req,
            Err(e) => return Response::from_http(http::refusal(&e)),
        };
        let name = self.caller.as_ref().map_or("embedding program", |c| c.name.as_str());
        let by_index = self.caller.as_ref().is_some_and(|c| c.limited());
        if let Some(denied) = auth::check_internal(&req, name, self.role, by_index) {
            return Response::from_http(denied);
        }
        // (the thread may be one the program made, or be in a request of another client)
        let _scope = crate::scope::enter(self.caller.clone());
        Response::from_http(self.core.execute(&req))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(method: &str, pattern: &str) -> Result<Route, Error> {
        Route::new(method, pattern, None, Box::new(|_| Response::text(200, "")))
    }

    fn request(method: &str, path: &str) -> http::Request {
        let (path, query) = http::parse_target(path);
        http::Request {
            method: method.into(),
            path,
            query,
            headers: vec![],
            body: vec![],
        }
    }

    /// Every endpoint name the sources of the router start a path pattern with is in `API_ROOTS`.
    #[test]
    fn api_roots_cover_the_router() {
        let pattern = regex::Regex::new(r#"\[\s*"(_[a-z_]+)""#).unwrap();
        let mut found = crate::btree::BTreeSet::new();
        for source in [
            include_str!("api.rs"),
            include_str!("cluster.rs"),
            include_str!("snapshot.rs"),
            include_str!("obs.rs"),
        ] {
            for line in source
                .lines()
                .filter(|l| l.contains("=>") || l.trim_start().starts_with('|'))
            {
                for c in pattern.captures_iter(line) {
                    found.insert(c[1].to_string());
                }
            }
        }
        assert!(found.len() > 35, "{found:?}");
        let missing: Vec<&String> = found.iter().filter(|f| !API_ROOTS.contains(&f.as_str())).collect();
        assert!(missing.is_empty(), "{missing:?}");
    }

    #[test]
    fn paths_of_the_api_are_refused() {
        for p in [
            "/_search",
            "/_search/mine",
            "/_internal/x",
            "/_health/mine",
            "/_all",
            "/products",
            "/{index}",
            "/{index}/top",
            "/products/_search",
            "/_shop/_search",
            "/products/_anything/x",
            "",
            "/",
            "/shop//x",
            "/shop/a b",
            "/shop/<x>",
            "/shop/a%2Fb",
            "/shop/{}",
            "/shop/{a}/{a}",
            "shop/x",
        ] {
            assert!(matches!(route("GET", p), Err(Error::Route(_))), "{p}");
        }
        assert!(route("get", "/shop/x").is_err());
        for p in ["/_shop", "/shop/top", "/shop/{id}", "/_shop/{id}/x", "/shop/x/_y"] {
            assert!(route("GET", p).is_ok(), "{p}");
        }
    }

    #[test]
    fn lookup() {
        let routes = |l: &[(&str, &str)]| Routes::new(l.iter().map(|(m, p)| route(m, p).unwrap()).collect());
        assert!(routes(&[("GET", "/s/{a}"), ("GET", "/s/{b}")]).is_err());
        let r = routes(&[
            ("GET", "/s/{id}"),
            ("GET", "/s/new"),
            ("POST", "/s/{id}"),
            ("GET", "/s/{id}/x/{n}"),
        ])
        .unwrap();
        let hit = |m: &str, p: &str| match r.find(&request(m, p)) {
            Found::Nothing => "api".to_string(),
            Found::OtherMethods(m) => format!("405 {m}"),
            Found::Route(r, path) => format!("{:?} {:?}", r.param(&path, "id"), r.param(&path, "n")),
        };
        assert_eq!(hit("GET", "/s/new"), "None None");
        assert_eq!(hit("GET", "/s/a%2Fb%20c/"), "Some(\"a/b c\") None");
        assert_eq!(hit("GET", "/s/1/x/2"), "Some(\"1\") Some(\"2\")");
        assert_eq!(hit("PUT", "/s/1"), "405 GET, POST");
        // an endpoint of the index `s` is the API's even where a parameter stands
        assert_eq!(hit("GET", "/s/_search"), "api");
        assert_eq!(hit("GET", "/s/%5Fsearch"), "api");
        assert_eq!(hit("GET", "/s"), "api");
        assert_eq!(hit("GET", "/t/new"), "api");
    }

    #[test]
    fn roles() {
        let role = |m: &str, p: &str| route(m, p).unwrap().role;
        assert_eq!(role("GET", "/shop/top"), Role::Read);
        assert_eq!(role("GET", "/_shop/top"), Role::Read);
        assert_eq!(role("POST", "/shop/top"), Role::Admin);
        assert_eq!(role("POST", "/_shop/{id}"), Role::Admin);
        assert_eq!(role("DELETE", "/shop/{id}"), Role::Admin);
        // an endpoint name deeper in the path does not lower the role
        assert_eq!(role("POST", "/shop/x/_search"), Role::Admin);
    }

    #[test]
    fn responses_that_cannot_be_sent() {
        let status = |r: Response| r.into_http().status;
        assert_eq!(status(Response::text(204, "")), 204);
        assert_eq!(status(Response::text(42, "")), 500);
        assert_eq!(status(Response::text(200, "").header("X-A", "b")), 200);
        assert_eq!(status(Response::text(200, "").header("X-A", "b\r\nX: c")), 500);
        assert_eq!(status(Response::text(200, "").header("X A", "b")), 500);
        assert_eq!(status(Response::text(200, "").header("Content-Length", "1")), 500);
    }

    #[test]
    fn segment_encoding_round_trips() {
        for id in ["a", "a/b", "50%", "ü x?&#", "%2F"] {
            let r = request("GET", &format!("/i/_doc/{}", encode_segment(id)));
            assert_eq!(r.segments()[2], id);
        }
    }
}
