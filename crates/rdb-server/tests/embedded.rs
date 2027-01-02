//! The library started inside a process, through its public interface only.
use rdb_server::{encode_segment, Config, Credential, Error, HttpLimits, Response, Role, Server};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// One server runs in a process at a time, and tests run side by side.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(|p| p.into_inner())
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let d = std::env::temp_dir().join(format!("ryntar-embedded-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        Dir(d)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn config(dir: &Path) -> Config {
    Config {
        http_addr: "127.0.0.1:0".into(),
        data_dir: dir.into(),
        memory_limit: Some(256 << 20),
        threads: 2,
        drain_timeout: Duration::from_secs(60),
        ..Config::default()
    }
}

fn credential(name: &str, role: Role) -> Credential {
    Credential::new(name, "secret", role)
}

/// One request on a connection of its own: the status and the body.
fn call(server: &Server, user: Option<&str>, method: &str, path: &str, body: &str) -> (u16, Value) {
    let (status, _, text) = raw(server, user, method, path, body);
    (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

fn raw(server: &Server, user: Option<&str>, method: &str, path: &str, body: &str) -> (u16, String, String) {
    use base64::Engine;
    let auth = user.map_or(String::new(), |u| {
        let token = base64::engine::general_purpose::STANDARD.encode(format!("{u}:secret"));
        format!("Authorization: Basic {token}\r\n")
    });
    let mut c = std::net::TcpStream::connect(server.addr()).expect("connect");
    c.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth}Connection: close\r\n{}Content-Length: {}\r\n\r\n",
        if body.is_empty() {
            ""
        } else {
            "Content-Type: application/json\r\n"
        },
        body.len()
    );
    let _ = c.write_all(head.as_bytes());
    let _ = c.write_all(body.as_bytes());
    let mut out = String::new();
    c.read_to_string(&mut out).expect("response");
    let (head, text) = out.split_once("\r\n\r\n").expect("head");
    let status = head.split(' ').nth(1).and_then(|s| s.parse().ok()).expect("status");
    (status, head.to_string(), text.to_string())
}

fn count(server: &Server, index: &str) -> Value {
    let r = server
        .database(Role::Read)
        .request("GET", &format!("/{index}/_count"), "");
    serde_json::from_slice::<Value>(r.body()).unwrap()["count"].clone()
}

#[test]
fn own_routes_next_to_the_api_and_data_after_a_restart() {
    let _one = alone();
    let dir = Dir::new("routes");
    let server = Server::builder(config(&dir.0))
        .route("GET", "/shop/names/{id}", |req| {
            let id = encode_segment(req.path_param("id").unwrap());
            let r = req.database().request("GET", &format!("/goods/_doc/{id}"), "");
            if !r.is_success() {
                return r;
            }
            let doc: Value = serde_json::from_slice(r.body()).unwrap();
            let suffix = req.query_param("suffix").unwrap_or("");
            Response::text(200, format!("{}{suffix}", doc["_source"]["name"].as_str().unwrap()))
                .header("X-Agent", req.header("x-agent").unwrap_or("none"))
        })
        .route("POST", "/shop/echo", |req| Response::json(201, req.body()))
        .route("GET", "/shop/panic", |_| panic!("a bug in the program"))
        .start()
        .unwrap();
    assert_ne!(server.addr().port(), 0);

    let mapping = r#"{"mappings":{"properties":{"parts":{"type":"nested"}}}}"#;
    assert_eq!(call(&server, None, "PUT", "/goods", mapping).0, 200);
    // the API over HTTP, the routes, and the API inside the process see the same data
    let (s, _) = call(
        &server,
        None,
        "PUT",
        "/goods/_doc/a%2Fb?refresh=true",
        r#"{"name":"lamp"}"#,
    );
    assert_eq!(s, 201);
    let (s, head, text) = raw(&server, None, "GET", "/shop/names/a%2Fb?suffix=%21", "");
    assert_eq!((s, text.as_str()), (200, "lamp!"));
    assert!(head.contains("X-Agent: none"), "{head}");
    assert_eq!(call(&server, None, "GET", "/shop/names/none", "").0, 404);
    assert_eq!(
        call(&server, None, "POST", "/shop/echo", r#"{"a":1}"#),
        (201, json!({"a": 1}))
    );
    assert_eq!(call(&server, None, "PUT", "/shop/echo", "").0, 405);
    // what is not a route is the API's, with the API's errors
    assert_eq!(call(&server, None, "GET", "/shop/_count", "").0, 404);
    assert_eq!(call(&server, None, "GET", "/goods/_count", "").1["count"], 1);
    assert_eq!(call(&server, None, "GET", "/", "").1["version"]["number"], "9.5.7");

    // a panicking handler: 500, and the server goes on
    for _ in 0..3 {
        let (s, v) = call(&server, None, "GET", "/shop/panic", "");
        assert_eq!((s, &v["status"]), (500, &json!(500)));
    }
    assert_eq!(count(&server, "goods"), 1);
    // requests of routes are counted as the others are
    let (_, _, metrics) = raw(&server, None, "GET", "/_prometheus/metrics", "");
    let counted = |status: u16| {
        metrics.lines().any(|l| {
            l.starts_with("ryntar_http_requests_total{")
                && l.contains("\"app\"")
                && l.contains(&format!("\"{status}\""))
        })
    };
    assert!(counted(200) && counted(500), "{metrics}");

    // written and not refreshed: the shutdown writes it out
    let r = server
        .database(Role::Write)
        .request("PUT", "/goods/_doc/2", r#"{"name":"desk","parts":[{"n":1}]}"#);
    assert_eq!(r.status(), 201, "{}", String::from_utf8_lossy(r.body()));
    let uuid = call(&server, None, "GET", "/", "").1["cluster_uuid"].clone();
    assert!(uuid.as_str().is_some_and(|u| u.len() == 20), "{uuid}");
    let late = server.database(Role::Admin);
    let addr = server.addr();
    let idle = std::net::TcpStream::connect(addr).unwrap();
    server.shutdown().unwrap();
    assert_eq!(late.request("GET", "/goods/_count", "").status(), 503);
    assert!(std::net::TcpStream::connect(addr).is_err(), "the port is closed");
    drop(idle);

    let server = Server::builder(config(&dir.0)).start().unwrap();
    assert_eq!(count(&server, "goods"), 2);
    assert_eq!(call(&server, None, "GET", "/", "").1["cluster_uuid"], uuid);
    let (s, v) = call(&server, None, "GET", "/goods/_doc/2", "");
    assert_eq!((s, &v["_source"]["name"]), (200, &json!("desk")));
    let (_, v) = call(
        &server,
        None,
        "POST",
        "/goods/_search",
        r#"{"query":{"match":{"name":"lamp"}}}"#,
    );
    assert_eq!(v["hits"]["total"]["value"], 1);
    let nested = r#"{"query":{"nested":{"path":"parts","query":{"term":{"parts.n":1}}}}}"#;
    let (_, v) = call(&server, None, "POST", "/goods/_search", nested);
    assert_eq!(v["hits"]["hits"][0]["_id"], "2", "{v}");
    // an end by drop is a shutdown too
    drop(server);
    let server = Server::builder(config(&dir.0)).start().unwrap();
    assert_eq!(count(&server, "goods"), 2);
    server.shutdown().unwrap();
}

#[test]
fn permissions_of_routes_and_of_requests_inside() {
    let _one = alone();
    let dir = Dir::new("auth");
    let write = |req: &rdb_server::Request<'_>| {
        req.database().request(
            "PUT",
            "/notes/_doc/1?refresh=true",
            format!("{{\"by\":{:?}}}", req.user().unwrap_or("-")),
        )
    };
    let server = Server::builder(Config {
        credentials: vec![
            credential("reader", Role::Read),
            credential("writer", Role::Write),
            credential("root", Role::Admin),
        ],
        ..config(&dir.0)
    })
    .route("GET", "/app/whoami", |req| {
        Response::text(200, req.user().unwrap_or("-"))
    })
    .route("POST", "/app/write", write)
    .route_for(Role::Read, "POST", "/app/write-open", write)
    .route_for(Role::Read, "GET", "/app/internal", |req| {
        req.database().request("GET", "/_internal/state", "")
    })
    .start()
    .unwrap();

    // without credentials or with wrong ones a route is closed
    assert_eq!(call(&server, None, "GET", "/app/whoami", "").0, 401);
    assert_eq!(call(&server, Some("nobody"), "GET", "/app/whoami", "").0, 401);
    assert_eq!(call(&server, None, "GET", "/app/unknown", "").0, 401);
    assert_eq!(raw(&server, Some("reader"), "GET", "/app/whoami", "").2, "reader");
    // a route that is not a GET needs the admin role unless it names another
    assert_eq!(call(&server, Some("writer"), "POST", "/app/write", "").0, 403);
    assert_eq!(call(&server, Some("root"), "POST", "/app/write", "").0, 201);
    // a route open to readers does not let them write through it
    let (s, v) = call(&server, Some("reader"), "POST", "/app/write-open", "");
    assert_eq!((s, &v["error"]["type"]), (403, &json!("security_exception")));
    assert_eq!(call(&server, Some("writer"), "POST", "/app/write-open", "").0, 200);
    let (_, v) = call(&server, Some("reader"), "GET", "/notes/_doc/1", "");
    assert_eq!(v["_source"]["by"], "writer");
    // node-to-node endpoints are closed inside too
    assert_eq!(call(&server, Some("root"), "GET", "/app/internal", "").0, 403);

    // the program's own handle has the role it was made with
    let read = server.database(Role::Read);
    assert_eq!(read.request("GET", "/notes/_doc/1", "").status(), 200);
    assert_eq!(read.request("DELETE", "/notes", "").status(), 403);
    assert_eq!(
        server.database(Role::Admin).request("DELETE", "/notes", "").status(),
        200
    );
    server.shutdown().unwrap();

    // the credentials go with the server they were given to
    let server = Server::builder(config(&dir.0)).start().unwrap();
    assert_eq!(call(&server, None, "GET", "/", "").0, 200);
    assert_eq!(server.database(Role::Read).request("PUT", "/x", "").status(), 403);
    server.shutdown().unwrap();
}

#[test]
fn only_the_probes_are_open_without_credentials() {
    let _one = alone();
    let dir = Dir::new("health");
    let server = Server::builder(Config {
        credentials: vec![credential("ops", Role::Admin), credential("reader", Role::Read)],
        ..config(&dir.0)
    })
    .start()
    .expect("start");
    let doc = "{\"index\":{\"_index\":\"secret\",\"_id\":\"1\"}}\n{\"a\":1}\n";
    assert_eq!(call(&server, Some("ops"), "POST", "/_bulk?refresh=true", doc).0, 200);
    for p in ["/_health/live", "/_health/ready"] {
        assert_eq!(call(&server, None, "GET", p, "").0, 200, "{p}");
    }
    let del = "{\"delete\":{\"_index\":\"secret\",\"_id\":\"1\"}}\n";
    for (m, p, body) in [
        ("POST", "/_health/_bulk", del),
        ("POST", "//_health/_bulk", del),
        ("POST", "/_health/_msearch", "{\"index\":\"secret\"}\n{}\n"),
        ("POST", "/_health/_mget", r#"{"docs":[{"_index":"secret","_id":"1"}]}"#),
        ("GET", "/_health/live/_search", ""),
    ] {
        assert_eq!(call(&server, None, m, p, body).0, 401, "{m} {p}");
    }
    assert_eq!(call(&server, Some("reader"), "POST", "/_health/_bulk", del).0, 403);
    // a reader does not reach the users through a date math name
    let user = r#"{"password":"abcdef","roles":["superuser"]}"#;
    assert_eq!(
        call(&server, Some("reader"), "PUT", "/%3C_security%3E/user/_search", user).0,
        400
    );
    assert_eq!(call(&server, Some("ops"), "GET", "/secret/_doc/1", "").0, 200);
    // deeply nested private keys of the JSON library do not end the process
    let deep = "{\"$serde_json::private::RawValue\":".repeat(5000) + "1" + &"}".repeat(5000);
    assert!(call(&server, Some("reader"), "POST", "/_search", &deep).0 >= 400);
    assert_eq!(call(&server, None, "GET", "/_health/live", "").0, 200);
}

#[test]
fn roles_on_indices_apply_to_routes_and_inside() {
    let _one = alone();
    let dir = Dir::new("scoped");
    let conf = Config {
        credentials: vec![
            credential("shop", Role::None).on(Role::Write, ["orders-*"]),
            credential("root", Role::Admin),
        ],
        ..config(&dir.0)
    };
    let server = Server::builder(conf)
        .route("GET", "/app/reader", |_| {
            Response::text(200, "for readers of everything")
        })
        .route_for(Role::None, "GET", "/app/{index}/count", |req| {
            let i = encode_segment(req.path_param("index").unwrap());
            req.database().request("GET", &format!("/{i}/_count"), "")
        })
        .start()
        .unwrap();
    for i in ["orders-1", "secret"] {
        let path = format!("/{i}/_doc/1?refresh=true");
        assert_eq!(call(&server, Some("root"), "PUT", &path, "{}").0, 201);
    }
    let shop = Some("shop");
    assert_eq!(call(&server, shop, "PUT", "/orders-1/_doc/2?refresh=true", "{}").0, 201);
    assert_eq!(call(&server, shop, "PUT", "/secret/_doc/2", "{}").0, 403);
    assert_eq!(call(&server, shop, "GET", "/_count", "").1["count"], 2);
    assert_eq!(call(&server, shop, "GET", "/app/orders-1/count", "").1["count"], 2);
    assert_eq!(call(&server, shop, "GET", "/app/*/count", "").1["count"], 2);
    let (s, v) = call(&server, shop, "GET", "/app/secret/count", "");
    assert_eq!((s, &v["error"]["type"]), (403, &json!("security_exception")), "{v}");
    assert_eq!(call(&server, shop, "GET", "/app/reader", "").0, 403);
    assert_eq!(call(&server, shop, "GET", "/_prometheus/metrics", "").0, 403);
    assert_eq!(call(&server, shop, "GET", "/", "").0, 403);
    assert_eq!(call(&server, None, "GET", "/_count", "").0, 401);
    // the permissions of one request do not stay for the next one of the same thread, nor for the program
    assert_eq!(count(&server, "secret"), 1);
    server.shutdown().unwrap();
}

#[test]
fn the_dashboard_is_for_those_who_may_look() {
    let _one = alone();
    let dir = Dir::new("dashboard");
    let conf = Config {
        credentials: vec![
            credential("looker", Role::Monitor),
            credential("shop", Role::None).on(Role::Admin, ["orders-*"]),
            credential("root", Role::Admin),
        ],
        ..config(&dir.0)
    };
    let server = Server::builder(conf).start().unwrap();
    let docs: String = (0..20)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{}}\n"))
        .collect();
    assert_eq!(
        call(&server, Some("root"), "POST", "/orders-1/_bulk?refresh=true", &docs).0,
        200
    );
    assert_eq!(
        call(&server, Some("root"), "DELETE", "/orders-1/_doc/3?refresh=true", "").0,
        200
    );
    assert_eq!(call(&server, Some("root"), "GET", "/orders-1/_search", "").0, 200);

    let pages = ["", "/app.css", "/app.js", "/nodes", "/indices"].map(|p| format!("/_dashboard{p}"));
    for p in &pages {
        let (status, head, _) = raw(&server, None, "GET", p, "");
        assert_eq!(status, 401, "{p}");
        // (the browser asks for a name and a password by itself)
        assert!(head.to_lowercase().contains("www-authenticate: basic"), "{p}: {head}");
        assert_eq!(raw(&server, Some("shop"), "GET", p, "").0, 403, "{p}");
        assert_eq!(raw(&server, Some("looker"), "GET", p, "").0, 200, "{p}");
    }
    let looker = Some("looker");
    let (_, head, page) = raw(&server, looker, "GET", "/_dashboard", "");
    assert!(
        head.contains("text/html") && page.starts_with("<!doctype html>"),
        "{head}"
    );
    assert!(
        head.contains("default-src 'none'") && head.contains("frame-ancestors 'none'"),
        "{head}"
    );
    assert_eq!(raw(&server, looker, "GET", "/_dashboard/", "").0, 301);
    // a browser gets words where the page is refused, and a way to give another name
    let browse = |user: &str, path: &str| {
        use base64::Engine;
        let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:secret"));
        let mut c = std::net::TcpStream::connect(server.addr()).expect("connect");
        c.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        let head = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\nAccept: text/html,*/*\r\nConnection: close\r\n\r\n"
        );
        c.write_all(head.as_bytes()).unwrap();
        let mut out = String::new();
        c.read_to_string(&mut out).expect("response");
        out.to_lowercase()
    };
    let no = browse("shop", "/_dashboard");
    assert!(
        no.starts_with("http/1.1 403") && no.contains("href=\"_dashboard/sign-in\""),
        "{no}"
    );
    let no = browse("shop", "/_dashboard/sign-in");
    assert!(
        no.starts_with("http/1.1 401") && no.contains("www-authenticate: basic") && no.contains("href=\"sign-in\""),
        "{no}"
    );
    let yes = browse("looker", "/_dashboard/sign-in");
    assert!(
        yes.starts_with("http/1.1 303") && yes.contains("location: ../_dashboard"),
        "{yes}"
    );
    assert_eq!(call(&server, looker, "GET", "/_dashboard/zzz", "").0, 404);
    assert_eq!(call(&server, looker, "GET", "/_dashboard/nodes?since=x", "").0, 400);

    let (_, v) = call(&server, looker, "GET", "/_dashboard/indices", "");
    let i = &v["indices"][0];
    assert_eq!(
        (&v["count"], &v["docs"], &i["name"]),
        (&json!(1), &json!(19), &json!("orders-1")),
        "{v}"
    );
    assert_eq!(i["shards"][0]["written"], 21, "{v}");
    // (one that is closed counts for the colour as it does for the health, so it is there, and named)
    let root = Some("root");
    let more = r#"{"settings":{"number_of_replicas":1}}"#;
    assert_eq!(call(&server, root, "PUT", "/shut", more).0, 200);
    assert_eq!(call(&server, root, "POST", "/shut/_close", "").0, 200);
    let (_, v) = call(&server, looker, "GET", "/_dashboard/indices?find=SHUT", "");
    assert_eq!((&v["count"], &v["found"]), (&json!(2), &json!(1)), "{v}");
    assert_eq!(v["indices"][0]["closed"], true, "{v}");
    let names = v["trouble"]["yellow"]["names"].as_array().expect("the names");
    assert!(names.contains(&json!("shut")), "{v}");

    let (_, v) = call(&server, looker, "GET", "/_dashboard/nodes", "");
    let n = &v["nodes"][0];
    assert_eq!(
        (&v["clustered"], &v["joined"], &v["away"]),
        (&json!(false), &json!(true), &json!([])),
        "{v}"
    );
    assert!(n["error"].is_null() && n["memory"]["used"].as_u64() > Some(0), "{v}");
    assert_eq!(n["searches"][0][2], 1, "{v}");
    // the first sample is there after 5 seconds, and only those that are asked for are told
    let end = std::time::Instant::now() + Duration::from_secs(30);
    let at = loop {
        let (_, v) = call(&server, looker, "GET", "/_dashboard/nodes", "");
        if let Some(at) = v["nodes"][0]["history"]["at"]
            .as_array()
            .and_then(|l| l.last()?.as_u64())
        {
            break at;
        }
        assert!(std::time::Instant::now() < end, "no sample: {v}");
        std::thread::sleep(Duration::from_millis(200));
    };
    let (_, v) = call(&server, looker, "GET", &format!("/_dashboard/nodes?since={at}"), "");
    let after = v["nodes"][0]["history"]["at"].as_array().unwrap();
    assert!(after.iter().all(|t| t.as_u64() > Some(at)), "{v}");
    let recent = format!("/_dashboard/nodes?since={}", at - 1);
    let (_, v) = call(&server, looker, "GET", &recent, "");
    assert_eq!(v["nodes"][0]["history"]["at"][0], at, "{v}");
    server.shutdown().unwrap();
}

#[test]
fn refused_starts_leave_the_process_free() {
    let _one = alone();
    let dir = Dir::new("refused");
    let other = Dir::new("refused-other");
    let ok = |_: &rdb_server::Request<'_>| Response::text(200, "");
    for path in ["/_search", "/goods", "/goods/_search", "/{x}/y"] {
        let r = Server::builder(config(&dir.0)).route("GET", path, ok).start();
        assert!(matches!(&r, Err(Error::Route(m)) if m.contains(path)), "{path}");
    }
    let twice = Server::builder(config(&dir.0))
        .route("GET", "/a/{x}", ok)
        .route("GET", "/a/{y}", ok)
        .start();
    assert!(matches!(twice, Err(Error::Route(_))));
    let small = Config {
        memory_limit: Some(1),
        ..config(&dir.0)
    };
    assert!(matches!(Server::builder(small).start(), Err(Error::Config(_))));
    assert!(!dir.0.exists(), "a refused start touches no data");

    let server = Server::builder(config(&dir.0)).start().unwrap();
    assert_eq!(call(&server, None, "PUT", "/goods/_doc/1?refresh=true", "{}").0, 201);
    // a second server in the process, with a data directory of its own
    let second = Server::builder(config(&other.0)).start();
    assert!(matches!(&second, Err(Error::AlreadyRunning(m)) if m.contains("one at a time")));
    assert_eq!(count(&server, "goods"), 1);
    server.shutdown().unwrap();

    // an address in use: the data is closed untouched
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = Config {
        http_addr: taken.local_addr().unwrap().to_string(),
        ..config(&dir.0)
    };
    assert!(matches!(Server::builder(busy).start(), Err(Error::Listen(_))));
    let server = Server::builder(config(&dir.0)).start().unwrap();
    assert_eq!(count(&server, "goods"), 1);
    server.shutdown().unwrap();
}

#[test]
fn snapshots_across_servers_of_one_process() {
    let _one = alone();
    let (a, b, repo) = (Dir::new("snap-a"), Dir::new("snap-b"), Dir::new("snap-repo"));
    std::fs::create_dir_all(&repo.0).unwrap();
    let with_repo = |dir: &Dir| Config {
        path_repo: vec![repo.0.to_str().unwrap().into()],
        ..config(&dir.0)
    };
    let def = |rate: &str| {
        let location = repo.0.join("r");
        json!({"type": "fs", "settings": {"location": location, "max_snapshot_bytes_per_sec": rate}}).to_string()
    };
    let server = Server::builder(with_repo(&a)).start().unwrap();
    let docs: String = (0..2000)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i},\"t\":\"word{i} and more\"}}\n"))
        .collect();
    assert_eq!(call(&server, None, "POST", "/goods/_bulk?refresh=true", &docs).0, 200);
    assert_eq!(call(&server, None, "PUT", "/_snapshot/r", &def("40mb")).0, 200);
    let (s, r) = call(&server, None, "PUT", "/_snapshot/r/one?wait_for_completion=true", "");
    assert_eq!((s, &r["snapshot"]["state"]), (200, &json!("SUCCESS")), "{r}");

    let big: String = (0..100_000).map(|i| format!("w{} ", i * 7919 % 100_003)).collect();
    // a snapshot that would take minutes does not hold up the shutdown, and is not there afterwards
    assert_eq!(
        call(
            &server,
            None,
            "PUT",
            "/other/_doc/1?refresh=true",
            &json!({"t": big}).to_string()
        )
        .0,
        201
    );
    assert_eq!(call(&server, None, "PUT", "/_snapshot/r", &def("1kb")).0, 200);
    assert_eq!(call(&server, None, "PUT", "/_snapshot/r/slow", "").0, 200);
    let t = Instant::now();
    server.shutdown().unwrap();
    assert!(t.elapsed() < Duration::from_secs(45), "{:?}", t.elapsed());

    // the next server of the process: its own data, the repository of the first one
    let server = Server::builder(with_repo(&b)).start().unwrap();
    assert_eq!(call(&server, None, "GET", "/_snapshot", "").1, json!({}));
    assert_eq!(call(&server, None, "PUT", "/_snapshot/r", &def("40mb")).0, 200);
    let (_, r) = call(&server, None, "GET", "/_snapshot/r/_all", "");
    assert_eq!(
        (&r["total"], &r["snapshots"][0]["snapshot"]),
        (&json!(1), &json!("one")),
        "{r}"
    );
    let (s, r) = call(
        &server,
        None,
        "POST",
        "/_snapshot/r/one/_restore?wait_for_completion=true",
        "",
    );
    assert_eq!((s, &r["snapshot"]["indices"]), (200, &json!(["goods"])), "{r}");
    assert_eq!(count(&server, "goods"), 2000);
    server.shutdown().unwrap();

    // the policy is that of the server that runs
    let server = Server::builder(config(&b.0)).start().unwrap();
    assert_eq!(count(&server, "goods"), 2000);
    assert_eq!(call(&server, None, "GET", "/_snapshot/r/_all", "").0, 500);
    server.shutdown().unwrap();
}

#[test]
fn limits_apply_to_routes_and_a_shutdown_waits_for_them() {
    let _one = alone();
    let dir = Dir::new("limits");
    // (a request to the route says that it is there, and ends when it is told to)
    let (there, begun) = std::sync::mpsc::channel();
    let (go, gate) = std::sync::mpsc::channel();
    let ends = std::sync::Mutex::new((there, gate));
    let server = Server::builder(Config {
        http: HttpLimits {
            max_body: 1000,
            max_inflight: 1,
            max_queue: 0,
            ..HttpLimits::default()
        },
        slowlog_ms: Some(500),
        ..config(&dir.0)
    })
    .route("POST", "/app/slow", move |req| {
        let (there, gate) = &*ends.lock().unwrap();
        let _ = there.send(());
        let _ = gate.recv_timeout(Duration::from_secs(60));
        // (the one place in flight is this request's own: a request inside needs none)
        req.database().request("PUT", "/late/_doc/1", "{}")
    })
    .start()
    .unwrap();
    assert_eq!(call(&server, None, "POST", "/app/slow", &"x".repeat(1001)).0, 413);
    rdb_common::thread::scope(|sc| {
        let slow = sc.spawn(|| call(&server, None, "POST", "/app/slow", "").0);
        begun
            .recv_timeout(Duration::from_secs(60))
            .expect("the request is there");
        assert_eq!(call(&server, None, "GET", "/", "").0, 429);
        // (longer than the slow log allows)
        std::thread::sleep(Duration::from_millis(600));
        go.send(()).unwrap();
        assert_eq!(slow.join().unwrap(), 201);
    });
    // the slow log counts the route (and has a line about it on stderr)
    let (_, _, metrics) = raw(&server, None, "GET", "/_prometheus/metrics", "");
    let slow = r#"ryntar_slow_requests_total{endpoint="app"} 1"#;
    assert!(metrics.lines().any(|l| l == slow), "{metrics}");
    let addr = server.addr();
    let slow = rdb_common::thread::spawn(move || {
        let mut c = std::net::TcpStream::connect(addr).unwrap();
        c.write_all(b"POST /app/slow HTTP/1.1\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        let mut out = String::new();
        c.read_to_string(&mut out).unwrap();
        out
    });
    begun
        .recv_timeout(Duration::from_secs(60))
        .expect("the request is there");
    let later = rdb_common::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(700));
        go.send(()).unwrap();
    });
    let t = Instant::now();
    server.shutdown().unwrap();
    later.join().unwrap();
    assert!(t.elapsed() < Duration::from_secs(20));
    let out = slow.join().unwrap();
    assert!(out.starts_with("HTTP/1.1 200"), "{out}");
    // what that request wrote after the stop was asked for is there
    let server = Server::builder(config(&dir.0)).start().unwrap();
    let (_, v) = call(&server, None, "GET", "/late/_doc/1", "");
    assert_eq!(v["_version"], 2);
    server.shutdown().unwrap();
}

/// The program, not the library: SIGTERM while it starts ends in a clean stop.
#[cfg(target_os = "linux")]
#[test]
fn sigterm_during_the_start_of_the_program_stops_it_cleanly() {
    let _one = alone();
    let dir = Dir::new("sigterm");
    let seed = Server::builder(config(&dir.0)).start().unwrap();
    for i in 0..20 {
        let path = format!("/s{i}/_doc/1?refresh=true");
        assert_eq!(call(&seed, None, "PUT", &path, r#"{"a":1}"#).0, 201);
    }
    seed.shutdown().unwrap();

    let mut program = std::process::Command::new(env!("CARGO_BIN_EXE_ryntar-server"))
        .args(["--http-addr", "127.0.0.1:0", "--data-dir"])
        .arg(&dir.0)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    // the signal is sent as soon as the program handles it, which is before it opens the data
    let began = Instant::now();
    let handled = || {
        let status = std::fs::read_to_string(format!("/proc/{}/status", program.id())).unwrap_or_default();
        let caught = status.lines().find_map(|l| l.strip_prefix("SigCgt:"));
        caught.is_some_and(|m| u64::from_str_radix(m.trim(), 16).unwrap() >> 14 & 1 == 1)
    };
    while !handled() {
        assert!(began.elapsed() < Duration::from_secs(60), "SIGTERM is never handled");
        std::thread::sleep(Duration::from_millis(1));
    }
    let kill = format!("kill -TERM {}", program.id());
    assert!(std::process::Command::new("sh")
        .args(["-c", &kill])
        .status()
        .unwrap()
        .success());
    let ended = loop {
        if let Some(s) = program.try_wait().unwrap() {
            break s;
        }
        if began.elapsed() > Duration::from_secs(60) {
            let _ = program.kill();
            panic!("the program did not stop");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(ended.code(), Some(0), "{ended}");

    let server = Server::builder(config(&dir.0)).start().unwrap();
    for i in 0..20 {
        assert_eq!(count(&server, &format!("s{i}")), 1);
    }
    server.shutdown().unwrap();
}

/// What the program acknowledged is there after `kill -9`, though nothing was refreshed: it is in the journal.
#[test]
fn acknowledged_documents_outlive_a_kill_of_the_program() {
    let _one = alone();
    let dir = Dir::new("kill9");
    let start = |port: u16| {
        std::process::Command::new(env!("CARGO_BIN_EXE_ryntar-server"))
            .args(["--http-addr", &format!("127.0.0.1:{port}"), "--data-dir"])
            .arg(&dir.0)
            .args(["--memory-limit", "256MB"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap()
    };
    let began = Instant::now();
    let (mut program, base) = 'started: loop {
        // (a port that is free now may be taken before the program has it: it ends then)
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = free.local_addr().unwrap().port();
        drop(free);
        let mut program = start(port);
        let base = format!("http://127.0.0.1:{port}");
        while program.try_wait().unwrap().is_none() {
            if ureq::get(&base).call().is_ok() {
                break 'started (program, base);
            }
            if began.elapsed() > Duration::from_secs(60) {
                let _ = program.kill();
                panic!("the program does not start");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let send = |method: &str, path: &str, body: &str| -> Value {
        let r = ureq::request(method, &format!("{base}{path}")).set("content-type", "application/json");
        serde_json::from_str(&r.send_string(body).unwrap().into_string().unwrap()).unwrap()
    };
    let mut told = Vec::new();
    let mut write = || {
        send(
            "PUT",
            "/d",
            r#"{"settings":{"number_of_shards":2,"refresh_interval":"-1"}}"#,
        );
        for round in 0..20 {
            let ids: Vec<String> = (0..50).map(|i| format!("r{round}i{i}")).collect();
            let line = |id: &String| format!("{{\"index\":{{\"_id\":\"{id}\"}}}}\n{{\"n\":{round}}}\n");
            let r = send("POST", "/d/_bulk", &ids.iter().map(line).collect::<String>());
            assert_eq!(r["errors"], false, "{r}");
            told.extend(ids);
        }
        send("PUT", "/d/_doc/one", r#"{"n":-1}"#);
        told.push("one".into());
        let gone = ureq::delete(&format!("{base}/d/_doc/r0i0")).call().unwrap();
        assert_eq!(gone.status(), 200);
    };
    let wrote = std::panic::catch_unwind(std::panic::AssertUnwindSafe(&mut write));
    // (SIGKILL)
    program.kill().unwrap();
    program.wait().unwrap();
    wrote.expect("the writes");
    let server = Server::builder(config(&dir.0)).start().unwrap();
    for id in &told {
        let there = call(&server, None, "GET", &format!("/d/_doc/{id}"), "").0;
        assert_eq!(there, if id == "r0i0" { 404 } else { 200 }, "{id}");
    }
    assert_eq!(call(&server, None, "POST", "/d/_refresh", "").0, 200);
    assert_eq!(count(&server, "d"), told.len() as u64 - 1);
    server.shutdown().unwrap();
}

/// The memory governor follows the server: it measures while one runs, and the next one starts with sizes of its own.
#[test]
fn memory_is_governed_while_a_server_runs() {
    let _one = alone();
    let dir = Dir::new("memory");
    let mut buffers = Vec::new();
    for limit in [64 << 20, 1500 << 20, 64 << 20] {
        let mut c = config(&dir.0);
        c.memory_limit = Some(limit);
        c.release_memory = Some(|| {});
        let server = Server::builder(c).start().unwrap();
        let bulk: String = (0..5000)
            .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i},\"k\":\"key {i}\"}}\n"))
            .collect();
        let (s, r) = call(&server, None, "POST", "/m/_bulk?refresh=true", &bulk);
        assert_eq!((s, r["errors"].clone()), (200, json!(false)));
        assert_eq!(r["items"].as_array().unwrap().len(), 5000);
        assert_eq!(r["items"][4999]["index"]["_id"], json!("4999"));
        assert_eq!(count(&server, "m"), json!(5000));
        let (_, _, text) = raw(&server, None, "GET", "/_prometheus/metrics", "");
        let gauge = |name: &str| -> f64 {
            let l = text.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(' '));
            l.unwrap_or_else(|| panic!("no {name}")).parse().unwrap()
        };
        buffers.push(gauge("ryntar_memory_indexing_limit_bytes"));
        assert!(gauge("ryntar_disk_size_bytes") > gauge("ryntar_disk_free_bytes"));
        if cfg!(target_os = "linux") {
            assert!(gauge("ryntar_memory_process_bytes") > 0.0);
            assert!(gauge("ryntar_memory_ceiling_bytes") > gauge("ryntar_memory_process_bytes"));
        }
        server.shutdown().unwrap();
    }
    assert!(buffers[0] < buffers[1] && buffers[0] == buffers[2], "{buffers:?}");
}

/// A RESP command on a connection; the raw reply (one line, or a bulk string with its line).
fn resp(c: &mut std::net::TcpStream, args: &[&str]) -> String {
    let mut o = format!("*{}\r\n", args.len());
    for a in args {
        o += &format!("${}\r\n{a}\r\n", a.len());
    }
    c.write_all(o.as_bytes()).unwrap();
    let mut buf = [0u8; 4096];
    let mut out = Vec::new();
    loop {
        let n = c.read(&mut buf).unwrap();
        out.extend_from_slice(&buf[..n]);
        let s = String::from_utf8_lossy(&out);
        let done = match s.as_bytes().first() {
            Some(b'$') if !s.starts_with("$-1") => {
                let len: usize = s[1..s.find("\r\n").unwrap_or(1)].parse().unwrap_or(0);
                s.len() >= s.find("\r\n").unwrap_or(0) + 2 + len + 2
            }
            Some(b'*') => s.ends_with("\r\n") && s.matches("\r\n").count() > 1 || s == "*0\r\n" || s == "*-1\r\n",
            _ => s.ends_with("\r\n"),
        };
        if n == 0 || done {
            return s.into_owned();
        }
    }
}

#[test]
fn snapshots_with_the_global_state_keep_the_kv_keys() {
    let _one = alone();
    let (dir, repo) = (Dir::new("kv-snap"), Dir::new("kv-snap-repo"));
    std::fs::create_dir_all(&repo.0).unwrap();
    let mut cfg = Config {
        path_repo: vec![repo.0.to_str().unwrap().into()],
        ..config(&dir.0)
    };
    cfg.kv = Some(rdb_server::KvConfig {
        addr: "127.0.0.1:0".into(),
        ..Default::default()
    });
    let server = Server::builder(cfg).start().unwrap();
    let mut c = std::net::TcpStream::connect(server.kv_addr().unwrap()).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    resp(&mut c, &["SET", "a", "1"]);
    resp(&mut c, &["HSET", "h", "f", "v"]);
    resp(&mut c, &["RPUSH", "q", "x", "y"]);
    resp(&mut c, &["XADD", "s", "1-1", "k", "v"]);
    let def = json!({"type": "fs", "settings": {"location": repo.0.join("r")}}).to_string();
    assert_eq!(call(&server, None, "PUT", "/_snapshot/r", &def).0, 200);
    let (st, r) = call(&server, None, "PUT", "/_snapshot/r/with?wait_for_completion=true", "");
    assert_eq!(st, 200, "{r}");
    let (st, r) = call(
        &server,
        None,
        "PUT",
        "/_snapshot/r/without?wait_for_completion=true",
        r#"{"include_global_state":false}"#,
    );
    assert_eq!(st, 200, "{r}");
    resp(&mut c, &["SET", "a", "2"]);
    resp(&mut c, &["SET", "later", "z"]);
    resp(&mut c, &["DEL", "h"]);
    // without the global state the keys stay as they are
    let (st, r) = call(
        &server,
        None,
        "POST",
        "/_snapshot/r/without/_restore?wait_for_completion=true",
        "{}",
    );
    assert_eq!(st, 200, "{r}");
    assert_eq!(resp(&mut c, &["GET", "a"]), "$1\r\n2\r\n");
    let (st, r) = call(
        &server,
        None,
        "POST",
        "/_snapshot/r/with/_restore?wait_for_completion=true",
        r#"{"indices":"-*","include_global_state":true}"#,
    );
    assert_eq!(st, 200, "{r}");
    assert_eq!(resp(&mut c, &["GET", "a"]), "$1\r\n1\r\n");
    assert_eq!(resp(&mut c, &["EXISTS", "later"]), ":0\r\n");
    assert_eq!(resp(&mut c, &["HGET", "h", "f"]), "$1\r\nv\r\n");
    assert_eq!(resp(&mut c, &["LLEN", "q"]), ":2\r\n");
    assert_eq!(resp(&mut c, &["XLEN", "s"]), ":1\r\n");
    // the blob is kept while the snapshot is, and goes with it
    let blobs = || {
        std::fs::read_dir(repo.0.join("r").join("kv"))
            .map(|d| d.count())
            .unwrap_or(0)
    };
    assert_eq!(blobs(), 1);
    assert_eq!(call(&server, None, "DELETE", "/_snapshot/r/with", "").0, 200);
    assert_eq!(blobs(), 0);
    server.shutdown().unwrap();
}

/// A closed index waits with its hashes alone: those of another are indexed meanwhile, and its own once it is open.
#[test]
fn a_closed_index_keeps_no_other_hashes_waiting() {
    let _one = alone();
    let dir = Dir::new("kv-shut");
    let mut cfg = Config {
        credentials: vec![credential("root", Role::Admin)],
        ..config(&dir.0)
    };
    cfg.kv = Some(rdb_server::KvConfig {
        addr: "127.0.0.1:0".into(),
        ..Default::default()
    });
    let server = Server::builder(cfg).start().unwrap();
    let mut c = std::net::TcpStream::connect(server.kv_addr().unwrap()).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    assert_eq!(resp(&mut c, &["AUTH", "root", "secret"]), "+OK\r\n");
    let ok = |method: &str, path: &str, body: &str| {
        let r = call(&server, Some("root"), method, path, body);
        assert_eq!(r.0, 200, "{path}: {}", r.1);
        r.1
    };
    for i in ["a", "b"] {
        resp(&mut c, &["HSET", &format!("{i}:0"), "n", "0"]);
        ok("PUT", &format!("/_kv/_index/{i}"), &format!(r#"{{"prefix":"{i}:"}}"#));
    }
    ok("POST", "/a/_close", "");
    resp(&mut c, &["DEL", "a:0"]);
    // (more than the queue has room for)
    let fill = "local k = string.rep('x', 400) for i = 1, 5000 do redis.call('HSET', 'a:' .. ARGV[1] .. ':' .. i .. k, 'n', i) end return 1";
    for part in 0..30 {
        assert_eq!(resp(&mut c, &["EVAL", fill, "0", &part.to_string()]), ":1\r\n");
    }
    resp(&mut c, &["HSET", "b:1", "n", "1"]);
    let t0 = Instant::now();
    while call(&server, Some("root"), "GET", "/b/_doc/b:1", "").0 != 200 {
        assert!(t0.elapsed() < Duration::from_secs(10), "b waits for a");
        std::thread::sleep(Duration::from_millis(50));
    }
    ok("POST", "/a/_open", "");
    let t0 = Instant::now();
    loop {
        ok("POST", "/a/_refresh", "");
        let n = ok("GET", "/a/_count", "")["count"].clone();
        if n == json!(150_000) && call(&server, Some("root"), "GET", "/a/_doc/a:0", "").0 == 404 {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(90), "{n}");
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn the_kv_module_speaks_redis_and_feeds_the_search() {
    let _one = alone();
    let dir = Dir::new("kv");
    let mut cfg = Config {
        credentials: vec![
            credential("reader", Role::Read),
            credential("writer", Role::Write),
            credential("root", Role::Admin),
        ],
        ..config(&dir.0)
    };
    cfg.kv = Some(rdb_server::KvConfig {
        addr: "127.0.0.1:0".into(),
        appendfsync: "always".into(),
        ..Default::default()
    });
    let server = Server::builder(cfg).start().unwrap();
    let addr = server.kv_addr().expect("kv is on");
    let mut c = std::net::TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    // the users of the server, with their roles
    assert!(resp(&mut c, &["GET", "a"]).starts_with("-NOAUTH"));
    assert!(resp(&mut c, &["AUTH", "reader", "wrong"]).starts_with("-WRONGPASS"));
    assert_eq!(resp(&mut c, &["AUTH", "reader", "secret"]), "+OK\r\n");
    assert!(resp(&mut c, &["SET", "a", "1"]).starts_with("-NOPERM"));
    // (a script that does nothing but call a function which is not in Lua)
    let busy = "local s = string.rep('a', 1e6) while true do redis.sha1hex(s) end";
    let r = resp(&mut c, &["EVAL_RO", busy, "0"]);
    assert!(r.contains("ran out of the time"), "{r}");
    assert_eq!(resp(&mut c, &["AUTH", "writer", "secret"]), "+OK\r\n");
    assert_eq!(resp(&mut c, &["SET", "a", "1"]), "+OK\r\n");
    // hashes under a declared prefix are documents
    assert_eq!(
        resp(&mut c, &["HSET", "user:1", "name", "Ann", "city", "Paris"]),
        ":2\r\n"
    );
    let (st, r) = call(
        &server,
        Some("root"),
        "PUT",
        "/_kv/_index/users",
        r#"{"prefix":"user:"}"#,
    );
    assert_eq!((st, &r["indexed"]), (200, &json!(1)), "{r}");
    // (prefixes may overlap: each index has its documents)
    let r = call(&server, Some("root"), "PUT", "/_kv/_index/more", r#"{"prefix":"us"}"#);
    assert_eq!((r.0, &r.1["indexed"]), (200, &json!(1)), "{r:?}");
    resp(&mut c, &["HSET", "user:2", "name", "Bob", "city", "Oslo"]);
    resp(&mut c, &["HSET", "user:1", "city", "Oslo"]);
    resp(&mut c, &["HSET", "user:3", "name", "Cid"]);
    resp(&mut c, &["DEL", "user:3"]);
    // (a hash that gives its place to a value of another type is no document any more)
    resp(&mut c, &["HSET", "user:4", "city", "Oslo"]);
    resp(&mut c, &["SET", "user:4", "x"]);
    resp(&mut c, &["HSET", "user:5", "city", "Oslo"]);
    resp(&mut c, &["SET", "text", "x"]);
    assert_eq!(resp(&mut c, &["RENAME", "text", "user:5"]), "+OK\r\n");
    // a stream feeds an index
    let (st, _) = call(
        &server,
        Some("root"),
        "PUT",
        "/_kv/_sink/ev",
        r#"{"stream":"events","index":"events"}"#,
    );
    assert_eq!(st, 200);
    assert!(resp(&mut c, &["XADD", "events", "*", "type", "click"]).starts_with('$'));
    let t0 = Instant::now();
    loop {
        call(&server, Some("root"), "POST", "/users,events/_refresh", "");
        let (_, u) = call(&server, Some("root"), "GET", "/users/_search?q=city:Oslo", "");
        let (_, e) = call(&server, Some("root"), "GET", "/events/_count", "");
        let (_, all) = call(&server, Some("root"), "GET", "/users/_count", "");
        call(&server, Some("root"), "POST", "/more/_refresh", "");
        let (_, more) = call(&server, Some("root"), "GET", "/more/_count?q=city:Oslo", "");
        let both = all["count"] == json!(2) && more["count"] == json!(2);
        if u["hits"]["total"]["value"] == json!(2) && e["count"] == json!(1) && both {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(20), "{u} {e} {all}");
        std::thread::sleep(Duration::from_millis(100));
    }
    // while the index takes no writes the changes wait, and none is lost
    let block = |on: bool| {
        let b = format!(r#"{{"index.blocks.write":{on}}}"#);
        assert_eq!(call(&server, Some("root"), "PUT", "/users,events/_settings", &b).0, 200);
    };
    block(true);
    resp(&mut c, &["HSET", "user:6", "city", "Oslo"]);
    assert!(resp(&mut c, &["XADD", "events", "*", "type", "late"]).starts_with('$'));
    // a second stream into the same index: its entries have ids of their own
    let sink = r#"{"stream":"other","index":"events"}"#;
    assert_eq!(call(&server, Some("root"), "PUT", "/_kv/_sink/ev2", sink).0, 200);
    assert!(resp(&mut c, &["XADD", "other", "5-5", "type", "o"]).starts_with('$'));
    std::thread::sleep(Duration::from_millis(1500));
    block(false);
    let t0 = Instant::now();
    loop {
        call(&server, Some("root"), "POST", "/users,events/_refresh", "");
        let (_, u) = call(&server, Some("root"), "GET", "/users/_count", "");
        let (_, e) = call(&server, Some("root"), "GET", "/events/_count", "");
        if u["count"] == json!(3) && e["count"] == json!(3) {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(40), "{u} {e}");
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(call(&server, Some("root"), "GET", "/events/_doc/other:5-5", "").0, 200);
    assert_eq!(call(&server, Some("root"), "DELETE", "/_kv/_sink/ev2", "").0, 200);
    // HTTP: raw values, queues, commands, roles
    let (st, head, _) = raw(&server, Some("writer"), "PUT", "/_kv/greet?ttl=1m", "hello");
    assert_eq!(st, 200, "{head}");
    assert_eq!(raw(&server, Some("reader"), "GET", "/_kv/greet", "").2, "hello");
    assert_eq!(call(&server, Some("reader"), "PUT", "/_kv/x", "v").0, 403);
    assert_eq!(
        call(&server, Some("writer"), "POST", "/_queue/jobs", "j1").1["length"],
        json!(1)
    );
    assert_eq!(raw(&server, Some("writer"), "POST", "/_queue/jobs/_pop", "").2, "j1");
    assert_eq!(raw(&server, Some("writer"), "POST", "/_queue/jobs/_pop", "").0, 204);
    assert_eq!(
        call(&server, Some("reader"), "POST", "/_kv/_command", r#"["GET","a"]"#).1["result"],
        json!("1")
    );
    assert_eq!(
        call(&server, Some("reader"), "POST", "/_kv/_command", r#"["DEL","a"]"#).0,
        403
    );
    assert_eq!(
        call(&server, Some("writer"), "PUT", "/_kv/_index/x", r#"{"prefix":"x:"}"#).0,
        403
    );
    // a name no index can have is refused when it is declared, and one bad hash keeps no other from the index
    let (st, r) = call(
        &server,
        Some("root"),
        "PUT",
        "/_kv/_index/Bad*Name",
        r#"{"prefix":"bad:"}"#,
    );
    assert_eq!(
        (st, &r["error"]["type"]),
        (400, &json!("invalid_index_name_exception")),
        "{r}"
    );
    // a hash its index refuses is not found as what it was before
    let long = r#"{"mappings":{"properties":{"n":{"type":"long"}}}}"#;
    assert_eq!(call(&server, Some("root"), "PUT", "/nums", long).0, 200);
    call(&server, Some("root"), "PUT", "/_kv/_index/nums", r#"{"prefix":"num:"}"#);
    let is = |st: u16| {
        let t0 = Instant::now();
        while call(&server, Some("root"), "GET", "/nums/_doc/num:1", "").0 != st {
            assert!(t0.elapsed() < Duration::from_secs(20), "{st}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    resp(&mut c, &["HSET", "num:1", "n", "5"]);
    is(200);
    resp(&mut c, &["HSET", "num:1", "n", "abc"]);
    is(404);
    assert_eq!(call(&server, Some("root"), "DELETE", "/_kv/_index/nums", "").0, 200);
    // (what a crash leaves: a document whose hash was deleted, and no mark that all was indexed)
    call(
        &server,
        Some("root"),
        "PUT",
        "/users/_doc/user:9?refresh=true",
        r#"{"name":"Gone"}"#,
    );
    call(
        &server,
        Some("root"),
        "PUT",
        "/users/_doc/other?refresh=true",
        r#"{"name":"Own"}"#,
    );
    drop(c);
    server.shutdown().unwrap();
    std::fs::remove_file(dir.0.join("kv").join("indexed")).unwrap();
    // the data and the declarations outlive a restart
    let mut cfg = Config {
        credentials: vec![credential("root", Role::Admin)],
        ..config(&dir.0)
    };
    cfg.kv = Some(rdb_server::KvConfig {
        addr: "127.0.0.1:0".into(),
        ..Default::default()
    });
    let server = Server::builder(cfg).start().unwrap();
    let mut c = std::net::TcpStream::connect(server.kv_addr().unwrap()).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    assert_eq!(resp(&mut c, &["AUTH", "root", "secret"]), "+OK\r\n");
    assert_eq!(resp(&mut c, &["HGET", "user:1", "city"]), "$4\r\nOslo\r\n");
    let (_, ix) = call(&server, Some("root"), "GET", "/_kv/_index", "");
    let both = json!([{"name": "users", "prefix": "user:"}, {"name": "more", "prefix": "us"}]);
    assert_eq!(ix, both);
    let (_, sinks) = call(&server, Some("root"), "GET", "/_kv/_sink", "");
    assert_eq!(sinks[0]["name"], json!("ev"));
    // (the document without its hash goes, one that is no hash of the prefix stays)
    let t0 = Instant::now();
    while call(&server, Some("root"), "GET", "/users/_doc/user:9", "").0 != 404 {
        assert!(t0.elapsed() < Duration::from_secs(20), "the document is still there");
        std::thread::sleep(Duration::from_millis(100));
    }
    for id in ["user:1", "user:2", "other"] {
        assert_eq!(
            call(&server, Some("root"), "GET", &format!("/users/_doc/{id}"), "").0,
            200,
            "{id}"
        );
    }
    drop(c);
    server.shutdown().unwrap();
}

/// What is declared, and the ids of documents that keys and entries make.
#[test]
fn kv_declarations_and_ids_of_documents() {
    let _one = alone();
    let dir = Dir::new("kv-declared");
    let mut cfg = Config {
        credentials: vec![credential("watcher", Role::Monitor), credential("root", Role::Admin)],
        ..config(&dir.0)
    };
    cfg.kv = Some(rdb_server::KvConfig {
        addr: "127.0.0.1:0".into(),
        ..Default::default()
    });
    let server = Server::builder(cfg).start().unwrap();
    let mut c = std::net::TcpStream::connect(server.kv_addr().unwrap()).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let root = |method: &str, path: &str, body: &str| call(&server, Some("root"), method, path, body);
    // who only watches reads no keys over HTTP, and none here
    assert_eq!(call(&server, Some("watcher"), "GET", "/_kv/a", "").0, 403);
    assert!(resp(&mut c, &["AUTH", "watcher", "secret"]).starts_with("-WRONGPASS"));
    assert_eq!(resp(&mut c, &["AUTH", "root", "secret"]), "+OK\r\n");
    // the names of the endpoints are no keys
    for (method, path) in [
        ("PUT", "/_kv/_index"),
        ("DELETE", "/_kv/_shards"),
        ("GET", "/_kv/_command"),
        ("POST", "/_kv/_sink"),
    ] {
        assert_eq!(root(method, path, "x").0, 405, "{method} {path}");
    }
    assert_eq!(raw(&server, Some("root"), "HEAD", "/_kv/_index", "").0, 200);
    assert_eq!(resp(&mut c, &["DBSIZE"]), ":0\r\n");
    // names that are not UTF-8 look the same in JSON: none of their values is lost
    let h = "return redis.call('HSET', 'h', '\\255', '1', '\\254', '2')";
    assert_eq!(resp(&mut c, &["EVAL", h, "0"]), ":2\r\n");
    let r = root("POST", "/_kv/_command", r#"["HGETALL","h"]"#).1;
    assert_eq!(r["result"], json!([["\u{fffd}", "1"], ["\u{fffd}", "2"]]));
    resp(&mut c, &["HSET", "plain", "a", "1"]);
    let r = root("POST", "/_kv/_command", r#"["HGETALL","plain"]"#).1;
    assert_eq!(r["result"], json!({"a": "1"}));
    // nor is such a key the id of a document: of two one would hide the other
    let keys = "for _, k in ipairs({'u:\\255', 'u:\\254', 'u:1'}) do redis.call('HSET', k, 'a', '1') end return 1";
    assert_eq!(resp(&mut c, &["EVAL", keys, "0"]), ":1\r\n");
    let (st, r) = root("PUT", "/_kv/_index/u", r#"{"prefix":"u:"}"#);
    assert_eq!((st, &r["indexed"], &r["refused"]), (200, &json!(1), &json!(2)), "{r}");
    assert_eq!(resp(&mut c, &["EVAL", keys, "0"]), ":1\r\n");
    resp(&mut c, &["HSET", "u:2", "a", "1"]);
    let until = |path: &str, want: u64| {
        let t0 = Instant::now();
        loop {
            root("POST", &format!("/{path}/_refresh"), "");
            let n = root("GET", &format!("/{path}/_count"), "").1["count"].clone();
            if n == json!(want) {
                break;
            }
            assert!(t0.elapsed() < Duration::from_secs(20), "{path}: {n}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    until("u", 2);
    // another prefix would leave the documents of the first for ever
    assert_eq!(root("PUT", "/_kv/_index/u", r#"{"prefix":"v:"}"#).0, 400);
    assert_eq!(root("PUT", "/_kv/_index/u", r#"{"prefix":"u:"}"#).0, 200);
    // a declaration is a write: none where those are refused
    resp(&mut c, &["CONFIG", "SET", "min-replicas-to-write", "1"]);
    let sink = r#"{"stream":"s","index":"i"}"#;
    let refused = [
        root("PUT", "/_kv/_index/w", r#"{"prefix":"w:"}"#).0,
        root("DELETE", "/_kv/_index/u", "").0,
        root("PUT", "/_kv/_sink/w", sink).0,
        root("DELETE", "/_kv/_sink/w", "").0,
    ];
    resp(&mut c, &["CONFIG", "SET", "min-replicas-to-write", "0"]);
    assert_eq!(refused, [503; 4]);
    assert_eq!(root("GET", "/_kv/_index", "").1, json!([{"name": "u", "prefix": "u:"}]));
    // sinks that are declared at once for one index: neither takes the ids of the other
    rdb_common::thread::scope(|s| {
        for k in 0..8 {
            let body = format!(r#"{{"stream":"s{k}","index":"many"}}"#);
            s.spawn(move || assert_eq!(root("PUT", &format!("/_kv/_sink/s{k}"), &body).0, 200));
        }
    });
    for k in 0..8 {
        resp(&mut c, &["XADD", &format!("s{k}"), "5-5", "f", "v"]);
    }
    until("many", 8);
    // an entry that is never taken is acknowledged with its error beside it, and a long one leaves its fields behind
    let typed = r#"{"mappings":{"properties":{"n":{"type":"long"}}}}"#;
    assert_eq!(root("PUT", "/typed", typed).0, 200);
    assert_eq!(root("PUT", "/_kv/_sink/t", r#"{"stream":"t","index":"typed"}"#).0, 200);
    resp(&mut c, &["XADD", "t", "1-1", "n", "no"]);
    resp(&mut c, &["XADD", "t", "1-2", "n", &"x".repeat(100_000)]);
    resp(&mut c, &["XADD", "t", "1-3", "n", "5"]);
    until("typed", 1);
    assert_eq!(resp(&mut c, &["XLEN", "{t}:failed:t"]), ":2\r\n");
    assert!(resp(&mut c, &["XPENDING", "t", "ryntar-sink-t"]).starts_with("*4\r\n:0\r\n"));
    let r = root("POST", "/_kv/_command", r#"["XRANGE","{t}:failed:t","-","+"]"#).1;
    let fields = |k: usize| r["result"][k][1].as_array().unwrap().len();
    assert_eq!((fields(0), fields(1)), (8, 6), "{}", r.to_string().len());
    drop(c);
    server.shutdown().unwrap();
}

/// Bulks that create indices, beside refreshes of several indices: nothing may wait for ever.
#[test]
fn bulks_and_refreshes_side_by_side() {
    let _one = alone();
    let dir = Dir::new("bulk-refresh");
    let server = Server::builder(config(&dir.0)).start().unwrap();
    let addr = server.addr();
    let req = move |method: &str, path: &str, body: &str, ct: &str| {
        let mut c = std::net::TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        let head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: {ct}\r\nContent-Length: {}\r\n\r\n", body.len());
        c.write_all(head.as_bytes()).unwrap();
        c.write_all(body.as_bytes()).unwrap();
        let mut out = String::new();
        if let Err(e) = c.read_to_string(&mut out) {
            eprintln!("STUCK {method} {path} {}: {e}", body.lines().next().unwrap_or(""));
            panic!("stuck");
        }
        // (a refresh may come before its indices)
        let missing = path.ends_with("_refresh") && out.starts_with("HTTP/1.1 404");
        assert!(out.starts_with("HTTP/1.1 200") || missing, "{method} {path}: {out}");
        assert!(!out.contains("\"errors\":true"), "{method} {path}: {out}");
        out
    };
    let t0 = Instant::now();
    rdb_common::thread::scope(|s| {
        for w in 0..2 {
            s.spawn(move || {
                for n in 0..300 {
                    let body = format!(
                        "{{\"index\":{{\"_index\":\"i{w}-{}\",\"_id\":\"{n}\"}}}}\n{{\"f\":\"x{n}\"}}\n",
                        n / 30
                    );
                    req("POST", "/_bulk", &body, "application/x-ndjson");
                }
            });
        }
        s.spawn(move || {
            for _ in 0..300 {
                req("POST", "/i0-*,i1-*/_refresh", "", "application/json");
                req("POST", "/i0-0,i1-0/_refresh", "", "application/json");
            }
        });
    });
    assert!(t0.elapsed() < Duration::from_secs(60));
    req("POST", "/i0-*,i1-*/_refresh", "", "application/json");
    let all = req("GET", "/i0-*,i1-*/_count", "", "application/json");
    assert!(all.contains("\"count\":600"), "{all}");
    server.shutdown().unwrap();
}

/// One `tools/call` of the MCP tool `run`: (isError, text).
fn mcp_run(server: &Server, user: Option<&str>, code: &str) -> (bool, String) {
    let msg = json!({"jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "run", "arguments": {"code": code}}});
    let (s, v) = call(server, user, "POST", "/_mcp", &msg.to_string());
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["id"], 7);
    let r = &v["result"];
    (
        r["isError"].as_bool().unwrap(),
        r["content"][0]["text"].as_str().unwrap().to_string(),
    )
}

#[test]
fn mcp_scripts_combine_search_redis_and_writes_within_limits_and_permissions() {
    let _one = alone();
    let dir = Dir::new("mcp");
    // off by default
    {
        let server = Server::builder(config(&dir.0)).start().unwrap();
        assert_eq!(call(&server, None, "POST", "/_mcp", "{}").0, 400);
        server.shutdown().unwrap();
    }
    let mut cfg = Config {
        credentials: vec![
            credential("reader", Role::Read),
            credential("shop", Role::None).on(Role::Write, ["orders-*"]),
            credential("root", Role::Admin),
        ],
        mcp: Some(rdb_server::McpConfig {
            timeout: Duration::from_millis(1500),
            memory: 32 << 20,
            max_ops: 20,
        }),
        ..config(&dir.0)
    };
    cfg.kv = Some(rdb_server::KvConfig {
        addr: "127.0.0.1:0".into(),
        ..Default::default()
    });
    let server = Server::builder(cfg).start().unwrap();
    let root = Some("root");
    // the protocol
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}});
    let (s, v) = call(&server, root, "POST", "/_mcp", &init.to_string());
    assert_eq!((s, &v["result"]["protocolVersion"]), (200, &json!("2025-03-26")), "{v}");
    assert_eq!(v["result"]["serverInfo"]["name"], "ryntar");
    let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    assert_eq!(call(&server, root, "POST", "/_mcp", &note.to_string()).0, 202);
    let list = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"});
    let (_, v) = call(&server, root, "POST", "/_mcp", &list.to_string());
    assert_eq!(v["result"]["tools"][0]["name"], "run");
    let bad = json!({"jsonrpc": "2.0", "id": 3, "method": "nope"});
    assert_eq!(
        call(&server, root, "POST", "/_mcp", &bad.to_string()).1["error"]["code"],
        -32601
    );
    assert_eq!(call(&server, None, "POST", "/_mcp", &list.to_string()).0, 401);
    // several operations in one call, only the result comes back
    let (err, text) = mcp_run(
        &server,
        root,
        r#"
        for (let i = 0; i < 5; i++) index("orders-1", {n: i, kind: i % 2 ? "odd" : "even"}, "d" + i);
        es("POST", "/orders-1/_refresh");
        const r = search("orders-1", {size: 0, aggs: {k: {terms: {field: "kind.keyword"}}}});
        redis("SET", "last", r.hits.total.value);
        console.log("buckets", r.aggregations.k.buckets.length);
        return {total: Number(redis("GET", "last")), kinds: r.aggregations.k.buckets.map(b => b.key)};
        "#,
    );
    assert!(!err, "{text}");
    let (res, log) = text.split_once("\n--- log\n").unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(res).unwrap(),
        json!({"total": 5, "kinds": ["even", "odd"]})
    );
    assert_eq!(log, "buckets 2");
    // errors of the API reach the program, which may catch them
    let (err, text) = mcp_run(
        &server,
        root,
        r#"try { es("GET", "/missing/_doc/1"); } catch (e) { return e.status; }"#,
    );
    assert_eq!((err, text.as_str()), (false, "404"));
    // what a promise comes to is the result; one that nothing settles is an error
    let (err, text) = mcp_run(&server, root, "return (async () => { await null; return 5; })()");
    assert_eq!((err, text.as_str()), (false, "5"));
    assert!(mcp_run(&server, root, "return new Promise(() => {})").0);
    // a text of `_cat` stays one
    let (_, text) = mcp_run(&server, root, r#"return typeof es("GET", "/_cat/count?h=count")"#);
    assert_eq!(text, "\"string\"");
    for bad in [
        json!([]),
        json!(5),
        json!({"jsonrpc": "2.0", "id": 1, "method": 5}),
        json!({"jsonrpc": "2.0"}),
    ] {
        let (_, v) = call(&server, root, "POST", "/_mcp", &bad.to_string());
        let v = if v.is_array() { v[0].clone() } else { v };
        assert_eq!(v["error"]["code"], -32600, "{bad}: {v}");
    }
    let (err, text) = mcp_run(&server, root, "throw new Error('mine')");
    assert!(err && text.starts_with("mine"), "{text}");
    // the caller's permissions apply to every operation
    let (err, text) = mcp_run(
        &server,
        Some("reader"),
        r#"return search("orders-1", {size: 0}).hits.total.value"#,
    );
    assert_eq!((err, text.as_str()), (false, "5"));
    let (err, text) = mcp_run(&server, Some("reader"), r#"index("orders-1", {n: 9})"#);
    assert!(err && text.contains("403"), "{text}");
    let (err, text) = mcp_run(&server, Some("reader"), r#"redis("SET", "x", "1")"#);
    assert!(err && text.contains("Write"), "{text}");
    assert!(!mcp_run(&server, root, r#"index("secret", {n: 1}, "s")"#).0);
    let (err, text) = mcp_run(
        &server,
        Some("shop"),
        r#"index("orders-2", {n: 1}); return search("secret", {})"#,
    );
    assert!(err && text.contains("403"), "{text}");
    // limits: operations, time, memory; the sandbox has no host access
    let (err, text) = mcp_run(&server, root, r#"for (;;) redis("PING")"#);
    assert!(err && text.contains("at most 20 operations"), "{text}");
    let t = Instant::now();
    let (err, text) = mcp_run(&server, root, "for (;;) {}");
    assert!(err && text.contains("out of time"), "{text}");
    assert!(t.elapsed() < Duration::from_secs(5));
    // an operation ends with the call too
    for code in [
        "redis('EVAL', 'while true do end', '0')",
        "redis('EVAL', 'while true do pcall(function() while true do end end) end', '0')",
        "return redis('WAIT', '9', '0')",
    ] {
        let t = Instant::now();
        mcp_run(&server, root, code);
        assert!(t.elapsed() < Duration::from_secs(5), "{code}: {:?}", t.elapsed());
    }
    assert!(!mcp_run(&server, root, "return redis('EVAL', 'return 1', '0')").0);
    // the messages of a batch share the limits
    let one = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "run", "arguments": {"code": "for (;;) {}"}}});
    let t = Instant::now();
    let (s, v) = call(&server, root, "POST", "/_mcp", &json!(vec![&one; 20]).to_string());
    assert_eq!((s, v.as_array().map(Vec::len)), (200, Some(20)), "{v}");
    assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
    assert_eq!(
        call(&server, root, "POST", "/_mcp", &json!(vec![&one; 101]).to_string()).0,
        400
    );
    let (err, text) = mcp_run(
        &server,
        root,
        "return [typeof require, typeof std, typeof os, typeof fetch]",
    );
    assert_eq!(
        (err, text.as_str()),
        (false, r#"["undefined","undefined","undefined","undefined"]"#)
    );
    let (err, _) = mcp_run(&server, root, "const a = []; for (;;) a.push('x'.repeat(1000))");
    assert!(err);
    // nor does a built-in function run on when the time is over: not over a length with nothing behind it, not over
    // long strings and numbers
    let every = |of: &str| {
        format!(
            "const names = Object.getOwnPropertyNames(Array.prototype).filter(k => k !== 'constructor' && \
             typeof Array.prototype[k] === 'function'); const k = names[NUMBER]; if (k === undefined) return 'no more'; \
             let turn = 0; const long = {of}; let r = Array.prototype[k].call(long, (a) => a, 0); \
             if (r && r.next) for (const x of r) {{}} return k;"
        )
    };
    let mut codes = vec![
        "return [].concat({length: 2**53-1, [Symbol.isConcatSpreadable]: true}).length".to_string(),
        "const a = []; a.length = 4e9; return [a].flat().length".into(),
        "const a = []; a.length = 4e9; return new Set(a).size".into(),
        "const a = []; a.length = 4e9; return JSON.stringify(1, a)".into(),
        "const a = []; a.length = 4e9; a.splice(0, 4e9); return 1".into(),
        "return 'a'.repeat(1e7).indexOf('a'.repeat(5e6) + 'b')".into(),
        "return 'a'.repeat(1e7).lastIndexOf('b' + 'a'.repeat(5e6))".into(),
        "return 'a'.repeat(1e7).includes('a'.repeat(5e6) + 'b')".into(),
        "return 'a'.repeat(1e7).split('a'.repeat(5e6) + 'b').length".into(),
        "return 'a'.repeat(1e7).replaceAll('a'.repeat(5e6) + 'b', '').length".into(),
        "const a = 'a'.repeat(5e6) + 'b', b = 'a'.repeat(5e6) + 'b'; for (;;) if (a !== b) return 1".into(),
        "const a = 'a'.repeat(5e6), l = []; for (let i = 0; i < 1e5; i++) l.push(i % 2 ? a : a + 'b'); l.sort()".into(),
        "const n = (1n << 1000000n) - 1n; let x = 0n; for (;;) x = n * n % 7n".into(),
        "const n = (1n << 1000000n) - 1n; for (;;) String(n)".into(),
        "const t = new Uint8Array(1); Object.defineProperty(t, 'length', {value: 2**53-1}); t.fill(0); return 1".into(),
        "return ('\\u0301'.repeat(1e6) + '\\u0316'.repeat(1e6)).normalize('NFD').length".into(),
        "return ('a' + '\\u0316'.repeat(1e6) + '\\u0301'.repeat(1e6)).normalize('NFC').length".into(),
        "return new RegExp('[^a]'.repeat(1e6), 'iu').test('b')".into(),
        "let s = ''; for (let i = 0; i < 4e5; i++) s += String.fromCodePoint(0x10000 + 2 * i); \
         return new RegExp('[' + s + ']', 'u').test('b')"
            .into(),
    ];
    let fixed = codes.len();
    for i in 0..45 {
        for of in [
            "{get length() { return turn++ ? 2**53-1 : 0 }}",
            "{length: 2**53-1}",
            "[]; long.length = 4e9",
        ] {
            codes.push(every(of).replace("NUMBER", &i.to_string()));
        }
    }
    let (mut ran, mut last) = (Vec::new(), String::new());
    for (i, code) in codes.iter().enumerate() {
        let t = Instant::now();
        let (err, text) = mcp_run(&server, root, code);
        let took = t.elapsed();
        assert!(took < Duration::from_secs(4), "{code}: {took:?}: {text}");
        assert!(
            !text.contains("not a function") && !text.contains("SyntaxError"),
            "{code}: {text}"
        );
        if i >= fixed && !err {
            ran.push(text.clone());
        }
        last = text;
    }
    // (every function of arrays was called: there are none behind the last)
    assert_eq!(last, "\"no more\"");
    ran.sort();
    ran.dedup();
    assert!(ran.len() > 20 && ran.contains(&"\"fill\"".to_string()), "{ran:?}");
    // (the marks of a letter in their order, those of one class as they came; what is blocked is not composed)
    for (code, want) in [
        (
            "'a\\u0301\\u0316\\u0302\\u0317'.normalize('NFD') === 'a\\u0316\\u0317\\u0301\\u0302'",
            "true",
        ),
        (
            "'a\\u0316\\u0301b\\u0301'.normalize() === '\\u00e1\\u0316b\\u0301'",
            "true",
        ),
        ("'a\\u0302\\u0301\\u0327'.normalize() === '\\u1ea5\\u0327'", "true"),
        ("'a\\u0305\\u0301'.normalize() === 'a\\u0305\\u0301'", "true"),
        ("'\\u0301a\\u0301'.normalize() === '\\u0301\\u00e1'", "true"),
        ("'\\u1112\\u1161\\u11ab'.normalize() === '\\ud55c'", "true"),
        ("'\\u09c7\\u09be'.normalize() === '\\u09cb'", "true"),
        ("[0, 1, 2].fill(7, 1)", "[0,7,7]"),
        ("/[^a-c\\u00e9]/iu.test('\\u00c9')", "false"),
    ] {
        let (err, text) = mcp_run(&server, root, &format!("return {code}"));
        assert_eq!((err, text.as_str()), (false, want), "{code}");
    }
    let (err, text) = mcp_run(&server, root, "return 1 + 1");
    assert_eq!((err, text.as_str()), (false, "2"));
    // the server still answers
    assert_eq!(count(&server, "orders-1"), 5);
    server.shutdown().unwrap();
}

#[test]
fn kv_and_search_share_memory_unless_kv_maxmemory_is_set() {
    let _one = alone();
    let info_max = |server: &Server| {
        let mut c = std::net::TcpStream::connect(server.kv_addr().unwrap()).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let info = resp(&mut c, &["INFO", "memory"]);
        let line = info.lines().find(|l| l.starts_with("maxmemory:")).unwrap().to_string();
        line["maxmemory:".len()..].trim().parse::<usize>().unwrap()
    };
    let dir = Dir::new("kvshare");
    let full = 512usize << 20;
    for (max, want) in [(None, full - full / 100 * 18), (Some(100usize << 20), 100 << 20)] {
        let mut cfg = Config {
            memory_limit: Some(full),
            ..config(&dir.0)
        };
        cfg.kv = Some(rdb_server::KvConfig {
            addr: "127.0.0.1:0".into(),
            maxmemory: max,
            ..Default::default()
        });
        let server = Server::builder(cfg).start().unwrap();
        assert_eq!(info_max(&server), want);
        // keys well past the old quarter of the limit fit in the shared memory, and the search still answers
        if max.is_none() {
            let mut c = std::net::TcpStream::connect(server.kv_addr().unwrap()).unwrap();
            c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            let v = "x".repeat(1 << 20);
            for i in 0..200 {
                assert_eq!(resp(&mut c, &["SET", &format!("k{i}"), &v]), "+OK\r\n");
            }
            std::thread::sleep(Duration::from_millis(500));
            assert_eq!(call(&server, None, "PUT", "/i/_doc/1?refresh=true", "{}").0, 201);
            assert_eq!(count(&server, "i"), 1);
        }
        server.shutdown().unwrap();
    }
}

/// A file of an index that the disk does not give any more: an error for that index, not the end of the server.
#[test]
fn a_file_that_cannot_be_read_closes_its_index_only() {
    let _one = alone();
    let dir = Dir::new("unread");
    let server = Server::builder(config(&dir.0)).start().unwrap();
    for name in ["bad", "fine"] {
        let map = r#"{"mappings": {"properties": {"t": {"type": "text"}}}}"#;
        assert_eq!(call(&server, None, "PUT", &format!("/{name}"), map).0, 200);
        let mut bulk = String::new();
        for i in 0..20_000 {
            bulk += &format!("{{\"index\":{{}}}}\n{{\"t\":\"w{i} v{} common\"}}\n", i % 97);
        }
        let (s, v) = call(&server, None, "POST", &format!("/{name}/_bulk?refresh=true"), &bulk);
        assert!(s == 200 && v["errors"] == false, "{s}");
    }
    let (_, v) = call(&server, None, "GET", "/bad/_settings", "");
    let uuid = v["bad"]["settings"]["index"]["uuid"]
        .as_str()
        .expect("uuid")
        .to_string();
    fn cut(d: &Path, of: &str, n: &mut usize) {
        for e in std::fs::read_dir(d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                cut(&p, of, n);
            } else if p.to_string_lossy().contains(of) && p.to_string_lossy().contains("seg-") {
                std::fs::File::options()
                    .write(true)
                    .open(&p)
                    .unwrap()
                    .set_len(0)
                    .unwrap();
                *n += 1;
            }
        }
    }
    let mut n = 0;
    cut(&dir.0, &uuid, &mut n);
    assert!(n > 0);
    let q = |name: &str, w: &str| {
        let body = format!("{{\"query\":{{\"match\":{{\"t\":\"{w}\"}}}}}}");
        call(&server, None, "POST", &format!("/{name}/_search"), &body)
    };
    let (s, v) = q("bad", "w777");
    assert!(s >= 500, "{s} {v}");
    let (s, v) = q("bad", "w9999");
    assert!(s >= 500, "{s} {v}");
    let (s, v) = q("fine", "w777");
    assert!(s == 200 && v["hits"]["total"]["value"] == 1, "{s} {v}");
    let (_, v) = call(&server, None, "GET", "/_cluster/health", "");
    assert_eq!(v["status"], "red", "{v}");
    server.shutdown().unwrap();
}

/// A search ends with its client: when that closes its connection, deletes the search or stops the server. Each of these
/// would take minutes.
#[test]
fn a_search_ends_with_its_client() {
    let _one = alone();
    let dir = Dir::new("asyncend");
    let start = || Server::builder(config(&dir.0)).start().expect("start");
    let server = start();
    let docs: String = (0..20_000)
        .map(|n| format!("{{\"index\":{{}}}}\n{{\"n\":{n}}}\n"))
        .collect();
    let (st, r) = call(&server, None, "POST", "/d/_bulk?refresh=true", &docs);
    assert_eq!((st, &r["errors"]), (200, &json!(false)));
    let source = "double x = doc['n'].value; for (int i = 0; i < 50000; i++) { x += i % 7; } return x;";
    let slow = json!({"sort": {"_script": {"type": "number", "script": {"source": source}}}}).to_string();
    let begin = |server: &Server| {
        let path = "/d/_async_search?wait_for_completion_timeout=1ms";
        let (st, r) = call(server, None, "POST", path, &slow);
        assert_eq!((st, &r["is_running"]), (200, &json!(true)), "{r}");
        r["id"].as_str().unwrap().to_string()
    };
    let ends = |server: Server, what: &str| {
        let t = Instant::now();
        server.shutdown().expect("a clean end");
        assert!(t.elapsed() < Duration::from_secs(20), "{what}: {:?}", t.elapsed());
    };
    begin(&server);
    ends(server, "a search that nobody waits for");

    let server = start();
    let id = begin(&server);
    let path = format!("/_async_search/{id}");
    assert_eq!(call(&server, None, "DELETE", &path, "").0, 200);
    assert_eq!(call(&server, None, "GET", &path, "").0, 404);
    ends(server, "a deleted search");

    let server = start();
    let mut c = std::net::TcpStream::connect(server.addr()).expect("connect");
    let head = format!(
        "POST /d/_search HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{slow}",
        slow.len()
    );
    c.write_all(head.as_bytes()).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    // (it runs: nothing came yet)
    c.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
    assert!(c.read(&mut [0; 1]).is_err());
    drop(c);
    ends(server, "a search whose client has gone");

    // (the same of ES|QL: rows made of rows, functions over long values and text taken apart)
    let digits = (0..60).map(|n| n.to_string()).collect::<Vec<_>>().join(",");
    let many = format!(
        "ROW a = [{digits}], b = [{digits}], c = [{digits}], d = [{digits}], e = [{digits}] | MV_EXPAND a | MV_EXPAND b \
         | MV_EXPAND c | MV_EXPAND d | MV_EXPAND e"
    );
    for end in [
        "STATS n = COUNT(*)",
        "EVAL t = REPEAT(\"ab \", 20000), u = LENGTH(REPLACE(t, \"a+b\", \"c\")) | STATS n = SUM(u)",
        "EVAL t = CONCAT(a::STRING, REPEAT(\" x\", 5000)) | GROK t \"%{NUMBER:n:int} %{GREEDYDATA:g}\" | STATS n = SUM(n)",
        "EVAL t = CONCAT(a::STRING, REPEAT(\" x\", 5000)) | DISSECT t \"%{n} %{g}\" | STATS n = COUNT(g)",
    ] {
        let q = json!({"query": format!("{many} | {end}")});
        let server = start();
        let mut c = std::net::TcpStream::connect(server.addr()).expect("connect");
        let body = q.to_string();
        let head = format!(
            "POST /_query HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        c.write_all(head.as_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(500));
        c.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
        assert!(c.read(&mut [0; 1]).is_err(), "{end}");
        drop(c);
        ends(server, end);
        let server = start();
        let mut q = q;
        q["wait_for_completion_timeout"] = json!("1ms");
        let (st, r) = call(&server, None, "POST", "/_query/async", &q.to_string());
        assert_eq!((st, &r["is_running"]), (200, &json!(true)), "{r}");
        let path = format!("/_query/async/{}", r["id"].as_str().unwrap());
        assert_eq!(call(&server, None, "DELETE", &path, "").0, 200);
        ends(server, end);
    }

    let server = start();
    assert_eq!(call(&server, None, "GET", "/d/_count", "").1["count"], 20_000);
    server.shutdown().expect("a clean end");
}

/// The processor `attachment`: each file in a process of its own, whatever becomes of it.
#[test]
fn files_are_read_by_another_process() {
    use base64::Engine;
    let _one = alone();
    let dir = Dir::new("attachment");
    let mut c = config(&dir.0);
    c.read_files_with = Some(env!("CARGO_BIN_EXE_ryntar-server").into());
    let s = Server::builder(c).start().unwrap();
    let file = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    let pipeline =
        json!({"processors": [{"attachment": {"field": "data", "remove_binary": true, "indexed_chars": -1}}]});
    assert_eq!(
        call(&s, None, "PUT", "/_ingest/pipeline/files", &pipeline.to_string()).0,
        200
    );

    let put = |id: &str, b: &[u8]| {
        let doc = json!({"data": file(b)}).to_string();
        call(
            &s,
            None,
            "PUT",
            &format!("/f/_doc/{id}?pipeline=files&refresh=true"),
            &doc,
        )
    };
    let rtf = br"{\rtf1{\info{\title A title}{\author Ann}{\subject what}}Some words about lions.}";
    assert_eq!(put("1", rtf).0, 201);
    let (_, d) = call(&s, None, "GET", "/f/_source/1", "");
    let want = json!({"attachment": {
        "content": "Some words about lions.", "content_length": 24, "content_type": "application/rtf",
        "title": "A title", "author": "Ann", "keywords": "what",
    }});
    assert_eq!(d["attachment"]["content"], want["attachment"]["content"]);
    for (k, v) in want["attachment"].as_object().unwrap() {
        assert_eq!(&d["attachment"][k], v, "{k}");
    }
    // (too few words to tell their language; enough of them)
    assert!(d["attachment"].get("language").is_none(), "{d}");
    let story =
        "The old fisherman walked slowly along the shore every morning, and he thought about the years when the \
                 harbour had been full of boats and the children had waited there for their fathers to come home. ";
    assert_eq!(put("story", story.repeat(3).as_bytes()).0, 201);
    let (_, d) = call(&s, None, "GET", "/f/_source/story", "");
    assert_eq!(d["attachment"]["language"], "en", "{d}");
    let (_, found) = call(&s, None, "GET", "/f/_search?q=attachment.content:lions", "");
    assert_eq!(found["hits"]["total"]["value"], 1);

    // a file that is broken, and one that takes more memory than there is for one
    let (code, e) = put("2", b"%PDF-1.4 nothing");
    assert_eq!((code, &e["error"]["type"]), (400, &json!("parse_exception")));
    assert_eq!(e["error"]["reason"], "Error parsing document in field [data]");
    let cells = "\\cell".repeat(9 << 20);
    let (code, e) = put("3", format!("{{\\rtf1 {cells}\\row}}").as_bytes());
    let why = e["error"]["caused_by"]["reason"].as_str().unwrap_or("").to_string();
    assert!(code == 400 && why.contains("memory"), "{code} {e}");

    // many at once, good and bad, and each gets its own answer
    let mut bulk = String::new();
    for i in 0..200 {
        let b = match i % 4 {
            0 => b"%PDF-1.4 nothing".to_vec(),
            _ => format!("text number{i}").into_bytes(),
        };
        bulk += &format!("{{\"index\":{{\"_id\":\"b{i}\"}}}}\n{}\n", json!({"data": file(&b)}));
    }
    let (code, r) = call(&s, None, "POST", "/g/_bulk?pipeline=files&refresh=true", &bulk);
    assert_eq!(code, 200);
    for (i, item) in r["items"].as_array().unwrap().iter().enumerate() {
        let status = if i % 4 == 0 { 400 } else { 201 };
        assert_eq!(item["index"]["status"], status, "{item}");
    }
    let (_, d) = call(&s, None, "GET", "/g/_source/b199", "");
    assert_eq!(d["attachment"]["content"], "text number199");
    s.shutdown().unwrap();
}

/// Without such a program the files are read here, with the same answers.
#[test]
fn files_are_read_in_this_process() {
    let _one = alone();
    let dir = Dir::new("attachment-here");
    let page = json!({"pipeline": {"processors": [{"attachment": {"field": "d"}}]},
        "docs": [{"_source": {"d": "PGh0bWw+PHA+b25lPHA+dHdv"}}]});
    let simulate = |s: &Server| call(s, None, "POST", "/_ingest/pipeline/_simulate", &page.to_string()).1;
    // (a server before this one had a program for it, which is not there)
    let mut c = config(&dir.0);
    c.read_files_with = Some("/no/such/program".into());
    let s = Server::builder(c).start().unwrap();
    let r = simulate(&s).to_string();
    assert!(r.contains("the process that reads files does not start"), "{r}");
    s.shutdown().unwrap();
    let s = Server::builder(config(&dir.0)).start().unwrap();
    let ask = |data: &str| {
        let body = json!({"pipeline": {"processors": [{"attachment": {"field": "d", "properties": ["content", "Content_Type"]}}]},
            "docs": [{"_source": {"d": data}}]});
        let (code, r) = call(&s, None, "POST", "/_ingest/pipeline/_simulate", &body.to_string());
        assert_eq!(code, 200);
        r["docs"][0].clone()
    };
    let d = ask("PGh0bWw+PHA+b25lPHA+dHdv")["doc"]["_source"]["attachment"].clone();
    let want = json!({"content": "one\ntwo", "content_type": "text/html; charset=ISO-8859-1"});
    assert_eq!(d, want);
    assert_eq!(
        ask("%")["error"]["reason"],
        "Input byte[] should at least have 2 bytes for base64 bytes"
    );
    s.shutdown().unwrap();
}
