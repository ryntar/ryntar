//! `_reindex` with `source.remote`: the source is a server of this process behind a socket that loses, refuses and garbles.
use crate::api::Server;
use crate::http::Request;
use rdb_common::sync::{Arc, Mutex};
use serde_json::{json, Value as J};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

fn server() -> Arc<Server> {
    Arc::new(crate::oracle::server())
}

fn call(s: &Server, method: &str, path: &str, body: &str) -> (u16, J) {
    crate::regress::call(s, &format!("{method} {path}"), body)
}

/// What the source does with a request: answers it as it is (`None`), with these bytes, or by closing the connection.
enum Does {
    Answer,
    Say(u16, String),
    /// carries it out, and the answer breaks off
    Break,
    /// says nothing for so long
    Wait(u64),
}

type Seen = Arc<Mutex<Vec<(String, String, J)>>>;

/// A source on a port of its own: every request is written down, with the `Authorization` it came with.
fn source(srv: Arc<Server>, does: impl Fn(usize, &str, &J) -> Does + Send + Sync + 'static) -> (String, Seen) {
    crate::remote::configure(&["127.0.0.1:*".to_string()], None).unwrap();
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("http://{}", l.local_addr().unwrap());
    let seen: Seen = Default::default();
    let (does, log) = (Arc::new(does), seen.clone());
    rdb_common::thread::spawn(move || {
        for s in l.incoming() {
            let (srv, does, log) = (srv.clone(), does.clone(), log.clone());
            rdb_common::thread::spawn(move || serve(s.unwrap(), &srv, &*does, &log));
        }
    });
    (at, seen)
}

fn serve(s: TcpStream, srv: &Server, does: &dyn Fn(usize, &str, &J) -> Does, log: &Seen) -> Option<()> {
    let mut from = BufReader::new(s.try_clone().ok()?);
    let mut to = s;
    loop {
        let mut line = String::new();
        if from.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let mut parts = line.split(' ');
        let (method, target) = (parts.next()?.to_string(), parts.next()?.to_string());
        let (mut len, mut auth) = (0, String::new());
        loop {
            let mut h = String::new();
            from.read_line(&mut h).ok()?;
            let Some((k, v)) = h.trim().split_once(": ") else { break };
            match k.to_ascii_lowercase().as_str() {
                "content-length" => len = v.parse().ok()?,
                "authorization" => auth = v.to_string(),
                _ => {}
            }
        }
        let mut body = vec![0; len];
        from.read_exact(&mut body).ok()?;
        let asked = crate::jsonin::from_slice(&body).unwrap_or(J::Null);
        let what = format!("{method} {}", target.split('?').next()?);
        let n = {
            let mut log = log.lock().unwrap();
            log.push((what.clone(), auth, asked.clone()));
            log.len() - 1
        };
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let pair = |kv: &str| kv.split_once('=').map(|(k, v)| (k.to_string(), v.to_string()));
        let own = || {
            srv.handle(&Request {
                method: method.clone(),
                path: path.into(),
                query: query.split('&').filter_map(pair).collect(),
                headers: vec![],
                body: body.clone(),
            })
        };
        let (status, text, cut) = match does(n, &what, &asked) {
            Does::Answer => {
                let r = own();
                (r.status, r.body.to_vec(), false)
            }
            Does::Say(status, text) => (status, text.into_bytes(), false),
            Does::Wait(ms) => {
                std::thread::sleep(std::time::Duration::from_millis(ms));
                return None;
            }
            Does::Break => {
                let r = own();
                (r.status, r.body.to_vec(), true)
            }
        };
        let place = if status == 302 {
            "location: http://127.0.0.1:1/\r\n"
        } else {
            ""
        };
        write!(
            to,
            "HTTP/1.1 {status} X\r\n{place}content-length: {}\r\n\r\n",
            text.len()
        )
        .ok()?;
        to.write_all(if cut { &text[..text.len() / 2] } else { &text }).ok()?;
        if cut {
            return None;
        }
    }
}

/// A server with 25 documents in `src`; every fifth has a routing.
fn filled() -> Arc<Server> {
    let s = server();
    let body: String = (0..25)
        .map(|i| {
            let routing = if i % 5 == 0 { json!("r") } else { J::Null };
            let doc = json!({"n": i, "t": format!("word {i}"), "f": 1.0});
            format!(
                "{}\n{doc}\n",
                json!({"index": {"_id": i.to_string(), "routing": routing}})
            )
        })
        .collect();
    let (st, r) = call(&s, "POST", "/src/_bulk?refresh=true", &body);
    assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
    s
}

fn copy(s: &Server, remote: J, more: J) -> (u16, J) {
    let mut body = json!({"source": {"index": "src", "remote": remote}, "dest": {"index": "dst"}});
    for (k, v) in more.as_object().unwrap() {
        match k.as_str() {
            "script" | "max_docs" | "conflicts" => body[k] = v.clone(),
            _ => body["source"][k] = v.clone(),
        }
    }
    call(s, "POST", "/_reindex?refresh=true", &body.to_string())
}

fn all(s: &Server, index: &str) -> J {
    let (_, r) = call(s, "POST", &format!("/{index}/_search?size=100&sort=n"), "{}");
    let hits = r["hits"]["hits"].as_array().cloned().unwrap_or_default();
    hits.iter()
        .map(|h| json!([h["_id"], h["_routing"], h["_source"]]))
        .collect()
}

#[test]
fn an_index_of_another_cluster_is_copied() {
    let here = server();
    let there = filled();
    let (host, seen) = source(there.clone(), |_, _, _| Does::Answer);
    let (st, r) = copy(
        &here,
        json!({"host": host, "username": "u", "password": "p:w"}),
        json!({"size": 7}),
    );
    assert_eq!(
        (st, &r["created"], &r["batches"], &r["retries"]["search"]),
        (200, &json!(25), &json!(4), &json!(0)),
        "{r}"
    );
    assert_eq!(all(&here, "dst"), all(&there, "src"));
    let asked = std::mem::take(&mut *seen.lock().unwrap());
    assert!(asked.iter().all(|a| a.1 == "Basic dTpwOnc="), "{asked:?}");
    assert_eq!(asked.last().unwrap().0, "DELETE /_pit", "it is given back");
    // a part of the documents, changed on the way
    let less =
        json!({"query": {"range": {"n": {"gte": 20}}}, "_source": ["n"], "script": {"source": "ctx._source.n += 100"}});
    let (st, r) = copy(&here, json!({"host": host, "api_key": "k"}), less);
    assert_eq!((st, &r["updated"]), (200, &json!(5)), "{r}");
    assert_eq!(all(&here, "dst")[20], json!(["20", "r", {"n": 120}]));
    assert_eq!(seen.lock().unwrap()[0].1, "ApiKey k");
    let (_, r) = copy(&here, json!({"host": host}), json!({"size": 4, "max_docs": 6}));
    assert_eq!((&r["total"], &r["batches"]), (&json!(6), &json!(2)), "{r}");
    // what is wrong there is told with its status
    let (st, r) = copy(&here, json!({"host": host}), json!({"index": "nope"}));
    assert_eq!((st, &r["error"]["type"]), (404, &json!("status_exception")), "{r}");
}

#[test]
fn a_page_that_was_lost_is_asked_for_again() {
    let here = server();
    let there = filled();
    // the third request is the second page (after the version, the point in time and the first)
    let (host, _) = source(there.clone(), |n, _, _| match n {
        3 => Does::Break,
        5 => Does::Say(429, "{}".into()),
        // (longer than the test may take: only the timeout ends it)
        7 => Does::Wait(600_000),
        _ => Does::Answer,
    });
    let (st, r) = copy(
        &here,
        json!({"host": host, "socket_timeout": "500ms"}),
        json!({"size": 7}),
    );
    assert_eq!(
        (st, &r["created"], &r["retries"]["search"]),
        (200, &json!(25), &json!(3)),
        "{r}"
    );
    assert_eq!(all(&here, "dst"), all(&there, "src"));
}

#[test]
fn a_page_that_is_too_large_is_asked_for_in_parts() {
    let here = server();
    let there = filled();
    let (host, seen) = source(there.clone(), |_, what, asked| match asked["size"].as_u64() {
        // (as large as a page can be, and longer than what is read)
        Some(n) if what == "POST /_search" && n > 3 => Does::Say(200, " ".repeat((100 << 20) + 1)),
        _ => Does::Answer,
    });
    let (st, r) = copy(&here, json!({"host": host}), json!({"size": 12}));
    assert_eq!((st, &r["created"]), (200, &json!(25)), "{r}");
    assert_eq!(all(&here, "dst"), all(&there, "src"));
    let sizes: Vec<u64> = seen
        .lock()
        .unwrap()
        .iter()
        .filter_map(|a| a.2["size"].as_u64())
        .collect();
    assert_eq!(sizes[..4], [12, 6, 3, 3]);
}

/// A source without points in time is read by a scroll, and there a page that was lost is not skipped: the copy ends, and
/// says how far it came.
#[test]
fn an_old_source_is_read_by_a_scroll() {
    let there = filled();
    let no_pit = |what: &str| what.ends_with("_pit").then(|| Does::Say(400, "{}".into()));
    let (host, seen) = source(there.clone(), move |_, what, _| no_pit(what).unwrap_or(Does::Answer));
    let here = server();
    let (st, r) = copy(&here, json!({"host": host}), json!({"size": 7}));
    assert_eq!((st, &r["created"]), (200, &json!(25)), "{r}");
    assert_eq!(all(&here, "dst"), all(&there, "src"));
    assert_eq!(seen.lock().unwrap().last().unwrap().0, "DELETE /_search/scroll");
    let (host, _) = source(there, move |n, what, _| match n {
        3 => Does::Break,
        _ => no_pit(what).unwrap_or(Does::Answer),
    });
    let here = server();
    let (st, r) = copy(&here, json!({"host": host}), json!({"size": 7}));
    assert_eq!(
        (st, &r["created"], &r["failures"][0]["reason"]["type"]),
        (500, &json!(7), &json!("connect_exception")),
        "{r}"
    );
}

/// The source is not trusted: what it says cannot send us elsewhere, keep us for ever or be written as something else.
#[test]
fn a_source_that_means_harm() {
    let here = server();
    let there = filled();
    let page = |hits: J| {
        Does::Say(
            200,
            json!({"_shards": {"failed": 0}, "hits": {"hits": hits}}).to_string(),
        )
    };
    let about = || Does::Say(200, json!({"version": {"number": "9.5.7"}}).to_string());
    type Way = Box<dyn Fn(usize, &str, &J) -> Does + Send + Sync>;
    let ways: Vec<(&str, u16, Way)> = vec![
        ("elsewhere", 502, Box::new(|_, _, _| Does::Say(302, String::new()))),
        ("no json", 502, Box::new(|_, _, _| Does::Say(200, "<html>".into()))),
        ("no version", 502, Box::new(|_, _, _| Does::Say(200, "{}".into()))),
        (
            "no hits",
            502,
            Box::new(|_, w, _| {
                if w == "POST /_search" {
                    Does::Say(200, "{}".into())
                } else {
                    Does::Answer
                }
            }),
        ),
        // the same page for ever
        (
            "one page",
            502,
            Box::new(move |n, w, _| match (n, w) {
                (0, _) => about(),
                (_, "POST /_search") => page(json!([{"_id": "1", "_source": {}, "sort": [1]}])),
                _ => Does::Answer,
            }),
        ),
        (
            "failed shards",
            503,
            Box::new(|_, w, _| match w {
                "POST /_search" => Does::Say(200, json!({"_shards": {"failed": 1}, "hits": {"hits": []}}).to_string()),
                _ => Does::Answer,
            }),
        ),
    ];
    for (name, status, way) in ways {
        let (host, seen) = source(there.clone(), way);
        let (st, r) = copy(&here, json!({"host": host}), json!({}));
        let said = if st == 502 && r["failures"].is_array() {
            "written"
        } else {
            "error"
        };
        assert_eq!(st, status, "{name}, {said}: {r}");
        assert!(seen.lock().unwrap().len() < 8, "{name}");
    }
    // a document over several lines is one operation of the bulk, whatever it looks like
    let text = "{\"a\":1}\n{\"delete\":{\"_id\":\"0\"}}";
    let (host, _) = source(there.clone(), move |_, w, asked| match w {
        "POST /_search" if asked["search_after"].is_null() => {
            let sent = "{\n\"n\":\n1.0,\r\n\"b\":\"x\\ny\"}";
            Does::Say(
                200,
                format!("{{\"hits\":{{\"hits\":[{{\"_id\":\"a\\nb\",\"_source\":{sent},\"sort\":[1]}}]}}}}"),
            )
        }
        "POST /_search" => Does::Say(
            200,
            format!("{{\"hits\":{{\"hits\":[{{\"_id\":\"z\",\"_source\":{text},\"sort\":[2]}}]}}}}"),
        ),
        _ => Does::Answer,
    });
    let here = server();
    let (st, r) = copy(&here, json!({"host": host}), json!({}));
    assert_eq!((st, &r["created"]), (502, &json!(1)), "{r}");
    assert_eq!(all(&here, "dst"), json!([["a\nb", null, {"n": 1.0, "b": "x\ny"}]]));
}

#[test]
fn only_hosts_the_operator_names_are_called() {
    use crate::remote::{configure, of};
    let list = |l: &[&str]| configure(&l.iter().map(|h| h.to_string()).collect::<Vec<_>>(), None);
    for bad in ["*", "*:*", "**:*", "es", "http://es:9200"] {
        assert!(list(&[bad]).is_err(), "{bad}");
    }
    let s = server();
    // (the other tests of this file allow the same)
    list(&["127.0.0.1:*"]).unwrap();
    for host in [
        "http://localhost:9200",
        "http://127.0.0.1.example.org:9200",
        "http://[::1]:9200",
        "https://169.254.169.254:80",
    ] {
        let (st, r) = copy(&s, json!({"host": host}), json!({}));
        let why = r["error"]["reason"].as_str().unwrap_or("");
        assert!(
            st == 400 && why.contains("not whitelisted in reindex.remote.whitelist"),
            "{host}: {r}"
        );
    }
    let refused = |remote: J| {
        let e = of(&json!({"remote": remote})).err().map(|e| e.to_json().to_string());
        e.unwrap_or_else(|| panic!("{remote} is taken"))
    };
    for host in [
        "",
        "x",
        "localhost:9200",
        "http://localhost",
        "http://a:b",
        "http://a:0",
        "http://a:99999",
        "http://u:secret@127.0.0.1:9200",
        "http://evil:80#@127.0.0.1:9200",
        "http://127.0.0.1:9200?x=1",
        "http://127.0.0.1:9200/a b",
        "http://127.0.0.1:9200\\@evil:80",
        "http://evil:80/@127.0.0.1:9200\r\nX: y",
        "ftp://127.0.0.1:9200",
        "http://[::1:9200",
        "http:// 127.0.0.1:9200",
    ] {
        assert!(!refused(json!({"host": host})).contains("secret"), "{host}");
    }
    let h = "http://127.0.0.1:9200";
    for bad in [
        json!({}),
        json!("x"),
        json!({"host": 5}),
        json!({"host": h, "x": 1}),
        json!({"host": h, "username": "u"}),
        json!({"host": h, "password": "secret"}),
        json!({"host": h, "password": {"secret": 1}}),
        json!({"host": h, "headers": {"X": "a\r\nY: b"}}),
        json!({"host": h, "headers": {"Host": "evil"}}),
        json!({"host": h, "headers": {"Transfer-Encoding": "chunked"}}),
        json!({"host": h, "headers": {"X": 5}}),
        json!({"host": h, "api_key": "secret\r\nX: y"}),
        json!({"host": h, "api_key": "k", "headers": {"authorization": "x"}}),
        json!({"host": h, "socket_timeout": "5"}),
    ] {
        assert!(!refused(bad.clone()).contains("secret"), "{bad}");
    }
    let fine =
        json!({"host": "https://es-1.example.org:9200/prefix/", "headers": {"X-A": "b"}, "connect_timeout": "-1"});
    assert!(of(&json!({"remote": fine}))
        .unwrap()
        .is_some_and(|r| r.shown() == "host=es-1.example.org port=9200"));
}

/// A host that could never be called, as it is written, is refused when the server starts.
#[test]
fn a_list_of_hosts_is_read_strictly() {
    let of = |h: &str| crate::remote::hosts_of("x", &[h.to_string()]);
    for good in ["es:9200", "[::1]:9200", "es-*.example.org:92*", "10.0.0.1:1"] {
        assert_eq!(of(good).unwrap(), [good]);
    }
    for bad in [
        "es",
        "es:",
        "[::1]",
        "::1:9200",
        "es:0",
        "es:99999",
        "es:http",
        ":9200",
        "http://es:9200",
        "*:*",
    ] {
        assert!(of(bad).is_err(), "{bad}");
    }
}
