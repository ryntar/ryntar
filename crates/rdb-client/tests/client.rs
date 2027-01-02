//! The client against a server that answers as a test says, and what the server was sent.
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response as Answer};
use rdb_client::{Client, Error};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// The answers that are left, and the requests: `METHOD path authorization`, body.
#[derive(Default)]
struct Script {
    answers: Mutex<VecDeque<Answer>>,
    seen: Mutex<Vec<(String, Value)>>,
}

async fn answer(State(s): State<Arc<Script>>, req: Request) -> Answer {
    let auth = req.headers().get("authorization").map_or("-", |v| v.to_str().unwrap());
    let what = format!("{} {} {auth}", req.method(), req.uri());
    let body = axum::body::to_bytes(req.into_body(), 1 << 20).await.unwrap();
    let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
    s.seen.lock().unwrap().push((what, body));
    let next = s.answers.lock().unwrap().pop_front();
    next.unwrap_or_else(|| StatusCode::IM_A_TEAPOT.into_response())
}

async fn server(answers: Vec<Answer>) -> (Client, Arc<Script>) {
    let script = Arc::new(Script {
        answers: Mutex::new(answers.into()),
        ..Default::default()
    });
    let app = axum::Router::new().fallback(answer).with_state(script.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (Client::new(&url).unwrap(), script)
}

fn ok(v: Value) -> Answer {
    v.to_string().into_response()
}

/// A page with the documents `ids`, sorted by them.
fn page(ids: &[u64], more: Value) -> Answer {
    let hits = ids
        .iter()
        .map(|i| json!({"_id": i.to_string(), "_source": {}, "sort": [i]}));
    let mut page =
        json!({"took": 1, "timed_out": false, "_shards": {"failed": 0}, "hits": {"hits": hits.collect::<Vec<_>>()}});
    page.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    ok(page)
}

/// A client that writes down what its functions are told.
fn logged(c: Client) -> (Client, Arc<Mutex<Vec<String>>>) {
    let log = Arc::new(Mutex::new(Vec::new()));
    let (a, b) = (log.clone(), log.clone());
    let who = |c: &rdb_client::Call<'_>| format!("{} {}", c.index, c.get::<&str>().unwrap_or(&"-"));
    let c = c
        .after(move |call, _| {
            a.lock().unwrap().push(format!("after {}", who(call)));
            Ok(())
        })
        .on_error(move |call, e| b.lock().unwrap().push(format!("error {}: {e}", who(call))));
    (c, log)
}

#[tokio::test]
async fn a_scan_goes_on_after_the_last_document_of_a_page() {
    let none = json!({});
    let (c, s) = server(vec![
        page(&[1, 2], none.clone()),
        page(&[3, 4], none.clone()),
        page(&[5], none),
    ])
    .await;
    let (c, log) = logged(c);
    let c = c.with("anna");
    let mut scan = c.scan("i", json!({"sort": ["n"]}), 2).unwrap();
    let mut ids = Vec::new();
    while let Some(r) = scan.next().await.unwrap() {
        ids.extend(r.hits::<Value>().unwrap().hits.into_iter().map(|h| h.id.into_owned()));
    }
    assert_eq!(ids, ["1", "2", "3", "4", "5"]);
    let seen = s.seen.lock().unwrap();
    assert!(seen.iter().all(|r| r.0 == "POST /i/_search -"), "{seen:?}");
    let after: Vec<&Value> = seen.iter().map(|r| &r.1["search_after"]).collect();
    assert_eq!(after, [&Value::Null, &json!([2]), &json!([4])]);
    assert_eq!(*log.lock().unwrap(), ["after i anna"; 3]);
}

#[tokio::test]
async fn a_frozen_scan_reads_one_point_in_time_and_lets_it_go() {
    let (c, s) = server(vec![
        ok(json!({"id": "p/1"})),
        page(&[1, 2], json!({"pit_id": "p/2"})),
        page(&[3], json!({"pit_id": "p/3"})),
        ok(json!({"succeeded": true})),
        // (one that is left before its end)
        ok(json!({"id": "q"})),
        ok(json!({})),
    ])
    .await;
    let mut scan = c.scan_frozen("i", json!({"sort": ["n"]}), 2, "1m").await.unwrap();
    let mut pages = 0;
    while scan.next().await.unwrap().is_some() {
        pages += 1;
    }
    assert_eq!(pages, 2);
    let mut left = c.scan_frozen("i", json!({"sort": ["n"]}), 2, "1m").await.unwrap();
    left.close().await.unwrap();
    assert!(left.next().await.unwrap().is_none());
    let seen = s.seen.lock().unwrap();
    let what: Vec<(&str, &Value)> = seen
        .iter()
        .map(|(w, b)| (w.as_str(), if b["pit"].is_null() { &b["id"] } else { &b["pit"]["id"] }))
        .collect();
    assert_eq!(
        what,
        [
            ("POST /i/_pit?keep_alive=1m -", &Value::Null),
            ("POST /_search -", &json!("p/1")),
            ("POST /_search -", &json!("p/2")),
            ("DELETE /_pit -", &json!("p/3")),
            ("POST /i/_pit?keep_alive=1m -", &Value::Null),
            ("DELETE /_pit -", &json!("q")),
        ]
    );
}

#[tokio::test]
async fn every_search_that_fails_is_told() {
    let missing = json!({"error": {"type": "index_not_found_exception", "reason": "no such index [x]"}});
    let (c, _) = server(vec![
        (StatusCode::NOT_FOUND, missing.to_string()).into_response(),
        page(&[1, 2], json!({"_shards": {"failed": 1}})),
    ])
    .await;
    let (c, log) = logged(c.before(|call, _| match call.index {
        "secret" => Err(Error::Rejected("no".into())),
        _ => Ok(()),
    }));
    assert!(c.with("bob").search("x", &json!({})).await.is_err());
    let mut scan = c.scan("i", json!({"sort": ["n"]}), 2).unwrap();
    let e = scan.next().await.err().unwrap();
    assert!(
        matches!(&e, Error::Server { status: 503, kind, .. } if kind == "partial_result"),
        "{e}"
    );
    assert!(c.search("secret", &json!({})).await.is_err());
    assert!(c.scan("secret", json!({"sort": ["n"]}), 2).is_err());
    assert_eq!(
        *log.lock().unwrap(),
        [
            "error x bob: server error 404 [index_not_found_exception]: no such index [x]",
            "after i -",
            "error i -: server error 503 [partial_result]: scan: a page is incomplete (1 failed shards, timed out: false)",
            "error secret -: rejected: no",
            "error secret -: rejected: no",
        ]
    );
}

#[tokio::test]
async fn credentials_are_sent_and_redirects_are_not_followed() {
    let (c, s) = server(vec![
        ok(json!({})),
        ok(json!({})),
        (StatusCode::FOUND, [("location", "/other")], "").into_response(),
    ])
    .await;
    c.clone().basic_auth("u", "p").search("i", &json!({})).await.unwrap();
    c.clone().api_key("a2V5").search("i", &json!({})).await.unwrap();
    let e = c.search("i", &json!({})).await.err().unwrap();
    assert!(matches!(e, Error::Server { status: 302, .. }), "{e}");
    let seen = s.seen.lock().unwrap();
    let what: Vec<&str> = seen.iter().map(|r| r.0.as_str()).collect();
    assert_eq!(
        what,
        [
            "POST /i/_search Basic dTpw",
            "POST /i/_search ApiKey a2V5",
            "POST /i/_search -"
        ]
    );
}

/// A body of `left` pieces of 64 KiB that counts those taken.
struct Pieces(usize, Arc<Mutex<usize>>);

impl axum::body::HttpBody for Pieces {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, std::io::Error>>> {
        if self.0 == 0 {
            return std::task::Poll::Ready(None);
        }
        self.0 -= 1;
        *self.1.lock().unwrap() += 1;
        let piece = Bytes::from(vec![b'x'; 64 << 10]);
        std::task::Poll::Ready(Some(Ok(http_body::Frame::data(piece))))
    }
}

#[tokio::test]
async fn a_response_is_read_as_far_as_the_limit() {
    let taken = Arc::new(Mutex::new(0));
    let of = |status: StatusCode, pieces: usize| (status, Body::new(Pieces(pieces, taken.clone()))).into_response();
    let (c, _) = server(vec![
        of(StatusCode::OK, 16),
        of(StatusCode::OK, 17),
        of(StatusCode::OK, usize::MAX),
        of(StatusCode::BAD_GATEWAY, usize::MAX),
    ])
    .await;
    let c = c.max_response(1 << 20);
    let get = || c.send(reqwest::Method::GET, "/", None, "");
    use rdb_client::reqwest;
    assert_eq!(get().await.unwrap().len(), 1 << 20);
    for _ in 0..2 {
        let e = get().await.unwrap_err();
        assert!(matches!(e, Error::TooLarge(n) if n == 1 << 20), "{e}");
    }
    let e = get().await.unwrap_err();
    assert!(
        matches!(&e, Error::Server { status: 502, reason, .. } if reason.len() == 500),
        "{e}"
    );
    // (beside what was asked for, what fits into the sockets)
    assert!(*taken.lock().unwrap() < 1000);
}
