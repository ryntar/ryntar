//! Roles put many at once, role mappings and service accounts beside the answers of Elasticsearch 9.5.7, recorded from it.
use crate::api::Server;
use crate::http::Request;
use crate::{rights, scope, service};
use serde_json::{json, Value as J};

fn request(line: &str, body: &J) -> Request {
    let (method, path) = line.split_once(' ').unwrap();
    let (path, q) = path.split_once('?').unwrap_or((path, ""));
    let q = q.split('&').filter_map(|kv| kv.split_once('='));
    Request {
        method: method.into(),
        path: crate::http::decode_path(path),
        query: q.map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        headers: Vec::new(),
        body: match body {
            J::Null => Vec::new(),
            // (as it was sent)
            b => b.as_str().unwrap().as_bytes().to_vec(),
        },
    }
}

/// `{"q": method and path, "b": the body as it was sent, "s": the status, "a": the answer}`, one after the other. The places
/// in the text are left out, as this server leaves them out.
#[test]
fn recorded_answers() {
    let s = crate::oracle::server();
    // (the order of the privileges in a message is another one each time Elasticsearch starts)
    let names = regex::Regex::new(r"(privilege names|indices privileges) \[[^\]]*\]").unwrap();
    let mut wrong = Vec::new();
    for (at, line) in include_str!("testdata/es_recorded_security.jsonl").lines().enumerate() {
        let r: J = crate::jsonin::from_str(line).unwrap();
        let req = request(r["q"].as_str().unwrap(), &r["b"]);
        let segments = req.segments();
        let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
        let (status, got) = match parts[0] {
            "_security" => match rights::routed(&s, &req, &parts[1..]) {
                // (no such endpoint: what leads here answers it)
                None => (405, J::Null),
                Some(Ok(a)) => (a.status, crate::jsonin::from_slice(&a.body).unwrap()),
                Some(Err(e)) => (e.status, e.to_json()),
            },
            _ => {
                let body = crate::jsonin::from_slice(&req.body).unwrap_or(J::Null);
                s.call(&req.method, &req.path, vec![], &body)
            }
        };
        let got: J = crate::jsonin::from_str(&names.replace_all(&got.to_string(), "$1 [..]")).unwrap();
        let want = (r["s"].as_u64().unwrap() as u16, &r["a"]);
        if (status, &got) != want && (status, want.0 / 100) != (405, 4) {
            wrong.push(format!(
                "line {}: {} {}\n  is {status} {got}\n  not {} {}",
                at + 1,
                r["q"],
                r["b"],
                want.0,
                want.1
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Which requests of an account are refused (403): as in Elasticsearch, but for those that are named here.
#[test]
fn accounts_may_do_what_they_may_in_elasticsearch() {
    let s: Server = crate::oracle::server();
    assert!(s.call("PUT", "/fh-other/_doc/1", vec![], &json!({"a": 1, "b": 2})).0 < 300);
    let mut wrong = Vec::new();
    for line in include_str!("testdata/es_recorded_accounts.jsonl").lines() {
        let r: J = crate::jsonin::from_str(line).unwrap();
        let _as = scope::enter(service::account(r["who"].as_str().unwrap()));
        let refused = match scope::gate(&s, &request(r["q"].as_str().unwrap(), &r["b"])) {
            Err(e) => e.status == 403,
            Ok(_) => false,
        };
        if refused != (r["refused"] == true) {
            wrong.push(format!("{} {} {}: refused {refused}", r["who"], r["q"], r["b"]));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
