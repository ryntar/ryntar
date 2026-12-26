//! Closed indices, as Elasticsearch 9.5.7 answers about them (each answer here was compared with one of it).
use crate::api::Server;
use crate::regress::{call, good};
use serde_json::{json, Value as J};

type Files = rdb_common::sync::Arc<dyn rdb_format::storage::Storage>;

/// A server with a journal on these files.
fn started(files: &Files) -> Server {
    let s = crate::oracle::server_on(files.clone());
    s.journaled.store(true, std::sync::atomic::Ordering::SeqCst);
    s.load_catalog().unwrap();
    s
}

fn filled(files: &Files) -> Server {
    let s = started(files);
    good(
        &s,
        "PUT /c1",
        r#"{"settings":{"number_of_shards":2,"number_of_replicas":0}}"#,
    );
    good(&s, "PUT /c1/_doc/1?refresh=true", r#"{"a":1}"#);
    // (acknowledged, and in the journal only)
    good(&s, "PUT /c1/_doc/2", r#"{"a":3}"#);
    good(&s, "PUT /c2/_doc/1?refresh=true", r#"{"a":2}"#);
    s
}

fn files() -> Files {
    rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::default())
}

#[track_caller]
fn closed(r: (u16, J)) {
    assert_eq!(
        (r.0, &r.1["error"]["type"]),
        (400, &json!("index_closed_exception")),
        "{}",
        r.1
    );
    assert_eq!(
        (&r.1["error"]["reason"], &r.1["error"]["index"]),
        (&json!("closed"), &json!("c1"))
    );
}

#[test]
fn a_closed_index_is_not_read_or_written_until_it_is_opened() {
    let files = files();
    let s = filled(&files);
    let pit = good(&s, "POST /c1/_pit?keep_alive=1m", "")["id"].clone();
    let scroll = good(&s, "GET /c1/_search?scroll=1m", r#"{"size":1}"#)["_scroll_id"].clone();
    let done = json!({"acknowledged": true, "shards_acknowledged": true, "indices": {"c1": {"closed": true}}});
    assert_eq!(good(&s, "POST /c1/_close", ""), done);
    let again = json!({"acknowledged": true, "shards_acknowledged": false, "indices": {}});
    assert_eq!(good(&s, "POST /c1/_close", ""), again);
    let gone = |r: (u16, J)| assert_eq!(r.0, 404, "{}", r.1);
    gone(call(&s, "POST /_search", &json!({"pit": {"id": pit}}).to_string()));
    gone(call(
        &s,
        "POST /_search/scroll",
        &json!({"scroll_id": scroll}).to_string(),
    ));
    let checks = |s: &Server| {
        for (r, body) in [
            ("GET /c1/_search", ""),
            ("GET /c1,c2/_search", ""),
            ("GET /c1*/_search?expand_wildcards=all", ""),
            ("GET /c1/_count", ""),
            ("GET /c1/_doc/1", ""),
            ("PUT /c1/_doc/3", r#"{"a":1}"#),
            ("PUT /c1/_create/3", r#"{"a":1}"#),
            ("POST /c1/_doc", r#"{"a":1}"#),
            ("DELETE /c1/_doc/1", ""),
            ("POST /c1/_refresh", ""),
            ("GET /c1/_stats", ""),
            ("POST /c1/_delete_by_query", r#"{"query":{"match_all":{}}}"#),
        ] {
            closed(call(s, r, body));
        }
        let blocked = "index [c1] blocked by: [FORBIDDEN/4/index closed];";
        for (r, body) in [
            ("POST /c1/_update/1", r#"{"doc":{"a":1}}"#),
            ("POST /_query", r#"{"query":"FROM c1"}"#),
            ("GET /c1/_eql/search", r#"{"query":"any where true"}"#),
        ] {
            let r = call(s, r, body);
            assert_eq!((r.0, &r.1["error"]["reason"]), (403, &json!(blocked)), "{}", r.1);
        }
        let bulk =
            "{\"index\":{\"_index\":\"c1\"}}\n{\"a\":1}\n{\"index\":{\"_index\":\"c2\",\"_id\":\"1\"}}\n{\"a\":2}\n";
        let r = good(s, "POST /_bulk?refresh=true", bulk);
        assert_eq!(r["items"][0]["index"]["error"]["type"], json!("index_closed_exception"));
        assert_eq!(r["items"][1]["index"]["status"], json!(200));
        let found = |r: &str| good(s, r, "")["hits"]["total"]["value"].clone();
        assert_eq!(found("GET /c*/_search"), json!(1));
        assert_eq!(found("GET /c1,c2/_search?ignore_unavailable=true"), json!(1));
        assert_eq!(found("GET /c1*/_search"), json!(0));
        assert_eq!(call(s, "GET /c1*/_search?allow_no_indices=false", "").0, 404);
        let of = good(s, "GET /c1/_stats/docs?forbid_closed_indices=false", "")["indices"]["c1"].clone();
        assert_eq!(
            (&of["status"], &of["total"]["docs"]["count"]),
            (&json!("close"), &json!(2))
        );
        // what it is may be asked, and changed
        assert!(good(s, "GET /c1/_mapping", "")["c1"].is_object());
        assert_eq!(good(s, "GET /c1*/_mapping", ""), json!({}));
        let set = good(s, "GET /c1/_settings", "");
        assert_eq!(set["c1"]["settings"]["index"]["verified_before_close"], json!("true"));
        let state = good(s, "GET /_cluster/state", "");
        assert_eq!(state["metadata"]["indices"]["c1"]["state"], json!("close"));
        assert_eq!(
            state["blocks"]["indices"]["c1"]["4"]["levels"],
            json!(["read", "write"])
        );
        let of = good(s, "GET /_cat/indices/c1?format=json", "");
        assert_eq!((&of[0]["status"], &of[0]["docs.count"]), (&json!("close"), &J::Null));
    };
    checks(&s);
    good(&s, "PUT /c1/_settings", r#"{"index.*":null}"#);
    checks(&s);
    s.close_data();
    drop(s);
    let s = started(&files);
    checks(&s);
    let open = json!({"acknowledged": true, "shards_acknowledged": true});
    assert_eq!(good(&s, "POST /c1/_open", ""), open);
    assert_eq!(good(&s, "GET /c1/_search", "")["hits"]["total"]["value"], json!(2));
    assert_eq!(good(&s, "GET /c1/_doc/2", "")["_source"], json!({"a": 3}));
    assert_eq!(good(&s, "PUT /c1/_doc/3", r#"{"a":4}"#)["result"], json!("created"));
    s.close_data();
    drop(s);
    let s = started(&files);
    good(&s, "POST /c1/_refresh", "");
    assert_eq!(good(&s, "GET /c1/_count", "")["count"], json!(3));
}

#[test]
fn what_close_and_open_refuse() {
    let s = filled(&files());
    let refused = |r: &str, body: &str, status: u16, why: &str| {
        let r = call(&s, r, body);
        assert_eq!(r.0, status, "{}", r.1);
        assert!(
            r.1["error"]["reason"].as_str().is_some_and(|x| x.contains(why)),
            "{}",
            r.1
        );
    };
    for what in ["_close", "_open"] {
        let all = "Wildcard expressions or all indices are not allowed";
        refused(&format!("POST /c*/{what}"), "", 400, all);
        refused(&format!("POST /_all/{what}"), "", 400, all);
        refused(
            &format!("POST /{what}"),
            "",
            400,
            "Validation Failed: 1: index is missing;",
        );
        refused(&format!("POST /c1,nope/{what}"), "", 404, "no such index [nope]");
        refused(&format!("POST /c1/{what}"), "{}", 400, "does not support having a body");
    }
    assert_eq!(good(&s, "GET /c1/_count", "")["count"], json!(1));
    good(&s, "POST /c1,nope/_close?ignore_unavailable=true", "");
    // a setting that only a closed index may change, and one that none may
    good(&s, "PUT /c1/_settings", r#"{"index.codec":"best_compression"}"#);
    let fixed = "final c1 setting [index.number_of_shards], not updateable";
    refused("PUT /c1/_settings", r#"{"index.number_of_shards":3}"#, 400, fixed);
    refused(
        "PUT /c2/_settings",
        r#"{"index.codec":"best_compression"}"#,
        400,
        "for open indices [[c2/",
    );
    refused(
        "PUT /c1/_settings",
        r#"{"index.verified_before_close":false}"#,
        400,
        "private setting",
    );
    for t in ["0", "500ms", "-1"] {
        let r = format!("POST /c2/_async_search?keep_alive={t}");
        refused(
            &r,
            "{}",
            400,
            "[keep_alive] must be greater or equals than 1 second, got:",
        );
    }
}
