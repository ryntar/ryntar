//! Queries of EQL in the background, and the queries of ES|QL that are at work (answers as those of Elasticsearch 9.5.7).
use crate::medium_tests::{call, good, refused};
use serde_json::{json, Value as J};

#[test]
fn a_query_of_eql_goes_on_without_its_client() {
    let s = crate::sql_page_tests::started();
    good(
        &s,
        "POST /e/_doc/1?refresh=true",
        r#"{"@timestamp":"2027-01-01T00:00:00Z","event":{"category":"process"},"n":1}"#,
    );
    const ALL: &str = r#"{"query":"any where true"}"#;
    let event = json!({"value": 1, "relation": "eq"});
    // (nobody waits for so long: it is a search like others)
    for line in ["", "?keep_on_completion=true", "?keep_alive=5m"] {
        let v = good(&s, &format!("POST /e/_eql/search{line}"), ALL);
        assert_eq!((v.get("id"), &v["hits"]["total"]), (None, &event), "{line}: {v}");
    }
    let wait = "wait_for_completion_timeout=10s";
    let v = good(&s, &format!("POST /e/_eql/search?{wait}"), ALL);
    assert_eq!((v.get("id"), &v["is_running"]), (None, &json!(false)), "{v}");
    let body =
        r#"{"query":"any where true","keep_on_completion":true,"keep_alive":"2m","wait_for_completion_timeout":"10s"}"#;
    for (line, body) in [
        (format!("POST /e/_eql/search?{wait}&keep_on_completion=true"), ALL),
        ("GET /e/_eql/search".into(), body),
    ] {
        let v = good(&s, &line, body);
        let id = v["id"].as_str().expect("an id");
        for more in ["", "?keep_alive=10m&wait_for_completion_timeout=1s"] {
            assert_eq!(good(&s, &format!("GET /_eql/search/{id}{more}"), ""), v);
        }
        let mut told = good(&s, &format!("GET /_eql/search/status/{id}"), "");
        assert!(told["expiration_time_in_millis"].take().as_u64().is_some());
        let want = json!({"id": id, "is_running": false, "is_partial": false, "expiration_time_in_millis": null,
            "completion_status": 200});
        assert_eq!(told, want);
        refused(
            &s,
            &format!("GET /_eql/search/{id}?x=1"),
            "",
            400,
            "unrecognized parameter: [x]",
        );
        refused(
            &s,
            &format!("GET /_query/async/{id}"),
            "",
            404,
            "resource_not_found_exception",
        );
        let gone = good(&s, &format!("DELETE /_eql/search/{id}"), "");
        assert_eq!(gone, json!({"acknowledged": true}));
        for line in ["GET /_eql/search/", "GET /_eql/search/status/", "DELETE /_eql/search/"] {
            refused(&s, &format!("{line}{id}"), "", 404, "resource_not_found_exception");
        }
    }
    // (what was wrong is told to who comes for the answer)
    let v = good(
        &s,
        "POST /e/_eql/search?wait_for_completion_timeout=0",
        r#"{"query":"any whe"}"#,
    );
    if v["is_running"] == true {
        assert_eq!((&v["is_partial"], &v["hits"]), (&json!(true), &json!({})));
        let id = v["id"].as_str().expect("an id");
        let (status, v) = call(&s, &format!("GET /_eql/search/{id}?{wait}"), "");
        assert_eq!((status, &v["error"]["type"]), (400, &json!("parsing_exception")), "{v}");
        let told = good(&s, &format!("GET /_eql/search/status/{id}"), "");
        assert_eq!(told["completion_status"], 400);
    }
    let least = "[keep_alive] must be greater than 1 minute, got:30s;";
    refused(&s, "POST /e/_eql/search?keep_alive=30s", ALL, 400, least);
    for (key, v, why) in [
        ("keep_alive", json!("30s"), least),
        ("keep_alive", json!(5), "failed to parse field [keep_alive]"),
        ("keep_on_completion", json!("x"), "only [true] or [false] are allowed"),
        (
            "wait_for_completion_timeout",
            J::Null,
            "wait_for_completion_timeout doesn't support values of type: VALUE_NULL",
        ),
        (
            "wait_for_completion_timeout",
            json!("x"),
            "unit is missing or unrecognized",
        ),
    ] {
        let body = json!({"query": "any where true", key: v}).to_string();
        refused(&s, "POST /e/_eql/search", &body, 400, why);
    }
    for line in [
        "GET /_eql/search/abc",
        "GET /_eql/search/status/abc",
        "DELETE /_eql/search/abc",
    ] {
        refused(&s, line, "", 400, "invalid id: [abc]");
    }
}

/// So many rows come of each document that the query is long at work.
#[test]
fn a_query_of_esql_is_seen_and_ends_when_it_is_told_to() {
    let s = crate::sql_page_tests::started();
    let docs: String = (0..2000)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"stopped_at\":{i},\"t\":\"a b\"}}\n"))
        .collect();
    good(&s, "POST /q/_bulk?refresh=true", &docs);
    let ten = "[1,2,3,4,5,6,7,8,9,10]";
    let query = format!(
        "FROM q | EVAL a={ten}, b={ten}, c={ten}, d={ten} | MV_EXPAND a | MV_EXPAND b | MV_EXPAND c | MV_EXPAND d \
         | STATS n = COUNT(a), m = MAX(stopped_at)"
    );
    let asked = json!({"query": query, "wait_for_completion_timeout": "1ms", "keep_alive": "5m"});
    let v = good(&s, "POST /_query/async", &asked.to_string());
    assert_eq!(v["is_running"], true, "{v}");
    let id = v["id"].as_str().expect("an id").to_string();
    let one = format!("GET /_query/queries/{id}");
    // (until it has read something)
    let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let told = loop {
        let (status, v) = call(&s, &one, "");
        if status == 200 && v["documents_found"].as_u64().unwrap() > 1 {
            break v;
        }
        assert!(std::time::Instant::now() < end, "{status} {v}");
        std::thread::sleep(std::time::Duration::from_millis(5));
    };
    assert!(
        told["query"] == query && told["running_time_nanos"].as_u64() > Some(0),
        "{told}"
    );
    let all = good(&s, "GET /_query/queries", "");
    let seen = &all["queries"][&id];
    assert!(
        seen["query"] == query && seen.get("documents_found").is_none() && seen["start_time_millis"].is_u64(),
        "{all}"
    );
    refused(
        &s,
        &format!("POST /_query/async/{id}/stop"),
        "{}",
        400,
        "does not support having a body",
    );
    let v = good(&s, &format!("POST /_query/async/{id}/stop"), "");
    let read = v["documents_found"].as_u64().unwrap();
    assert!(read > 0 && read < 2000, "{v}");
    assert_eq!(
        (&v["is_running"], &v["is_partial"]),
        (&json!(false), &json!(true)),
        "{v}"
    );
    // (each document that was read has all of its rows)
    assert_eq!(v["values"], json!([[read * 10_000, read - 1]]));
    assert_eq!(good(&s, &format!("GET /_query/async/{id}"), ""), v);
    refused(&s, &one, "", 404, "isn't running");
    good(&s, &format!("DELETE /_query/async/{id}"), "");
    refused(
        &s,
        &format!("POST /_query/async/{id}/stop"),
        "",
        404,
        "resource_not_found_exception",
    );
    refused(&s, "GET /_query/queries/abc", "", 400, "invalid id: [abc]");

    // one that is done is given as it is
    let asked =
        json!({"query": "FROM q | LIMIT 1 | KEEP t", "wait_for_completion_timeout": "10s", "keep_on_completion": true});
    let v = good(&s, "POST /_query/async", &asked.to_string());
    let id = v["id"].as_str().expect("an id");
    let stopped = good(&s, &format!("POST /_query/async/{id}/stop"), "");
    assert_eq!(
        (&stopped["is_partial"], &stopped["values"]),
        (&json!(false), &json!([["a b"]]))
    );
}

/// `took`, the times and the throttling are of the run.
fn of_run(mut v: J) -> J {
    for k in ["start_time_in_millis", "running_time_in_nanos"] {
        assert!(v[k].take().is_u64(), "{k}");
    }
    v
}

#[test]
fn a_reindex_has_paths_of_its_own() {
    let s = crate::sql_page_tests::started();
    let docs: String = (0..300)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    good(&s, "POST /rs/_bulk?refresh=true", &docs);
    let go = |to: &str, rate: &str| {
        let body = json!({"source": {"index": "rs", "size": 10}, "dest": {"index": to}}).to_string();
        let v = good(&s, &format!("POST /_reindex?wait_for_completion=false{rate}"), &body);
        v["task"].as_str().expect("a task").to_string()
    };
    // (other tests of the process have tasks, too)
    let mine = |line: &str, id: &str| {
        let mut all = good(&s, line, "");
        let list = all["reindex"].as_array_mut().expect("a list");
        list.iter_mut().find(|t| t["id"] == id).map(J::take)
    };
    let id = go("rd1", "&requests_per_second=5");
    let short = of_run(mine("GET /_reindex", &id).expect("it runs"));
    let want = json!({"id": id, "start_time_in_millis": null, "running_time_in_nanos": null, "cancelled": false});
    assert_eq!(short, want);
    let whole = mine("GET /_reindex?detailed=true", &id).expect("it runs");
    assert_eq!(whole["description"], "reindex from [rs] to [rd1]");
    let one = good(&s, &format!("GET /_reindex/{id}"), "");
    assert_eq!((&one["completed"], &one["id"]), (&json!(false), &json!(id)));
    assert!(one.get("response").is_none() && one.get("action").is_none(), "{one}");
    refused(
        &s,
        &format!("GET /_reindex/{id}?wait_for_completion=true&timeout=50ms"),
        "",
        429,
        "timeout_exception",
    );
    let end = good(&s, &format!("POST /_reindex/{id}/_cancel"), "");
    assert_eq!(
        (&end["completed"], &end["cancelled"]),
        (&json!(true), &json!(true)),
        "{end}"
    );
    assert_eq!(end["response"]["canceled"], "by user request", "{end}");
    let mut after = good(&s, &format!("GET /_reindex/{id}"), "");
    assert_eq!(after["cancelled"], false);
    after["cancelled"] = json!(true);
    assert_eq!(after, end);
    assert_eq!(mine("GET /_reindex", &id), None);
    let gone = format!("reindex task [{id}] either not found or completed");
    refused(&s, &format!("POST /_reindex/{id}/_cancel"), "", 404, &gone);

    let id = go("rd2", "&requests_per_second=5");
    let v = good(
        &s,
        &format!("POST /_reindex/{id}/_cancel?wait_for_completion=false"),
        "",
    );
    assert_eq!(v, json!({"acknowledged": true}));
    let id = go("rd3", "");
    let v = good(&s, &format!("GET /_reindex/{id}?wait_for_completion=true"), "");
    assert_eq!(
        (&v["completed"], &v["response"]["created"]),
        (&json!(true), &json!(300)),
        "{v}"
    );

    // another kind of task is none of these, and goes on
    let v = good(
        &s,
        "POST /rs/_update_by_query?wait_for_completion=false&requests_per_second=5&scroll_size=10",
        "",
    );
    let id = v["task"].as_str().expect("a task");
    let gone = format!("Reindex operation [{id}] not found");
    refused(&s, &format!("GET /_reindex/{id}"), "", 404, &gone);
    refused(
        &s,
        &format!("POST /_reindex/{id}/_cancel"),
        "",
        404,
        "either not found or completed",
    );
    assert_eq!(good(&s, &format!("GET /_tasks/{id}"), "")["task"]["cancelled"], false);
    good(&s, &format!("POST /_tasks/{id}/_cancel?wait_for_completion=true"), "");

    refused(
        &s,
        "GET /_reindex/abc:1",
        "",
        404,
        "Reindex operation [abc:1] not found",
    );
    refused(
        &s,
        "POST /_reindex/abc:1/_cancel",
        "",
        404,
        "[abc:1] either not found or completed",
    );
    for line in ["GET /_reindex/zz", "POST /_reindex/zz/_cancel"] {
        refused(&s, line, "", 400, "malformed task id zz");
    }
    refused(
        &s,
        "GET /_reindex?detailed=x",
        "",
        400,
        "only [true] or [false] are allowed",
    );
    refused(
        &s,
        "POST /_reindex/abc:1/_cancel?x=1",
        "",
        400,
        "unrecognized parameter: [x]",
    );
}
