//! What requests get that Elasticsearch answers in a way of its own (checked against 9.5.7).
use crate::api::Server;
use crate::http::Request;
use serde_json::{json, Value as J};

pub(crate) fn call(s: &Server, line: &str, body: &str) -> (u16, J) {
    let (method, url) = line.split_once(' ').unwrap();
    let (path, q) = url.split_once('?').unwrap_or((url, ""));
    let r = s.handle(&Request {
        method: method.into(),
        path: path.into(),
        query: q
            .split('&')
            .filter(|x| !x.is_empty())
            .map(|kv| kv.split_once('=').unwrap_or((kv, "")))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        headers: vec![],
        body: body.as_bytes().to_vec(),
    });
    (r.status, serde_json::from_slice(&r.body).unwrap_or(J::Null))
}

pub(crate) fn good(s: &Server, line: &str, body: &str) -> J {
    let (status, v) = call(s, line, body);
    assert!(status < 300, "{line}: {status} {v}");
    v
}

pub(crate) fn refused(s: &Server, line: &str, body: &str, status: u16, what: &str) {
    let (st, v) = call(s, line, body);
    assert_eq!(st, status, "{line} {body}: {v}");
    assert!(v.to_string().contains(what), "{line} {body}: {v}");
}

fn count(s: &Server, of: &str) -> J {
    good(s, &format!("GET {of}"), "")["count"].clone()
}

#[test]
fn versions_of_the_client_keep_older_writes_away() {
    let s = crate::oracle::server();
    good(&s, "PUT /i/_doc/a?version=5&version_type=external", r#"{"v":5}"#);
    for (q, body) in [
        ("version=5&version_type=external", r#"{"v":0}"#),
        ("version=4&version_type=external_gte", r#"{"v":0}"#),
    ] {
        refused(&s, &format!("PUT /i/_doc/a?{q}"), body, 409, "is higher");
    }
    let r = good(&s, "PUT /i/_doc/a?version=5&version_type=external_gte", r#"{"v":6}"#);
    assert_eq!(r["_version"], 5);
    // (a delete keeps its version, also of what is not there)
    let line = "{\"delete\":{\"_index\":\"i\",\"_id\":\"b\",\"version\":9,\"version_type\":\"external\"}}\n\
                {\"index\":{\"_index\":\"i\",\"_id\":\"b\",\"version\":8,\"version_type\":\"external\"}}\n{}\n";
    let r = good(&s, "POST /_bulk", line);
    assert_eq!(
        [&r["items"][0]["delete"]["status"], &r["items"][1]["index"]["status"]],
        [&json!(404), &json!(409)],
        "{r}"
    );
    refused(&s, "PUT /i/_doc/a?version=9", "{}", 400, "if_seq_no");
    refused(
        &s,
        "PUT /i/_doc/a?version=9&version_type=x",
        "{}",
        400,
        "No version type",
    );
    let doc = r#"{"doc":{"v":7}}"#;
    refused(
        &s,
        "POST /i/_update/a?if_seq_no=77&if_primary_term=1",
        doc,
        409,
        "required seqNo",
    );
    let seq = good(&s, "GET /i/_doc/a", "")["_seq_no"].clone();
    good(&s, &format!("POST /i/_update/a?if_seq_no={seq}&if_primary_term=1"), doc);
}

#[test]
fn one_action_that_cannot_be_done_fails_alone() {
    let s = crate::oracle::server();
    good(&s, "PUT /i", r#"{"aliases":{"r":{"index_routing":"1"}}}"#);
    let lines = [
        r#"{"index":{"_index":"r","_id":"1","routing":"2"}}"#,
        "{}",
        r#"{"index":{"_index":"<x{","_id":"1"}}"#,
        "{}",
        r#"{"delete":{"_index":"gone","_id":"1"}}"#,
        r#"{"index":{"_index":"i","_id":""}}"#,
        "{}",
        r#"{"index":{"_index":"new","_id":"1","require_alias":true}}"#,
        "{}",
        r#"{"index":{"_index":"i","_id":"ok"}}"#,
        "{}",
        "",
    ];
    let r = good(&s, "POST /_bulk?refresh=true", &lines.join("\n"));
    let status: Vec<J> = r["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i.as_object().unwrap().values().next().unwrap()["status"].clone())
        .collect();
    assert_eq!(status, [400, 400, 404, 400, 404, 201], "{r}");
    assert_eq!(count(&s, "/i/_count"), 1);
    for i in ["gone", "new"] {
        assert_eq!(call(&s, &format!("GET /{i}/_count"), "").0, 404, "{i}");
    }
    let long = format!(
        "{{\"index\":{{\"_index\":\"i\",\"_id\":\"{}\"}}}}\n{{}}\n",
        "x".repeat(513)
    );
    refused(&s, "POST /_bulk", &long, 400, "512 bytes");
    refused(&s, "PUT /i/_doc/1?require_alias=true", "{}", 404, "is not an alias");
}

#[test]
fn a_question_mark_in_a_name_is_no_wildcard() {
    let s = crate::oracle::server();
    good(&s, "PUT /ab", "");
    for line in ["DELETE /a?", "GET /a?/_count"] {
        let (m, p) = line.split_once(' ').unwrap();
        let r = s.handle(&Request {
            method: m.into(),
            path: p.into(),
            query: vec![],
            headers: vec![],
            body: vec![],
        });
        assert_eq!(r.status, 404, "{line}");
    }
    good(&s, "GET /ab/_count", "");
}

#[test]
fn names_of_aliases_are_checked_and_the_read_block_is_refused() {
    let s = crate::oracle::server();
    good(&s, "PUT /i", "");
    for bad in ["_all", "*", "a,b", "-x", "#", "", ".", "a b", "a:b"] {
        let body = json!({"actions": [{"add": {"index": "i", "alias": bad}}]}).to_string();
        refused(&s, "POST /_aliases", &body, 400, "invalid_alias_name_exception");
    }
    refused(
        &s,
        "POST /_aliases",
        r#"{"actions":[{"add":{"index":"i"}}]}"#,
        400,
        "[alias]",
    );
    refused(&s, "PUT /n", r#"{"aliases":{"n":{}}}"#, 400, "self-conflicts");
    let t = r#"{"index_patterns":["t*"],"template":{"aliases":{"_x":{}}}}"#;
    refused(&s, "PUT /_index_template/t", t, 400, "invalid_alias_name_exception");
    let blocked = r#"{"settings":{"index.blocks.read":true}}"#;
    refused(&s, "PUT /n", blocked, 400, "read block");
    let t = format!(r#"{{"index_patterns":["t*"],"template":{blocked}}}"#);
    refused(&s, "PUT /_index_template/t", &t, 400, "read block");
}

#[test]
fn a_routing_is_kept_by_counts_and_points_in_time_and_not_by_other_ways() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /i",
        r#"{"settings":{"number_of_shards":5},"aliases":{"one":{"search_routing":"1"},"all":{}}}"#,
    );
    for r in 0..20 {
        good(
            &s,
            &format!("PUT /i/_doc/{r}?routing={r}"),
            &json!({ "k": r }).to_string(),
        );
    }
    good(&s, "POST /i/_refresh", "");
    let few = count(&s, "/one/_count");
    assert!(few.as_u64().unwrap() < 20 && few != 0, "{few}");
    assert_eq!(count(&s, "/i/_count?routing=1"), few);
    for whole in ["i,one", "one,all", "*", "i"] {
        assert_eq!(count(&s, &format!("/{whole}/_count")), 20, "{whole}");
    }
    let pit = good(&s, "POST /one/_pit?keep_alive=1m", "")["id"].clone();
    let body = json!({"pit": {"id": pit}, "track_total_hits": true}).to_string();
    let r = good(&s, "POST /_search", &body);
    assert_eq!(r["hits"]["total"]["value"], few);
    refused(
        &s,
        "POST /_search?routing=1",
        &body,
        400,
        "cannot be used with point in time",
    );
    // (the parameters of each search of an _msearch, and those of the request)
    let lines = "{\"index\":\"i\",\"routing\":\"1\"}\n{}\n{\"index\":\"nope\"}\n{}\n";
    let r = good(&s, "POST /_msearch?ignore_unavailable=true", lines);
    assert_eq!(r["responses"][0]["hits"]["total"]["value"], few, "{r}");
    assert_eq!(r["responses"][1]["status"], 200, "{r}");
    refused(&s, "POST /_msearch", "{\"index\":\"i\",\"x\":1}\n{}\n", 400, "key [x]");
}

#[test]
fn joined_documents_come_from_the_point_in_time() {
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"j":{"type":"join","relations":{"p":"c"}}}}}"#;
    for i in ["a", "b"] {
        good(&s, &format!("PUT /{i}"), map);
        good(&s, &format!("PUT /{i}/_doc/1"), r#"{"j":"p"}"#);
        good(
            &s,
            &format!("PUT /{i}/_doc/2?routing=1&refresh=true"),
            r#"{"j":{"name":"c","parent":"1"}}"#,
        );
    }
    let pit = good(&s, "POST /a/_pit?keep_alive=1m", "")["id"].clone();
    good(&s, "DELETE /a/_doc/2?routing=1&refresh=true", "");
    let aggs = json!({"pit": {"id": pit}, "size": 0, "aggs": {"c": {"children": {"type": "c"}}}});
    let r = good(&s, "POST /_search", &aggs.to_string());
    assert_eq!(r["aggregations"]["c"]["doc_count"], 1, "{r}");
    let child = json!({"has_child": {"type": "c", "query": {"match_all": {}}, "inner_hits": {}}});
    let r = good(
        &s,
        "POST /_search",
        &json!({"pit": {"id": pit}, "query": child}).to_string(),
    );
    assert_eq!(
        r["hits"]["hits"][0]["inner_hits"]["c"]["hits"]["total"]["value"], 1,
        "{r}"
    );
    // (a count leaves nothing of the inner hits behind)
    good(&s, "POST /b/_count", &json!({ "query": child }).to_string());
    let r = good(&s, "POST /b/_search", "");
    assert!(r["hits"]["hits"][0].get("inner_hits").is_none(), "{r}");
}
