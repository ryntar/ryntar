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

fn ids(s: &Server, index: &str, body: J) -> Vec<String> {
    let r = good(s, &format!("POST /{index}/_search?size=100"), &body.to_string());
    let mut ids: Vec<String> = r["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    ids
}

#[test]
fn dates_of_documents_are_read_as_elasticsearch_reads_them() {
    let s = crate::oracle::server();
    good(&s, "PUT /i", r#"{"mappings":{"properties":{"d":{"type":"date"}}}}"#);
    let day = 1_714_953_600_000i64; // 2024-05-06
    let hour = 3_600_000;
    for (n, (text, ms)) in [
        ("2024-05-06T10:00+02:00", day + 8 * hour),
        ("2024-05-06T10:00:00+0200", day + 8 * hour),
        ("2024-05-06T10:00:00+02", day + 8 * hour),
        ("2024-05-06T10+02", day + 8 * hour),
        ("2024-05-06T10:00:00,123", day + 10 * hour + 123),
        ("2024-05-06T10:00:00.123456789Z", day + 10 * hour + 123),
        ("2024-05-06T10:00:00Europe/Paris", day + 8 * hour),
        ("2024-05-06T10:00:00GMT+2", day + 8 * hour),
        ("2024-05-06T10:00:00+02:00:30", day + 8 * hour - 30_000),
        ("2024-05-06T", day),
        ("123.7", 123),
        ("-123.7", -124),
        ("-1000", -93_724_128_000_000),
    ]
    .into_iter()
    .enumerate()
    {
        good(
            &s,
            &format!("PUT /i/_doc/{n}?refresh=true"),
            &json!({ "d": text }).to_string(),
        );
        let q = json!({"query": {"range": {"d": {"gte": ms, "lte": ms}}}, "sort": ["d"]});
        let found = ids(&s, "i", q);
        assert!(found.contains(&n.to_string()), "{text}");
    }
    for bad in [
        "2024-05-06T10:00:00Zjunk",
        "2024-05-06junk",
        " 2024-05-06",
        "2024/05/06",
        "2024-05-06T10:0",
        "2024-05-06T10:00:00+2",
        "2024-05-06T10:00:00.Z",
        "2024-05-06T10:00:00.1234567891Z",
        "2024-05-06T10:00:00EST",
        "2024-05-06Z",
    ] {
        refused(
            &s,
            "PUT /i/_doc/x",
            &json!({ "d": bad }).to_string(),
            400,
            "of type [date]",
        );
    }
    // (a text with a space is no date for the mapping, but a field that is one takes it)
    good(&s, "PUT /n/_doc/1", r#"{"d":"2024-05-06 10:00:00"}"#);
    let m = good(&s, "GET /n/_mapping", "");
    assert_eq!(m["n"]["mappings"]["properties"]["d"]["type"], "text");
    good(&s, "PUT /i/_doc/sp", r#"{"d":"2024-05-06 10:00:00"}"#);
}

#[test]
fn an_object_is_no_value_of_a_scalar_field_or_of_a_multi_field() {
    let s = crate::oracle::server();
    good(&s, "PUT /i/_doc/1", r#"{"foo":"bar","n":1}"#);
    for body in [
        r#"{"foo":{"keyword":"x"}}"#,
        r#"{"foo":{}}"#,
        r#"{"foo":[{"keyword":"x"}]}"#,
        r#"{"foo.keyword":"x"}"#,
    ] {
        refused(&s, "PUT /i/_doc/2", body, 400, "field [foo] of type [text]");
    }
    refused(&s, "PUT /i/_doc/2", r#"{"n":{}}"#, 400, "field [n] of type [long]");
}

#[test]
fn a_field_written_twice_in_a_document_keeps_both_values() {
    let s = crate::oracle::server();
    good(&s, "PUT /i/_doc/0", r#"{"a":{"b":1}}"#);
    good(&s, "PUT /i/_doc/1", r#"{"a":{"b":1},"a.b":2}"#);
    good(&s, "PUT /i/_doc/2?refresh=true", r#"{"a.b":2,"a":{"b":[1,5]}}"#);
    assert_eq!(ids(&s, "i", json!({"query": {"term": {"a.b": 1}}})), ["0", "1", "2"]);
    assert_eq!(ids(&s, "i", json!({"query": {"term": {"a.b": 2}}})), ["1", "2"]);
    let sum = json!({"aggs": {"s": {"sum": {"field": "a.b"}}}}).to_string();
    let r = good(&s, "POST /i/_search", &sum);
    assert_eq!(r["aggregations"]["s"]["value"], 12.0);
}

#[test]
fn shapes_go_over_the_date_line_and_come_in_arrays() {
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"s":{"type":"geo_shape"},"p":{"type":"geo_point"}}}}"#;
    good(&s, "PUT /i", map);
    let ring = |c: [[i32; 2]; 4]| json!([c[0], c[1], c[2], c[3], c[0]]);
    let narrow = ring([[-170, 10], [170, 10], [170, -10], [-170, -10]]);
    let hole = ring([[-175, 5], [-175, -5], [175, -5], [175, 5]]);
    let docs = [
        (
            "envelope",
            json!({"type": "envelope", "coordinates": [[170, 10], [-170, -10]]}),
        ),
        (
            "wide",
            json!({"type": "polygon", "coordinates": [ring([[170, 10], [-170, 10], [-170, -10], [170, -10]])]}),
        ),
        ("narrow", json!({"type": "polygon", "coordinates": [narrow]})),
        ("holed", json!({"type": "polygon", "coordinates": [narrow, hole]})),
        ("text", json!("POLYGON ((-170 10, 170 10, 170 -10, -170 -10, -170 10))")),
        (
            "both",
            json!([{"type": "point", "coordinates": [1, 1]}, {"type": "point", "coordinates": [178, 0]}]),
        ),
        (
            "collection",
            json!("GEOMETRYCOLLECTION (POINT (1 1), LINESTRING (1 1, 2 2), MULTIPOINT (3 3, (4 4)))"),
        ),
        // (its two arms do not meet at the date line)
        (
            "fork",
            json!({"type": "polygon", "coordinates": [[[-160, 40], [160, 40], [160, 37], [-170, 37], [-170, 35],
            [160, 35], [160, 32], [-160, 32], [-160, 40]]]}),
        ),
    ];
    for (id, shape) in docs {
        good(&s, &format!("PUT /i/_doc/{id}"), &json!({ "s": shape }).to_string());
    }
    let split = json!({"x": [{"s": {"type": "point", "coordinates": [1, 1]}}, {"s": {"type": "point", "coordinates": [50, 5]}}]});
    good(&s, "PUT /i/_doc/empty?refresh=true", r#"{"p":[],"s":[]}"#);
    let at = |x: f64, y: f64| {
        let shape = json!({"type": "point", "coordinates": [x, y]});
        ids(&s, "i", json!({"query": {"geo_shape": {"s": {"shape": shape}}}}))
    };
    assert_eq!(at(178.0, 0.0), ["both", "envelope", "narrow", "text"]);
    assert_eq!(at(-172.0, 8.0), ["envelope", "holed", "narrow", "text"]);
    assert_eq!(at(1.0, 1.0), ["both", "collection", "wide"]);
    assert_eq!(at(4.0, 4.0), ["collection", "wide"]);
    assert_eq!(at(178.0, 39.0), ["fork"]);
    assert_eq!(at(-165.0, 36.0), ["fork"]);
    assert!(at(178.0, 36.0).is_empty() && at(180.0, 36.0).is_empty());
    let inside = json!({"type": "envelope", "coordinates": [[165, 15], [-165, -15]]});
    let q = json!({"query": {"geo_shape": {"s": {"relation": "within", "shape": inside}}}});
    assert_eq!(ids(&s, "i", q), ["envelope", "holed", "narrow", "text"]);
    good(
        &s,
        "PUT /j",
        r#"{"mappings":{"properties":{"x":{"properties":{"s":{"type":"geo_shape"}}}}}}"#,
    );
    good(&s, "PUT /j/_doc/1?refresh=true", &split.to_string());
    let q = json!({"query": {"geo_shape": {"x.s": {"shape": {"type": "point", "coordinates": [50, 5]}}}}});
    assert_eq!(ids(&s, "j", q), ["1"]);
}

#[test]
fn a_part_with_a_minus_takes_away_what_was_named_before_it() {
    let s = crate::oracle::server();
    good(&s, "PUT /e1", r#"{"aliases":{"ea":{},"eb":{}}}"#);
    good(&s, "PUT /e2", r#"{"aliases":{"ea":{}}}"#);
    good(&s, "PUT /e3", "");
    good(
        &s,
        "PUT /_index_template/l",
        r#"{"index_patterns":["lg-*"],"data_stream":{}}"#,
    );
    good(&s, "PUT /_data_stream/lg-a", "");
    good(&s, "PUT /_data_stream/lg-b", "");
    // (each answer is that of Elasticsearch 9.5.7)
    for (expr, want) in [
        ("e1,e2,-e1", "e2"),
        ("-e1,e*", "e1 e2 e3"),
        ("e*,-e*,e1", "e1"),
        ("e*,-ea", "e1 e2 e3"),
        ("e*,-ea*", "e3"),
        ("ea,-e1", "e1 e2"),
        ("ea,-e*", "e1 e2"),
        ("ea,e3,-ea", "e3"),
        ("e*,-*", ""),
        ("lg-*,-lg-b*", "a"),
        ("lg-*,-.ds-lg-b*", "a"),
        ("lg-a,lg-b,-lg-b", "a"),
        ("lg-*,-lg-b", "a b"),
    ] {
        let r = good(&s, &format!("GET /{expr}/_settings"), "");
        let got: Vec<&str> = r
            .as_object()
            .unwrap()
            .keys()
            .map(|n| n.strip_prefix(".ds-lg-").map_or(n.as_str(), |n| &n[..1]))
            .collect();
        assert_eq!(got.join(" "), want, "{expr}");
    }
}

/// A kill leaves files of segments that no manifest has; a damaged shard is no reason for the other indices not to open.
#[test]
fn a_start_removes_leftovers_and_leaves_out_only_what_is_damaged() {
    let dir = crate::snaptests::Dir::new("leftovers");
    let open = || crate::snaptests::server(&dir.0);
    let s = open();
    for i in ["good", "bad"] {
        good(&s, &format!("PUT /{i}/_doc/1?refresh=true"), r#"{"a":1}"#);
    }
    s.save_catalog().unwrap();
    let of = |i: &str| {
        let uuid = s.indices().iter().find(|x| x.name == i).unwrap().uuid.clone();
        dir.0.join(uuid).join("0")
    };
    let (whole, broken) = (of("good"), of("bad"));
    // (as the server does when it closes)
    s.indices().iter().for_each(|i| i.keep_files());
    drop(s);
    std::fs::write(whole.join("seg-99999999.src"), "x").unwrap();
    std::fs::write(whole.join("seg-99999999.pack.tmp"), "x").unwrap();
    let files = |d: &std::path::Path| {
        let mut all: Vec<_> = std::fs::read_dir(d).unwrap().map(|f| f.unwrap().file_name()).collect();
        all.sort();
        all
    };
    let kept = files(&broken);
    for f in &kept {
        if f.to_string_lossy().starts_with("seg-") {
            std::fs::write(broken.join(f), "broken").unwrap();
        }
    }
    let s = open();
    println!(
        "{:?} {:?}",
        files(&whole),
        s.indices()
            .iter()
            .map(|i| (i.name.clone(), i.broken().map(String::from)))
            .collect::<Vec<_>>()
    );
    assert!(!files(&whole).iter().any(|f| f.to_string_lossy().contains("99999999")));
    assert_eq!(count(&s, "/good/_count"), 1);
    assert_eq!(good(&s, "GET /_cluster/health", "")["status"], "red");
    for line in [
        "GET /bad/_count",
        "GET /bad/_doc/1",
        "PUT /bad/_doc/2",
        "POST /bad/_search",
        "GET /bad,good/_count",
    ] {
        refused(&s, line, "{}", 503, "cannot be opened");
    }
    good(&s, "POST /_refresh", "");
    assert_eq!(files(&broken), kept);
    good(&s, "DELETE /bad", "");
    assert_eq!(good(&s, "GET /_cluster/health", "")["status"], "yellow");
}

#[test]
fn searches_of_an_idle_index_wait_for_its_refresh() {
    let s = crate::oracle::server();
    good(&s, "PUT /i", r#"{"settings":{"number_of_shards":4}}"#);
    let i = s.indices()[0].clone();
    for round in 1..=5u64 {
        for d in 0..200 {
            good(
                &s,
                &format!("PUT /i/_doc/{round}-{d}"),
                r#"{"a":"some words of a text"}"#,
            );
        }
        i.sleep();
        cdb_common::thread::scope(|sc| {
            for _ in 0..6 {
                sc.spawn(|| assert_eq!(count(&s, "/i/_count"), round * 200));
            }
        });
    }
}

#[test]
fn a_wildcard_field_takes_long_values() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /i",
        r#"{"mappings":{"properties":{"w":{"type":"wildcard"},"k":{"type":"keyword"}}}}"#,
    );
    let long = format!("begin{}end", "x".repeat(100_000));
    good(&s, "PUT /i/_doc/1?refresh=true", &json!({ "w": long }).to_string());
    refused(
        &s,
        "PUT /i/_doc/2",
        &json!({ "k": long }).to_string(),
        400,
        "immense term",
    );
    assert_eq!(ids(&s, "i", json!({"query": {"wildcard": {"w": "begin*end"}}})), ["1"]);
    assert_eq!(ids(&s, "i", json!({"query": {"term": {"w": long}}})), ["1"]);
}
