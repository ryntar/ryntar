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
    // (a text with a space is a date neither for the mapping nor for a field that is one)
    good(&s, "PUT /n/_doc/1", r#"{"d":"2024-05-06 10:00:00"}"#);
    let m = good(&s, "GET /n/_mapping", "");
    assert_eq!(m["n"]["mappings"]["properties"]["d"]["type"], "text");
    let blank = r#"{"d":"2024-05-06 10:00:00"}"#;
    refused(&s, "PUT /i/_doc/sp", blank, 400, "of type [date]");
}

/// The order of the rows of a segment, and what is refused, recorded from Elasticsearch 9.5.7.
#[test]
fn rows_follow_the_settings_of_the_index_sort() {
    let s = crate::oracle::server();
    let index = |settings: J| {
        let types = json!({"n": {"type": "long"}, "k": {"type": "keyword"}, "t": {"type": "text"},
            "nd": {"type": "long", "doc_values": false}});
        json!({"settings": settings, "mappings": {"properties": types}}).to_string()
    };
    let docs = [
        json!({"n": [1, 9], "k": ["a", "z"]}),
        json!({"n": 5, "k": "m"}),
        json!({}),
        json!({"n": [4, 6], "k": ["b", "c"]}),
        json!({"n": [0, 3], "k": ["d", "y"]}),
        json!({"n": 7}),
    ];
    let rows = |index: &str, sort: J| {
        let r = good(
            &s,
            &format!("POST /{index}/_search"),
            &json!({ "sort": [sort] }).to_string(),
        );
        let hits = r["hits"]["hits"].as_array().unwrap().iter();
        hits.map(|h| h["_id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
            .join(" ")
    };
    for (n, (settings, order)) in [
        (json!({"index.sort.field": "n", "index.sort.missing": "_first"}), "2 4 0 3 1 5"),
        (json!({"index.sort.field": ["n", "k"], "index.sort.order": ["desc", "asc"], "index.sort.mode": ["min", "max"]}), "5 1 3 0 4 2"),
        (json!({"index.sort.field": "n", "index.sort.order": "desc"}), "0 5 3 1 4 2"),
        (json!({"index.sort.field": "n"}), "4 0 3 1 5 2"),
        (json!({"index.sort.field": "k", "index.sort.order": "desc", "index.sort.missing": "_first"}), "2 5 0 4 1 3"),
        (json!({"index.sort.field": "n", "index.sort.mode": "max"}), "4 1 3 5 0 2"),
    ]
    .into_iter()
    .enumerate()
    {
        // (as one segment is built, and as segments are merged)
        for merged in [false, true] {
            let i = format!("s{n}{merged}");
            good(&s, &format!("PUT /{i}"), &index(settings.clone()));
            for (id, d) in docs.iter().enumerate() {
                good(&s, &format!("PUT /{i}/_doc/{id}?refresh={merged}"), &d.to_string());
            }
            good(&s, &format!("POST /{i}/_forcemerge?max_num_segments=1"), "");
            good(&s, &format!("POST /{i}/_refresh"), "");
            assert_eq!(rows(&i, json!("_doc")), order, "{settings} {merged}");
            // a search by the field is as ever, whatever the rows follow
            for (sort, want) in [
                (json!({"n": "asc"}), "4 0 3 1 5 2"),
                (json!({"n": "desc"}), "0 5 3 1 4 2"),
                (json!({"n": {"order": "asc", "missing": "_first"}}), "2 4 0 3 1 5"),
            ] {
                assert_eq!(rows(&i, sort.clone()), want, "{settings} {sort}");
            }
        }
    }
    for (settings, why) in [
        (json!({"index.sort.field": "zz"}), "unknown index sort field:[zz]"),
        (json!({"index.sort.field": "_doc"}), "unknown index sort field:[_doc]"),
        (
            json!({"index.sort.field": "t"}),
            "docvalues not found for index sort field:[t]",
        ),
        (
            json!({"index.sort.field": "nd"}),
            "docvalues not found for index sort field:[nd]",
        ),
        (
            json!({"index.sort.field": "_id"}),
            "docvalues not found for index sort field:[_id]",
        ),
        (
            json!({"index.sort.missing": "_last"}),
            "setting [index.sort.missing] requires [index.sort.field] to be configured",
        ),
        (
            json!({"index.sort.field": ["n", "k"], "index.sort.mode": ["min"]}),
            "size mismatch",
        ),
        (
            json!({"index.sort.field": ["n", "k"], "index.sort.missing": ["_last"]}),
            "index.sort.field:[n, k] index.sort.missing:[_last], size mismatch",
        ),
    ] {
        refused(&s, "PUT /bad", &index(settings), 400, why);
    }
    good(&s, "PUT /seq", &index(json!({"index.sort.field": "_seq_no"})));
}

/// What Elasticsearch 9.5.7 takes and refuses, recorded from it.
#[test]
fn a_shape_must_be_one() {
    let s = crate::oracle::server();
    let types = r#"{"mappings":{"properties":{"g":{"type":"geo_shape"},"c":{"type":"geo_shape","coerce":true}}}}"#;
    good(&s, "PUT /g", types);
    let open = json!([[[0, 0], [1, 0], [1, 1], [0, 1]]]);
    for (kind, c, taken) in [
        ("point", json!([1, 2, 3]), true),
        ("point", json!(["NaN", "NaN"]), false),
        ("point", json!(["1", "2"]), false),
        ("point", json!([]), false),
        ("point", json!([1]), false),
        ("point", json!([1, 2, 3, 4]), false),
        ("polygon", json!([[[0, 0], [1, 0], [1, 1], [0, 0]]]), true),
        ("polygon", json!([]), false),
        ("polygon", json!([[]]), false),
        ("polygon", json!([[[0, 0]]]), false),
        ("polygon", json!([[[0, 0], [1, 0], [0, 0]]]), false),
        ("polygon", open.clone(), false),
        ("multipolygon", json!([]), false),
        ("multipolygon", json!([[]]), false),
        ("linestring", json!([[0, 0], [1, 0]]), true),
        ("linestring", json!([]), false),
        ("linestring", json!([[0, 0]]), false),
        ("multipoint", json!([]), false),
        ("multipoint", json!([[1, 2], ["NaN", 3]]), false),
        ("multilinestring", json!([]), false),
        ("envelope", json!([[0, 1], [1, 0]]), true),
        ("envelope", json!([[0, 0], [1, 1]]), false),
        ("envelope", json!([[0, 1]]), false),
        ("envelope", json!([]), false),
    ] {
        let doc = json!({"g": {"type": kind, "coordinates": c}}).to_string();
        if taken {
            good(&s, "PUT /g/_doc/1", &doc);
        } else {
            refused(
                &s,
                "PUT /g/_doc/1",
                &doc,
                400,
                "failed to parse field [g] of type [geo_shape]",
            );
        }
    }
    for text in [
        "POINT (NaN 1)",
        "LINESTRING (0 0)",
        "POLYGON ((0 0, 1 0, 1 1, 0 1))",
        "BBOX (0, 1, 0, 1)",
    ] {
        let doc = json!({ "g": text }).to_string();
        refused(
            &s,
            "PUT /g/_doc/1",
            &doc,
            400,
            "failed to parse field [g] of type [geo_shape]",
        );
    }
    // `coerce` closes a ring, and the shape of a query is read so
    let shape = json!({"type": "polygon", "coordinates": open});
    good(&s, "PUT /g/_doc/c?refresh=true", &json!({ "c": shape }).to_string());
    let q = json!({"query": {"geo_shape": {"c": {"shape": shape}}}});
    assert_eq!(ids(&s, "g", q), ["c"]);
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
        rdb_common::thread::scope(|sc| {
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

/// The documents each query finds.
fn finds(s: &Server, cases: &[(J, &[&str])]) {
    for (q, want) in cases {
        let mut got = ids(s, "q", json!({"size": 50, "query": q}));
        got.sort();
        assert_eq!(got, *want, "{q}");
    }
}

#[test]
fn values_of_queries_are_read_exactly_and_by_the_type_of_the_field() {
    let s = crate::oracle::server();
    let types = r#"{"mappings":{"properties":{"d":{"type":"date"},"f":{"type":"float"},"h":{"type":"half_float"},
        "l":{"type":"long"},"i":{"type":"integer"},"b":{"type":"boolean"},"ip":{"type":"ip"},"r":{"type":"integer_range"}}}}"#;
    good(&s, "PUT /q", types);
    for (id, doc) in [
        (
            "1",
            json!({"d": "2024-01-01T00:00:00Z", "f": 0.1, "h": 0.1, "l": 9007199254740993i64, "i": 5, "b": true,
                   "ip": "10.0.0.1", "r": {"gte": 1, "lte": 5}}),
        ),
        (
            "2",
            json!({"d": "2024-01-01T15:30:00Z", "f": 0.3, "h": 0.3, "l": 9007199254740992i64, "i": -7, "b": false,
                   "ip": ["10.9.9.9", "10.0.1.1"], "r": {"gte": 10, "lte": 20}}),
        ),
        (
            "3",
            json!({"d": ["2020-01-01", "2024-01-20T00:00:00Z"], "l": 1, "i": 2000}),
        ),
    ] {
        good(&s, &format!("PUT /q/_doc/{id}?refresh=true"), &doc.to_string());
    }
    finds(
        &s,
        &[
            // a day is all of it; a month that is not given is the first one, and so is a day
            (json!({"term": {"d": "2024-01-01"}}), &["1", "2"]),
            (json!({"match": {"d": "2024"}}), &["1", "2"]),
            (json!({"term": {"d": "2024-01||/M"}}), &["1", "2", "3"]),
            (
                json!({"terms": {"d": ["2024-01-01", "2020-01-01", 1704067200000i64]}}),
                &["1", "2", "3"],
            ),
            (
                json!({"bool": {"filter": [{"terms": {"d": ["2024-01-20", "2024-01-01T15"]}}]}}),
                &["2", "3"],
            ),
            (json!({"term": {"d": 1704067200000i64}}), &["1"]),
            // bounds of the width of the field
            (json!({"range": {"f": {"lte": 0.1}}}), &["1"]),
            (json!({"range": {"f": {"gt": 0.1}}}), &["2"]),
            (
                json!({"bool": {"filter": [{"term": {"i": 5}}, {"range": {"f": {"gte": 0.1}}}]}}),
                &["1"],
            ),
            (json!({"term": {"h": 0.1}}), &["1"]),
            (json!({"range": {"h": {"lt": 0.1}}}), &["1"]),
            (json!({"range": {"f": {"gte": "NaN"}}}), &[]),
            // integers past 2^53
            (json!({"term": {"l": "9007199254740993"}}), &["1"]),
            (json!({"term": {"l": 9007199254740992i64}}), &["2"]),
            (json!({"range": {"l": {"gt": "9007199254740992.0"}}}), &["1"]),
            (json!({"range": {"i": {"gt": 4.5, "lt": 5.5}}}), &["1"]),
            (json!({"range": {"i": {"gte": -7.5, "lte": -6.5}}}), &["2"]),
            (json!({"term": {"i": 99999999999i64}}), &[]),
            (json!({"range": {"l": {"gt": i64::MAX}}}), &[]),
            (json!({"range": {"b": {"gt": false}}}), &["1"]),
            (
                json!({"terms": {"ip": ["10.0.0.0/24", "10.0.0.0/16", "1.1.1.1"]}}),
                &["1", "2"],
            ),
            (json!({"terms": {"r": [5, 5, 7, 20]}}), &["1", "2"]),
            (json!({"terms": {"r": [0, 6, 9]}}), &[]),
            (json!({"ids": {"values": "1"}}), &["1"]),
            (json!({"ids": {"values": [1, "2"], "boost": 3}}), &["1", "2"]),
        ],
    );
    for (q, what) in [
        (
            json!({"range": {"i": {"lt": 2147483648i64}}}),
            "is out of range for an integer",
        ),
        (json!({"range": {"l": {"lt": 1e30}}}), "is out of range for a long"),
        (json!({"range": {"b": {"gte": 1}}}), "Can't parse boolean value [1]"),
        (json!({"term": {"d": "soon"}}), "soon"),
        (json!({"ids": {"values": [null]}}), "[ids]"),
        (json!({"ids": {"values": 5}}), "[ids]"),
        (json!({"ids": {"values": [], "x": 1}}), "[ids]"),
        (
            json!({"match": {"i": {"query": "5", "fuzziness": 1}}}),
            "Can only use fuzzy queries on",
        ),
        (
            json!({"match": {"i": {"query": "5", "max_expansions": 0}}}),
            "requires maxExpansions to be positive",
        ),
        (
            json!({"match": {"i": {"query": "5", "max_expansions": "x"}}}),
            "For input string",
        ),
    ] {
        refused(&s, "POST /q/_search", &json!({ "query": q }).to_string(), 400, what);
    }
    let top = good(&s, "POST /q/_search", r#"{"query":{"ids":{"values":["1"],"boost":3}}}"#);
    assert_eq!(top["hits"]["max_score"], 3.0);
}

#[test]
fn a_minimum_above_the_number_of_clauses_matches_nothing() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /q",
        r#"{"mappings":{"properties":{"t":{"type":"text"},"u":{"type":"text"},"k":{"type":"keyword"},"n":{"type":"integer"},"d":{"type":"date"}}}}"#,
    );
    for (id, doc) in [
        (
            "1",
            json!({"t": "red green blue", "u": "apple", "k": "abcd", "n": 5, "d": "2024-05-05"}),
        ),
        ("2", json!({"t": "red 5", "u": "pear", "k": "xy", "n": 7})),
        ("3", json!({"t": "aa", "u": "2024-05-05", "k": "acbd"})),
    ] {
        good(&s, &format!("PUT /q/_doc/{id}?refresh=true"), &doc.to_string());
    }
    let red = json!({"term": {"t": "red"}});
    let words = |kind: &str, msm: J| json!({kind: {"t": {"query": "red green", "minimum_should_match": msm}}});
    let fuzzy = |v: &str, more: J| {
        let mut o = json!({"value": v, "fuzziness": 2});
        o.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        json!({"fuzzy": {"k": o}})
    };
    let multi = |q: &str, typ: &str, fields: J| json!({"multi_match": {"query": q, "type": typ, "fields": fields}});
    finds(
        &s,
        &[
            (json!({"bool": {"should": [red], "minimum_should_match": 2}}), &[]),
            (
                json!({"bool": {"filter": [red], "should": [red], "minimum_should_match": 2}}),
                &[],
            ),
            (
                json!({"bool": {"must_not": [{"term": {"n": 5}}], "minimum_should_match": 1}}),
                &["2", "3"],
            ),
            (
                json!({"bool": {"should": [red], "minimum_should_match": -9}}),
                &["1", "2"],
            ),
            (words("match", json!(2)), &["1"]),
            (words("match", json!(3)), &[]),
            (words("match", json!("200%")), &[]),
            (words("match_bool_prefix", json!(3)), &[]),
            (
                json!({"match": {"t": {"query": "red", "minimum_should_match": 5}}}),
                &["1", "2"],
            ),
            (
                json!({"query_string": {"query": "red green", "fields": ["t"], "minimum_should_match": "100%"}}),
                &["1"],
            ),
            // more edits than letters; a prefix as long as the word leaves what may follow it
            (json!({"fuzzy": {"t": {"value": "a", "fuzziness": 2}}}), &["2", "3"]),
            (fuzzy("abcd", json!({"prefix_length": 4})), &["1"]),
            (fuzzy("abc", json!({"prefix_length": 3})), &["1"]),
            (fuzzy("x", json!({"prefix_length": 7})), &["2"]),
            (
                json!({"match": {"t": {"query": "re", "fuzziness": 1, "prefix_length": 2}}}),
                &["1", "2"],
            ),
            (fuzzy("abcd", json!({})), &["1", "3"]),
            (json!({"match": {"k": {"query": "acbd", "fuzziness": 1}}}), &["1", "3"]),
            (
                json!({"match": {"k": {"query": "acbd", "fuzziness": 1, "fuzzy_transpositions": false}}}),
                &["3"],
            ),
            // numbers and dates are fields like others
            (multi("5", "best_fields", json!(["t", "n"])), &["1", "2"]),
            (multi("2024-05-05", "best_fields", json!(["*"])), &["1", "3"]),
            (multi("red", "best_fields", json!(["*"])), &["1", "2"]),
            (multi("5", "cross_fields", json!(["u", "n"])), &["1"]),
            (multi("red 7", "phrase", json!(["t", "k"])), &[]),
        ],
    );
    for (q, what) in [
        (multi("red", "best_fields", json!(["t", "n"])), "For input string"),
        (
            multi("5", "phrase_prefix", json!(["t", "n"])),
            "Can only use phrase prefix queries on text fields",
        ),
    ] {
        refused(&s, "POST /q/_search", &json!({ "query": q }).to_string(), 400, what);
    }
    // the one search that is refused leaves the others their answers
    let many = format!(
        "{{}}\n{{}}\n{{}}\n{}\n",
        json!({"query": multi("red", "best_fields", json!(["n"]))})
    );
    let r = good(&s, "POST /q/_msearch", &many);
    assert_eq!([&r["responses"][0]["status"], &r["responses"][1]["status"]], [200, 400]);
}

#[test]
fn a_by_query_request_does_what_it_says_or_nothing() {
    let s = crate::oracle::server();
    for d in 0..40 {
        good(&s, &format!("PUT /q/_doc/{d}?refresh=true"), r#"{"v":1}"#);
    }
    let all = |more: &str| format!("{{\"query\":{{\"match_all\":{{}}}}{more}}}");
    for (line, body, what) in [
        (
            "POST /q/_delete_by_query?max_docs=1,000",
            all(""),
            "Failed to parse int parameter [max_docs]",
        ),
        (
            "POST /q/_delete_by_query?scroll_size=x",
            all(""),
            "Failed to parse int parameter [scroll_size]",
        ),
        ("POST /q/_delete_by_query", all(",\"max_docs\":{}"), "[max_docs]"),
        ("POST /q/_delete_by_query", all(",\"max_doc\":1"), "[max_doc]"),
        (
            "POST /q/_update_by_query",
            all(",\"slice\":{\"id\":2,\"max\":2}"),
            "max must be greater than id",
        ),
    ] {
        refused(&s, line, &body, 400, what);
    }
    assert_eq!(count(&s, "/q/_count"), 40);
    let r = good(
        &s,
        "POST /q/_delete_by_query?refresh=true",
        &all(",\"max_docs\":\"10\""),
    );
    assert_eq!(r["deleted"], 10);
    let part = |i: u8| {
        let r = good(
            &s,
            "POST /q/_update_by_query",
            &all(&format!(",\"slice\":{{\"id\":{i},\"max\":2}}")),
        );
        r["updated"].as_u64().unwrap()
    };
    let (a, b) = (part(0), part(1));
    assert!(a > 0 && b > 0 && a + b == 30, "{a} {b}");
}
