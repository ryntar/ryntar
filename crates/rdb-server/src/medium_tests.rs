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
    (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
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

/// The hits and scores of Elasticsearch 9.5.7.
#[test]
fn more_like_this_takes_the_terms_elasticsearch_takes() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /ml",
        r#"{"mappings":{"properties":{"a":{"type":"text"},"b":{"type":"text"},"k":{"type":"keyword"},
        "m":{"type":"match_only_text"},"n":{"type":"long"}}}}"#,
    );
    let docs = [
        r#"{"a":"red green blue","b":"red cyan","k":"red"}"#,
        r#"{"a":"green","b":"red"}"#,
        r#"{"b":"red green"}"#,
        r#"{"b":"blue blue"}"#,
        r#"{"k":"red"}"#,
        r#"{"k":"blue"}"#,
        r#"{"a":"cyan"}"#,
        r#"{"m":"red"}"#,
        r#"{"a":"blue black"}"#,
        r#"{"a":"black white green red"}"#,
    ];
    for (i, d) in docs.iter().enumerate() {
        good(&s, &format!("PUT /ml/_doc/{i}"), d);
    }
    good(&s, "POST /ml/_refresh", "");
    let request = |more: &J| {
        let mut q = json!({"min_term_freq": 1, "min_doc_freq": 1, "minimum_should_match": 1});
        q.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        json!({ "query": { "more_like_this": q } }).to_string()
    };
    let of = |id: &str| json!({"_index": "ml", "_id": id});
    for (more, hits) in [
        (
            json!({"fields": ["a", "b"], "like": "red green blue cyan"}),
            "6:1.7845 0:1.5683 1:1.1263 8:0.9093 9:0.4038 2:0.337",
        ),
        (
            json!({"fields": ["b", "a"], "like": "red green blue cyan"}),
            "0:2.7058 1:1.1263 8:0.9093 9:0.4038 2:0.337",
        ),
        (
            json!({"fields": ["a", "b"], "like": ["red", "blue"], "boost_terms": 1}),
            "0:1.2081 8:1.0393 1:0.4325 2:0.337",
        ),
        (
            json!({"fields": ["a"], "like": {"doc": {"a": "red", "b": "blue", "k": "blue"}}}),
            "3:1.5915 5:0.9808 0:0.7621 9:0.6559",
        ),
        (json!({"fields": ["a"], "like": of("0")}), "9:1.0598 8:0.9093 1:0.6938"),
        (json!({"like": of("0")}), "1:1.1263 9:1.0598 8:0.9093 4:0.47 2:0.337"),
        (json!({"like": of("0"), "max_query_terms": 1}), "9:0.6559 4:0.47"),
        (
            json!({"fields": ["a", "b"], "like": ["cyan", of("9")]}),
            "6:1.7845 0:1.2313 8:0.9093 1:0.6938",
        ),
        (
            json!({"fields": ["a", "b"], "like": "red green", "unlike": "red"}),
            "1:0.6938 0:0.4692 9:0.4038",
        ),
        (
            json!({"fields": ["a", "b"], "like": "red green", "minimum_should_match": "100%"}),
            "1:1.1263 0:0.8062",
        ),
        (
            json!({"like": {"_index": "ml", "_id": "0", "fields": ["b"]}}),
            "1:0.4325 2:0.337",
        ),
        (
            json!({"fields": ["a"], "like": "red red green", "boost_terms": 2}),
            "0:4.4227 9:3.8066 1:1.3876",
        ),
        (
            json!({"fields": ["n"], "like": "red", "fail_on_unsupported_field": false}),
            "",
        ),
    ] {
        let r = good(&s, "POST /ml/_search", &request(&more));
        let got = r["hits"]["hits"].as_array().unwrap().iter().map(|h| {
            let score = (h["_score"].as_f64().unwrap() * 1e4).round() / 1e4;
            format!("{}:{score}", h["_id"].as_str().unwrap())
        });
        assert_eq!(got.collect::<Vec<_>>().join(" "), hits, "{more}");
    }
    for (more, says) in [
        (
            json!({"fields": ["a", "n"], "like": "red"}),
            "only supports text/keyword fields: [n]",
        ),
        (
            json!({"fields": ["m"], "like": of("0")}),
            "only supports text/keyword fields: [m]",
        ),
        (
            json!({"fields": ["nope"], "like": "red"}),
            "No analyzer configured for field nope",
        ),
        (json!({"like": "red"}), "cannot infer the field"),
    ] {
        let (path, query) = ("/ml/_search", request(&more));
        let r = s.handle(&Request {
            method: "POST".into(),
            path: path.into(),
            query: vec![],
            headers: vec![],
            body: query.into_bytes(),
        });
        let text = String::from_utf8_lossy(&r.body).into_owned();
        assert!(r.status == 400 && text.contains(says), "{more} {text}");
    }
}

/// As Lucene orders and compares doubles; the answers of Elasticsearch 9.5.7.
#[test]
fn the_two_zeros_are_two_values() {
    let s = crate::oracle::server();
    for merged in [false, true] {
        let name = format!("z{merged}");
        good(
            &s,
            &format!("PUT /{name}"),
            r#"{"mappings":{"properties":{"d":{"type":"double"},"f":{"type":"float"},"h":{"type":"half_float"},
            "s":{"type":"scaled_float","scaling_factor":100}}}}"#,
        );
        for (id, v) in [("neg", -0.0), ("pos", 0.0), ("one", 1.0), ("m", -1.0)] {
            let doc = json!({"d": v, "f": v, "h": v, "s": v}).to_string();
            good(&s, &format!("PUT /{name}/_doc/{id}?refresh=true"), &doc);
        }
        if merged {
            good(&s, &format!("POST /{name}/_forcemerge?max_num_segments=1"), "");
        }
        for f in ["d", "f", "h", "s"] {
            let whole = f == "s";
            for (q, hits, scaled) in [
                (json!({"term": {f: 0.0}}), "pos", "neg pos"),
                (json!({"term": {f: -0.0}}), "neg", "neg pos"),
                (json!({"terms": {f: [0.0, 1]}}), "one pos", "neg one pos"),
                (json!({"range": {f: {"gte": 0.0}}}), "one pos", "neg one pos"),
                (json!({"range": {f: {"gte": -0.0}}}), "neg one pos", "neg one pos"),
                (json!({"range": {f: {"gt": -0.0}}}), "one pos", "one"),
                (json!({"range": {f: {"lt": 0.0}}}), "m neg", "m"),
                (json!({"range": {f: {"lte": -0.0}}}), "m neg", "m neg pos"),
                (
                    json!({"bool": {"filter": [{"ids": {"values": ["neg"]}}, {"range": {f: {"gte": 0.0}}}]}}),
                    "",
                    "neg",
                ),
            ] {
                let got = ids(&s, &name, json!({ "query": q })).join(" ");
                assert_eq!(got, if whole { scaled } else { hits }, "{q} {merged}");
            }
            for (order, rows) in [("asc", "m neg pos one"), ("desc", "one pos neg m")] {
                let body = json!({"sort": [{f: order}]}).to_string();
                let r = good(&s, &format!("POST /{name}/_search"), &body);
                let hits = r["hits"]["hits"].as_array().unwrap().iter();
                let got: Vec<_> = hits.map(|h| h["_id"].as_str().unwrap()).collect();
                // (whole numbers have one zero: the three are equal, in the order of their rows)
                let rows = match (whole, order) {
                    (false, _) => rows,
                    (true, "asc") => "m neg pos one",
                    (true, _) => "one neg pos m",
                };
                assert_eq!(got.join(" "), rows, "{f} {order} {merged}");
            }
            let body = json!({"aggs": {"t": {"terms": {"field": f}}, "i": {"terms": {"field": f, "include": [0.0]}}}});
            let r = good(&s, &format!("POST /{name}/_search"), &body.to_string());
            let count = |a: &str| r["aggregations"][a]["buckets"].as_array().unwrap().len();
            assert_eq!((count("t"), count("i")), (if whole { 3 } else { 4 }, 1), "{f} {r}");
        }
    }
}

/// `-0` is a whole number, of which there is one zero; the answers of Elasticsearch 9.5.7.
#[test]
fn a_whole_zero_has_no_sign() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /w",
        r#"{"mappings":{"properties":{"d":{"type":"double"},"k":{"type":"keyword"},"l":{"type":"long"}}}}"#,
    );
    let doc = |id: &str, v: &str| format!(r#"{{"d":{v},"k":{v},"l":{v},"dyn_{id}":{v},"s":"-0 , \" -0"}}"#);
    good(&s, "PUT /w/_doc/a", &doc("a", "-0"));
    good(&s, "PUT /w/_doc/e", &doc("e", r#""-0""#));
    let mut bulk = String::new();
    for (id, v) in [("b", "-0.0"), ("c", "0"), ("g", "-0e0"), ("n", "-0")] {
        bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{id}\"}}}}\n{}\n", doc(id, v)));
    }
    let r = good(&s, "POST /w/_bulk?refresh=true", &bulk);
    assert_eq!(r["errors"], false, "{r}");
    let found = |q: &str| ids(&s, "w", crate::jsonin::from_str(q).unwrap()).join(" ");
    for (q, hits) in [
        (r#"{"term":{"d":0}}"#, "a c n"),
        (r#"{"term":{"d":-0}}"#, "a c n"),
        (r#"{"term":{"d":-0.0}}"#, "b e g"),
        (r#"{"term":{"d":"-0"}}"#, "b e g"),
        (r#"{"range":{"d":{"lt":0}}}"#, "b e g"),
        (r#"{"range":{"d":{"lt":-0}}}"#, "b e g"),
        (r#"{"range":{"d":{"gte":-0}}}"#, "a c n"),
        (r#"{"term":{"l":-0}}"#, "a b c e g n"),
    ] {
        // (as the text a client sends, and as the servers send it to each other)
        let r = good(&s, "POST /w/_search", &format!(r#"{{"query":{q},"sort":"_doc"}}"#));
        let mut got: Vec<_> = r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_id"].as_str().unwrap())
            .collect();
        got.sort();
        assert_eq!(
            (got.join(" "), found(&format!(r#"{{"query":{q}}}"#))),
            (hits.to_string(), hits.to_string()),
            "{q}"
        );
    }
    let m = good(&s, "GET /w/_mapping", "");
    let of = |f: &str| m["w"]["mappings"]["properties"][f]["type"].clone();
    assert_eq!(
        (of("dyn_a"), of("dyn_n"), of("dyn_b"), of("dyn_g")),
        (json!("long"), json!("long"), json!("float"), json!("float"))
    );
    // the source stays as it was sent; what a script writes is the number
    let raw = |p: &str| {
        let r = s.handle(&Request {
            method: "GET".into(),
            path: p.into(),
            query: vec![],
            headers: vec![],
            body: vec![],
        });
        String::from_utf8_lossy(&r.body).into_owned()
    };
    assert!(raw("/w/_doc/a").contains(r#""d":-0,"#), "{}", raw("/w/_doc/a"));
    good(
        &s,
        "POST /w/_update/a?refresh=true",
        r#"{"script":"ctx._source.x = ctx._source.d"}"#,
    );
    assert!(raw("/w/_doc/a").contains(r#""x":0"#), "{}", raw("/w/_doc/a"));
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
/// Whatever goes wrong at a start, the files stay as they are: once it is put right, all is there.
#[test]
fn a_start_that_fails_deletes_nothing() {
    use rdb_format::storage::{FaultyStorage, LocalFs};
    let dir = crate::snaptests::Dir::new("starts");
    let open = || crate::snaptests::server(&dir.0);
    let s = open();
    good(
        &s,
        "PUT /a",
        r#"{"settings":{"refresh_interval":"-1"},"mappings":{"properties":{"n":{"type":"nested"}}}}"#,
    );
    for k in 0..3 {
        good(&s, &format!("PUT /a/_doc/{k}?refresh=true"), r#"{"a":1,"n":[{"x":1}]}"#);
    }
    good(&s, "PUT /b/_doc/1?refresh=true", r#"{"a":1}"#);
    s.save_catalog().unwrap();
    let index = s.cat().indices["a"].clone();
    let base = dir.0.join(&index.shard_segments(0)[2].0.base);
    assert_eq!(index.shard_segments(0).len(), 3);
    drop(index);
    let mapping = dir.0.join(format!("{}/mapping.json", s.cat().indices["b"].uuid));
    s.close_data();
    drop(s);
    let whole = |why: &str| {
        let s = open();
        assert_eq!(
            (count(&s, "/a/_count"), count(&s, "/b/_count")),
            (json!(3), json!(1)),
            "{why}"
        );
        s.close_data();
    };
    // a segment that does not open, with others before it
    let of = |ext: &str| std::path::PathBuf::from(format!("{}.{ext}", base.display()));
    let file = ["pack", "meta"].map(of).into_iter().find(|f| f.exists()).unwrap();
    let bytes = std::fs::read(&file).unwrap();
    std::fs::write(&file, "broken").unwrap();
    let s = open();
    assert!(s.cat().indices["a"].broken().is_some());
    drop(s);
    std::fs::write(&file, bytes).unwrap();
    whole("a damaged segment");
    // the last index of the catalog
    let bytes = std::fs::read(&mapping).ok();
    std::fs::write(&mapping, "{").unwrap();
    let fs = std::sync::Arc::new(LocalFs::with_options(&dir.0, false, false).unwrap());
    let start = |fs| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::snaptests::server_on(fs, 256 << 20)
        }))
    };
    drop(start(fs.clone()));
    match bytes {
        Some(b) => std::fs::write(&mapping, b).unwrap(),
        None => std::fs::remove_file(&mapping).unwrap(),
    }
    whole("a damaged mapping");
    // a full disk
    let disk = std::sync::Arc::new(FaultyStorage::new(fs, i64::MAX));
    disk.set_disk_full_mode(true, 0);
    drop(start(disk));
    whole("a full disk");
}

/// A deleted index leaves nothing on the disk, and neither does the one a percolate query makes.
#[test]
fn deleted_indices_leave_no_folders() {
    let dir = crate::snaptests::Dir::new("gone");
    let s = crate::snaptests::server(&dir.0);
    good(
        &s,
        "PUT /q",
        r#"{"mappings":{"properties":{"q":{"type":"percolator"},"a":{"type":"long"}}}}"#,
    );
    good(&s, "PUT /q/_doc/1?refresh=true", r#"{"q":{"term":{"a":1}}}"#);
    let folders = || {
        std::fs::read_dir(&dir.0)
            .unwrap()
            .map(|e| e.unwrap().path())
            // (the folder of the notes stays, the notes do not)
            .filter(|p| p.is_dir() && (!p.ends_with("restoring") || std::fs::read_dir(p).unwrap().next().is_some()))
            .count()
    };
    let before = folders();
    let ask = r#"{"query":{"percolate":{"field":"q","document":{"a":1}}}}"#;
    good(&s, "POST /q/_search", ask);
    good(&s, "PUT /x/_doc/1?refresh=true", r#"{"a":1}"#);
    assert_eq!(folders(), before + 1);
    good(&s, "DELETE /x", "");
    assert_eq!(folders(), before);
}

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
            (json!({"range": {"h": {"lt": 0.1}}}), &[]),
            (json!({"range": {"h": {"gte": 0.1, "lt": 0.3}}}), &["1"]),
            (json!({"range": {"h": {"gt": 0.1, "lte": 0.3}}}), &["2"]),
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

/// Elasticsearch 9.5.7 says every one of these.
#[test]
fn options_and_escapes_of_queries_are_read_as_elasticsearch_reads_them() {
    let s = crate::oracle::server();
    let map = json!({"mappings": {"properties": {
        "t": {"type": "text"}, "k": {"type": "keyword"}, "r": {"type": "integer_range"}, "q": {"type": "percolator"},
        "v": {"type": "dense_vector", "dims": 2}, "@timestamp": {"type": "date"},
        "event": {"properties": {"category": {"type": "keyword"}}}
    }}});
    good(&s, "PUT /q", &map.to_string());
    for (i, t, k) in [
        (0, "a b c", "x\\"),
        (1, "c b a", "A"),
        (2, "foo* fox", "a\""),
        (3, "foobar", "day"),
    ] {
        let mut d = json!({"t": t, "k": k, "@timestamp": "2024-01-01", "event": {"category": "p"}});
        if i == 3 {
            d["q"] = json!({"match": {"t": "day"}});
        }
        good(&s, &format!("PUT /q/_doc/{i}?refresh=true"), &d.to_string());
    }
    // a sort that no field can have is an error of a search without hits too
    for (f, what) in [
        ("t", "Fielddata is disabled on [t]"),
        ("r", "Sorting by range field [r]"),
        ("v", "doesn't support sort"),
    ] {
        let body = json!({"size": 0, "sort": [{f: "asc"}]}).to_string();
        refused(&s, "POST /q/_search", &body, 400, what);
    }
    let b = json!({"span_term": {"t": "b"}});
    let first = |end: J| json!({"span_first": {"match": b, "end": end}});
    let not = |dist: J| json!({"span_not": {"include": b, "exclude": {"span_term": {"t": "a"}}, "dist": dist}});
    let near = |slop: i64, order: bool| {
        let clauses = json!([b, {"span_near": {"clauses": [{"span_term": {"t": "a"}}, b]}}]);
        json!({"span_near": {"clauses": clauses, "slop": slop, "in_order": order}})
    };
    let text = |q: &str| json!({"query_string": {"query": q, "default_field": "t"}});
    finds(
        &s,
        &[
            // (a negative slop asks for clauses that overlap; a negative distance is none)
            (near(-1, false), &["0"]),
            (near(-2, false), &[]),
            (near(-1, true), &[]),
            (not(json!(-1)), &["0", "1"]),
            (first(json!("2")), &["0", "1"]),
            (first(json!(2.7)), &["0", "1"]),
            (first(json!("1")), &[]),
            (not(json!("0")), &["0", "1"]),
            (not(json!(1.0)), &[]),
            (text(r"/a\\/"), &[]),
            (text(r"k:/x\\/"), &["0"]),
            (text(r"k:/x\\\\/"), &[]),
            (
                json!({"simple_query_string": {"query": r"foo\*", "fields": ["t"]}}),
                &["2"],
            ),
            (
                json!({"simple_query_string": {"query": "foo*", "fields": ["t"]}}),
                &["2", "3"],
            ),
        ],
    );
    // (a last slash after a backslash is the end when there is no other; the first one after another character is)
    for (q, says) in [
        (r"k:/x\/", "unexpected end-of-string"),
        (r"k:/x\\\/", "unexpected end-of-string"),
        (r"k:/x\\/ OR /a/", "Failed to parse query"),
    ] {
        let q = json!({"query": text(q)}).to_string();
        refused(&s, "POST /q/_search", &q, 400, says);
    }
    let bad = json!({"query": first(json!("x"))}).to_string();
    refused(&s, "POST /q/_search", &bad, 400, "For input string");
    // the boost of a query of one clause stays beside `minimum_should_match`
    let score = |q: &str| {
        let q = json!({"query": {"query_string": {"query": q, "default_field": "t", "minimum_should_match": "1"}}});
        good(&s, "POST /q/_search", &q.to_string())["hits"]["max_score"]
            .as_f64()
            .unwrap()
    };
    assert!((score("fox^5") / score("fox") - 5.0).abs() < 1e-5);

    let events = |q: &str| {
        let r = good(&s, "POST /q/_eql/search", &json!({ "query": q }).to_string());
        let found = r["hits"]["events"].as_array().unwrap().iter();
        found
            .map(|e| e["_id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(events(r#"p where k == "\u{41}""#), ["1"]);
    assert_eq!(events(r#"p where k == """x\""""#), ["0"]);
    assert_eq!(events(r#"p where k == """a"""""#), ["2"]);
    assert!(events(r#"p where k == "it\'s""#).is_empty());
    for (q, what) in [
        (r#"p where k == "\u{D800}""#, "[D800] is a surrogate code"),
        (
            r#"p where k == "\u{4}""#,
            "Unicode sequence should use [2-8] hex digits",
        ),
        (r#"p where k == "\u41""#, "token recognition error"),
        (r#"p where k == """a"#, "token recognition error"),
    ] {
        refused(&s, "POST /q/_eql/search", &json!({ "query": q }).to_string(), 400, what);
    }

    // a percolate query anywhere; only that of the query itself tells the slots
    let p = json!({"percolate": {"field": "q", "document": {"t": "a day"}}});
    let search = |b: J| good(&s, "POST /q/_search", &b.to_string());
    let hit = |r: &J| r["hits"]["hits"][0]["fields"]["_percolator_document_slot"].clone();
    assert_eq!(hit(&search(json!({ "query": p }))), json!([0]));
    let r = search(json!({ "post_filter": p }));
    assert_eq!((&r["hits"]["total"]["value"], hit(&r)), (&json!(1), J::Null));
    let r = search(json!({"aggs": {"f": {"filter": p}, "g": {"filters": {"filters": {"x": p}}}}}));
    assert_eq!(r["aggregations"]["f"]["doc_count"], 1);
    assert_eq!(r["aggregations"]["g"]["buckets"]["x"]["doc_count"], 1);
    let r = search(json!({"rescore": {"window_size": 10, "query": {"rescore_query": p}}}));
    assert_eq!(r["hits"]["hits"][0]["_id"], "3");
}

#[test]
fn a_runtime_field_is_asked_as_a_mapped_one() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /q",
        r#"{"mappings":{"properties":{"n":{"type":"integer"},"t":{"type":"text"},"path":{"type":"keyword"}}}}"#,
    );
    for i in 1..=4 {
        let d = json!({"n": i, "t": if i == 4 { "day" } else { "x" }, "path": "day"});
        good(&s, &format!("PUT /q/_doc/{i}?refresh=true"), &d.to_string());
    }
    let fields = json!({
        "day": {"type": "keyword", "script": "emit(doc['n'].value.toString())"},
        "l": {"type": "long", "script": "emit(doc['n'].value)"},
        "d": {"type": "double", "script": "emit(doc['n'].value)"},
        "b": {"type": "boolean", "script": "emit(doc['n'].value > 2)"}
    });
    let body = |q: J| json!({"runtime_mappings": fields, "query": q});
    for (q, want) in [
        (json!({"terms": {"day": ["1", 2]}}), &["1", "2"][..]),
        (json!({"terms": {"l": ["1", 2, 2.5]}}), &["1", "2"]),
        (json!({"terms": {"d": ["1", 2]}}), &["1", "2"]),
        (json!({"terms": {"l": []}}), &[]),
        (json!({"term": {"l": 2.0}}), &["2"]),
        (json!({"term": {"l": 1.5}}), &[]),
        (json!({"term": {"d": "2.0"}}), &["2"]),
        (json!({"term": {"b": "true"}}), &["3", "4"]),
        // a text that is the name of a runtime field is a text
        (json!({"match": {"t": "day"}}), &["4"]),
        (json!({"term": {"path": "day"}}), &["1", "2", "3", "4"]),
        (
            json!({"bool": {"filter": [{"term": {"path": {"value": "day"}}}, {"term": {"l": 1}}]}}),
            &["1"],
        ),
    ] {
        assert_eq!(ids(&s, "q", body(q.clone())), want, "{q}");
    }
    let many: Vec<u32> = (0..70_000).collect();
    for (q, what) in [
        (json!({"terms": {"day": "1"}}), "[terms] query does not support [day]"),
        (json!({"terms": {"day": [null]}}), "No value specified for terms query"),
        (json!({"terms": {"l": many}}), "index.max_terms_count"),
        (json!({"term": {"l": "zz"}}), r#"For input string: \"zz\""#),
        (json!({"term": {"b": 1}}), "Failed to parse value [1] as only"),
        (json!({"multi_match": {"query": "x", "fields": ["day"]}}), "[day]"),
    ] {
        refused(&s, "POST /q/_search", &body(q).to_string(), 400, what);
    }
    let sorted = json!({"runtime_mappings": fields, "sort": [{"day": "desc"}], "query": {"match": {"t": "x"}}});
    let r = good(&s, "POST /q/_search", &sorted.to_string());
    assert_eq!(r["hits"]["hits"][0]["_id"], "3", "{r}");
    let sorted = json!({"runtime_mappings": fields, "sort": "day"});
    let r = good(&s, "POST /q/_search", &sorted.to_string());
    assert_eq!(r["hits"]["hits"][0]["_id"], "1", "{r}");
}

/// The numbers of `InternalExtendedStats`, to the last digit.
#[test]
fn the_variance_of_buckets_is_counted_in_the_order_of_elasticsearch() {
    let s = crate::oracle::server();
    let values = [0.1, 0.7, 12.3, 4.4];
    for (i, v) in values.iter().enumerate() {
        good(
            &s,
            &format!("PUT /q/_doc/{i}?refresh=true"),
            &json!({"k": i, "v": v}).to_string(),
        );
    }
    let aggs = json!({"size": 0, "aggs": {
        "k": {"histogram": {"field": "k", "interval": 1}, "aggs": {"v": {"sum": {"field": "v"}}}},
        "e": {"extended_stats_bucket": {"buckets_path": "k>v"}},
        "m": {"extended_stats": {"field": "v"}}
    }});
    let r = good(&s, "POST /q/_search", &aggs.to_string());
    // (as Elasticsearch gives them for these values, a float field)
    for name in ["e", "m"] {
        let of = &r["aggregations"][name];
        for (key, want) in [
            ("sum", 17.500000275671482),
            ("sum_of_squares", 171.1500055149198),
            ("variance", 23.64687577569858),
            ("variance_sampling", 31.52916770093144),
            ("std_deviation", 4.862805340099332),
        ] {
            assert_eq!(of[key].as_f64(), Some(want), "{name} {key}");
        }
    }
}

#[test]
fn joined_documents_of_many_buckets_are_those_of_each() {
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"j":{"type":"join","relations":{"p":"c"}},"k":{"type":"keyword"},"n":{"type":"long"}}}}"#;
    good(&s, "PUT /q", map);
    let mut lines = String::new();
    for p in 0..250 {
        lines += &format!("{{\"index\":{{\"_id\":\"p{p}\"}}}}\n{{\"j\":\"p\",\"k\":\"b{p:03}\"}}\n");
        // (the last ten have none)
        for c in 0..(if p < 240 { p % 3 + 1 } else { 0 }) {
            lines += &format!(
                "{{\"index\":{{\"_id\":\"c{p}-{c}\",\"routing\":\"p{p}\"}}}}\n{{\"j\":{{\"name\":\"c\",\"parent\":\"p{p}\"}},\"n\":{p}}}\n"
            );
        }
    }
    good(&s, "POST /q/_bulk?refresh=true", &lines);
    let joined = json!({"children": {"type": "c"}, "meta": {"a": 1}, "aggs": {
        "s": {"sum": {"field": "n"}}, "back": {"parent": {"type": "c"}}
    }});
    let aggs = json!({"size": 0, "aggs": {
        "all": joined,
        "k": {"terms": {"field": "k", "size": 1000, "order": {"_key": "asc"}}, "aggs": {"c": joined, "d": joined}}
    }});
    let r = good(&s, "POST /q/_search", &aggs.to_string());
    let a = &r["aggregations"];
    assert_eq!(a["all"]["doc_count"], 480);
    assert_eq!(a["all"]["back"]["doc_count"], 240);
    let buckets = a["k"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 250);
    for (p, b) in buckets.iter().enumerate() {
        let n = if p < 240 { p % 3 + 1 } else { 0 };
        let want = json!({
            "meta": {"a": 1}, "doc_count": n, "s": {"value": (n * p) as f64}, "back": {"doc_count": (n > 0) as u8}
        });
        assert_eq!((&b["c"], &b["d"]), (&want, &want), "{p}");
    }
}

/// `knn` inside a compound query: the inner hits are all objects of the document, not only the nearest ones.
#[test]
fn inner_hits_of_a_vector_in_any_compound_query_are_whole() {
    let s = crate::oracle::server();
    let map = json!({"mappings": {"properties": {"o": {"type": "nested", "properties": {
        "v": {"type": "dense_vector", "dims": 2, "similarity": "l2_norm"}}}}}});
    good(&s, "PUT /q", &map.to_string());
    let doc = json!({"o": [{"v": [1, 0]}, {"v": [0, 1]}, {"v": [5, 5]}]});
    good(&s, "PUT /q/_doc/1?refresh=true", &doc.to_string());
    let knn = json!({"knn": {"field": "o.v", "query_vector": [1, 0], "k": 1, "num_candidates": 1}});
    for q in [
        knn.clone(),
        json!({"dis_max": {"queries": [knn]}}),
        json!({"constant_score": {"filter": knn}}),
        json!({"function_score": {"query": knn, "functions": [{"weight": 2}]}}),
        json!({"boosting": {"positive": knn, "negative": {"match_none": {}}, "negative_boost": 0.5}}),
        json!({"bool": {"must": [{"dis_max": {"queries": [knn]}}]}}),
    ] {
        let body = json!({"query": {"nested": {"path": "o", "query": q, "inner_hits": {}}}});
        let r = good(&s, "POST /q/_search", &body.to_string());
        let n = &r["hits"]["hits"][0]["inner_hits"]["o"]["hits"]["total"]["value"];
        assert_eq!(n, 3, "{q}: {r}");
    }
}

#[test]
fn indices_of_a_broken_off_percolation_go_at_the_start() {
    let s = crate::oracle::server();
    let hidden = r#"{"settings":{"index.hidden":true}}"#;
    for (name, settings) in [
        (".percolate-1-2-3", hidden),
        (".percolate-1-2-4", "{}"),
        (".percolate-mine", hidden),
    ] {
        good(&s, &format!("PUT /{name}"), settings);
    }
    crate::percolate::sweep(&s);
    let left = |name: &str| call(&s, &format!("GET /{name}"), "").0;
    assert_eq!(left(".percolate-1-2-3"), 404);
    assert_eq!((left(".percolate-1-2-4"), left(".percolate-mine")), (200, 200));
}

#[test]
fn work_for_somebody_ends_with_their_time() {
    let s = crate::oracle::server();
    for d in 0..30 {
        good(&s, &format!("PUT /q/_doc/{d}?refresh=true"), r#"{"v":1}"#);
    }
    let over = std::time::Instant::now();
    crate::search::until(over, || {
        let what = "the time of the request is over";
        refused(&s, "POST /q/_forcemerge", "", 504, what);
        assert!(call(&s, "POST /q/_delete_by_query", r#"{"query":{"match_all":{}}}"#).0 >= 400);
    });
    good(&s, "POST /q/_forcemerge", "");
    assert_eq!(count(&s, "/q/_count"), 30);
}

/// Who gets the program can read whose work is in it.
#[test]
fn everything_of_others_is_named_with_its_licence() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let read = |name: &str| std::fs::read_to_string(root.join("../..").join(name)).unwrap();
    let text = read("THIRD-PARTY.md");
    // `a/*`, `a/b.txt` and `a/{b,c}.txt` between backquotes
    let mut named: Vec<String> = Vec::new();
    for t in text.split('`').skip(1).step_by(2) {
        match t.split_once('{').and_then(|(a, r)| Some((a, r.split_once('}')?))) {
            Some((a, (names, z))) => named.extend(names.split(',').map(|n| format!("{a}{n}{z}"))),
            None => named.push(t.to_string()),
        }
    }
    let mut folders = vec![root.join("data")];
    while let Some(d) = folders.pop() {
        for e in std::fs::read_dir(d).unwrap() {
            let path = e.unwrap().path();
            if path.is_dir() {
                folders.push(path);
                continue;
            }
            let file = path.strip_prefix(root.join("data")).unwrap().to_str().unwrap();
            let folder = file.split_once('/').map(|(d, _)| format!("{d}/*"));
            let known = named.iter().any(|n| n == file || Some(n) == folder.as_ref());
            assert!(known, "data/{file} is not in THIRD-PARTY.md");
        }
    }
    // code after that of others says so at its top, and data that is not in `data/` is put in by name
    for e in std::fs::read_dir(root.join("src")).unwrap() {
        let path = e.unwrap().path();
        let file = format!("src/{}", path.file_name().unwrap().to_str().unwrap());
        if !file.ends_with(".rs") || named.contains(&file) {
            continue;
        }
        let code = std::fs::read_to_string(&path).unwrap();
        let top: Vec<&str> = code.lines().take_while(|l| l.starts_with("//!")).collect();
        let top = top.join(" ").replace(" //! ", " ");
        let after = [
            "port of Lucene",
            "orted from Apache Lucene",
            "ported as they are",
            "Lucene's `",
            "Lucene stemmers",
        ];
        assert!(
            !after.iter().any(|a| top.contains(a)),
            "{file} is not in THIRD-PARTY.md"
        );
    }
    for file in ["src/painless/allow.txt", "src/privileges.txt", "src/sloppy_cases.txt"] {
        assert!(named.iter().any(|n| n == file), "{file} is not in THIRD-PARTY.md");
    }
    for words in [
        "Center for Intelligent Information Retrieval",
        "\"CLASSPATH\" EXCEPTION TO THE GPL",
        "Rich Felker, et al.",
    ] {
        assert!(text.contains(words), "the text with {words:?} is not in THIRD-PARTY.md");
    }
    // the crates of other people that Cargo.lock has are those of the file, and no others
    use crate::btree::BTreeSet as Set;
    let crates = read("THIRD-PARTY-CRATES.md");
    let head = crates.split("\n## ").next().unwrap();
    let lines = |start: &str| head.lines().filter_map(|l| l.strip_prefix(start)).collect::<Vec<_>>();
    let table: Set<String> = lines("| ")
        .iter()
        .filter_map(|l| l.split(" |").next().filter(|n| n.contains(' ') && !n.starts_with('-')))
        .map(String::from)
        .collect();
    let unused: Set<String> = lines("In `Cargo.lock` only, part of no program: ")
        .iter()
        .flat_map(|l| l.split('`').skip(1).step_by(2))
        .map(String::from)
        .collect();
    let lock = read("Cargo.lock");
    let all: Set<String> = lock
        .split("[[package]]")
        .skip(1)
        .filter_map(|p| {
            let of = |key: &str| {
                p.split(&format!("\n{key} = \""))
                    .nth(1)
                    .and_then(|v| v.split('"').next())
            };
            let (name, version) = (of("name").unwrap(), of("version").unwrap());
            let theirs = of("source").is_some() || root.join("../../vendor").join(name).exists();
            theirs.then(|| format!("{name} {version}"))
        })
        .collect();
    let named: Set<String> = table.union(&unused).cloned().collect();
    assert!(table.is_disjoint(&unused) && all.len() > 300, "{}", all.len());
    let differ: Vec<_> = all.symmetric_difference(&named).collect();
    assert!(differ.is_empty(), "{differ:?}: run scripts/crate_licences.py");
    for title in crates.split("\n## ").skip(1).filter_map(|t| t.lines().next()) {
        // (a licence text may have such lines of its own)
        let of: Vec<&str> = title.split(", ").collect();
        if of.iter().any(|n| table.contains(*n)) {
            assert!(
                of.iter().all(|n| table.contains(*n)),
                "{title}: run scripts/crate_licences.py"
            );
        }
    }
    // the terms of a crate are in the file LICENSE, or its text is here
    let with_text: std::collections::HashSet<&str> = crates
        .lines()
        .filter_map(|l| l.strip_prefix("## "))
        .flat_map(|l| l.split(", "))
        .collect();
    let rows = crates
        .lines()
        .filter_map(|l| l.strip_prefix("| ")?.split_once(" | "))
        .skip(1);
    for (one, rest) in rows {
        assert!(
            rest.contains("Apache-2.0") || with_text.contains(one),
            "{one} has no licence text"
        );
    }
    assert!(
        !crates.contains("GNU GENERAL PUBLIC LICENSE"),
        "the licence of zstd that is not taken"
    );
}

/// Values that Elasticsearch gave to the same requests.
#[test]
fn sources_settings_and_analyzers_are_asked_as_in_elasticsearch() {
    let s = crate::oracle::server();
    let index = json!({"settings": {"refresh_interval": -1, "analysis": {
        "analyzer": {"default": {"type": "custom", "tokenizer": "keyword", "filter": ["lowercase"]}}}}});
    good(&s, "PUT /z1", &index.to_string());
    good(&s, "PUT /z2", r#"{"settings":{"index.max_result_window":55}}"#);
    let doc = json!({"a": {"b": 1, "c": 2}, "d": "x"});
    good(&s, "PUT /z1/_doc/1", &doc.to_string());
    for (q, want) in [
        ("", doc.clone()),
        ("?_source=true", doc.clone()),
        ("?_source=a.b", json!({"a": {"b": 1}})),
        ("?_source_excludes=a.c", json!({"a": {"b": 1}, "d": "x"})),
        ("?_source_includes=a&_source_excludes=a.c", json!({"a": {"b": 1}})),
        ("?_source_includes=zz", json!({})),
    ] {
        assert_eq!(good(&s, &format!("GET /z1/_source/1{q}"), ""), want, "{q}");
    }
    refused(
        &s,
        "GET /z1/_source/1?_source=false",
        "",
        400,
        "fetching source can not be disabled",
    );
    let unseen = "Document not found [z1]/[1]";
    refused(&s, "GET /z1/_source/1?realtime=false", "", 404, unseen);
    assert_eq!(call(&s, "HEAD /z1/_source/1", "").0, 200);
    assert_eq!(call(&s, "HEAD /z1/_source/2", "").0, 404);

    // only what is not set yet
    let new = json!({"index": {"max_result_window": 77, "number_of_replicas": 0, "refresh_interval": "7s"}});
    good(&s, "PUT /z1,z2/_settings?preserve_existing=true", &new.to_string());
    let none = r#"{"index":{"max_result_window":null}}"#;
    good(&s, "PUT /z1,z2/_settings?preserve_existing=true", none);
    let now = good(&s, "GET /z1,z2/_settings", "");
    let of = |i: &str, k: &str| now[i]["settings"]["index"][k].as_str().map(String::from);
    for (i, window, refresh) in [("z1", "77", "-1"), ("z2", "55", "7s")] {
        assert_eq!(of(i, "max_result_window").as_deref(), Some(window), "{now}");
        assert_eq!(of(i, "refresh_interval").as_deref(), Some(refresh), "{now}");
        assert_eq!(of(i, "number_of_replicas").as_deref(), Some("1"), "{now}");
    }

    // the analyzer of the index, where the request names none
    let words = |line: &str, b: J| -> Vec<String> {
        let r = good(&s, line, &b.to_string());
        let tokens = r["tokens"].as_array().unwrap().iter();
        tokens.map(|t| t["token"].as_str().unwrap().to_string()).collect()
    };
    assert_eq!(words("POST /z1/_analyze", json!({"text": "A b"})), ["a b"]);
    assert_eq!(words("POST /_analyze", json!({"text": "A b"})), ["a", "b"]);
    // many synonyms of the index do not count as those of a request do, whatever else the request defines
    let rules: Vec<String> = (0..60_000).map(|i| format!("w{i} a b c d e, v{i}")).collect();
    let index = json!({"settings": {"analysis": {"filter": {"syn": {"type": "synonym", "synonyms": rules}},
        "analyzer": {"x": {"tokenizer": "standard", "filter": ["syn"]}}}}});
    good(&s, "PUT /syn", &index.to_string());
    let asked = json!({"tokenizer": "standard", "filter": ["syn", {"type": "stop"}], "text": "v7"});
    assert_eq!(words("POST /syn/_analyze", asked), ["v7", "w7", "b", "c", "d", "e"]);
}

#[test]
fn only_the_template_of_a_stream_makes_its_indices() {
    let s = crate::oracle::server();
    let every = json!({"index_patterns": [".ds-*"], "priority": 0,
        "template": {"mappings": {"properties": {"other": {"type": "keyword"}}}, "aliases": {"all": {}}}});
    good(&s, "PUT /_index_template/every", &every.to_string());
    let of = json!({"index_patterns": ["st-*"], "data_stream": {}, "priority": 5,
        "template": {"mappings": {"properties": {"own": {"type": "keyword"}}}}});
    good(&s, "PUT /_index_template/st", &of.to_string());
    good(&s, "PUT /_data_stream/st-a", "");
    good(&s, "POST /st-a/_rollover", "");
    let all = good(&s, "GET /st-a/_mapping", "");
    assert_eq!(all.as_object().unwrap().len(), 2, "{all}");
    for (_, m) in all.as_object().unwrap() {
        let fields: Vec<&String> = m["mappings"]["properties"].as_object().unwrap().keys().collect();
        assert_eq!(fields, ["@timestamp", "own"], "{all}");
    }
    assert_eq!(call(&s, "HEAD /_alias/all", "").0, 404);
}

/// Rollovers that come at the same time are done one after another: the alias has one write index in the end.
#[test]
fn rollovers_side_by_side_leave_one_write_index() {
    let s = crate::oracle::server();
    good(&s, "PUT /r-000001", r#"{"aliases":{"r":{"is_write_index":true}}}"#);
    let done = rdb_common::thread::side_by_side((0..8).collect(), |i| {
        let line = match i % 2 {
            0 => format!("POST /r/_rollover/own-{i}0"),
            _ => "POST /r/_rollover".to_string(),
        };
        good(&s, &line, "")["rolled_over"] == json!(true)
    });
    assert_eq!(done.into_iter().filter(|d| matches!(d, Ok(true))).count(), 8);
    let all = good(&s, "GET /_alias/r", "");
    let writes = |i: &J| i["aliases"]["r"]["is_write_index"] == json!(true);
    let of = all.as_object().unwrap();
    assert_eq!((of.len(), of.values().filter(|i| writes(i)).count()), (9, 1), "{all}");
}

/// What a newer version wrote into the catalog, or a fault of the disk, is not lost with the next save.
#[test]
fn what_cannot_be_read_of_the_catalog_is_written_back() {
    use rdb_format::storage::{MemStorage, Storage};
    let storage: rdb_common::sync::Arc<dyn Storage> = rdb_common::sync::Arc::new(MemStorage::default());
    let s = crate::oracle::server_on(storage.clone());
    good(&s, "PUT /a", r#"{"aliases":{"x":{},"y":{}}}"#);
    s.save_catalog().unwrap();
    s.close_data();
    drop(s);
    let write = |f: &dyn Fn(&mut J)| {
        let mut c: J = crate::jsonin::from_slice(&storage.read_all("catalog.json").unwrap()).unwrap();
        f(&mut c);
        let mut w = storage.create("catalog.json").unwrap();
        w.write_all(c.to_string().as_bytes()).unwrap();
        w.finish().unwrap();
    };
    write(&|c| c["aliases"]["x"]["a"] = json!(["of a newer version"]));
    let started = || {
        let s = crate::oracle::server_on(storage.clone());
        s.load_catalog().unwrap();
        s
    };
    let s = started();
    assert_eq!(call(&s, "HEAD /_alias/x", "").0, 404);
    good(&s, "PUT /b", "");
    s.save_catalog().unwrap();
    s.close_data();
    drop(s);
    // (as that version reads it)
    write(&|c| {
        assert_eq!(c["unread"], json!([[["aliases", "x", "a"], ["of a newer version"]]]));
        c["unread"][0][1] = c["aliases"]["y"]["a"].clone();
    });
    let s = started();
    for a in ["x", "y"] {
        assert_eq!(call(&s, &format!("HEAD /_alias/{a}"), "").0, 200, "{a}");
    }
}

/// Values that Elasticsearch gave to the same queries.
#[test]
fn sql_conditions_of_groups_and_random_numbers() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /s1",
        r#"{"mappings":{"properties":{"k":{"type":"keyword"},"x":{"type":"integer"}}}}"#,
    );
    for (i, d) in [
        r#"{"k":"a","x":7}"#,
        r#"{"k":"a","x":1}"#,
        r#"{"k":"b"}"#,
        r#"{"k":"c","x":3}"#,
    ]
    .iter()
    .enumerate()
    {
        good(&s, &format!("PUT /s1/_doc/{i}?refresh=true"), d);
    }
    let rows = |q: &str| good(&s, "POST /_sql", &json!({"query": q}).to_string())["rows"].clone();
    for (having, want) in [
        ("NOT (MAX(x) > 5)", json!(["c"])),
        ("NOT (MAX(x) > 5 AND COUNT(*) > 5)", json!(["a", "b", "c"])),
        ("MAX(x) > 5 OR COUNT(*) = 1", json!(["a", "b", "c"])),
        ("NOT (MAX(x) IS NULL)", json!(["a", "c"])),
        ("NOT (MAX(x) IN (7))", json!(["c"])),
        ("MAX(x) IN (7, 3)", json!(["a", "c"])),
        ("MAX(x) IN (NULL, 7)", json!(["a"])),
        ("MAX(x) NOT IN (NULL, 7)", json!([])),
        ("COUNT(*) BETWEEN 1 AND 1", json!(["b", "c"])),
        ("NOT (MAX(x) BETWEEN 5 AND 9)", json!(["c"])),
    ] {
        let r = rows(&format!(
            "SELECT k, MAX(x), COUNT(*) FROM s1 GROUP BY k HAVING {having}"
        ));
        let got: Vec<&J> = r.as_array().unwrap().iter().map(|r| &r[0]).collect();
        assert_eq!(json!(got), want, "{having}");
    }
    let r = rows("SELECT RAND(5) a, RANDOM(6), RANDOM(NULL) FROM s1 WHERE k = 'b'");
    assert_eq!(r, json!([[0.730519863614471, 0.7307886238322471, null]]));
    for (q, says) in [
        (
            "SELECT RANDOM() r FROM s1 WHERE k = 'b'",
            "line 1:9: error building [RANDOM]: expects exactly one argument",
        ),
        (
            "SELECT RANDOM('a') r FROM s1 WHERE k = 'b'",
            "argument of [RANDOM('a')] must be [numeric], found value ['a'] type [keyword]",
        ),
        (
            "SELECT k, CASE WHEN COUNT(*) > 1 THEN 'a' ELSE COUNT(*) END c FROM s1 GROUP BY k ORDER BY c",
            "ELSE clause of [COUNT(*)] must be [keyword], found value [COUNT(*)] type [long]",
        ),
    ] {
        refused(&s, "POST /_sql", &json!({"query": q}).to_string(), 400, says);
    }
}
