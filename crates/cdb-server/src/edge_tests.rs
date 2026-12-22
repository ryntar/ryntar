//! Requests at the edges: values out of range, names that clash, options that are refused. Answers as
//! Elasticsearch gives them.

use crate::api::Server;
use crate::oracle::{http, server};
use serde_json::{json, Value as J};

fn call(s: &Server, line: &str, body: J) -> (u16, J) {
    let (method, path) = line.split_once(' ').unwrap_or(("GET", line));
    let text = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    http(s, method, path, text.as_bytes())
}

fn good(s: &Server, line: &str, body: J) -> J {
    let (st, r) = call(s, line, body);
    assert!(st < 300, "{line}: {st} {r}");
    r
}

/// The status and the reason of a refusal.
fn bad(s: &Server, line: &str, body: J) -> (u16, String) {
    let (st, r) = call(s, line, body);
    assert!(st >= 400, "{line}: {st} {r}");
    (st, r["error"].to_string())
}

fn ids(s: &Server, index: &str, query: J) -> Vec<String> {
    let r = good(
        s,
        &format!("POST /{index}/_search"),
        json!({"query": query, "size": 100}),
    );
    let mut v: Vec<String> = r["hits"]["hits"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|h| h["_id"].as_str().map(String::from))
        .collect();
    v.sort();
    v
}

#[test]
fn a_field_keeps_its_type_and_its_analyzer() {
    let s = server();
    good(
        &s,
        "PUT /m",
        json!({"mappings": {"properties": {"k": {"type": "keyword"}, "t": {"type": "text"}}}}),
    );
    let put = |p: J| call(&s, "PUT /m/_mapping", json!({"properties": p}));
    assert_eq!(put(json!({"k": {"type": "keyword"}, "t": {"type": "text"}})).0, 200);
    let (st, r) = put(json!({"k": {"type": "long"}}));
    assert_eq!(
        (st, &r["error"]["reason"]),
        (
            400,
            &json!("mapper [k] cannot be changed from type [keyword] to [long]")
        )
    );
    let (st, r) = put(json!({"t": {"type": "text", "analyzer": "whitespace"}}));
    let why = r["error"]["reason"].as_str().unwrap_or_default();
    assert!(
        st == 400 && why.contains("Cannot update parameter [analyzer] from [default] to [whitespace]"),
        "{r}"
    );
}

#[test]
fn settings_and_dynamic_out_of_range_are_refused() {
    let s = server();
    for v in [json!(5_000_000_000u64), json!(-1), json!("many")] {
        let (st, why) = bad(&s, "PUT /a", json!({"settings": {"number_of_replicas": v}}));
        assert!(st == 400 && why.contains("Failed to parse value"), "{why}");
    }
    good(&s, "PUT /a", json!({"mappings": {"dynamic": "true"}}));
    assert_eq!(
        bad(
            &s,
            "PUT /a/_settings",
            json!({"index": {"max_result_window": 99_999_999_999u64}})
        )
        .0,
        400
    );
    let (st, why) = bad(&s, "PUT /b", json!({"mappings": {"dynamic": "maybe"}}));
    assert!(
        st == 400 && why.contains("Could not convert [_doc.dynamic] to boolean"),
        "{why}"
    );
    assert_eq!(bad(&s, "PUT /b", json!({"mappings": {"dynamic": "runtime"}})).0, 400);
}

#[test]
fn queries_refuse_what_would_lose_hits() {
    let s = server();
    good(
        &s,
        "PUT /q/_doc/1?refresh=true",
        json!({"t": "a b c", "n": 9_007_199_254_740_993i64}),
    );
    for q in [
        json!({"match": {"t": {"query": "a", "boost": -1}}}),
        json!({"term": {"t": {"value": "a", "boost": -0.5}}}),
        json!({"bool": {"must": {"match_all": {}}, "boost": -2}}),
    ] {
        let (st, why) = bad(&s, "POST /q/_search", json!({"query": q}));
        assert!(st == 400 && why.contains("negative [boost] are not allowed"), "{why}");
    }
    // (`boost` as the name of a field is none)
    good(&s, "POST /q/_search", json!({"query": {"term": {"boost": -1}}}));
    // an escaped character before the star stands for itself
    good(&s, "PUT /q/_doc/2?refresh=true", json!({"k": "a:b"}));
    let q = json!({"query_string": {"query": "a\\:*", "default_field": "k.keyword"}});
    assert_eq!(ids(&s, "q", q), ["2"]);
    // whole numbers beyond 2^53 of a runtime field
    let rt = |bound: J| {
        json!({"runtime_mappings": {"r": {"type": "long", "script": "emit(doc['n'].size() > 0 ? doc['n'].value : 0L)"}},
            "query": {"range": {"r": {"gte": bound}}}})
    };
    let total = |b: J| good(&s, "POST /q/_search", rt(b))["hits"]["total"]["value"].clone();
    assert_eq!(total(json!(9_007_199_254_740_993i64)), 1);
    assert_eq!(total(json!(9_007_199_254_740_994i64)), 0);
    let many = (0..70_000).map(|i| format!("w{i}")).collect::<Vec<_>>().join(" ");
    let (_, why) = bad(
        &s,
        "POST /q/_search",
        json!({"query": {"match_bool_prefix": {"t": many}}}),
    );
    assert!(why.contains("too_many"), "{why}");
}

#[test]
fn numbers_of_requests_out_of_range_are_refused() {
    let s = server();
    good(&s, "PUT /n/_doc/1?refresh=true", json!({"k": "a"}));
    for v in ["99999999999", "x"] {
        let line = format!("POST /n/_update/1?retry_on_conflict={v}");
        let (st, why) = bad(&s, &line, json!({"doc": {"a": 1}}));
        assert!(st == 400 && why.contains("retry_on_conflict"), "{why}");
    }
    good(&s, "POST /n/_update/1?retry_on_conflict=3", json!({"doc": {"a": 1}}));
    for size in [json!(1u64 << 40), json!(-1)] {
        let b = json!({"field": "k.keyword", "size": size});
        assert_eq!(bad(&s, "POST /n/_terms_enum", b).0, 400);
    }
    for f in [json!(0), json!(-5), json!(1u64 << 40)] {
        assert_eq!(
            bad(&s, "POST /_sql", json!({"query": "SELECT 1", "fetch_size": f})).0,
            400
        );
    }
    for m in [
        "now+9223372036854775807y",
        "now-9999999999999d",
        "now+99999999999999999s/M",
    ] {
        let (st, _) = bad(
            &s,
            "POST /n/_search",
            json!({"query": {"range": {"d": {"gte": m}}}, "runtime_mappings": {"d": {"type": "date"}}}),
        );
        assert_eq!(st, 400, "{m}");
    }
    assert_eq!(
        bad(
            &s,
            "PUT /_index_template/t",
            json!({"index_patterns": ["x*"], "priority": -1})
        )
        .0,
        400
    );
    good(
        &s,
        "PUT /_index_template/t",
        json!({"index_patterns": ["x*"], "priority": "7"}),
    );
}

#[test]
fn terms_enum_goes_on_behind_documents_with_earlier_terms() {
    let s = server();
    good(
        &s,
        "PUT /te",
        json!({"mappings": {"properties": {"k": {"type": "keyword"}}}}),
    );
    // one document holds all terms: a range over it admits the earlier ones too
    let all: Vec<String> = (0..3000).map(|i| format!("t{i:05}")).collect();
    good(&s, "PUT /te/_doc/1?refresh=true", json!({"k": all}));
    let r = good(
        &s,
        "POST /te/_terms_enum",
        json!({"field": "k", "size": 3, "search_after": "t02500"}),
    );
    assert_eq!(
        (&r["terms"], &r["complete"]),
        (&json!(["t02501", "t02502", "t02503"]), &json!(false))
    );
    let r = good(
        &s,
        "POST /te/_terms_enum",
        json!({"field": "k", "size": 3, "search_after": "t02997"}),
    );
    assert_eq!(
        (&r["terms"], &r["complete"]),
        (&json!(["t02998", "t02999"]), &json!(true))
    );
}

#[test]
fn a_text_that_looks_like_a_marker_of_a_vector_stays() {
    let s = server();
    good(
        &s,
        "PUT /v",
        json!({"mappings": {"properties": {"v": {"type": "dense_vector", "dims": 2}, "t": {"type": "keyword"}}}}),
    );
    good(&s, "PUT /v/_doc/1", json!({"v": [1, 2], "t": "x"}));
    good(&s, "POST /v/_refresh", J::Null);
    let tricky = json!({"t": ["\u{0}v:0", "\u{0}v:1", "plain"], "v": [3, 4]});
    good(&s, "PUT /v/_doc/2", tricky.clone());
    good(&s, "PUT /v/_doc/3", json!({"t": "\u{0}v:0"}));
    good(&s, "POST /v/_refresh", J::Null);
    let back = good(&s, "GET /v/_doc/2?_source_exclude_vectors=false", J::Null)["_source"].clone();
    assert_eq!(
        (&back["t"], back["v"].as_array().map(Vec::len)),
        (&tricky["t"], Some(2))
    );
    assert_eq!(good(&s, "GET /v/_doc/3", J::Null)["_source"], json!({"t": "\u{0}v:0"}));
}

#[test]
fn percolate_queries_with_names_keep_their_slots_apart() {
    let s = server();
    good(
        &s,
        "PUT /p",
        json!({"mappings": {"properties": {"q": {"type": "percolator"}, "t": {"type": "text"}}}}),
    );
    good(&s, "PUT /p/_doc/1?refresh=true", json!({"q": {"match": {"t": "red"}}}));
    let one = |name: &str, docs: J| json!({"percolate": {"field": "q", "documents": docs, "name": name}});
    let r = good(
        &s,
        "POST /p/_search",
        json!({"query": {"bool": {"should": [
            one("a", json!([{"t": "red"}, {"t": "blue"}])), one("b", json!([{"t": "blue"}, {"t": "red"}]))]}}}),
    );
    let f = &r["hits"]["hits"][0]["fields"];
    assert_eq!(f["_percolator_document_slot_a"], json!([0]), "{r}");
    assert_eq!(f["_percolator_document_slot_b"], json!([1]), "{r}");
}

#[test]
fn convert_reads_numbers_as_java_does() {
    let s = server();
    let conv = |to: &str, v: J| {
        let b = json!({"pipeline": {"processors": [{"convert": {"field": "f", "type": to}}]},
            "docs": [{"_source": {"f": v}}]});
        let r = good(&s, "POST /_ingest/pipeline/_simulate", b);
        r["docs"][0]["doc"]["_source"]["f"].clone()
    };
    assert_eq!(conv("integer", json!("0x1F")), 31);
    assert_eq!(conv("long", json!("-0x10")), -16);
    assert_eq!(conv("long", json!("9223372036854775807")), i64::MAX);
    // refused: too large, a fraction, spaces
    for (to, v) in [
        ("integer", json!("3000000000")),
        ("long", json!(1.5)),
        ("long", json!(" 1")),
    ] {
        assert_eq!(conv(to, v), J::Null);
    }
}

#[test]
fn rules_need_ids_and_a_synonym_may_stand_in_several_lines() {
    let s = server();
    let rule = |docs: J| {
        json!({"rules": [{"rule_id": "r", "type": "pinned",
            "criteria": [{"type": "always"}], "actions": {"docs": docs}}]})
    };
    assert_eq!(bad(&s, "PUT /_query_rules/x", rule(json!([{"_index": "i"}]))).0, 400);
    good(&s, "PUT /_query_rules/x", rule(json!([{"_index": "i", "_id": "1"}])));
    good(
        &s,
        "PUT /sy",
        json!({"settings": {"analysis": {
            "filter": {"f": {"type": "synonym", "synonyms": ["car, auto", "auto, wagon"]}},
            "analyzer": {"a": {"tokenizer": "whitespace", "filter": ["f"]}}}}}),
    );
    let words = |t: &str| {
        let r = good(&s, "POST /sy/_analyze", json!({"analyzer": "a", "text": t}));
        let mut v: Vec<String> = r["tokens"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["token"].as_str().map(String::from))
            .collect();
        v.sort();
        v
    };
    assert_eq!(words("auto"), ["auto", "car", "wagon"]);
    assert_eq!(words("car"), ["auto", "car"]);
    assert_eq!(words("wagon"), ["auto", "wagon"]);
}
