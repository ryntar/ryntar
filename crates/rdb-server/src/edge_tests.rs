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
        (&json!(["t02501", "t02502", "t02503"]), &json!(true))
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

#[test]
fn index_queries_know_the_names_of_an_index() {
    let s = server();
    good(&s, "PUT /n1", json!({"aliases": {"al": {}}}));
    good(&s, "PUT /n2", J::Null);
    for i in ["n1", "n2"] {
        good(&s, &format!("PUT /{i}/_doc/{i}?refresh=true"), json!({"a": 1}));
    }
    let term = json!({"term": {"_index": "al"}});
    assert_eq!(ids(&s, "n1,n2", term.clone()), ["n1"]);
    assert_eq!(ids(&s, "n1,n2", json!({"wildcard": {"_index": "a*"}})), ["n1"]);
    // (the answer of a moment ago is not that of the new names)
    good(
        &s,
        "POST /_aliases",
        json!({"actions": [{"remove": {"index": "n1", "alias": "al"}}, {"add": {"index": "n2", "alias": "al"}}]}),
    );
    assert_eq!(ids(&s, "n1,n2", term), ["n2"]);
    let pinned = json!({"pinned": {"docs": [{"_index": "al", "_id": "n2"}], "organic": {"match_none": {}}}});
    assert_eq!(ids(&s, "n1,n2", pinned), ["n2"]);
}

#[test]
fn an_alias_takes_the_name_of_an_index_removed_with_it() {
    let s = server();
    good(&s, "PUT /old", J::Null);
    good(&s, "PUT /new", J::Null);
    let add = json!({"add": {"index": "new", "alias": "old"}});
    let acts = json!({"actions": [add, {"remove_index": {"index": "old"}}]});
    good(&s, "POST /_aliases", acts);
    assert!(good(&s, "GET /old", J::Null)["new"].is_object());
}

#[test]
fn a_date_may_be_the_last_there_is() {
    let s = server();
    good(
        &s,
        "PUT /d",
        json!({"mappings": {"properties": {"t": {"type": "date"}}}}),
    );
    good(&s, "PUT /d/_doc/1?refresh=true", json!({"t": 0}));
    assert_eq!(ids(&s, "d", json!({"range": {"t": {"lte": i64::MAX}}})), ["1"]);
    assert_eq!(ids(&s, "d", json!({"range": {"t": {"gte": i64::MIN}}})), ["1"]);
}

#[test]
fn the_search_analyzer_of_a_text_may_change() {
    let s = server();
    let text = |a: &str| json!({"properties": {"t": {"type": "text", "search_analyzer": a}}});
    good(&s, "PUT /sa", json!({"mappings": text("standard")}));
    good(&s, "PUT /sa/_doc/1?refresh=true", json!({"t": "Red"}));
    let q = json!({"match": {"t": "Red"}});
    assert_eq!(ids(&s, "sa", q.clone()), ["1"]);
    good(&s, "PUT /sa/_mapping", text("keyword"));
    assert!(ids(&s, "sa", q).is_empty());
}

#[test]
fn fields_that_are_not_mapped_change_nothing() {
    let s = server();
    let map = json!({"settings": {"index.mapping.total_fields.limit": 2},
        "mappings": {"dynamic": false, "properties": {"a": {"type": "long"}}}});
    good(&s, "PUT /dy", map);
    let i = s.cat().indices["dy"].clone();
    let before = i.mapping.generation();
    good(
        &s,
        "PUT /dy/_doc/1",
        json!({"a": 1, "x": 1, "y": "z", "o": {"p": 1}, "l": [{"q": 2}]}),
    );
    assert_eq!(i.mapping.generation(), before);
    // the limit holds for objects and for the targets of copy_to
    let map = json!({"settings": {"index.mapping.total_fields.limit": 2},
        "mappings": {"properties": {"a": {"type": "keyword", "copy_to": "b"}, "c": {"type": "long"}}}});
    good(&s, "PUT /lim", map);
    assert_eq!(bad(&s, "PUT /lim/_doc/1", json!({"a": "x"})).0, 400);
    assert_eq!(bad(&s, "PUT /lim/_doc/2", json!({"o": {"p": {"q": {}}}})).0, 400);
    // (it is a long in Elasticsearch)
    let many = json!({"settings": {"index.mapping.total_fields.limit": 9_999_999_999u64}});
    good(&s, "PUT /big", many);
}

#[test]
fn many_like_clauses_are_told_apart_fast() {
    let s = server();
    good(&s, "PUT /tw/_doc/1?refresh=true", json!({"t": "red fox", "n": 5}));
    let score = |should: Vec<J>| {
        let q = json!({"query": {"bool": {"should": should}}});
        good(&s, "POST /tw/_search", q)["hits"]["max_score"]
            .as_f64()
            .unwrap_or(0.0)
    };
    let t = std::time::Instant::now();
    let q = |n: usize| json!({"match_phrase_prefix": {"t": {"query": "red f", "max_expansions": n}}});
    assert!(score((1..=1000).map(q).collect()) > 0.0);
    assert!(t.elapsed().as_secs() < 20, "{:?}", t.elapsed());
    let one = json!({"match": {"t": "red"}});
    let twice = score(vec![one.clone(), json!({"range": {"n": {"gte": 1}}}), one.clone()]);
    assert!((twice - 2.0 * score(vec![one]) - 1.0).abs() < 1e-5, "{twice}");
}

#[test]
fn many_of_many_clauses_must_match() {
    let s = server();
    good(
        &s,
        "PUT /mm",
        json!({"mappings": {"properties": {"w": {"type": "keyword"}, "e": {"type": "boolean"}}}}),
    );
    let mut bulk = String::new();
    for i in 0..400u32 {
        let w: Vec<String> = (0..12).filter(|k| i % (k + 1) == 0).map(|k| format!("w{k}")).collect();
        bulk += &format!(
            "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{}\n",
            json!({"w": w, "e": i % 2 == 0})
        );
    }
    assert_eq!(http(&s, "POST", "/mm/_bulk?refresh=true", bulk.as_bytes()).0, 200);
    let should: Vec<J> = (0..12).map(|k| json!({"term": {"w": format!("w{k}")}})).collect();
    let count = |q: J| good(&s, "POST /mm/_count", json!({"query": q}))["count"].as_u64();
    let want = |f: &dyn Fn(u32) -> bool| {
        let n = (0..400u32).filter(|i| (1..=12).filter(|k| i % k == 0).count() >= 9 && f(*i));
        Some(n.count() as u64)
    };
    assert_eq!(
        count(json!({"bool": {"should": should, "minimum_should_match": 9}})),
        want(&|_| true)
    );
    let one = json!({"bool": {"should": should, "minimum_should_match": 9, "filter": [{"term": {"e": true}}]}});
    assert_eq!(count(one), want(&|i| i % 2 == 0));
    let few = json!({"bool": {"should": should, "minimum_should_match": 9, "filter": [{"ids": {"values": ["0", "120", "7"]}}]}});
    assert_eq!(count(few), want(&|i| [0, 120, 7].contains(&i)));
}

#[test]
fn a_stream_takes_the_index_that_was_left_without_it() {
    let s = server();
    let t = json!({"index_patterns": ["st-*"], "data_stream": {}});
    good(&s, "PUT /_index_template/st", t);
    let doc = json!({"@timestamp": "2026-01-01"});
    good(&s, "POST /st-a/_doc?op_type=create", doc.clone());
    // (as a node that stopped between the two steps leaves it)
    let ds = crate::datastream::get(&s, "st-a").unwrap();
    let first = ds["indices"][0].as_str().unwrap().to_string();
    let next = first.replace("-000001", "-000002");
    s.create_index_shared(&next, &J::Null).unwrap();
    let r = good(&s, "POST /st-a/_rollover", J::Null);
    assert_eq!(r["new_index"], json!(next), "{r}");
    assert_eq!(good(&s, "POST /st-a/_doc?op_type=create", doc)["_index"], json!(next));
}

#[test]
fn stored_settings_of_older_versions_are_read_as_they_did() {
    let old =
        json!({"number_of_replicas": "abc", "index": {"max_result_window": 99_999_999_999u64}, "number_of_shards": 3});
    let v = crate::mapping::as_read_before(&old);
    let s = crate::mapping::Settings::parse(&v, "u".into(), 0).unwrap();
    assert_eq!((s.shards, s.replicas, s.max_result_window), (3, 1, i32::MAX as usize));
    assert!(crate::mapping::Settings::parse(&old, "u".into(), 0).is_err());
}

#[test]
fn boosts_and_positions_out_of_range_are_refused() {
    let s = server();
    good(
        &s,
        "PUT /b/_doc/1?refresh=true",
        json!({"t": "red green blue", "u": "red"}),
    );
    for q in [
        json!({"multi_match": {"query": "red", "fields": ["t^-1", "u"]}}),
        json!({"multi_match": {"query": "red", "fields": ["t^NaN"]}}),
        json!({"multi_match": {"query": "red", "fields": ["t^x"]}}),
        json!({"query_string": {"query": "red", "boost": -2}}),
        json!({"query_string": {"query": "red", "fields": ["t^-3"]}}),
        json!({"function_score": {"query": {"match_all": {}}, "boost": -1}}),
        json!({"span_first": {"match": {"span_term": {"t": "red"}}, "end": -1}}),
        json!({"span_first": {"match": {"span_term": {"t": "red"}}, "end": 5_000_000_000i64}}),
        json!({"intervals": {"t": {"match": {"query": "red blue", "max_gaps": 5_000_000_000i64}}}}),
    ] {
        let (st, why) = bad(&s, "POST /b/_search", json!({"query": q}));
        assert_eq!(st, 400, "{q}: {why}");
    }
    assert_eq!(
        ids(
            &s,
            "b",
            json!({"multi_match": {"query": "red", "fields": ["t^2.5", "u^1"]}})
        ),
        ["1"]
    );
    assert_eq!(
        ids(
            &s,
            "b",
            json!({"span_first": {"match": {"span_term": {"t": "green"}}, "end": 2}})
        ),
        ["1"]
    );
}

#[test]
fn a_multi_field_keeps_its_type_and_an_object_its_dynamic() {
    let s = server();
    good(
        &s,
        "PUT /m",
        json!({"mappings": {"properties": {
            "t": {"type": "text", "fields": {"k": {"type": "keyword"}}},
            "f": {"type": "scaled_float", "scaling_factor": 100},
            "s": {"type": "search_as_you_type"}}}}),
    );
    let put = |p: J| call(&s, "PUT /m/_mapping", json!({"properties": p}));
    for (p, why) in [
        (
            json!({"t": {"type": "text", "fields": {"k": {"type": "long"}}}}),
            "mapper [t.k] cannot be changed from type [keyword] to [long]",
        ),
        (
            json!({"f": {"type": "scaled_float", "scaling_factor": 10}}),
            "Cannot update parameter [scaling_factor] from [100.0] to [10.0]",
        ),
        (
            json!({"s": {"type": "search_as_you_type", "analyzer": "whitespace"}}),
            "Cannot update parameter [analyzer]",
        ),
        (
            json!({"o": {"dynamic": "maybe"}}),
            "Could not convert [o.dynamic] to boolean",
        ),
        (json!({"o": {"dynamic": "runtime"}}), "[runtime] is not supported"),
    ] {
        let (st, r) = put(p);
        assert!(st == 400 && r["error"].to_string().contains(why), "{r}");
    }
    let same = json!({"t": {"type": "text", "fields": {"k": {"type": "keyword"}}},
        "f": {"type": "scaled_float", "scaling_factor": 100}, "s": {"type": "search_as_you_type"},
        "o": {"dynamic": "strict", "properties": {"a": {"type": "long"}}}});
    let (st, r) = put(same);
    assert_eq!(st, 200, "{r}");
    assert_eq!(bad(&s, "PUT /m/_doc/1", json!({"o": {"b": 1}})).0, 400);
}

#[test]
fn percolate_reads_the_version_of_a_document() {
    let s = server();
    good(
        &s,
        "PUT /p",
        json!({"mappings": {"properties": {"q": {"type": "percolator"}, "t": {"type": "text"}}}}),
    );
    good(&s, "PUT /p/_doc/q1?refresh=true", json!({"q": {"match": {"t": "red"}}}));
    good(&s, "PUT /d/_doc/1", json!({"t": "blue"}));
    good(&s, "PUT /d/_doc/1?refresh=true", json!({"t": "red"}));
    let of = |v: u64| json!({"query": {"percolate": {"field": "q", "index": "d", "id": "1", "version": v}}});
    let r = good(&s, "POST /p/_search", of(2));
    assert_eq!(r["hits"]["hits"][0]["_id"], "q1", "{r}");
    let (st, why) = bad(&s, "POST /p/_search", of(1));
    assert!(
        st == 409 && why.contains("current version [2] is different than the one provided [1]"),
        "{st} {why}"
    );
}

#[test]
fn a_reindex_that_deletes_what_is_not_there_has_no_conflict() {
    let s = server();
    good(&s, "PUT /from/_doc/1?refresh=true", json!({"a": 1}));
    // (it makes no index either)
    good(&s, "PUT /to", J::Null);
    let r = good(
        &s,
        "POST /_reindex",
        json!({"source": {"index": "from"}, "dest": {"index": "to"}, "script": {"source": "ctx.op = 'delete'"}}),
    );
    assert_eq!((&r["deleted"], &r["version_conflicts"]), (&json!(1), &json!(0)), "{r}");
}

#[test]
fn documents_written_again_keep_their_vectors() {
    let s = server();
    let fields = json!({"v": {"type": "dense_vector", "dims": 2}, "raw": {"type": "dense_vector", "dims": 2, "index": false},
        "b": {"type": "dense_vector", "dims": 2, "element_type": "byte"}, "w": {"type": "sparse_vector"},
        "o": {"type": "nested", "properties": {"v": {"type": "dense_vector", "dims": 2}}}, "t": {"type": "keyword"}});
    let mapping = json!({"mappings": {"properties": fields}});
    good(&s, "PUT /from", mapping.clone());
    let doc =
        json!({"t": "a", "v": [3.0, 4.0], "raw": [2, 0.5], "b": [1, 2], "w": {"cat": 0.5}, "o": [{"v": [1.0, 2.0]}]});
    good(&s, "PUT /from/_doc/1?refresh=true", doc.clone());
    let source = |index: &str| {
        let line = format!("GET /{index}/_doc/1?_source_exclude_vectors=false");
        good(&s, &line, J::Null)["_source"].clone()
    };
    let shown = source("from");
    assert_eq!(shown, doc);
    let nearest = |index: &str| {
        let knn = json!({"knn": {"field": "v", "query_vector": [3, 4], "k": 3}});
        good(&s, &format!("POST /{index}/_search"), knn)["hits"]["total"]["value"].clone()
    };

    good(&s, "POST /from/_update_by_query?refresh=true", J::Null);
    assert_eq!((source("from"), nearest("from")), (shown.clone(), json!(1)));
    let script = json!({"script": {"source": "ctx._source.t = 'b'"}});
    good(&s, "POST /from/_update_by_query?refresh=true", script.clone());
    let mut changed = shown.clone();
    changed["t"] = json!("b");
    assert_eq!((source("from"), nearest("from")), (changed.clone(), json!(1)));

    // what the request says of `_source` goes before
    let cases = [
        (J::Null, changed.clone()),
        (json!(true), changed.clone()),
        (json!(["t", "v"]), json!({"t": "b", "v": [3.0, 4.0]})),
        (json!("o.*"), json!({"o": [{"v": [1.0, 2.0]}]})),
        (
            json!({"exclude": "raw", "includes": ["raw", "w"]}),
            json!({"w": {"cat": 0.5}}),
        ),
        (
            json!({"excludes": ["v", "o", "raw", "b"]}),
            json!({"t": "b", "w": {"cat": 0.5}}),
        ),
        (json!({"exclude_vectors": true}), json!({"t": "b", "o": [{}]})),
    ];
    for (i, (filter, left)) in cases.into_iter().enumerate() {
        let to = format!("to{i}");
        good(&s, &format!("PUT /{to}"), mapping.clone());
        let mut from = json!({"index": "from"});
        if !filter.is_null() {
            from["_source"] = filter.clone();
        }
        good(
            &s,
            "POST /_reindex?refresh=true",
            json!({"source": from, "dest": {"index": to}}),
        );
        assert_eq!(source(&to), left, "{filter}");
    }
    let null = json!({"source": {"index": "from", "_source": null}, "dest": {"index": "to0"}});
    assert_eq!(bad(&s, "POST /_reindex", null).0, 400);
}

#[test]
fn the_subdomain_is_found_in_letters_of_any_script() {
    let s = server();
    let r = good(
        &s,
        "POST /_ingest/pipeline/_simulate",
        json!({"pipeline": {"processors": [{"registered_domain": {"field": "f", "target_field": "u"}}]},
            "docs": [{"_source": {"f": "WWW.Example.CO.UK"}}, {"_source": {"f": "a.ÄÖ.com"}},
                {"_source": {"f": "example.com"}}]}),
    );
    let sub = |i: usize| r["docs"][i]["doc"]["_source"]["u"]["subdomain"].clone();
    assert_eq!((sub(0), sub(1), sub(2)), (json!("WWW"), json!("a"), J::Null), "{r}");
}

#[test]
fn rules_changed_at_once_all_stay() {
    let s = server();
    let rule = |i: usize| {
        json!({"rule_id": format!("r{i}"), "type": "pinned",
        "criteria": [{"type": "exact", "metadata": "q", "values": ["a"]}], "actions": {"ids": ["1"]}})
    };
    good(&s, "PUT /_query_rules/set", json!({"rules": [rule(0)]}));
    rdb_common::thread::scope(|t| {
        for i in 1..9 {
            let (s, rule) = (&s, &rule);
            t.spawn(move || good(s, &format!("PUT /_query_rules/set/_rule/r{i}"), rule(i)));
        }
    });
    let r = good(&s, "GET /_query_rules/set", J::Null);
    assert_eq!(r["rules"].as_array().map(Vec::len), Some(9), "{r}");
    for i in 0..9 {
        good(&s, &format!("DELETE /_query_rules/set/_rule/r{i}"), J::Null);
    }
    assert_eq!(bad(&s, "GET /_query_rules/set", J::Null).0, 404);
}

#[test]
fn filters_of_the_index_may_have_long_synonym_lists_in_analyze() {
    let s = server();
    let lines: Vec<String> = (0..100)
        .map(|l| (0..100).map(|w| format!("w{l}x{w}")).collect::<Vec<_>>().join(","))
        .collect();
    let syn = json!({"type": "synonym", "synonyms": lines});
    good(
        &s,
        "PUT /syn",
        json!({"settings": {"analysis": {"filter": {"mine": syn.clone()}}}}),
    );
    let r = good(
        &s,
        "POST /syn/_analyze",
        json!({"tokenizer": "standard", "filter": ["lowercase", "mine"], "text": "w1x1"}),
    );
    assert_eq!(r["tokens"].as_array().map(Vec::len), Some(100));
    // (those of a request count)
    let (st, why) = bad(
        &s,
        "POST /syn/_analyze",
        json!({"tokenizer": "standard", "filter": ["lowercase", syn], "text": "w1x1"}),
    );
    assert!(st == 400 && why.contains("The analysis was stopped"), "{why}");
}

#[test]
fn index_patterns_have_the_length_of_a_name() {
    let s = server();
    let put = |p: String| call(&s, "PUT /_index_template/t", json!({"index_patterns": [p]}));
    assert_eq!(put("a".repeat(255)).0, 200);
    assert_eq!(put("a".repeat(256)).0, 400);
}

fn found(s: &crate::api::Server, index: &str, q: J) -> (J, J) {
    let hits = good(s, &format!("POST /{index}/_search"), json!({"query": q.clone()}));
    let count = good(s, &format!("POST /{index}/_count"), json!({ "query": q }));
    (hits["hits"]["total"]["value"].clone(), count["count"].clone())
}

#[test]
fn a_text_without_words_is_found_nowhere() {
    let s = server();
    let text = json!({"type": "text", "analyzer": "english"});
    good(
        &s,
        "PUT /w",
        json!({"mappings": {"properties": {"t": text.clone(), "u": text, "s": {"type": "text"}}}}),
    );
    for i in 1..4 {
        let d = json!({"t": "red fox", "u": "green dog", "s": "the red fox"});
        good(&s, &format!("PUT /w/_doc/{i}?refresh=true"), d);
    }
    let none = (json!(0), json!(0));
    let all = (json!(3), json!(3));
    for q in ["the", "!!!", ""] {
        for op in ["or", "and"] {
            for zero in ["none", "all"] {
                let want = if zero == "all" { &all } else { &none };
                let o = json!({"query": q, "fields": ["t", "u"], "operator": op, "zero_terms_query": zero});
                assert_eq!(found(&s, "w", json!({ "combined_fields": o.clone() })), *want, "{o}");
                for ty in ["cross_fields", "best_fields", "most_fields", "bool_prefix"] {
                    let mut o = o.clone();
                    o["type"] = ty.into();
                    assert_eq!(found(&s, "w", json!({ "multi_match": o.clone() })), *want, "{o}");
                }
            }
        }
    }
    let q = json!({"query": {"combined_fields": {"query": "the", "fields": ["t", "u"]}}});
    assert_eq!(
        good(&s, "POST /w/_delete_by_query?refresh=true", q)["deleted"],
        json!(0)
    );
    // more words than there are, also as a part of another query
    let many = json!({"match": {"s": {"query": "red fox", "minimum_should_match": 3}}});
    let prefix = json!({"match_bool_prefix": {"s": {"query": "red fox d", "minimum_should_match": 4}}});
    for q in [many, prefix] {
        for b in [
            json!({"must": [q.clone()]}),
            json!({"should": [q.clone()]}),
            json!({"filter": [q.clone()]}),
            json!({"must": [q.clone(), {"match": {"s": "red"}}]}),
            json!({"must": [{"dis_max": {"queries": [q.clone()]}}]}),
        ] {
            assert_eq!(found(&s, "w", json!({ "bool": b.clone() })), none, "{b}");
        }
        let not = json!({"bool": {"must_not": [q.clone()], "should": [{"match": {"s": "red"}}]}});
        assert_eq!(found(&s, "w", not), all, "{q}");
    }
}

#[test]
fn a_number_in_a_string_is_no_date() {
    let s = server();
    let doc = json!({"a": "1234", "b": "2015", "c": " 2015 ", "d": "2015-01-01", "e": "12.5", "f": "20150101",
        "g": "2015-01", "h": "-2015", "i": "+2015", "j": "2015f"});
    good(&s, "PUT /n/_doc/1", doc);
    let m = good(&s, "GET /n/_mapping", J::Null);
    for (k, f) in m["n"]["mappings"]["properties"].as_object().unwrap() {
        let want = if ["d", "g"].contains(&k.as_str()) {
            "date"
        } else {
            "text"
        };
        assert_eq!(f["type"], json!(want), "{k}");
    }
    good(&s, "PUT /n/_doc/2", json!({"a": "AB12"}));
}

#[test]
fn what_a_dynamic_template_names_is_there() {
    let s = server();
    let of = |mapping: J| json!({"mappings": {"dynamic_templates": [{"x": {"match_mapping_type": "string", "mapping": mapping}}]}});
    for m in [
        json!({"type": "keyword", "normalizer": "nope"}),
        json!({"type": "text", "analyzer": "nope"}),
        json!({"type": "text", "search_analyzer": "nope"}),
        json!({"type": "text", "fields": {"raw": {"type": "keyword", "normalizer": "nope"}}}),
    ] {
        let (st, why) = bad(&s, "PUT /tpl", of(m.clone()));
        assert!(
            st == 400 && why.contains("dynamic template [x] has invalid content"),
            "{m}: {st} {why}"
        );
        let t = json!({"index_patterns": ["tt*"], "template": of(m.clone())});
        assert_eq!(bad(&s, "PUT /_index_template/tt", t).0, 400, "{m}");
    }
    // the name comes with the field: the document is refused, and the index goes on without it
    good(&s, "PUT /tpl", of(json!({"type": "keyword", "normalizer": "{name}"})));
    let (st, why) = bad(&s, "PUT /tpl/_doc/1", json!({"nope": "X"}));
    assert!(
        st == 400 && why.contains("normalizer [nope] not found for field [nope]"),
        "{why}"
    );
    good(&s, "PUT /tpl/_doc/1?refresh=true", json!({"lowercase": "ABC"}));
    let m = good(&s, "GET /tpl/_mapping", J::Null);
    let names: Vec<&String> = m["tpl"]["mappings"]["properties"].as_object().unwrap().keys().collect();
    assert_eq!(names, ["lowercase"]);
    // and the normalizer does its work from the first document on
    let q = json!({"term": {"lowercase": "abc"}});
    assert_eq!(found(&s, "tpl", q), (json!(1), json!(1)));
}

#[test]
fn an_index_that_names_a_normalizer_nobody_has_opens() {
    use crate::mapping::{Mapping, Settings};
    let settings = Settings::parse(&J::Null, "u".into(), 0).unwrap();
    let of = json!({"properties": {"k": {"type": "keyword", "normalizer": "nope"},
        "c": {"type": "keyword", "copy_to": "n.v"}, "n": {"type": "nested", "properties": {"v": {"type": "keyword"}}}}});
    let mut m = Mapping::from_json(&of).unwrap();
    assert!(m.resolve(&settings).is_err());
    crate::memgov::acknowledged(|| m.resolve(&settings)).unwrap();
    assert!(m.get("k").unwrap().normalizer.is_none() && m.get("c").unwrap().copy_to.is_empty());
    m.resolve(&settings).unwrap();
}

#[test]
fn names_and_maps_as_deep_as_anyone_likes_are_refused() {
    let s = server();
    good(&s, "PUT /d/_doc/1?refresh=true", json!({"n": 1}));
    let of = |n: usize| {
        let name = vec!["a"; n].join(".");
        json!({"source": {"index": "d"}, "pivot": {"group_by": {name: {"terms": {"field": "n"}}},
            "aggregations": {"m": {"max": {"field": "n"}}}}})
    };
    good(&s, "POST /_transform/_preview", of(20));
    let (st, why) = bad(&s, "POST /_transform/_preview", of(200_000));
    assert!(st == 400 && why.contains("levels") && why.len() < 1000, "{st}");
    let map = |n: usize| {
        let q = format!("ROW x = 1 | EVAL y = f(x, {}1{})", r#"{"a":"#.repeat(n), "}".repeat(n));
        bad(&s, "POST /_query", json!({ "query": q }))
    };
    assert!(map(150).1.contains("Unknown function [f]"));
    assert!(map(150_000).0 == 400);
}

#[test]
fn a_shape_is_simplified_by_a_tolerance_that_is_one() {
    let s = server();
    let q = |tol: &str| {
        let q =
            format!(r#"ROW g = TO_GEOSHAPE("LINESTRING(0 0, 1 1, 2 0)") | EVAL s = ST_SIMPLIFY(g, {tol}) | KEEP s"#);
        call(&s, "POST /_query", json!({ "query": q }))
    };
    for tol in ["-1", "-1.0"] {
        let (st, v) = q(tol);
        assert!(
            st == 400 && v["error"]["reason"] == json!("tolerance must not be negative"),
            "{v}"
        );
    }
    assert_eq!(
        q("0.0").1["values"][0][0],
        json!("LINESTRING (0.0 0.0, 1.0 1.0, 2.0 0.0)")
    );
}

#[test]
fn an_alias_is_of_indices_and_writes_to_one() {
    let s = server();
    for i in ["ia", "ib"] {
        good(&s, &format!("PUT /{i}"), J::Null);
    }
    good(&s, "PUT /ia/_alias/w", json!({"is_write_index": true}));
    let more = "alias [w] has more than one write index [ia,ib]";
    let add = json!({"actions": [{"add": {"index": "ib", "alias": "w", "is_write_index": true}}]});
    for (line, body) in [
        ("PUT /ib/_alias/w", json!({"is_write_index": true})),
        ("POST /_aliases", add),
    ] {
        let (st, why) = bad(&s, line, body);
        assert!(st == 500 && why.contains(more), "{why}");
    }
    assert_eq!(
        bad(&s, "PUT /ic", json!({"aliases": {"w": {"is_write_index": true}}})).0,
        500
    );
    assert_eq!(call(&s, "GET /ic", J::Null).0, 404);
    let moved = json!({"actions": [{"add": {"index": "ib", "alias": "w", "is_write_index": true}},
        {"add": {"index": "ia", "alias": "w", "is_write_index": false}}]});
    good(&s, "POST /_aliases", moved);
    let (st, why) = bad(&s, "PUT /w/_alias/v", J::Null);
    assert!(st == 400 && why.contains("[w] matches an alias"), "{why}");
    assert_eq!(bad(&s, "PUT /w*/_alias/v", J::Null).0, 404);
}

/// As Elasticsearch 9.5.7 answers.
#[test]
fn buckets_are_ordered_by_any_metric_below_them() {
    let s = server();
    let m = json!({"mappings": {"properties": {"k": {"type": "keyword"}, "n": {"type": "double"},
        "w": {"type": "double"}, "t": {"type": "keyword"}}}});
    good(&s, "PUT /o", m);
    let rows = [
        ("a", 1, 1),
        ("a", 5, 3),
        ("b", 9, 1),
        ("b", 7, 1),
        ("c", 3, 2),
        ("c", 4, 9),
        ("c", 100, 1),
        ("d", 2, 1),
    ];
    for (i, (k, n, w)) in rows.into_iter().enumerate() {
        let d = json!({"k": k, "n": n, "w": w, "t": if n > 3 { "x" } else { "y" }});
        good(&s, &format!("PUT /o/_doc/{i}?refresh=true"), d);
    }
    let below = json!({
        "f": {"filter": {"range": {"n": {"gt": 3}}}, "aggs": {"m": {"max": {"field": "n"}}, "s": {"stats": {"field": "n"}},
            "tt": {"terms": {"field": "t"}}}},
        "wa": {"weighted_avg": {"value": {"field": "n"}, "weight": {"field": "w"}}},
        "tt": {"t_test": {"a": {"field": "n"}, "b": {"field": "w"}, "type": "heteroscedastic"}},
        "mad": {"median_absolute_deviation": {"field": "n"}}, "box": {"boxplot": {"field": "n"}},
        "ss": {"string_stats": {"field": "t"}}, "p": {"percentiles": {"field": "n"}},
        "tm": {"top_metrics": {"metrics": [{"field": "n"}, {"field": "w"}], "sort": {"n": "desc"}}},
        "th": {"top_hits": {"size": 1}}, "mx": {"max": {"field": "n"}}, "mi": {"missing": {"field": "t"}},
        "smp": {"sampler": {"shard_size": 2}, "aggs": {"m": {"max": {"field": "n"}}}},
    });
    let by = |path: &str| {
        let aggs = json!({"k": {"terms": {"field": "k", "order": {path: "desc"}}, "aggs": below}});
        call(&s, "POST /o/_search?size=0", json!({ "aggs": aggs }))
    };
    for (path, want) in [
        ("f>m", "cbad"),
        ("f>m.value", "cbad"),
        ("f>s.avg", "dcba"),
        ("f", "bcad"),
        ("f.doc_count", "bcad"),
        ("wa", "cbad"),
        ("tt", "dacb"),
        ("mad.value", "abcd"),
        ("box.q3", "cbad"),
        ("box.lower", "dbca"),
        ("p[50]", "bcad"),
        ("tm[w]", "abcd"),
        ("mi", "abcd"),
        ("smp>m", "bacd"),
    ] {
        let (st, v) = by(path);
        let keys = v["aggregations"]["k"]["buckets"].as_array().into_iter().flatten();
        let keys: String = keys.filter_map(|b| b["key"].as_str()).collect();
        assert_eq!((st, keys.as_str()), (200, want), "{path}: {}", v["error"]);
    }
    for (path, why) in [
        (
            "f>s",
            "Missing value key in [null] which refers to a multi-value metric aggregation",
        ),
        ("f>nope", "Cannot find aggregation named [nope]"),
        ("f>tt", "Can't sort a [sterms] aggregation [tt]"),
        ("f>tt>x", "Can't sort by a descendant of a [sterms] aggregation [x]"),
        ("f>m.x", "Unknown value key [x] for single-value metric aggregation [m]"),
        (
            "f._count",
            "Unknown value key [_count] for single-bucket aggregation [f]",
        ),
        ("box.nope", "InternalBoxplot.Metrics.NOPE"),
        ("ss.count", "Can't sort a [string_stats] aggregation [ss]"),
        ("p.x", "For input string: \\\"x\\\""),
        ("tm", "unknown metric [null]"),
        ("th", "Buckets can only be sorted on a sub-aggregator path"),
    ] {
        let (st, v) = by(path);
        assert!(st == 400 && v["error"].to_string().contains(why), "{path}: {st} {v}");
    }
}

/// Work that a short request multiplies: each of these went on for minutes, or for ever.
#[test]
fn short_requests_make_no_endless_work() {
    let s = server();
    let m = json!({"mappings": {"properties": {"k": {"type": "keyword", "split_queries_on_whitespace": true},
        "t": {"type": "text"}, "j": {"type": "join", "relations": {"p": "c"}}}}});
    good(&s, "PUT /w", m);
    good(
        &s,
        "PUT /w/_doc/1?refresh=true",
        json!({"k": "a", "t": "a b", "j": "p"}),
    );
    let child = json!({"k": "b", "j": {"name": "c", "parent": "1"}});
    good(&s, "PUT /w/_doc/2?routing=1&refresh=true", child);
    let found = |q: J| good(&s, "POST /w/_search", json!({ "query": q }));
    // repeats of repeats of nothing
    let v = found(json!({"regexp": {"k": "a(){1000}{1000}{1000}{1000}{1000}{1000}"}}));
    assert_eq!(v["hits"]["total"]["value"], 1);
    // joins in joins, each with inner hits
    let mut q = json!({"match_all": {}});
    for i in 0..12 {
        q = json!({"has_child": {"type": "c", "query": q, "inner_hits": {"name": format!("c{i}")}}});
        q = json!({"has_parent": {"parent_type": "p", "query": q, "inner_hits": {"name": format!("p{i}")}}});
    }
    let v = found(q);
    let mut hit = &v["hits"]["hits"][0];
    for i in (0..12).rev() {
        assert_eq!(hit["_id"], "2");
        hit = &hit["inner_hits"][format!("p{i}")]["hits"]["hits"][0];
        assert_eq!(hit["_id"], "1");
        hit = &hit["inner_hits"][format!("c{i}")]["hits"]["hits"][0];
    }
    let wrong = json!({"has_child": {"type": "c", "query": {"match_none": {}}, "inner_hits": {"explain": true}}});
    let wrong = json!({"query": {"has_parent": {"parent_type": "p", "query": wrong}}});
    assert_eq!(bad(&s, "POST /w/_search", wrong).0, 400);
    // as many clauses as there are words
    let v = found(json!({"match": {"k": "x a y"}}));
    assert_eq!(v["hits"]["total"]["value"], 1);
    let (st, why) = bad(
        &s,
        "POST /w/_search",
        json!({"query": {"match": {"k": "x ".repeat(5000)}}}),
    );
    assert!(st == 400 && why.contains("maxClauseCount"), "{why}");
    // a name of a class as often as one likes
    let chars = "xy".repeat(100_000);
    let tok = json!({"type": "edge_ngram", "token_chars": vec!["custom"; 1000], "custom_token_chars": chars,
        "min_gram": 1, "max_gram": 1});
    let v = good(
        &s,
        "POST /_analyze",
        json!({"tokenizer": tok, "text": "z".repeat(100_000) + "y"}),
    );
    assert_eq!(v["tokens"].as_array().map(Vec::len), Some(1));
    // a path of many dots in an object with long names
    let path = "a.".repeat(100_000) + "a";
    good(
        &s,
        "POST /w/_search",
        json!({"fields": [path], "query": {"match_all": {}}}),
    );
}

/// As Elasticsearch 9.5.7 answers: the lower whisker is the least value above the fence, wherever that is.
#[test]
fn whiskers_are_those_of_elasticsearch() {
    let s = server();
    good(
        &s,
        "PUT /bx",
        json!({"mappings": {"properties": {"n": {"type": "double"}}}}),
    );
    for (vals, lower, upper) in [
        (vec![3, 3, 3, 3], json!("NaN"), 3.0),
        (vec![1, 2], json!(1.0), 2.0),
        (vec![1, 1, 1, 1, 9], json!(9.0), 1.0),
        (vec![-9, 1, 1, 1, 1, 1], json!("NaN"), 1.0),
        (vec![1, 2, 3, 4, 100], json!(1.0), 4.0),
        (vec![1, 5, 5, 5, 5, 5, 9], json!(9.0), 5.0),
    ] {
        good(&s, "PUT /bx/_doc/1?refresh=true", json!({ "n": vals }));
        let v = good(
            &s,
            "POST /bx/_search?size=0",
            json!({"aggs": {"x": {"boxplot": {"field": "n"}}}}),
        );
        let x = &v["aggregations"]["x"];
        assert_eq!((&x["lower"], &x["upper"]), (&lower, &json!(upper)), "{vals:?}");
    }
}

/// Each of these ended the process, or the thread for hours: a script as tall, or as long, as its text allows.
#[test]
fn scripts_do_not_use_up_the_stack() {
    let s = server();
    good(&s, "PUT /p/_doc/1?refresh=true", json!({"n": 1}));
    let run = |src: String| {
        assert!(src.len() <= 65_535, "{}", src.len());
        let b = json!({"query": {"script": {"script": src}}});
        call(&s, "POST /p/_search", b)
    };
    let many = |what: &str, n: usize| what.repeat(n);
    assert_eq!(run(format!("new int{} != null", many("[1]", 21_000))).0, 400);
    assert_eq!(run(format!("new int{} != null", many("[1]", 255))).0, 200);
    let names: Vec<String> = (0..10_000).map(|i| format!("a{i:x}")).collect();
    let (st, v) = run(format!("int {}; true", names.join(",")));
    assert!(st < 500, "{v}");
    let (st, v) = run(format!(
        "{} true",
        many("if(1<2){int a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p,q,r,s,t}", 1100)
    ));
    assert!(st < 500, "{v}");
    // chains around the block of a lambda in a chain around the block of a lambda
    for short in [false, true] {
        let mut e = "1".to_string();
        for i in 0..45 {
            let plus = many("+1", 150);
            e = match short {
                false => format!("l.any(a{i} -> {{ return {e}{plus} }}){plus}"),
                true => format!("f(a{i} -> {e}{plus}, 1){plus}"),
            };
        }
        let (st, v) = run(format!("def l = [1]; return {e}"));
        assert_eq!(st, 400, "{v}");
    }
    let nest =
        "Stream nest(int i) { return i == 0 ? [1].stream() : [1].stream().flatMap(x -> nest(i - 1)).map(y -> y) }";
    assert_eq!(
        run(format!("{nest} def i = nest(8000).iterator(); return i.next() == 1")).0,
        400
    );
    let (st, v) = run(format!("{nest} def i = nest(100).iterator(); return i.next() == 1"));
    assert!(st == 200 && v["hits"]["total"]["value"] == 1, "{v}");
    // one long text a million times as a key
    let long = "String s = 'x'; for (int i = 0; i < 20; i++) { s += s }";
    let begun = std::time::Instant::now();
    for key in [
        "new HashSet([Collections.nCopies(1000000, s)])",
        "new HashSet(Collections.nCopies(1000000, s))",
    ] {
        assert_eq!(run(format!("{long} return {key}.size() == 1")).0, 400, "{key}");
    }
    assert!(begun.elapsed().as_secs() < 60);
}

/// As the classic parser of Lucene reads them: a sign with a space behind it is a word, a date is one of its field.
#[test]
fn signs_and_dates_in_query_string() {
    let s = server();
    let m = json!({"mappings": {"properties": {"t": {"type": "text"}, "y": {"type": "date", "format": "yyyy"},
        "d": {"type": "date"}}}});
    good(&s, "PUT /qs", m);
    good(
        &s,
        "PUT /qs/_doc/1?refresh=true",
        json!({"t": "red blue", "y": "2026", "d": "2026-01-01"}),
    );
    let n = |q: &str, f: J| {
        let b = json!({"query": {"query_string": {"query": q, "fields": f}}});
        good(&s, "POST /qs/_count", b)["count"].as_i64()
    };
    for (q, want) in [
        ("red - blue", 1),
        ("red ! blue", 1),
        ("red -blue", 0),
        ("green + red", 1),
        ("green +red", 1),
        ("green +black red", 0),
        ("green + black red", 1),
        ("NOT - red", 1),
    ] {
        assert_eq!(n(q, json!(["t"])), Some(want), "{q}");
    }
    assert_eq!(n("2026", json!(["t", "y"])), Some(1));
    assert_eq!(n("2026", json!(["y"])), Some(1));
    assert_eq!(n("2026-01-01", json!(["d"])), Some(1));
}

/// `Map.replace` ended with an error whenever the key was there.
#[test]
fn a_map_replaces_the_value_of_a_key() {
    let s = server();
    let src =
        "Map m = new HashMap(); m.put('a', 1); def r = [m.replace('a', 2), m.replace('b', 3), m.replace('a', 2, 5)]; \
               r.add(m.a); r.add(m.size()); return r.toString()";
    let v = good(
        &s,
        "POST /_scripts/painless/_execute",
        json!({"script": {"source": src}}),
    );
    assert_eq!(v["result"], "[1, null, true, 5, 1]");
    // (those that are gone again do not count)
    let src =
        "int n = 0; for (int i = 0; i < 200000; i++) { Map m = ['a': ['b': i], 'c': ['d': i]]; n += m.size() } return n";
    let v = good(
        &s,
        "POST /_scripts/painless/_execute",
        json!({"script": {"source": src}}),
    );
    assert_eq!(v["result"], "400000");
    // containers without an entry count too
    let src = "def l = []; for (int i = 0; i < 100000000; i++) { l.add(new ArrayList()) } return 1";
    let v = bad(
        &s,
        "POST /_scripts/painless/_execute",
        json!({"script": {"source": src}}),
    );
    assert_eq!(v.0, 400);
}

/// The script of an alias' filter read a runtime field of the caller in the place of the field of the index.
#[test]
fn the_filter_of_an_alias_reads_the_index() {
    let s = server();
    good(
        &s,
        "PUT /ow",
        json!({"mappings": {"properties": {"who": {"type": "keyword"}}}}),
    );
    good(&s, "PUT /ow/_doc/1", json!({"who": "me"}));
    good(&s, "PUT /ow/_doc/2?refresh=true", json!({"who": "other"}));
    let script = json!({"script": {"script": {"source": "doc['who'].value == 'me'"}}});
    let score = json!({"script_score": {"query": {"match_all": {}}, "min_score": 1,
        "script": {"source": "doc['who'].value == 'me' ? 1 : 0"}}});
    let score = json!({"bool": {"filter": [score]}});
    for (name, f) in [("mine", script), ("scored", score)] {
        let add = json!({"actions": [{"add": {"index": "ow", "alias": name, "filter": f}}]});
        good(&s, "POST /_aliases", add);
        for mapped in [json!({}), json!({"who": {"type": "keyword", "script": "emit('me')"}})] {
            let v = good(
                &s,
                &format!("POST /{name}/_search"),
                json!({"runtime_mappings": mapped, "query": {"match_all": {}}}),
            );
            assert_eq!(v["hits"]["total"]["value"], 1, "{name}");
            assert_eq!(v["hits"]["hits"][0]["_id"], "1", "{name}");
        }
    }
    // (nobody says so of a script of their own)
    let q = json!({"query": {"script": {"script": {"source": "true", "__own": true}}}});
    assert_eq!(bad(&s, "POST /ow/_search", q).0, 400);
}

/// The object of a dynamic template brought fields that name what is not there: the next start was refused.
#[test]
fn an_object_of_a_dynamic_template_is_checked() {
    let s = server();
    let with = |of: &str| {
        json!({"mappings": {"dynamic_templates": [{"o": {"match": "o*", "mapping": {"type": "object",
            "properties": {"k": {"type": "keyword", "normalizer": of}}}}}]}})
    };
    assert_eq!(bad(&s, "PUT /bad", with("nope")).0, 400);
    good(&s, "PUT /named", with("{name}"));
    assert_eq!(bad(&s, "PUT /named/_doc/1", json!({"ox": {"k": "A"}})).0, 400);
    good(&s, "PUT /fine", with("lowercase"));
    good(&s, "PUT /fine/_doc/1?refresh=true", json!({"ox": {"k": "A"}}));
    let v = good(&s, "POST /fine/_search", json!({"query": {"term": {"ox.k": "a"}}}));
    assert_eq!(v["hits"]["total"]["value"], 1);
}

/// The source of `uri_parts` was taken away after the target was written, with what was in it.
#[test]
fn uri_parts_keep_their_target() {
    let s = server();
    for (field, doc) in [
        ("url", json!({"url": "http://a.b/c"})),
        ("_source.url", json!({"url": "http://a.b/c"})),
        ("url.original", json!({"url": {"original": "http://a.b/c"}})),
    ] {
        let v = good(
            &s,
            "POST /_ingest/pipeline/_simulate",
            json!({"pipeline": {"processors": [{"uri_parts": {"field": field, "remove_if_successful": true}}]},
                "docs": [{"_source": doc}]}),
        );
        let url = &v["docs"][0]["doc"]["_source"]["url"];
        assert!(url["original"] == "http://a.b/c" && url["path"] == "/c", "{field}: {v}");
    }
}

/// Names deep in the aggregations of a transform ended the server as those at the top would.
#[test]
fn a_transform_looks_at_all_names() {
    let s = server();
    good(&s, "PUT /src/_doc/1?refresh=true", json!({"k": "a", "n": 1}));
    let deep = vec!["a"; 100_000].join(".");
    let filter = |name: &str| {
        json!({"f": {"filter": {"match_all": {}},
        "aggs": {name: {"max": {"field": "n"}}}}})
    };
    let top = json!({"t": {"top_metrics": {"metrics": {"field": deep}, "sort": {"n": "asc"}}}});
    for aggs in [filter(&deep), top] {
        let body = json!({"source": {"index": "src"}, "pivot": {
            "group_by": {"k": {"terms": {"field": "k.keyword"}}}, "aggs": aggs}});
        let (st, why) = bad(&s, "POST /_transform/_preview", body);
        assert!(
            st == 400 && why.contains("levels"),
            "{st} {}",
            &why[..why.len().min(300)]
        );
    }
    let body = json!({"source": {"index": "src"}, "pivot": {
        "group_by": {"k": {"terms": {"field": "k.keyword"}}}, "aggs": filter("m")}});
    let v = good(&s, "POST /_transform/_preview", body);
    assert_eq!(v["preview"][0]["f"]["m"], 1.0);
}

/// An index of a data stream whose own lifecycle goes first was rolled over and deleted by its old policy too.
#[test]
fn one_lifecycle_manages_an_index() {
    crate::ilmrun::RUNNER.store(true, std::sync::atomic::Ordering::Relaxed);
    let s = server();
    good(
        &s,
        "PUT /_ilm/policy/p",
        json!({"policy": {"phases": {"hot": {"actions": {}}}}}),
    );
    let template = |prefer: bool| {
        json!({"index_patterns": [format!("ds-{prefer}")], "data_stream": {}, "template": {
            "lifecycle": {"enabled": true}, "settings": {
            "index.lifecycle.name": "p", "index.lifecycle.prefer_ilm": prefer}}})
    };
    for prefer in [true, false] {
        good(&s, &format!("PUT /_index_template/t{prefer}"), template(prefer));
        good(&s, &format!("PUT /_data_stream/ds-{prefer}"), J::Null);
        let v = good(&s, &format!("GET /ds-{prefer}/_ilm/explain"), J::Null);
        let of = v["indices"].as_object().unwrap().values().next().unwrap();
        assert_eq!(of["managed"], prefer, "{v}");
    }
}

/// A list of thousands of repeated keys to sort or group by.
#[test]
fn sql_with_long_lists() {
    let s = server();
    good(&s, "PUT /q/_doc/1", json!({"n": 1, "m": 2}));
    good(&s, "PUT /q/_doc/2?refresh=true", json!({"n": 1, "m": 1}));
    let ask = |sql: String| call(&s, "POST /_sql", json!({ "query": sql }));
    let (st, v) = ask(format!(
        "SELECT m FROM q ORDER BY {}, m DESC",
        vec!["n"; 3000].join(", ")
    ));
    assert_eq!((st, &v["rows"]), (200, &json!([[2], [1]])), "{v}");
    let (st, _) = ask(format!(
        "SELECT COUNT(*) FROM q GROUP BY {}",
        vec!["n"; 3000].join(", ")
    ));
    assert_eq!(st, 400);
}

/// The inner hits in the inner hits are looked up for those that are shown.
#[test]
fn joins_in_joins_show_their_hits() {
    let s = server();
    let m = json!({"mappings": {"properties": {"j": {"type": "join", "relations": {"p": "c", "c": "g"}}}}});
    good(&s, "PUT /jj", m);
    good(&s, "PUT /jj/_doc/p?routing=1", json!({"j": "p"}));
    for i in 0..30 {
        let c = json!({"n": i, "j": {"name": "c", "parent": "p"}});
        good(&s, &format!("PUT /jj/_doc/c{i}?routing=1"), c);
        for k in 0..2 {
            let g = json!({"k": k, "j": {"name": "g", "parent": format!("c{i}")}});
            good(&s, &format!("PUT /jj/_doc/g{i}-{k}?routing=1"), g);
        }
    }
    good(&s, "POST /jj/_refresh", J::Null);
    let q = json!({"has_child": {"type": "c", "inner_hits": {"size": 2, "from": 1, "sort": [{"n": "desc"}]}, "query":
        {"has_child": {"type": "g", "query": {"term": {"k": 1}}, "inner_hits": {}}}}});
    let v = good(&s, "POST /jj/_search", json!({ "query": q }));
    let inner = &v["hits"]["hits"][0]["inner_hits"]["c"]["hits"];
    assert_eq!(inner["total"]["value"], 30);
    for (at, i) in [(0, 28), (1, 27)] {
        let h = &inner["hits"][at];
        assert_eq!(h["_id"], format!("c{i}"));
        let g = &h["inner_hits"]["g"]["hits"];
        assert_eq!(g["total"]["value"], 1);
        assert_eq!(g["hits"][0]["_id"], format!("g{i}-1"));
    }
}

/// An index with a field whose analyzer is gone still opens, and so do the others.
#[test]
fn an_unknown_analyzer_does_not_stop_the_start() {
    use rdb_format::storage::{MemStorage, Storage};
    let files: rdb_common::sync::Arc<dyn Storage> = rdb_common::sync::Arc::new(MemStorage::default());
    let s = crate::oracle::server_on(files.clone());
    let m = json!({"settings": {"analysis": {"analyzer": {"mine": {"type": "whitespace"}}}},
        "mappings": {"properties": {"t": {"type": "text", "search_analyzer": "mine"}}}});
    good(&s, "PUT /a", m);
    good(&s, "PUT /a/_doc/1?refresh=true", json!({"t": "x"}));
    good(&s, "POST /a/_flush", J::Null);
    s.save_catalog().unwrap();
    s.close_data();
    drop(s);
    let text = String::from_utf8(files.read_all("catalog.json").unwrap()).unwrap();
    let broken = text.replace(r#""search_analyzer":"mine""#, r#""search_analyzer":"gone""#);
    assert_ne!(text, broken);
    let mut w = files.create("catalog.json").unwrap();
    w.write_all(broken.as_bytes()).unwrap();
    w.finish().unwrap();
    let s = crate::oracle::server_on(files);
    s.load_catalog().unwrap();
    let v = good(&s, "POST /a/_search", json!({"query": {"match": {"t": "x"}}}));
    assert_eq!(v["hits"]["total"]["value"], 1);
}

/// The scripts of inner hits two levels down see the objects of the document alone.
#[test]
fn scripts_in_nested_in_nested() {
    let s = server();
    let m = json!({"mappings": {"properties": {"a": {"type": "nested", "properties": {
        "b": {"type": "nested", "properties": {"n": {"type": "long"}}}}}}}});
    good(&s, "PUT /nn", m);
    good(&s, "PUT /nn/_doc/1", json!({"a": [{"b": [{"n": 0}]}]}));
    good(
        &s,
        "PUT /nn/_doc/2?refresh=true",
        json!({"a": [{"b": [{"n": 5}, {"n": 4}]}]}),
    );
    let q = json!({"nested": {"path": "a", "inner_hits": {}, "query": {"nested": {"path": "a.b", "query":
        {"range": {"a.b.n": {"gt": 0}}}, "inner_hits": {
            "script_fields": {"d": {"script": "20 / (int) doc['a.b.n'].value"}},
            "sort": [{"_script": {"type": "number", "script": "20 / (int) doc['a.b.n'].value", "order": "desc"}}]}}}}});
    let v = good(&s, "POST /nn/_search", json!({ "query": q }));
    let hits = &v["hits"]["hits"][0]["inner_hits"]["a"]["hits"]["hits"][0]["inner_hits"]["a.b"]["hits"]["hits"];
    assert_eq!(hits[0]["fields"]["d"], json!([5]), "{v}");
    assert_eq!(hits[1]["fields"]["d"], json!([4]));
}

/// A pattern that finds the alias of a hidden index deletes what it names, not that index.
#[test]
fn a_pattern_does_not_delete_a_hidden_index_by_its_alias() {
    let s = server();
    let m = json!({"settings": {"index.hidden": true}, "aliases": {"logs-a": {}}});
    good(&s, "PUT /logs-secret", m);
    good(&s, "PUT /logs-1", J::Null);
    let found = |e: &str| -> Vec<String> {
        let all = s.cat().resolve_own(e, true).unwrap();
        all.iter().map(|i| i.name.clone()).collect()
    };
    assert_eq!(found("logs-*"), ["logs-1"]);
    assert_eq!(found("logs-secret"), ["logs-secret"]);
}

/// The inner hits of a join go through the alias the search was asked of.
#[test]
fn inner_hits_of_a_join_keep_the_filter_of_the_alias() {
    let s = server();
    let m = json!({"mappings": {"properties": {"j": {"type": "join", "relations": {"p": "c"}},
        "open": {"type": "boolean"}}},
        "aliases": {"seen": {"filter": {"term": {"open": true}}}}});
    good(&s, "PUT /jf", m);
    good(&s, "PUT /jf/_doc/1", json!({"j": "p", "open": true}));
    for (id, open) in [(2, true), (3, false)] {
        good(
            &s,
            &format!("PUT /jf/_doc/{id}?routing=1&refresh=true"),
            json!({"j": {"name": "c", "parent": 1}, "open": open}),
        );
    }
    let q = json!({"query": {"has_child": {"type": "c", "query": {"match_all": {}}, "inner_hits": {}}}});
    let count = |of: &str| {
        let v = good(&s, &format!("POST /{of}/_search"), q.clone());
        v["hits"]["hits"][0]["inner_hits"]["c"]["hits"]["total"]["value"].clone()
    };
    assert_eq!((count("seen"), count("jf")), (json!(1), json!(2)));
    // (nothing is no name of a parent)
    let d = json!({"j": {"name": "c", "parent": null}});
    assert_eq!(call(&s, "PUT /jf/_doc/4?routing=1", d).0, 400);
}

/// The bounds of a range over a runtime field are values of its type.
#[test]
fn bounds_of_runtime_ranges_are_read() {
    let s = server();
    for n in [1, 2, 3] {
        good(&s, &format!("PUT /rr/_doc/{n}?refresh=true"), json!({ "n": n }));
    }
    let ask = |r: J| json!({"runtime_mappings": {"v": {"type": "long", "script": "emit(doc['n'].value)"}}, "query": {"range": {"v": r}}});
    let count = |r: J| good(&s, "POST /rr/_search", ask(r))["hits"]["total"]["value"].clone();
    assert_eq!(count(json!({"gte": 1.5})), 2);
    assert_eq!(count(json!({"gt": "1.5", "lt": 2.5})), 1);
    assert_eq!(call(&s, "POST /rr/_search", ask(json!({"gte": "abc"}))).0, 400);
}

/// All indices are copied only when that is said.
#[test]
fn a_reindex_of_nothing_is_refused() {
    let s = server();
    for of in [json!([]), json!(""), json!([5])] {
        let b = json!({"source": {"index": of}, "dest": {"index": "d"}});
        assert_eq!(call(&s, "POST /_reindex", b).0, 400);
    }
}

/// A row without the column it is sorted by is a row all the same.
#[test]
fn sql_sorts_indices_without_the_field() {
    let s = server();
    good(&s, "PUT /sa/_doc/1?refresh=true", json!({"a": 1, "v": 7}));
    good(&s, "PUT /sb/_doc/1?refresh=true", json!({"a": 2}));
    let v = good(&s, "POST /_sql", json!({"query": "SELECT a, v FROM \"s*\" ORDER BY v"}));
    assert_eq!(v["rows"], json!([[1, 7], [2, null]]));
}

/// The destination of a transform is no index its source will find once it is made.
#[test]
fn a_transform_does_not_read_what_it_writes() {
    let s = server();
    good(&s, "PUT /tt-1/_doc/1?refresh=true", json!({"k": "a", "n": 1}));
    let t = json!({"source": {"index": "tt-*"}, "dest": {"index": "tt-out"}, "pivot": {
        "group_by": {"k": {"terms": {"field": "k.keyword"}}}, "aggregations": {"n": {"sum": {"field": "n"}}}}});
    let (st, why) = bad(&s, "PUT /_transform/own", t);
    assert!(st == 400 && why.contains("is included in source expression"), "{why}");
}

/// Keys with dots become objects in the order they had, whatever happens to one of them.
#[test]
fn dots_are_expanded_all_at_once() {
    let s = server();
    let run = |source: J, more: J| {
        let mut how = json!({"field": "*"});
        for (k, v) in more.as_object().into_iter().flatten() {
            how[k] = v.clone();
        }
        let p = json!({"processors": [{"dot_expander": how}]});
        let r = good(
            &s,
            "POST /_ingest/pipeline/_simulate",
            json!({"pipeline": p, "docs": [{"_source": source}]}),
        );
        r["docs"][0]["doc"]["_source"].clone()
    };
    let one = json!({"a.b": 1, "x": 2, "a.c": 3, "d.e.f": null});
    assert_eq!(
        run(one, J::Null),
        json!({"x": 2, "a": {"b": 1, "c": 3}, "d": {"e": {"f": null}}})
    );
    // (what comes after the one that fails is left as it is)
    let two = json!({"a.b": 1, "x": 2, "x.y": 3, "z.z": 4});
    assert_eq!(
        run(two, json!({"ignore_failure": true})),
        json!({"x": 2, "x.y": 3, "z.z": 4, "a": {"b": 1}})
    );
}

/// Several patterns after `:` are one condition on an expression.
#[test]
fn eql_compares_an_expression_with_many_patterns() {
    let s = server();
    for (i, n) in ["Cmd.exe", "bash", "zsh"].iter().enumerate() {
        let d = json!({"@timestamp": i, "event": {"category": "process"}, "p": {"n": n}});
        good(&s, &format!("PUT /ev/_doc/{i}?refresh=true"), d);
    }
    let found = |of: &str| {
        let q = format!("process where {of}");
        good(&s, "POST /ev/_eql/search", json!({"query": q}))["hits"]["total"]["value"].clone()
    };
    assert_eq!(found("concat(p.n.keyword, \"!\") : (\"cmd*\", \"Z?H!\", \"zsh!\")"), 2);
    assert_eq!(found("concat(p.n.keyword, \"!\") : \"BASH!\""), 1);
    assert_eq!(found("not concat(p.n.keyword, \"!\") : (\"b*\", \"c*\")"), 1);
}

/// The points of a document are read one by one, or all.
#[test]
fn scripts_read_every_point() {
    let s = server();
    good(
        &s,
        "PUT /pts",
        json!({"mappings": {"properties": {"p": {"type": "geo_point"}}}}),
    );
    good(
        &s,
        "PUT /pts/_doc/1?refresh=true",
        json!({"p": [[1, 10], [2, 20], [3, 30]]}),
    );
    good(&s, "PUT /pts/_doc/2?refresh=true", json!({"p": [4, 40]}));
    let script = "double n = 0; for (int i = 0; i < doc['p'].size(); ++i) { n += doc['p'].get(i).lat } \
                  for (def x : doc['p']) { n += 100 * x.lon } Math.round(n)";
    let r = good(
        &s,
        "POST /pts/_search",
        json!({"sort": "_doc", "script_fields": {"n": {"script": script}}}),
    );
    let of = |i: usize| r["hits"]["hits"][i]["fields"]["n"][0].clone();
    assert_eq!((of(0), of(1)), (json!(660), json!(440)));
}

/// `include_unmapped` tells of the indices without the field, and objects are told of by what is in them.
#[test]
fn field_caps_tell_of_indices_without_the_field() {
    let s = server();
    let m = |p: J| json!({"mappings": {"properties": p}});
    good(
        &s,
        "PUT /fc1",
        m(json!({"o": {"properties": {"in": {"properties": {"k": {"type": "long"}}}}}})),
    );
    good(&s, "PUT /fc2", m(json!({"z": {"type": "long"}})));
    good(
        &s,
        "PUT /fc3",
        m(json!({"o": {"properties": {"in": {"properties": {"k": {"type": "long"}}}}}})),
    );
    let r = good(&s, "GET /fc*/_field_caps?fields=o.in.k&include_unmapped=true", J::Null);
    let f = &r["fields"];
    assert_eq!(f["o.in.k"]["unmapped"]["indices"], json!(["fc2"]));
    assert_eq!(f["o.in.k"]["long"]["indices"], json!(["fc1", "fc3"]));
    assert!(f["o"]["object"].is_object() && f["o.in"]["object"].is_object(), "{f}");
}

/// The holes of a polygon over the 180th meridian stay in its parts, and points are in one of many parts.
#[test]
fn holes_beyond_the_date_line() {
    let s = server();
    good(
        &s,
        "PUT /far",
        json!({"mappings": {"properties": {"p": {"type": "geo_point"}}}}),
    );
    for (i, p) in [[175, 0], [-175, 0], [177, 0], [-177, 5], [0, 0]].iter().enumerate() {
        good(&s, &format!("PUT /far/_doc/{i}?refresh=true"), json!({ "p": p }));
    }
    let ring = |a: i32, b: i32, h: i32| json!([[a, -h], [b, -h], [b, h], [a, h], [a, -h]]);
    let shape = json!({"type": "polygon", "coordinates": [ring(170, 190, 10), ring(176, 178, 1)]});
    let q = json!({"geo_shape": {"p": {"shape": shape}}});
    assert_eq!(ids(&s, "far", q), ["0", "1", "3"]);
}

/// Texts in three quotes end where they end, however many are in a line.
#[test]
fn esql_reads_texts_in_three_quotes() {
    let s = server();
    let all = r#"ROW a = """x"y""", b = """""", c = """q""""" | EVAL d = CONCAT(a, b, c)"#;
    let r = good(&s, "POST /_query", json!({ "query": all }));
    assert_eq!(r["values"][0][3], json!("x\"yq\"\""));
    let (st, why) = bad(&s, "POST /_query", json!({"query": "ROW a = \"\"\"x\ny\"\"\""}));
    assert!(st == 400 && why.contains("token recognition error"), "{why}");
    let case = "ROW a = CASE(false, 1, null, 2, false, 3, true, 4, 5), b = CASE(false, 1, false, 2)";
    assert_eq!(
        good(&s, "POST /_query", json!({"query": case}))["values"],
        json!([[4, null]])
    );
}

/// What a script reads and writes as JSON is what it makes.
#[test]
fn a_json_of_a_script_counts() {
    let s = server();
    let run = |source: &str| {
        call(
            &s,
            "POST /_scripts/painless/_execute",
            json!({"script": {"source": source}}),
        )
    };
    assert_eq!(
        run("Json.load('{\"a\": [1, {\"b\": \"c\"}]}').a[1].b").1["result"],
        json!("c")
    );
    assert_eq!(
        run("Json.dump(['a': [1, 2]], true)").1["result"],
        json!("{\n  \"a\": [\n    1,\n    2\n  ]\n}")
    );
    let deep = "def l = []; for (int i = 0; i < 90000; ++i) l.add(1); for (int i = 0; i < 900; ++i) l = [l]; Json.dump(l, true).length()";
    let (st, r) = run(deep);
    assert!(st == 400 && r.to_string().contains("larger than the limit"), "{st} {r}");
}
