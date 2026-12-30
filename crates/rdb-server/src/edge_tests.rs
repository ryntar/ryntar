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
