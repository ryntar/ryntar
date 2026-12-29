//! What the parameters of a mapping do, and what is refused of them (the answers here were compared with those of
//! Elasticsearch 9.5.7).
use crate::oracle::server;
use crate::regress::{call, good};
use serde_json::{json, Value as J};

type Server = crate::api::Server;

#[track_caller]
fn refused(s: &Server, of: &str, body: &J, why: &str) {
    let (status, v) = call(s, of, &body.to_string());
    let has = |e: &J| e["reason"].as_str().is_some_and(|r| r.contains(why));
    let e = &v["error"];
    assert!(
        status == 400 && (has(e) || has(&e["caused_by"]) || has(&e["root_cause"][0])),
        "{of} {body}: {status} {v}"
    );
}

/// An index whose field `x` is `def`.
#[track_caller]
fn made(s: &Server, def: J, settings: J) {
    call(s, "DELETE /p", "");
    let body = json!({"settings": settings, "mappings": {"properties": {"x": def}}});
    good(s, "PUT /p", &body.to_string());
}

/// What a search says of the field in the document `x`.
#[track_caller]
fn shown(s: &Server, x: J, ask: J) -> J {
    good(s, "PUT /p/_doc/1?refresh=true", &json!({ "x": x }).to_string());
    let hit = &good(s, "POST /p/_search", &ask.to_string())["hits"]["hits"][0];
    json!([hit["fields"]["x"], hit["_ignored"]])
}

#[track_caller]
fn found(s: &Server, query: J) -> u64 {
    let v = good(s, "POST /p/_count", &json!({ "query": query }).to_string());
    v["count"].as_u64().unwrap()
}

#[test]
fn a_parameter_with_a_wrong_value_is_refused() {
    let s = server();
    for (def, why) in [
        (
            json!({"type": "keyword", "index": "yes"}),
            "Failed to parse value [yes]",
        ),
        (
            json!({"type": "search_as_you_type", "max_shingle_size": 5}),
            "at least [2] and at most [4]",
        ),
        (
            json!({"type": "text", "fielddata_frequency_filter": {"x": 1}}),
            "Mapping definition for [x] has unsupported parameters:  [x : 1]",
        ),
        (
            json!({"type": "text", "fielddata_frequency_filter": 5}),
            "fielddata_frequency_filter",
        ),
        (json!({"type": "long", "null_value": "abc"}), "abc"),
        (json!({"type": "text", "similarity": "none_such"}), "none_such"),
        (
            json!({"type": "flattened", "properties": {"a": {"type": "long"}}}),
            "not supported by this server",
        ),
    ] {
        let body = json!({"mappings": {"properties": {"x": def}}});
        refused(&s, "PUT /p", &body, why);
    }
}

#[test]
fn a_mapping_is_printed_as_elasticsearch_prints_it() {
    let s = server();
    for (def, printed) in [
        (
            json!({"type": "keyword", "index": "true", "doc_values": "false"}),
            json!({"type": "keyword", "doc_values": false}),
        ),
        (
            json!({"type": "scaled_float", "scaling_factor": "100"}),
            json!({"type": "scaled_float", "scaling_factor": 100.0}),
        ),
        (
            json!({"type": "search_as_you_type"}),
            json!({"type": "search_as_you_type", "doc_values": false, "max_shingle_size": 3}),
        ),
        (
            json!({"type": "search_as_you_type", "max_shingle_size": 2}),
            json!({"type": "search_as_you_type", "doc_values": false, "max_shingle_size": 2}),
        ),
        (json!({"type": "object"}), json!({"type": "object"})),
        (json!({"properties": {}}), json!({"type": "object"})),
        (
            json!({"type": "object", "dynamic": false}),
            json!({"type": "object", "dynamic": "false"}),
        ),
        (json!({"enabled": "true"}), json!({"type": "object"})),
        (json!({"type": "nested"}), json!({"type": "nested"})),
    ] {
        made(&s, def.clone(), json!({}));
        let m = good(&s, "GET /p/_mapping", "");
        assert_eq!(m["p"]["mappings"]["properties"]["x"], printed, "{def}");
    }
}

#[test]
fn a_field_that_leaves_no_trace_is_not_there_for_exists() {
    let s = server();
    let none = json!({"index": false, "doc_values": false});
    for (ty, x) in [
        ("keyword", json!("b")),
        ("long", json!(1)),
        ("date", json!("2026-01-01")),
        ("ip", json!("::1")),
    ] {
        for (more, there) in [
            (json!({}), 1),
            (json!({"index": false}), 1),
            (json!({"doc_values": false}), 1),
            (none.clone(), 0),
            (json!({"index": false, "doc_values": false, "store": true}), 1),
        ] {
            let mut def = more.clone();
            def["type"] = json!(ty);
            made(&s, def, json!({}));
            shown(&s, x.clone(), json!({}));
            // (alone, among others and as a filter: each is answered in another way)
            let exists = json!({"exists": {"field": "x"}});
            assert_eq!(found(&s, exists.clone()), there, "{ty} {more}");
            assert_eq!(
                found(&s, json!({"bool": {"filter": [exists, {"match_all": {}}]}})),
                there,
                "{ty} {more}"
            );
            let aggs = json!({"size": 0, "aggs": {"a": {"filter": {"exists": {"field": "x"}}}}});
            let v = good(&s, "POST /p/_search", &aggs.to_string());
            assert_eq!(v["aggregations"]["a"]["doc_count"], json!(there), "{ty} {more}");
        }
        let mut def = none.clone();
        def["type"] = json!(ty);
        made(&s, def, json!({}));
        refused(
            &s,
            "POST /p/_search",
            &json!({"query": {"term": {"x": x}}}),
            "since it is not indexed nor has doc values",
        );
        refused(
            &s,
            "POST /p/_search",
            &json!({"sort": ["x"]}),
            "Can't load fielddata on [x]",
        );
    }
}

#[test]
fn coerce_holds_for_the_field_and_for_the_index() {
    let s = server();
    let field = |ty: &str| (json!({"type": ty, "coerce": false}), json!({}));
    let index = |ty: &str| (json!({ "type": ty }), json!({"index.mapping.coerce": false}));
    for (def, settings) in [field("long"), field("integer"), index("long"), index("integer")] {
        made(&s, def.clone(), settings.clone());
        for (x, why) in [
            (json!("5"), "passed as String"),
            (json!(""), "passed as String"),
            (json!(1.5), "without data loss"),
        ] {
            refused(&s, "PUT /p/_doc/1", &json!({ "x": x }), why);
        }
        shown(&s, json!(5), json!({}));
    }
    // (that of the field goes before that of the index)
    made(
        &s,
        json!({"type": "long", "coerce": true}),
        json!({"index.mapping.coerce": false}),
    );
    assert_eq!(shown(&s, json!("5"), json!({"fields": ["x"]})), json!([[5], null]));
    // blanks are refused of a long only
    refused(&s, "PUT /p/_doc/1", &json!({"x": " 5 "}), "For input string");
    made(&s, json!({"type": "integer"}), json!({}));
    assert_eq!(shown(&s, json!(" 5 "), json!({"fields": ["x"]})), json!([[5], null]));
}

#[test]
fn what_is_malformed_is_passed_over_and_not_shown() {
    let s = server();
    let all = json!({"index.mapping.ignore_malformed": true});
    for (ty, x, seen) in [
        ("long", json!(1e30), json!([null, ["x"]])),
        ("long", json!([1, "bad"]), json!([[1], ["x"]])),
        ("byte", json!(300), json!([null, ["x"]])),
        ("half_float", json!(1e20), json!([null, ["x"]])),
        ("unsigned_long", json!(2.5), json!([null, ["x"]])),
        ("geo_point", json!(" 2 "), json!([null, ["x"]])),
        ("boolean", json!(1), json!([null, ["x"]])),
        ("ip", json!("bad"), json!([null, ["x"]])),
    ] {
        for (def, settings) in [
            (json!({"type": ty, "ignore_malformed": true}), json!({})),
            (json!({ "type": ty }), all.clone()),
        ] {
            made(&s, def, settings);
            for ask in ["fields", "docvalue_fields"] {
                assert_eq!(shown(&s, x.clone(), json!({ ask: ["x"] })), seen, "{ty} {x} {ask}");
            }
        }
        made(&s, json!({ "type": ty }), json!({}));
        assert_eq!(
            call(&s, "PUT /p/_doc/1", &json!({ "x": x }).to_string()).0,
            400,
            "{ty} {x}"
        );
    }
    // an object is no malformed number
    for ty in ["long", "double", "boolean", "ip"] {
        made(&s, json!({ "type": ty }), all.clone());
        assert_eq!(call(&s, "PUT /p/_doc/1", r#"{"x":{"a":1}}"#).0, 400, "{ty}");
    }
}

#[test]
fn an_object_given_to_a_field_is_refused_and_makes_no_fields() {
    let s = server();
    for def in [
        json!({"type": "date"}),
        json!({"type": "date_nanos"}),
        json!({"type": "token_count", "analyzer": "standard"}),
        json!({"type": "match_only_text"}),
        json!({"type": "rank_feature"}),
        json!({"type": "version"}),
        json!({"type": "scaled_float", "scaling_factor": 10}),
        json!({"type": "search_as_you_type"}),
        json!({"type": "wildcard"}),
        json!({"type": "constant_keyword"}),
        json!({"type": "dense_vector", "dims": 2}),
        json!({"type": "binary"}),
    ] {
        made(&s, def.clone(), json!({}));
        let before = good(&s, "GET /p/_mapping", "");
        assert_eq!(call(&s, "PUT /p/_doc/1", r#"{"x":{"a":1}}"#).0, 400, "{def}");
        assert_eq!(good(&s, "GET /p/_mapping", ""), before, "{def}");
    }
}

#[test]
fn values_of_every_kind_are_taken_as_elasticsearch_takes_them() {
    let s = server();
    let ask = json!({"fields": ["x"]});
    for (def, x, seen) in [
        (json!({"type": "long"}), json!([[1], [[2]]]), json!([1, 2])),
        (json!({"type": "keyword"}), json!([["a"], "b"]), json!(["a", "b"])),
        (
            json!({"type": "version"}),
            json!([1, "2.0", true]),
            json!(["1", "2.0", "true"]),
        ),
        (
            json!({"type": "token_count", "analyzer": "standard"}),
            json!([1, "a b", ""]),
            json!([0, 1, 2]),
        ),
        (
            json!({"type": "token_count", "analyzer": "standard", "null_value": 7}),
            json!([null, "a"]),
            json!([1, 7]),
        ),
        (
            json!({"type": "token_count", "analyzer": "stop", "enable_position_increments": false}),
            json!("the fox and the dog"),
            json!([2]),
        ),
        (
            json!({"type": "token_count", "analyzer": "stop"}),
            json!("the fox and the dog"),
            json!([5]),
        ),
    ] {
        made(&s, def.clone(), json!({}));
        assert_eq!(shown(&s, x.clone(), ask.clone())[0], seen, "{def} {x}");
    }
}

#[test]
fn a_flattened_object_is_shown_by_its_options() {
    let s = server();
    let x = json!({"a": ["abc", "ab"], "b": null, "c": {"d": "1"}});
    for (more, whole, keyed, of_key) in [
        (
            json!({}),
            json!(["1", "ab", "abc"]),
            json!(["ab", "abc"]),
            json!(["abc", "ab"]),
        ),
        (
            json!({"ignore_above": 2}),
            json!(["1", "ab"]),
            json!(["ab"]),
            json!(["abc", "ab"]),
        ),
        (
            json!({"null_value": "n"}),
            json!(["1", "ab", "abc", "n"]),
            json!(["ab", "abc"]),
            json!(["abc", "ab"]),
        ),
    ] {
        let mut def = more.clone();
        def["type"] = json!("flattened");
        made(&s, def, json!({}));
        good(&s, "PUT /p/_doc/1?refresh=true", &json!({ "x": x }).to_string());
        let fields = |ask: J| good(&s, "POST /p/_search", &ask.to_string())["hits"]["hits"][0]["fields"].clone();
        assert_eq!(
            fields(json!({"docvalue_fields": ["x", "x.a"]})),
            json!({"x": whole, "x.a": keyed}),
            "{more}"
        );
        assert_eq!(fields(json!({"fields": ["x.a"]})), json!({"x.a": of_key}), "{more}");
        assert_eq!(
            found(&s, json!({"exists": {"field": "x.b"}})),
            more.get("null_value").is_some() as u64
        );
    }
    made(&s, json!({"type": "flattened", "doc_values": false}), json!({}));
    good(&s, "PUT /p/_doc/1?refresh=true", r#"{"x":{"a":"b"}}"#);
    refused(
        &s,
        "POST /p/_search",
        &json!({"docvalue_fields": ["x.a"]}),
        "Can't load fielddata on [x._keyed]",
    );
}

#[test]
fn top_metrics_may_be_sorted_by_the_score() {
    let s = server();
    made(&s, json!({"type": "long"}), json!({}));
    good(&s, "PUT /p/_doc/1?refresh=true", r#"{"x":1}"#);
    for sort in [json!("_score"), json!({"_score": "desc"}), json!([{"_score": "asc"}])] {
        let of = json!({"metrics": {"field": "x"}, "sort": sort});
        let v = good(
            &s,
            "POST /p/_search",
            &json!({"size": 0, "aggs": {"a": {"top_metrics": of}}}).to_string(),
        );
        assert_eq!(v["aggregations"]["a"]["top"][0]["metrics"]["x"], json!(1), "{sort}");
    }
}

/// A document an older version took is taken again when it is read from the journal or built into a segment.
#[test]
fn what_was_accepted_stays_accepted() {
    let s = server();
    for (def, x) in [
        (json!({"type": "long", "coerce": false}), json!("5")),
        (json!({"type": "long"}), json!(" 5 ")),
        (json!({"type": "geo_point"}), json!(" 2 ")),
        (json!({"type": "date_nanos"}), json!({"a": 1})),
        (json!({"type": "token_count", "analyzer": "standard"}), json!({"a": 1})),
        (json!({"type": "binary"}), json!({"a": 1})),
        (json!({"type": "geo_point", "ignore_z_value": false}), json!([1, 2, 3])),
    ] {
        made(&s, def.clone(), json!({}));
        let doc = json!({ "x": x }).to_string();
        assert_eq!(call(&s, "PUT /p/_doc/1", &doc).0, 400, "{def}");
        let (status, v) = crate::memgov::acknowledged(|| call(&s, "PUT /p/_doc/1", &doc));
        assert!(status < 300, "{def}: {v}");
    }
}
