//! Names of fields (the answers here were compared with those of Elasticsearch 9.5.7).
use crate::oracle::server;
use crate::regress::{call, good};
use serde_json::json;

#[track_caller]
fn refused(s: &crate::api::Server, of: &str, body: &str, why: &str) {
    let (status, v) = call(s, of, body);
    assert!(
        status == 400 && v["error"]["reason"].as_str().is_some_and(|r| r.contains(why)),
        "{of} {body}: {status} {v}"
    );
}

#[test]
fn a_name_that_is_none_is_refused_in_a_document_and_in_a_mapping() {
    let s = server();
    for m in [
        r#"{}"#,
        r#"{"mappings":{"dynamic":false}}"#,
        r#"{"mappings":{"dynamic":"strict"}}"#,
    ] {
        good(&s, "PUT /n", m);
        for (doc, why) in [
            (
                r#"{"":1}"#,
                "[1:2] failed to parse: field name cannot be an empty string",
            ),
            (
                r#"{"a":null,"":null}"#,
                "[1:11] failed to parse: field name cannot be an empty string",
            ),
            (r#"{" ":null}"#, "[1:2] Field name cannot contain only whitespace: [ ]"),
            (
                r#"{"..":1}"#,
                "[1:2] failed to parse: field name cannot contain only dots",
            ),
            (
                r#"{"a..b":1}"#,
                "[1:2] failed to parse: field name cannot contain only whitespace: ['a..b']",
            ),
            (r#"{"a. .b":1}"#, "makes object resolution ambiguous: [a. .b]"),
            (r#"{"a.":1}"#, "not supported by this server"),
            (
                r#"{"_id":1}"#,
                "[1:8] failed to parse field [_id] of type [_id] in document with id '1'",
            ),
            (r#"{"_source":{"a":1}}"#, "failed to parse field [_source]"),
        ] {
            refused(&s, "PUT /n/_doc/1", doc, why);
        }
        assert_eq!(good(&s, "GET /n/_mapping", "")["n"]["mappings"].get("properties"), None);
        good(&s, "DELETE /n", "");
    }
    for (name, why) in [
        ("", "Failed to parse mapping: field name cannot be an empty string"),
        ("  ", "field name cannot contain only whitespaces"),
        (".", "field name cannot contain only dots"),
        ("a..b", "field name cannot be an empty string"),
        ("a.", "not supported by this server"),
        ("_id", "Field [_id] is defined more than once"),
    ] {
        let m = json!({"mappings": {"properties": {name: {"type": "keyword"}}}}).to_string();
        refused(&s, "PUT /n", &m, why);
    }
    let both = r#"{"mappings":{"properties":{"c":{"type":"long"},"c.d":{"type":"long"}}}}"#;
    refused(
        &s,
        "PUT /n",
        both,
        "can't merge a non object mapping [c] with an object mapping",
    );
    // (what is unusual but a name)
    good(&s, "PUT /n/_doc/1", r#"{"_foo":1," a":1,"a b":1,"a*":1,"o":{"_id":1}}"#);
}

#[test]
fn a_field_is_a_value_or_an_object() {
    let s = server();
    for doc in [
        r#"{"c":1,"c.d":2}"#,
        r#"{"c.d":2,"c":1}"#,
        r#"{"c":"x","c.d.e":2}"#,
        r#"{"c":{"d":1},"c.d.e":2}"#,
        r#"{"o":{"c":1,"c.d":2}}"#,
        r#"{"c":[1,{"d":2}]}"#,
    ] {
        good(&s, "PUT /b", "");
        assert_eq!(call(&s, "PUT /b/_doc/1", doc).0, 400, "{doc}");
        assert_eq!(good(&s, "GET /b/_mapping", ""), json!({"b": {"mappings": {}}}), "{doc}");
        good(&s, "DELETE /b", "");
    }
    for doc in [
        r#"{"c":null,"c.d":2}"#,
        r#"{"c.d":2,"c":[]}"#,
        r#"{"c.d":1,"c":{"e":2}}"#,
    ] {
        good(&s, "PUT /b/_doc/1", doc);
        good(&s, "DELETE /b", "");
    }
    let m = r#"{"mappings":{"dynamic":false,"properties":{"k":{"type":"keyword"},"r":{"type":"integer_range"}}}}"#;
    good(&s, "PUT /b", m);
    refused(
        &s,
        "PUT /b/_doc/1",
        r#"{"k.x":1}"#,
        "[1:8] failed to parse field [k] of type [keyword]",
    );
    good(&s, "PUT /b/_doc/1?refresh=true", r#"{"r.gte":5}"#);
    let r = good(&s, "POST /b/_search", r#"{"query":{"term":{"r":7}}}"#);
    assert_eq!(r["hits"]["total"]["value"], json!(1));
}

/// `n.a` is the field `a` of the nested object `n`, however it is written.
#[test]
fn a_name_with_dots_leads_into_the_object_it_names() {
    let s = server();
    let m = r#"{"mappings":{"properties":{
        "n":{"type":"nested","properties":{"a":{"type":"keyword"},"b":{"type":"keyword"},"m":{"type":"nested"}}},
        "f":{"type":"flattened"},"off":{"type":"object","enabled":false}}}}"#;
    good(&s, "PUT /d", m);
    good(&s, "PUT /d/_doc/1", r#"{"n.a":"x","f.p":"q","off.a":1}"#);
    good(
        &s,
        "PUT /d/_doc/2",
        r#"{"n":[{"a":"x","b":"1"}],"n.a":"y","f":{"p":"z"},"f.p.q":"w"}"#,
    );
    good(&s, "PUT /d/_doc/3?refresh=true", r#"{"n.m.z":"deep","off":{"":1}}"#);
    let ids = |q: serde_json::Value| -> Vec<String> {
        let r = good(
            &s,
            "POST /d/_search",
            &json!({"query": q, "sort": ["_doc"]}).to_string(),
        );
        let hits = r["hits"]["hits"].as_array().cloned().unwrap_or_default();
        hits.iter()
            .map(|h| h["_id"].as_str().unwrap_or("").to_string())
            .collect()
    };
    let nested = |q: serde_json::Value| json!({"nested": {"path": "n", "query": q}});
    assert_eq!(ids(nested(json!({"term": {"n.a": "x"}}))), ["1", "2"]);
    assert_eq!(ids(nested(json!({"term": {"n.a": "y"}}))), ["2"]);
    // (two objects: the values are not of one)
    let both = json!({"bool": {"filter": [{"term": {"n.a": "y"}}, {"term": {"n.b": "1"}}]}});
    assert!(ids(nested(both)).is_empty());
    let deep = json!({"nested": {"path": "n.m", "query": {"match": {"n.m.z": "deep"}}}});
    assert_eq!(ids(deep), ["3"]);
    assert_eq!(ids(json!({"term": {"f.p": "q"}})), ["1"]);
    assert_eq!(ids(json!({"term": {"f.p.q": "w"}})), ["2"]);
    let m = good(&s, "GET /d/_mapping", "")["d"]["mappings"]["properties"].clone();
    assert!(
        m["f"].get("properties").is_none() && m["off"].get("properties").is_none(),
        "{m}"
    );
    refused(&s, "PUT /d/_doc/4", r#"{"off.a..b":1}"#, "['off.a..b']");
    // (no level of the stack for each dot)
    let long = format!("n{}", ".a".repeat(30_000));
    assert_eq!(call(&s, "PUT /d/_doc/5", &json!({long: 1}).to_string()).0, 400);
}

/// A document that was accepted before is read again, whatever its names are.
#[test]
fn what_was_accepted_is_read_again() {
    let s = server();
    good(&s, "PUT /old", r#"{"mappings":{"properties":{"c":{"type":"long"}}}}"#);
    let i = s.cat().resolve("old", false).unwrap().remove(0);
    for doc in [
        json!({"": 1}),
        json!({"c": 1, "c.d": 2}),
        json!({"_id": 1}),
        json!({"a.": 1}),
    ] {
        assert!(i.parse_doc(&doc).is_err(), "{doc}");
        i.parse_stored(&doc).unwrap();
    }
    let m = r#"{"mappings":{"dynamic":false,"properties":{"c.d":{"type":"long"}}}}"#;
    good(&s, "PUT /old2", m);
    let i = s.cat().resolve("old2", false).unwrap().remove(0);
    let doc = json!({"c.d": 2, "c": 1});
    assert!(i.parse_doc(&doc).is_err());
    i.parse_stored(&doc).unwrap();
}

#[test]
fn a_rollover_of_a_data_stream_takes_only_conditions() {
    let s = server();
    good(
        &s,
        "PUT /_index_template/t",
        r#"{"index_patterns":["ds*"],"data_stream":{}}"#,
    );
    good(&s, "PUT /_data_stream/ds", "");
    for b in [
        r#"{"mappings":{"properties":{"b":{"type":"long"}}}}"#,
        r#"{"settings":{"index.number_of_shards":2}}"#,
        r#"{"aliases":{"x":{}}}"#,
    ] {
        refused(
            &s,
            "POST /ds/_rollover",
            b,
            "may not be specified when rolling over a data stream",
        );
    }
    good(&s, "POST /ds/_rollover", r#"{"mappings":{}}"#);
}
