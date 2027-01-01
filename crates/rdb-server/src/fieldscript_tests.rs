//! Fields whose values a script gives (the answers here were compared with those of Elasticsearch 9.5.7).
use crate::api::Server;
use crate::oracle::server;
use crate::regress::{call, good};
use serde_json::{json, Value as J};

fn index(s: &Server, properties: J) {
    call(s, "DELETE /s", "");
    good(
        s,
        "PUT /s",
        &json!({"mappings": {"properties": properties}}).to_string(),
    );
}

#[track_caller]
fn refused(s: &Server, of: &str, body: &J, why: &str) {
    let (status, v) = call(s, of, &body.to_string());
    let text = v.to_string();
    assert!(status == 400 && text.contains(why), "{of} {body}: {status} {v}");
}

/// The doc values and the `fields` of `x` in the document 1.
fn x_of(s: &Server) -> (J, J) {
    let q = |k: &str| {
        let r = good(
            s,
            "POST /s/_search",
            &json!({"query": {"ids": {"values": ["1"]}}, k: ["x"]}).to_string(),
        );
        r["hits"]["hits"][0]["fields"]["x"].clone()
    };
    (q("docvalue_fields"), q("fields"))
}

#[test]
fn a_script_gives_the_values_of_each_type() {
    let s = server();
    let doc = json!({"n": 2, "s": ["b", "ab", "b"], "d": "2026-01-02", "f": {"a": "v"}, "r": {"gte": 1}, "nl": null});
    for (typ, script, docvalues, fields) in [
        ("long", "emit(doc['n'].value * 2)", json!([4]), json!([4])),
        ("long", "emit(1); emit(5); emit(3)", json!([1, 3, 5]), json!([1, 5, 3])),
        ("double", "emit(doc['n'].value / 4.0)", json!([0.5]), json!([0.5])),
        ("keyword", "emit(doc['s'].value + '!')", json!(["ab!"]), json!(["ab!"])),
        (
            "keyword",
            "emit(params._source.s[0] + 'B')",
            json!(["bB"]),
            json!(["bB"]),
        ),
        (
            "keyword",
            "emit(doc['f.a'].value + doc['f.no'].size())",
            json!(["v0"]),
            json!(["v0"]),
        ),
        ("boolean", "emit(doc['n'].value > 1)", json!([true]), json!([true])),
        ("ip", "emit('10.0.0.1')", json!(["10.0.0.1"]), json!(["10.0.0.1"])),
        (
            "date",
            "emit(1700000000000L)",
            json!(["2023-11-14T22:13:20.000Z"]),
            json!(["2023-11-14T22:13:20.000Z"]),
        ),
        ("long", "emit(doc['d'].value.getYear())", json!([2026]), json!([2026])),
        ("long", "emit(doc['r'].size())", json!([1]), json!([1])),
        ("long", "emit(doc['nl'].value)", json!([7]), json!([7])),
        // (a word that is there twice is two values as the document is written, and one later)
        ("long", "emit(doc['s'].size())", json!([3]), json!([2])),
        ("long", "if (doc['n'].value > 5) emit(1)", J::Null, J::Null),
    ] {
        let types = json!({"n": {"type": "long"}, "s": {"type": "keyword"}, "d": {"type": "date"},
            "f": {"type": "flattened"}, "r": {"type": "integer_range"}, "nl": {"type": "long", "null_value": 7},
            "x": {"type": typ, "script": script}});
        index(&s, types);
        good(&s, "PUT /s/_doc/1?refresh=true", &doc.to_string());
        assert_eq!(x_of(&s), (docvalues, fields), "{script}");
        assert_eq!(good(&s, "GET /s/_doc/1", "")["_source"], doc);
        let m = good(&s, "GET /s/_mapping/field/x", "")["s"]["mappings"]["x"]["mapping"]["x"].clone();
        assert_eq!(
            m,
            json!({"type": typ, "script": {"source": script, "lang": "painless"}})
        );
    }
    index(&s, json!({"x": {"type": "geo_point", "script": "emit(1.5, 2.5)"}}));
    good(&s, "PUT /s/_doc/1?refresh=true", "{}");
    assert_eq!(x_of(&s).1, json!([{"coordinates": [2.5, 1.5], "type": "Point"}]));
    let near = json!({"query": {"geo_distance": {"distance": "1km", "x": [2.5, 1.5]}}}).to_string();
    assert_eq!(good(&s, "POST /s/_search", &near)["hits"]["total"]["value"], json!(1));
    index(
        &s,
        json!({"x": {"type": "keyword", "normalizer": "lowercase", "ignore_above": 3, "script": "emit('ABC'); emit('ABCDE')"}}),
    );
    good(&s, "PUT /s/_doc/1?refresh=true", "{}");
    assert_eq!(x_of(&s), (json!(["abc"]), json!(["ABC", "ABCDE"])));
}

#[test]
fn such_a_field_is_as_any_other() {
    let s = server();
    let types = json!({"n": {"type": "long"},
        "a": {"type": "long", "script": "emit(doc['b'].value + 1)"},
        "b": {"type": "long", "script": {"source": "emit(doc['n'].value * params.k)", "params": {"k": 10}}}});
    index(&s, types);
    for i in 0..40 {
        good(
            &s,
            &format!("PUT /s/_doc/{i}"),
            &json!({"n": i, "t": "fox"}).to_string(),
        );
        if i % 10 == 0 {
            good(&s, "POST /s/_refresh", "");
        }
    }
    good(&s, "POST /s/_update/3?refresh=true", r#"{"doc":{"n":100}}"#);
    let look = |s: &Server| {
        let q = json!({"query": {"range": {"a": {"gte": 381}}}, "sort": [{"a": "desc"}], "docvalue_fields": ["b"],
            "aggs": {"m": {"max": {"field": "b"}}}});
        let r = good(s, "POST /s/_search", &q.to_string());
        let sorts: Vec<&J> = r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| &h["sort"][0])
            .collect();
        assert_eq!(sorts, [&json!(1001), &json!(391), &json!(381)], "{r}");
        assert_eq!(r["aggregations"]["m"]["value"], json!(1000.0));
        let r = good(
            s,
            "POST /_query",
            r#"{"query":"FROM s | WHERE a > 381 | SORT a | KEEP a, b, n"}"#,
        );
        assert_eq!(r["values"], json!([[391, 390, 39], [1001, 1000, 100]]), "{r}");
        assert_eq!(
            good(s, "POST /s/_count", r#"{"query":{"exists":{"field":"a"}}}"#)["count"],
            json!(40)
        );
    };
    look(&s);
    good(&s, "POST /s/_forcemerge?max_num_segments=1", "");
    look(&s);
    let into = r#"{"mappings":{"properties":{"a":{"type":"long","script":"emit(doc['n'].value)"}}}}"#;
    good(&s, "PUT /s2", into);
    good(
        &s,
        "POST /_reindex?refresh=true",
        r#"{"source":{"index":"s"},"dest":{"index":"s2"}}"#,
    );
    let r = good(
        &s,
        "POST /s2/_search",
        r#"{"size":0,"aggs":{"m":{"max":{"field":"a"}}}}"#,
    );
    assert_eq!(r["aggregations"]["m"]["value"], json!(100.0));
}

/// What a script reads need not be seen in the source.
#[test]
fn a_script_reads_what_the_mapping_hides() {
    let s = server();
    let m = r#"{"mappings":{"_source":{"excludes":["n"]},"properties":{"n":{"type":"long"},"x":{"type":"long","script":"emit(doc['n'].value)"}}}}"#;
    good(&s, "PUT /s", m);
    good(&s, "PUT /s/_doc/1?refresh=true", r#"{"n":5}"#);
    assert_eq!(x_of(&s), (json!([5]), json!([5])));
}

#[test]
fn a_script_that_fails_refuses_the_document_or_is_left_out() {
    let s = server();
    let script = "emit(10 / doc['n'].value)";
    index(
        &s,
        json!({"n": {"type": "long"}, "x": {"type": "long", "script": script}}),
    );
    refused(
        &s,
        "PUT /s/_doc/1",
        &json!({"n": 0}),
        "Error executing script on field [x]",
    );
    refused(
        &s,
        "PUT /s/_doc/1",
        &json!({"new": "a"}),
        "Error executing script on field [x]",
    );
    index(
        &s,
        json!({"n": {"type": "long"}, "x": {"type": "long", "script": script, "on_script_error": "continue"}}),
    );
    good(&s, "PUT /s/_doc/1?refresh=true", r#"{"n":0}"#);
    let r = good(&s, "POST /s/_search", "{}");
    assert_eq!(r["hits"]["hits"][0]["_ignored"], json!(["x"]));
    assert_eq!(x_of(&s), (J::Null, J::Null));
    let m = good(&s, "GET /s/_mapping", "")["s"]["mappings"]["properties"]["x"].clone();
    assert_eq!(m["on_script_error"], json!("continue"));
    for (types, why) in [
        (
            json!({"x": {"type": "long", "script": "emit(doc['y'].value)"}, "y": {"type": "long", "script": "emit(doc['x'].value)"}}),
            "Loop in field resolution detected",
        ),
        (
            json!({"x": {"type": "long", "script": "for (int i = 0; i < 200; i++) emit(i)"}}),
            "maximum number of values",
        ),
        (
            json!({"x": {"type": "ip", "script": "emit('zzz')"}}),
            "'zzz' is not an IP string literal.",
        ),
        (
            json!({"x": {"type": "geo_point", "script": "emit(200.0, 2.5)"}}),
            "invalid latitude 200.0",
        ),
        (
            json!({"x": {"type": "long", "script": "emit(doc['none'].value)"}}),
            "No field found for [none] in mapping",
        ),
    ] {
        index(&s, types);
        refused(&s, "PUT /s/_doc/1", &json!({}), why);
        let (_, v) = call(&s, "PUT /s/_doc/1", "{}");
        assert!(!v.to_string().contains("\\u0001"), "{v}");
    }
}

#[test]
fn a_document_brings_no_value_for_such_a_field() {
    let s = server();
    index(
        &s,
        json!({"n": {"type": "long"}, "c": {"type": "long", "copy_to": "x"}, "x": {"type": "long", "script": "emit(1)"}}),
    );
    let why = "Cannot index data directly into a field with a [script] parameter";
    for doc in [
        json!({"x": 5}),
        json!({"n": 1, "x": null}),
        json!({"x": ""}),
        json!({"x": [3]}),
        json!({"c": 5}),
    ] {
        refused(&s, "PUT /s/_doc/1", &doc, why);
    }
    good(&s, "PUT /s/_doc/1?refresh=true", r#"{"x":[]}"#);
    assert_eq!(x_of(&s).0, json!([1]));
}

#[test]
fn a_script_is_looked_at_when_the_field_is_made() {
    let s = server();
    for (field, why) in [
        (json!({"type": "long", "script": "nonsense("}), "compile error"),
        (
            json!({"type": "long", "script": "emit('a')"}),
            "Cannot cast from [java.lang.String] to [long].",
        ),
        (
            json!({"type": "integer", "script": "emit(1)"}),
            "Unknown parameter [script] for mapper [x]",
        ),
        (
            json!({"type": "text", "script": "emit('a')"}),
            "unknown parameter [script] on mapper [x] of type [text]",
        ),
        (
            json!({"type": "long", "script": "emit(1)", "null_value": 1}),
            "Field [null_value] cannot be set in conjunction",
        ),
        (
            json!({"type": "long", "script": "emit(1)", "coerce": true}),
            "Field [coerce] cannot be set in conjunction",
        ),
        (
            json!({"type": "long", "script": "emit(1)", "copy_to": "n"}),
            "Cannot define copy_to parameter",
        ),
        (
            json!({"type": "keyword", "script": "emit('a')", "fields": {"k": {"type": "keyword"}}}),
            "Cannot define multifields on a field with a script",
        ),
        (
            json!({"type": "long", "script": "emit(1)", "index": false, "doc_values": false}),
            "index:false and doc_values:false",
        ),
        (
            json!({"type": "long", "script": "emit(1)", "on_script_error": "maybe"}),
            "Unknown value [maybe]",
        ),
        (
            json!({"type": "long", "on_script_error": "fail"}),
            "requires field [script] to be configured",
        ),
        (
            json!({"type": "long", "script": {"id": "st"}}),
            "stored scripts are not supported on field [x]",
        ),
        (
            json!({"type": "long", "script": 5}),
            "Script value should be a String or a Map",
        ),
        (
            json!({"type": "long", "script": {"params": {}}}),
            "Expected one of [source] or [id] fields",
        ),
        (
            json!({"type": "nested", "properties": {"y": {"type": "long", "script": "emit(1)"}}}),
            "not supported by this server",
        ),
        (
            json!({"type": "text", "fields": {"y": {"type": "keyword", "script": "emit('')"}}}),
            "not supported by this server",
        ),
    ] {
        refused(&s, "PUT /s", &json!({"mappings": {"properties": {"x": field}}}), why);
    }
    index(
        &s,
        json!({"n": {"type": "long"}, "x": {"type": "long", "script": "emit(1)"}}),
    );
    for (props, why) in [
        (
            json!({"x": {"type": "long", "script": "emit(3)"}}),
            "idOrCode='emit(1)', options={}, params={}}] to [Script{",
        ),
        (json!({"x": {"type": "long"}}), "params={}}] to [null]"),
        (
            json!({"n": {"type": "long", "script": "emit(3)"}}),
            "Cannot update parameter [script] from [null] to",
        ),
    ] {
        refused(&s, "PUT /s/_mapping", &json!({"properties": props}), why);
    }
    good(
        &s,
        "PUT /s/_mapping",
        r#"{"properties":{"x":{"type":"long","script":{"source":"emit(1)"}}}}"#,
    );
}

/// The journal and the segments are read again after a start.
#[test]
fn the_values_are_there_after_a_start() {
    let files: rdb_common::sync::Arc<dyn rdb_format::storage::Storage> =
        rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::default());
    let started = || {
        let s = crate::oracle::server_on(files.clone());
        s.journaled.store(true, std::sync::atomic::Ordering::SeqCst);
        s.load_catalog().unwrap();
        s
    };
    let s = started();
    let m =
        r#"{"mappings":{"properties":{"n":{"type":"long"},"x":{"type":"long","script":"emit(doc['n'].value + 1)"}}}}"#;
    good(&s, "PUT /s", m);
    good(&s, "PUT /s/_doc/0", r#"{"n":1}"#);
    good(&s, "POST /s/_flush", "");
    good(&s, "PUT /s/_doc/1", r#"{"n":2}"#);
    s.close_data();
    drop(s);
    let s = started();
    good(&s, "POST /s/_refresh", "");
    let r = good(
        &s,
        "POST /s/_search",
        r#"{"size":0,"aggs":{"s":{"sum":{"field":"x"}}}}"#,
    );
    assert_eq!(r["aggregations"]["s"]["value"], json!(5.0));
    refused(&s, "PUT /s/_doc/2", &json!({}), "Error executing script on field [x]");
}
