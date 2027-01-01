//! What the findings of the sixth audit named (the answers were compared with those of Elasticsearch 9.5.7).
use crate::api::Server;
use crate::oracle::server;
use crate::regress::{call, good};
use serde_json::{json, Value as J};

fn filled(s: &Server, index: &str, properties: J, docs: &[J]) {
    good(
        s,
        &format!("PUT /{index}"),
        &json!({"mappings": {"properties": properties}}).to_string(),
    );
    for (i, d) in docs.iter().enumerate() {
        good(s, &format!("PUT /{index}/_doc/{i}"), &d.to_string());
    }
    good(s, &format!("POST /{index}/_refresh"), "");
}

fn script(s: &Server, source: &str) -> J {
    let r = good(
        s,
        "POST /_scripts/painless/_execute",
        &json!({"script": {"source": source}}).to_string(),
    );
    r["result"].clone()
}

#[test]
fn the_terms_of_addresses_and_versions_are_enumerated() {
    let s = server();
    let docs = [
        json!({"i": ["10.0.0.1", "::1"], "v": "1.2.3"}),
        json!({"i": ["10.0.0.2", "2001:db8::ab:1"], "v": "1.10.0"}),
        json!({"i": "192.168.0.1", "v": "2.0.0-alpha"}),
    ];
    filled(&s, "a", json!({"i": {"type": "ip"}, "v": {"type": "version"}}), &docs);
    let asked = |more: J| {
        let r = good(&s, "POST /a/_terms_enum", &more.to_string());
        (r["terms"].clone(), r["complete"] == true)
    };
    for (more, wanted) in [
        (
            json!({"field": "i"}),
            json!(["::1", "10.0.0.1", "10.0.0.2", "192.168.0.1", "2001:db8::ab:1"]),
        ),
        (json!({"field": "i", "string": "10."}), json!(["10.0.0.1", "10.0.0.2"])),
        (
            json!({"field": "i", "string": "1", "size": 2}),
            json!(["10.0.0.1", "10.0.0.2"]),
        ),
        (json!({"field": "i", "string": "2001:0"}), json!(["2001:db8::ab:1"])),
        (
            json!({"field": "i", "string": "2001:db8:0:"}),
            json!(["2001:db8::ab:1"]),
        ),
        (
            json!({"field": "i", "string": "2001:db8::a"}),
            json!(["2001:db8::ab:1"]),
        ),
        (
            json!({"field": "i", "string": "2001:DB8", "case_insensitive": true}),
            json!([]),
        ),
        (json!({"field": "i", "string": "::ffff:10.0.0.2"}), json!(["10.0.0.2"])),
        (json!({"field": "i", "string": "::ffff:10"}), json!([])),
        (json!({"field": "i", "string": "x"}), json!([])),
        (
            json!({"field": "i", "search_after": "10.0.0.1", "size": 2}),
            json!(["10.0.0.2", "192.168.0.1"]),
        ),
        (
            json!({"field": "i", "search_after": "192.168"}),
            json!(["192.168.0.1", "2001:db8::ab:1"]),
        ),
        (json!({"field": "v"}), json!(["1.2.3", "1.10.0", "2.0.0-alpha"])),
        (json!({"field": "v", "string": "1."}), json!(["1.2.3", "1.10.0"])),
        (json!({"field": "v", "string": "2.0.0-A"}), json!([])),
        (
            json!({"field": "v", "string": "2.0.0-A", "case_insensitive": true}),
            json!(["2.0.0-alpha"]),
        ),
        (
            json!({"field": "v", "search_after": "1.2.3"}),
            json!(["1.10.0", "2.0.0-alpha"]),
        ),
        // (the filter tells of indices, not of documents)
        (
            json!({"field": "v", "index_filter": {"term": {"v": "1.2.3"}}}),
            json!(["1.2.3", "1.10.0", "2.0.0-alpha"]),
        ),
        (json!({"field": "v", "index_filter": {"term": {"v": "7"}}}), json!([])),
    ] {
        assert_eq!(asked(more.clone()), (wanted, true), "{more}");
    }
    let r = good(&s, "POST /a/_terms_enum", r#"{"field": "i", "search_after": "zz"}"#);
    assert_eq!(
        (&r["_shards"]["failed"], &r["complete"]),
        (&json!(1), &json!(false)),
        "{r}"
    );
}

#[test]
fn a_descending_map_goes_down_whatever_is_asked_of_it() {
    let s = server();
    let map = "TreeMap t = new TreeMap(); for (int i = 1; i < 5; i++) t.put(i, 'v' + i); def d = t.descendingMap(); ";
    let set = "TreeSet t = new TreeSet(); for (int i = 1; i < 5; i++) t.add(i); def d = t.descendingSet(); ";
    for (of, source, wanted) in [
        (map, "d.firstKey()", "4"),
        (map, "d", "{4=v4, 3=v3, 2=v2, 1=v1}"),
        (map, "d.headMap(2)", "{4=v4, 3=v3}"),
        (map, "d.tailMap(2)", "{2=v2, 1=v1}"),
        (map, "d.subMap(3, 1)", "{3=v3, 2=v2}"),
        (map, "d.higherKey(2)", "1"),
        (map, "d.ceilingKey(5)", "4"),
        (map, "d.lastEntry()", "1=v1"),
        (map, "d.descendingMap()", "{1=v1, 2=v2, 3=v3, 4=v4}"),
        (map, "d.pollFirstEntry() + ' ' + d", "4=v4 {3=v3, 2=v2, 1=v1}"),
        (map, "d.put(0, 'z') + ' ' + d.lastKey()", "null 0"),
        (map, "d.equals(t)", "true"),
        (map, "d.comparator() == null", "false"),
        (map, "t.descendingKeySet().first()", "4"),
        (set, "d.first()", "4"),
        (set, "d.headSet(2)", "[4, 3]"),
        (set, "d.lower(3)", "4"),
        (set, "d.descendingIterator().next()", "1"),
        (set, "d.add(0) + ' ' + d", "true [4, 3, 2, 1, 0]"),
    ] {
        assert_eq!(script(&s, &format!("{of} return '' + ({source})")), wanted, "{source}");
    }
}

#[test]
fn a_script_reads_how_many_tokens_a_text_has() {
    let s = server();
    let count = |more: J| {
        let mut f = json!({"type": "token_count", "analyzer": "stop"});
        f.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        f
    };
    let fields = json!({
        "t": {"type": "text", "fields": {"n": count(json!({})), "x": count(json!({"enable_position_increments": false}))}},
        "m": count(json!({"null_value": 7})),
    });
    let docs = [json!({"t": "the quick brown fox", "m": ["a b", "c d e", null]})];
    filled(&s, "a", fields, &docs);
    let q = json!({"script_fields": {"x": {"script": "['t.n', 't.x', 'm'].stream().map(f -> doc[f].toString()).collect(Collectors.toList())"}}});
    let (status, r) = call(&s, "POST /a/_search", &q.to_string());
    let of = |f: &str| {
        let r = good(&s, "POST /a/_search", &json!({"docvalue_fields": [f]}).to_string());
        json!(r["hits"]["hits"][0]["fields"][f].to_string().replace(',', ", "))
    };
    let wanted = json!([of("t.n"), of("t.x"), of("m")]);
    assert_eq!((status, &r["hits"]["hits"][0]["fields"]["x"]), (200, &wanted), "{r}");
    assert_ne!(wanted[0], wanted[1]);
}

#[test]
fn a_matrix_of_fields_that_an_index_lacks_is_refused() {
    let s = server();
    let d = || json!({"type": "double"});
    filled(&s, "m1", json!({"x": d()}), &[json!({"x": 1}), json!({"x": 2})]);
    filled(&s, "m2", json!({"y": d()}), &[json!({"y": 30})]);
    filled(&s, "m3", json!({"x": d()}), &[json!({"x": 5}), json!({"x": 6})]);
    filled(&s, "m5", json!({"x": d(), "y": d()}), &[]);
    let of = json!({"matrix_stats": {"fields": ["x", "y"]}});
    let asked = |on: &str, aggs: J| {
        call(
            &s,
            &format!("POST /{on}/_search?size=0"),
            &json!({"aggs": aggs}).to_string(),
        )
    };
    let (status, r) = asked("m1,m2,m3", json!({"s": of}));
    assert!(
        status == 400 && r.to_string().contains("some indices are missing these fields [x, y]"),
        "{status} {r}"
    );
    let (_, r) = asked("m1,m3,m5", json!({"s": of}));
    let x = &r["aggregations"]["s"]["fields"][0];
    assert_eq!((&x["count"], &x["mean"]), (&json!(4), &json!(3.5)), "{r}");
    let each = json!({"i": {"terms": {"field": "_index"}, "aggs": {"s": of}}});
    assert_eq!(asked("m1,m2", each).0, 200);
}
