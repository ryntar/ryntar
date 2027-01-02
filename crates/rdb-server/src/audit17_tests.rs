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
        (map, "d.equals(t)", "true"),
        (map, "d.comparator() == null", "false"),
        (map, "t.descendingKeySet().first()", "4"),
        (set, "d.first()", "4"),
        (set, "d.headSet(2)", "[4, 3]"),
        (set, "d.lower(3)", "4"),
        (set, "d.descendingIterator().next()", "1"),
    ] {
        assert_eq!(script(&s, &format!("{of} return '' + ({source})")), wanted, "{source}");
    }
    // (a change would have to reach the map it is of)
    for (of, source) in [
        (map, "d.pollFirstEntry()"),
        (map, "d.put(0, 'z')"),
        (map, "t.headMap(2).clear()"),
        (set, "d.add(0)"),
    ] {
        let source = json!({"script": {"source": format!("{of} {source}; return 1")}});
        let (status, r) = call(&s, "POST /_scripts/painless/_execute", &source.to_string());
        assert_eq!(status, 400, "{r}");
        assert!(r.to_string().contains("unsupported_operation_exception"), "{r}");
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

/// What `processors` make of a document.
fn piped(s: &Server, processors: J, source: J) -> J {
    let body = json!({"pipeline": {"processors": processors}, "docs": [{"_source": source}]});
    let mut r = good(s, "POST /_ingest/pipeline/_simulate", &body.to_string());
    let mut one = r["docs"][0].take();
    match one.get("error") {
        Some(e) => json!([e["type"], e["reason"]]),
        None => one["doc"]["_source"].take(),
    }
}

#[test]
fn dates_of_a_pipeline_keep_their_nanoseconds() {
    let s = server();
    let nanos = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSXXX";
    for (from, format, to, wanted) in [
        (
            "2024-01-02T03:04:05.123456789Z",
            "ISO8601",
            nanos,
            "2024-01-02T03:04:05.123456789Z",
        ),
        (
            "2024-01-02T03:04:05.1234567+02:00",
            "ISO8601",
            "strict_date_optional_time_nanos",
            "2024-01-02T01:04:05.1234567Z",
        ),
        (
            "2024-01-02T03:04:05.123456789Z",
            "ISO8601",
            "strict_date_optional_time",
            "2024-01-02T03:04:05.123Z",
        ),
        (
            "2024-01-02 03:04:05.123456789",
            "yyyy-MM-dd HH:mm:ss.SSSSSSSSS",
            "epoch_millis",
            "1704164645123.456789",
        ),
        ("1704164645.123456", "epoch_second", "epoch_second", "1704164645.123456"),
        ("-1.123456", "epoch_second", nanos, "1969-12-31T23:59:58.876544000Z"),
    ] {
        let date = json!([{"date": {"field": "d", "formats": [format], "output_format": to}}]);
        assert_eq!(
            piped(&s, date, json!({ "d": from }))["@timestamp"],
            wanted,
            "{from} {format} {to}"
        );
    }
}

/// A processor of a script may have what every processor has, and what it changed before it failed stays.
#[test]
fn a_script_of_a_pipeline_has_the_options_of_all_processors() {
    let s = server();
    let doc = || json!({"a": [1, 2, 3], "b": 0});
    let script = |source: &str, more: J| {
        let mut one = json!({"source": source, "tag": "t", "description": "d"});
        for (k, v) in more.as_object().unwrap() {
            one[k] = v.clone();
        }
        json!({ "script": one })
    };
    let each = |p: J| json!([{"foreach": {"field": "a", "processor": p}}, {"set": {"field": "c", "copy_from": "b"}}]);
    let fails = "ctx.b += 1; if (ctx.b == 2) { throw new Exception('x') } ctx.n = ctx.b";
    for (processors, wanted) in [
        (
            json!([script("ctx.b = 1", json!({"if": "ctx.b == 0"}))]),
            json!({"a": [1, 2, 3], "b": 1}),
        ),
        (
            json!([script("ctx.b = 1", json!({"if": "ctx.b == 1"}))]),
            json!({"a": [1, 2, 3], "b": 0}),
        ),
        (
            json!([script(
                "ctx.b = 5; throw new Exception('x')",
                json!({"ignore_failure": true})
            )]),
            json!({"a": [1, 2, 3], "b": 5}),
        ),
        (
            each(script("ctx.b += 1", json!({}))),
            json!({"a": [1, 2, 3], "b": 3, "c": 3}),
        ),
        (
            each(script("ctx.b += 1", json!({"if": "ctx.b < 2"}))),
            json!({"a": [1, 2, 3], "b": 2, "c": 2}),
        ),
        // (a condition that may change what it looks at)
        (
            each(script(
                "ctx.b += 1",
                json!({"if": "def l = []; l.add(ctx.b); return l[0] < 2"}),
            )),
            json!({"a": [1, 2, 3], "b": 2, "c": 2}),
        ),
        (
            each(script(fails, json!({"ignore_failure": true}))),
            json!({"a": [1, 2, 3], "b": 3, "n": 3, "c": 3}),
        ),
        (
            each(script(fails, json!({}))),
            json!(["script_exception", "runtime error"]),
        ),
        (
            each(json!({"set": {"field": "b", "value": 7, "if": "ctx.b == 0"}})),
            json!({"a": [1, 2, 3], "b": 7, "c": 7}),
        ),
        (
            each(json!({"set": {"field": "_ingest._value", "value": "x", "if": "ctx.b == 0"}})),
            json!({"a": ["x", "x", "x"], "b": 0, "c": 0}),
        ),
        // (`_ingest` is for templates, not for scripts)
        (
            json!([script("ctx.b = ctx._ingest", json!({}))]),
            json!({"a": [1, 2, 3], "b": null}),
        ),
    ] {
        assert_eq!(piped(&s, processors.clone(), doc()), wanted, "{processors}");
    }
}

/// The document is not made anew for the script of each item.
#[test]
fn a_script_for_each_item_is_not_a_copy_of_the_document_each() {
    let s = server();
    let doc = |n: usize| json!({"a": vec!["some words of an item"; n], "b": 0});
    let sum =
        json!([{"foreach": {"field": "a", "processor": {"script": {"source": "ctx.b += 1", "if": "ctx.b >= 0"}}}}]);
    let began = std::time::Instant::now();
    assert_eq!(piped(&s, sum, doc(3000))["b"], 3000);
    assert!(began.elapsed().as_secs() < 20, "{:?}", began.elapsed());
}

/// What a char filter and a decompounder look for may be long: how long a text takes does not depend on it.
#[test]
fn long_rules_take_no_longer() {
    let long = "a".repeat(100_000);
    let s = server();
    let settings = json!({"settings": {"analysis": {
        "char_filter": {"m": {"type": "mapping", "mappings": [format!("{long} => x"), "ab => y"]}},
        "filter": {"d": {"type": "dictionary_decompounder", "word_list": [long, "aab", "ba"], "max_subword_size": 1_000_000}},
        "analyzer": {
            "m": {"tokenizer": "keyword", "char_filter": ["m"]},
            "d": {"tokenizer": "keyword", "filter": ["d"]}
        }
    }}});
    good(&s, "PUT /a", &settings.to_string());
    let began = std::time::Instant::now();
    let tokens = |analyzer: &str| {
        let body = json!({"analyzer": analyzer, "text": "a".repeat(50_000) + "ba"});
        let r = good(&s, "POST /a/_analyze", &body.to_string());
        let all = r["tokens"].as_array().unwrap().clone();
        let text = |t: &J| t["token"].as_str().unwrap().to_string();
        all.iter().map(text).collect::<Vec<_>>()
    };
    assert_eq!(tokens("m"), ["a".repeat(49_999) + "ya"]);
    assert_eq!(tokens("d")[1..], ["aab"]);
    assert!(began.elapsed().as_secs() < 5, "{:?}", began.elapsed());
}

/// Few rows of a segment with far more keys, and terms the request rules out: the answers are those of the collector that
/// goes row by row.
#[test]
fn few_rows_and_excluded_terms_are_collected_alike() {
    let s = server();
    let made = json!({"mappings": {"properties": {
        "k": {"type": "keyword"}, "n": {"type": "long"}, "d": {"type": "double"}, "t": {"type": "date"},
        "p": {"type": "geo_point"}, "g": {"type": "keyword"},
        "o": {"type": "nested", "properties": {"x": {"type": "long"}, "y": {"type": "date"}}}}}});
    good(&s, "PUT /a", &made.to_string());
    let mut bulk = String::new();
    for i in 0..4000u64 {
        let h = i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 40;
        let mut doc = json!({"n": i * 500, "d": i as f64 * 500.25, "t": 1_700_000_000_000 + i * 500_000,
            "g": format!("g{}", h % 700), "p": [h as f64 % 170.0, (h % 80) as f64],
            "o": [{"x": i * 1000, "y": 1_600_000_000_000 + i * 700_000}]});
        if h % 13 > 0 {
            doc["k"] = json!(format!("k{i}"));
        }
        bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{doc}\n"));
    }
    let r = good(&s, "POST /a/_bulk?refresh=true", &bulk);
    assert_eq!(r["errors"], false);
    good(&s, "POST /a/_forcemerge?max_num_segments=1", "");
    let under = json!({"m": {"avg": {"field": "d"}}, "x": {"max": {"field": "n"}}});
    let deep = json!({"h": {"histogram": {"field": "n", "interval": 7, "min_doc_count": 1},
        "aggs": {"m": {"avg": {"field": "d"}}}}});
    let of = |kind: &str, body: J, subs: &J| json!({kind: body, "aggs": subs});
    let few = json!({"range": {"n": {"gte": 700_000, "lt": 705_000}}});
    let all = json!({"match_all": {}});
    let mut asked = Vec::new();
    for subs in [&json!({}), &under, &deep] {
        for (kind, body) in [
            ("histogram", json!({"field": "n", "interval": 3, "min_doc_count": 1})),
            (
                "histogram",
                json!({"field": "d", "interval": 0.5, "offset": 0.1, "min_doc_count": 1}),
            ),
            (
                "date_histogram",
                json!({"field": "t", "fixed_interval": "1s", "min_doc_count": 1}),
            ),
            (
                "date_histogram",
                json!({"field": "t", "fixed_interval": "7s", "time_zone": "America/New_York", "min_doc_count": 1}),
            ),
            (
                "date_histogram",
                json!({"field": "t", "calendar_interval": "minute", "time_zone": "+05:30", "min_doc_count": 1}),
            ),
            ("terms", json!({"field": "k", "size": 30, "missing": "none"})),
        ] {
            asked.push((few.clone(), of(kind, body, subs)));
        }
        for body in [
            json!({"field": "k", "include": ["k5", "k1403", "nothing"]}),
            json!({"field": "k", "include": "k1.*", "exclude": "k1[0-7].*", "size": 50}),
            json!({"field": "k", "exclude": ["none", "k7"], "missing": "none", "order": {"_key": "desc"}}),
            json!({"field": "k", "include": ["none"], "missing": "none"}),
            json!({"field": "k", "include": {"partition": 3, "num_partitions": 90}, "size": 100}),
            json!({"field": "n", "include": [1500, 701_000], "missing": 1500}),
            json!({"field": "n", "include": {"partition": 3, "num_partitions": 90}, "size": 100}),
            json!({"field": "n", "exclude": [0, 500]}),
        ] {
            asked.push((all.clone(), of("terms", body.clone(), subs)));
            asked.push((few.clone(), of("terms", body, subs)));
        }
    }
    // (columns kept for the buckets of an aggregation collected after the others)
    let late = json!({"s": {"sampler": {"shard_size": 3}, "aggs": {
        "a": {"date_histogram": {"field": "t", "fixed_interval": "1d", "offset": "3h", "min_doc_count": 1}},
        "b": {"histogram": {"field": "n", "interval": 50_000, "missing": 3, "min_doc_count": 1}},
        "c": {"cardinality": {"field": "p"}},
        "d": {"max": {"script": "doc['n'].value + 1"}}}}});
    asked.push((all.clone(), of("terms", json!({"field": "g", "size": 1000}), &late)));
    let objects = json!({"h": {"histogram": {"field": "o.x", "interval": 3, "min_doc_count": 1}},
        "t": {"date_histogram": {"field": "o.y", "fixed_interval": "2s", "time_zone": "Europe/Oslo", "min_doc_count": 1}}});
    asked.push((few.clone(), of("nested", json!({"path": "o"}), &objects)));
    // (the hits below the buckets that stay)
    let top = |order: J| json!({"field": "g", "size": 3, "shard_size": 5, "order": order});
    let hits = json!({"m": {"max": {"field": "n"}},
        "t": {"top_hits": {"size": 2, "sort": [{"n": "desc"}], "_source": ["g"]}}});
    for order in [json!({"_count": "desc"}), json!({"_key": "desc"}), json!({"m": "desc"})] {
        asked.push((all.clone(), of("terms", top(order), &hits)));
    }
    let two = json!({"terms": [{"field": "g"}, {"field": "n"}], "size": 3, "shard_size": 4, "order": {"m": "desc"}});
    asked.push((all.clone(), of("multi_terms", two, &hits)));
    for (query, agg) in asked {
        let body = json!({"size": 0, "query": query, "aggs": {"a": &agg}}).to_string();
        let path = "POST /a/_search?request_cache=false";
        let new = good(&s, path, &body);
        let old = crate::exec::with_legacy(true, || good(&s, path, &body));
        assert_eq!(new["aggregations"], old["aggregations"], "{body}");
        // (the few rows need not have any of the terms)
        let some = query == few && agg.get("terms").is_some();
        assert!(
            some || !new["aggregations"]["a"].to_string().contains("\"buckets\":[]"),
            "{body}"
        );
    }
}

/// A script that fails on a document the aggregation gets is not run on the others, and one that runs into the limit of its
/// statements is not run on all of them in any case.
#[test]
fn a_failing_script_of_an_aggregation_ends_it() {
    let s = server();
    let docs: Vec<J> = (0..1500).map(|i| json!({"n": i})).collect();
    let bulk: String = docs.iter().map(|d| format!("{{\"index\":{{}}}}\n{d}\n")).collect();
    good(
        &s,
        "PUT /a",
        r#"{"mappings":{"properties":{"n":{"type":"long"},"z":{"type":"long"}}}}"#,
    );
    good(&s, "POST /a/_bulk?refresh=true", &bulk);
    let began = std::time::Instant::now();
    let long = "long x = 0; for (int i = 0; i < 2000000; i++) { x += i } return x;";
    let ask = |agg: J| {
        call(
            &s,
            "POST /a/_search?request_cache=false",
            &json!({"size": 0, "aggs": {"a": agg}}).to_string(),
        )
    };
    let max = json!({"max": {"script": long}});
    let (st, r) = ask(max.clone());
    assert_eq!(st, 400, "{r}");
    assert!(r.to_string().contains("maximum number of statements"), "{r}");
    let below = |n: i64| json!({"filter": {"term": {"n": n}}, "aggs": {"m": max}});
    let (st, r) = ask(below(-1));
    assert_eq!((st, &r["aggregations"]["a"]["m"]["value"]), (200, &J::Null), "{r}");
    for n in [3, 1400] {
        let (st, r) = ask(below(n));
        assert_eq!(st, 400, "{r}");
        assert!(r.to_string().contains("statements"), "{r}");
    }
    assert!(began.elapsed().as_secs() < 30, "{:?}", began.elapsed());
    // (only documents without a value fail, and none of them gets there)
    let some = json!({"filter": {"range": {"n": {"gte": 1000}}}, "aggs": {"m": {"sum": {"script":
        "if (doc['n'].value < 1000) { return doc['z'].value } return 1"}}}});
    let (st, r) = ask(some);
    assert_eq!(
        (st, r["aggregations"]["a"]["m"]["value"].as_f64()),
        (200, Some(500.0)),
        "{r}"
    );
}

/// Asks for the same on both ways a search is done and gives the answer they agree on.
fn both(s: &Server, path: &str, body: &J) -> J {
    let body = body.to_string();
    let new = good(s, path, &body);
    let old = crate::exec::with_legacy(true, || good(s, path, &body));
    for part in ["hits", "aggregations"] {
        assert_eq!(new[part], old[part], "{body}");
    }
    new
}

/// The pages of a scroll are those of one long list, also where all rows have one key.
#[test]
fn a_scroll_goes_on_within_one_key() {
    let s = server();
    for (index, shards) in [("a", 1), ("b", 3)] {
        let made = json!({"settings": {"number_of_shards": shards},
            "mappings": {"properties": {"k": {"type": "keyword"}, "n": {"type": "long"}}}});
        good(&s, &format!("PUT /{index}"), &made.to_string());
        for part in 0..2 {
            let mut bulk = String::new();
            for i in 0..1500 {
                let mut doc = json!({"n": i % 2});
                if i % 3 > 0 {
                    doc["k"] = json!(if i % 7 == 0 { "other" } else { "same" });
                }
                bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{part}-{i}\"}}}}\n{doc}\n"));
            }
            let r = good(&s, &format!("POST /{index}/_bulk?refresh=true"), &bulk);
            assert_eq!(r["errors"], false);
        }
        let gone = json!({"query": {"ids": {"values": ["0-10", "0-11", "1-700", "1-1499"]}}});
        good(
            &s,
            &format!("POST /{index}/_delete_by_query?refresh=true"),
            &gone.to_string(),
        );
        for sort in [
            json!([{"k": "asc"}]),
            json!([{"k": "desc"}]),
            json!([{"n": {"order": "desc"}}]),
            json!([{"k": {"order": "asc", "missing": "_first"}}]),
        ] {
            for query in [json!({"match_all": {}}), json!({"term": {"n": 1}})] {
                let pages = || {
                    let first = json!({"size": 170, "sort": sort, "query": query}).to_string();
                    let mut r = good(&s, &format!("POST /{index}/_search?scroll=1m"), &first);
                    let mut all: Vec<(String, J)> = Vec::new();
                    loop {
                        let hits = r["hits"]["hits"].as_array().unwrap();
                        if hits.is_empty() {
                            return all;
                        }
                        let one = |h: &J| (h["_id"].as_str().unwrap().to_string(), h["sort"].clone());
                        all.extend(hits.iter().map(one));
                        let next = json!({"scroll": "1m", "scroll_id": r["_scroll_id"]}).to_string();
                        r = good(&s, "POST /_search/scroll", &next);
                    }
                };
                let new = pages();
                let old = crate::exec::with_legacy(true, pages);
                let wanted = if query.get("term").is_some() { 1498 } else { 2996 };
                let ids: std::collections::HashSet<&String> = new.iter().map(|h| &h.0).collect();
                assert_eq!((new.len(), ids.len()), (wanted, wanted), "{sort} {query}");
                assert!(new == old, "{sort} {query}");
            }
        }
    }
}

/// The script of a runtime field that is sorted by runs on the documents found only.
#[test]
fn a_sort_by_a_runtime_field_sees_the_documents_found() {
    let s = server();
    let docs = [json!({"n": 1, "x": 5}), json!({"n": 2}), json!({"n": 3, "x": 4})];
    filled(&s, "a", json!({"n": {"type": "long"}, "x": {"type": "long"}}), &docs);
    let field = json!({"r": {"type": "long", "script": "emit(doc['x'].value)"}});
    for (sort, wanted) in [
        (json!(["r"]), json!([[4], [5]])),
        (json!(["n", "r"]), json!([[1, 5], [3, 4]])),
        (json!([{"r": "desc"}, "n"]), json!([[5, 1], [4, 3]])),
    ] {
        let body = json!({"runtime_mappings": field, "query": {"exists": {"field": "x"}}, "sort": sort});
        let r = both(&s, "POST /a/_search", &body);
        let keys: Vec<&J> = r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| &h["sort"])
            .collect();
        assert_eq!(json!(keys), wanted);
    }
}

/// A condition that names a field many times takes the values of each mention on their own.
#[test]
fn a_condition_names_a_field_many_times() {
    let s = server();
    let docs = [
        json!({"@timestamp": 1, "event": {"category": "p"}, "a": [1, 2, 3], "b": "x"}),
        json!({"@timestamp": 2, "event": {"category": "p"}, "a": 2, "b": ["y", "z"]}),
        json!({"@timestamp": 3, "event": {"category": "p"}, "b": "z"}),
    ];
    let props = json!({"@timestamp": {"type": "date"}, "event": {"properties": {"category": {"type": "keyword"}}},
        "a": {"type": "long"}, "b": {"type": "keyword"}});
    filled(&s, "a", props, &docs);
    let found = |q: &str| -> Vec<String> {
        let body = json!({"query": format!("any where {q}")}).to_string();
        let r = good(&s, "POST /a/_eql/search", &body);
        let hits = r["hits"]["events"].as_array().unwrap();
        hits.iter().map(|h| h["_id"].as_str().unwrap().to_string()).collect()
    };
    assert_eq!(found("concat(a, \"\") == \"3\" and concat(a, \"\") == \"1\""), ["0"]);
    assert_eq!(found("concat(a, a) == \"22\""), ["0", "1"]);
    assert_eq!(found("concat(a, a) == \"14\""), Vec::<String>::new());
    assert_eq!(found("concat(b, b) == \"yz\""), ["1"]);
    assert_eq!(found("concat(b, b, b) == \"zzz\""), ["1", "2"]);
    let many = vec!["length(concat(a, b)) == 2"; 60].join(" and ");
    assert_eq!(found(&many), ["0", "1"]);
}

/// The clauses of all query strings of a query count together.
#[test]
fn query_strings_share_the_limit_of_clauses() {
    let s = server();
    filled(&s, "a", json!({"n": {"type": "long"}}), &[json!({"n": 1})]);
    let string = |from: usize, n: usize| {
        let text: Vec<String> = (from..from + n).map(|i| format!("n:{i}")).collect();
        json!({"query_string": {"query": text.join(" OR ")}})
    };
    let ask = |body: J| call(&s, "POST /a/_search", &body.to_string());
    for list in ["filter", "should", "must_not"] {
        let (st, r) = ask(json!({"query": {"bool": {list: [string(0, 3000)]}}}));
        assert_eq!(st, 200, "{r}");
        let (st, r) = ask(json!({"query": {"bool": {list: [string(0, 3000), string(1, 3000)]}}}));
        assert_eq!(st, 400, "{list}");
        assert!(r.to_string().contains("too_many_nested_clauses"), "{r}");
    }
    // (each filter is a query)
    let filters = json!({"filters": {"filters": [string(0, 3000), string(1, 3000), string(2, 3000)]}});
    let (st, r) = ask(json!({"size": 0, "aggs": {"f": filters}, "post_filter": string(0, 3000)}));
    assert_eq!(st, 200, "{r}");
}

/// Vectors that are read a segment at a time give the neighbours that vectors read together give.
#[test]
fn vectors_are_searched_a_segment_at_a_time() {
    let s = server();
    for kind in ["flat", "hnsw", "int8_hnsw"] {
        let made = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {
            "n": {"type": "long"},
            "v": {"type": "dense_vector", "dims": 4, "similarity": "l2_norm", "index_options": {"type": kind}}}}});
        let index = kind.replace('_', "");
        good(&s, &format!("PUT /{index}"), &made.to_string());
        for part in 0..4u64 {
            let mut bulk = String::new();
            for i in 0..300u64 {
                let h = (part * 300 + i).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let v: Vec<f64> = (0..4).map(|k| (h >> (k * 12) & 0xfff) as f64 / 4096.0).collect();
                bulk.push_str(&format!("{{\"index\":{{}}}}\n{}\n", json!({"n": i, "v": v})));
            }
            good(&s, &format!("POST /{index}/_bulk?refresh=true"), &bulk);
        }
        for filter in [json!({"match_all": {}}), json!({"range": {"n": {"lt": 90}}})] {
            let body = json!({"size": 20, "_source": ["n"], "knn": {"field": "v",
                "query_vector": [0.5, 0.25, 0.75, 0.1], "k": 20, "num_candidates": 1200, "filter": filter}});
            let path = format!("POST /{index}/_search");
            let together = good(&s, &path, &body.to_string());
            crate::vectors::ONE_BY_ONE.set(true);
            let apart = good(&s, &path, &body.to_string());
            crate::vectors::ONE_BY_ONE.set(false);
            assert_eq!(together["hits"]["hits"].as_array().unwrap().len(), 20);
            assert_eq!(together["hits"], apart["hits"], "{kind} {filter}");
        }
    }
}

/// What is found once for a segment gives each hit what it gets on its own.
#[test]
fn inner_hits_of_many_hits_are_those_of_each() {
    let s = server();
    let object =
        |at: u64| json!({"w": format!("red w{}", at % 5), "k": at * 7 % 11, "in": [{"z": at % 3}, {"z": at % 4}]});
    let docs: Vec<J> = (0..30u64)
        .map(|i| json!({"n": i, "o": (0..i % 4 + 1).map(|j| object(i * 4 + j)).collect::<Vec<_>>()}))
        .collect();
    let props = json!({"n": {"type": "long"}, "o": {"type": "nested", "properties": {"w": {"type": "text"},
        "k": {"type": "long"}, "in": {"type": "nested", "properties": {"z": {"type": "long"}}}}}});
    filled(&s, "a", props, &docs);
    good(&s, "POST /a/_forcemerge?max_num_segments=1", "");
    let named = json!({"bool": {"must": {"match": {"o.w": "red"}},
        "should": [{"term": {"o.w": {"value": "w1", "_name": "one"}}}, {"range": {"o.k": {"gte": 5, "_name": "five"}}}]}});
    let below = json!({"nested": {"path": "o.in", "query": {"range": {"o.in.z": {"gte": 1}}},
        "inner_hits": {"sort": [{"o.in.z": "desc"}]}}});
    let scripted = json!({"script": {"script": "doc['o.k'].value > 2"}});
    for (query, inner) in [
        (named.clone(), json!({"explain": true})),
        (named, json!({"sort": [{"o.k": "desc"}], "size": 2})),
        (
            json!({"match": {"o.w": "red"}}),
            json!({"sort": [{"o.in.z": {"order": "desc", "nested": {"path": "o.in", "filter": {"range": {"o.in.z": {"lt": 3}}}}}}, "o.k"]}),
        ),
        (
            json!({"match": {"o.w": "red"}}),
            json!({"sort": [{"_script": {"type": "number", "script": "doc['o.k'].value % 4"}}, "o.k"]}),
        ),
        (below, json!({})),
        (scripted, json!({"sort": ["o.k"]})),
    ] {
        let body = |q: J| json!({"size": 30, "sort": ["n"], "query": q});
        let nested = json!({"nested": {"path": "o", "query": query, "inner_hits": inner}});
        let all = both(&s, "POST /a/_search", &body(nested.clone()));
        let all = all["hits"]["hits"].as_array().unwrap();
        assert!(all.len() > 10, "{nested}");
        for h in all {
            let one = json!({"bool": {"must": nested, "filter": {"ids": {"values": [h["_id"]]}}}});
            let one = good(&s, "POST /a/_search", &body(one).to_string());
            assert_eq!(one["hits"]["hits"][0]["inner_hits"], h["inner_hits"], "{nested}");
        }
    }
}

/// A `bool` with filters, excluded clauses, a boost or several parts that have to match passes over the rows that are
/// not competitive, and finds what it finds without.
#[test]
fn compound_queries_pass_over_rows_and_find_the_same() {
    let s = server();
    let made = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {
        "t": {"type": "text"}, "k": {"type": "keyword"}, "n": {"type": "long"}}}});
    good(&s, "PUT /a", &made.to_string());
    for part in 0..2u64 {
        let mut bulk = String::new();
        for i in 0..6000u64 {
            let h = (part * 6000 + i).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20;
            let mut text = Vec::new();
            for (word, every) in [("common", 2), ("often", 5), ("seldom", 60), ("rare", 900)] {
                let times = if h % every == 0 { 1 + h / 7 % 4 } else { 0 };
                text.extend((0..times).map(|_| word.to_string()));
            }
            text.extend((0..h % 13).map(|j| format!("f{}", (h >> j) % 50)));
            let doc = json!({"t": text.join(" "), "k": format!("k{}", h % 9), "n": i});
            bulk.push_str(&format!("{{\"index\":{{}}}}\n{doc}\n"));
        }
        good(&s, "POST /a/_bulk?refresh=true", &bulk);
    }
    good(
        &s,
        "POST /a/_delete_by_query?refresh=true",
        r#"{"query":{"range":{"n":{"gte":100,"lt":140}}}}"#,
    );
    let word = |w: &str| json!({"match": {"t": w}});
    let words = [word("common"), word("often"), word("seldom"), word("rare")];
    let few = json!({"term": {"k": "k3"}});
    let wide = json!({"range": {"n": {"gte": 2000}}});
    for q in [
        json!({"must": words[0], "filter": few}),
        json!({"must": words[..2], "filter": [few, wide]}),
        json!({"must": words[..2], "should": words[2..], "must_not": few}),
        json!({"must": words[1], "should": [words[0], {"match_phrase": {"t": "common often"}}], "filter": wide, "boost": 2.7}),
        json!({"must": {"bool": {"must": words[..2], "boost": 0.3}}, "should": words[3], "boost": 1e-3}),
        json!({"should": words, "minimum_should_match": 2}),
        json!({"should": words, "minimum_should_match": 3, "filter": wide, "must_not": few}),
        json!({"should": words[..2], "minimum_should_match": 2, "boost": 3.0}),
        json!({"should": words[1..], "minimum_should_match": 1, "filter": few}),
        json!({"should": words[2], "minimum_should_match": 1, "filter": wide}),
        json!({"should": [{"bool": {"must": words[..2], "filter": wide}}, {"bool": {"should": words, "minimum_should_match": 2}}]}),
        json!({"must": {"dis_max": {"queries": [words[0], {"bool": {"must": words[1], "must_not": few, "boost": 4}}]}}, "filter": wide}),
        json!({"must": {"match": {"t": {"query": "common often seldom", "minimum_should_match": 2}}}, "filter": wide}),
    ] {
        for (size, total) in [
            (1, json!(false)),
            (10, json!(false)),
            (10, json!(50)),
            (400, json!(true)),
        ] {
            let body = json!({"query": {"bool": q}, "size": size, "track_total_hits": total, "_source": false});
            let r = both(&s, "POST /a/_search", &body);
            assert!(!r["hits"]["hits"].as_array().unwrap().is_empty(), "{body}");
        }
    }
}

/// The marks of a pattern in `intervals` and spans are those of each hit alone.
#[test]
fn patterns_are_marked_in_every_hit() {
    let s = server();
    let docs: Vec<J> = (0..40)
        .map(|i| json!({"n": i, "t": format!("a w{i}x b w{}y a w{}x", i % 7, i % 5)}))
        .collect();
    filled(&s, "a", json!({"n": {"type": "long"}, "t": {"type": "text"}}), &docs);
    let like = json!({"wildcard": {"pattern": "w*x"}});
    let first = json!({"match": {"query": "a"}});
    for q in [
        json!({"intervals": {"t": {"all_of": {"ordered": true, "max_gaps": 0, "intervals": [first, like]}}}}),
        json!({"intervals": {"t": {"any_of": {"intervals": [like, {"prefix": {"prefix": "w3"}}]}}}}),
        json!({"span_multi": {"match": {"wildcard": {"t": "w*y"}}}}),
    ] {
        let ask = |q: J| {
            let body = json!({"size": 40, "sort": ["n"], "query": q, "highlight": {"fields": {"t": {}}}});
            good(&s, "POST /a/_search", &body.to_string())["hits"]["hits"].clone()
        };
        let all = ask(q.clone());
        assert_eq!(all.as_array().unwrap().len(), 40);
        for h in all.as_array().unwrap() {
            assert!(h["highlight"]["t"][0].as_str().unwrap().contains("<em>"), "{h}");
            let one = ask(json!({"bool": {"must": q, "filter": {"ids": {"values": [h["_id"]]}}}}));
            assert_eq!(one[0]["highlight"], h["highlight"], "{q}");
        }
    }
}

/// Fields without a value are found with few searches, and values of deleted documents are none.
#[test]
fn fields_without_values_of_a_wide_index() {
    let s = server();
    let mut props = json!({"o": {"type": "nested", "properties": {"x": {"type": "long"}, "y": {"type": "long"}}},
        "v": {"type": "dense_vector", "dims": 2}, "r": {"type": "integer_range"}});
    for i in 0..450 {
        props[format!("f{i}")] = json!({"type": (["long", "keyword", "text", "date"][i % 4])});
    }
    let docs = [
        json!({"f1": "a", "f2": "b", "o": [{"x": 1}]}),
        json!({"f5": "a", "f4": 7, "o": [{"y": 1}], "v": [1, 2]}),
    ];
    filled(&s, "a", props, &docs);
    let names = || -> Vec<String> {
        let r = good(
            &s,
            "GET /a/_field_caps?fields=*&include_empty_fields=false&filters=-metadata,-parent",
            "",
        );
        r["fields"].as_object().unwrap().keys().cloned().collect()
    };
    assert_eq!(names(), ["f1", "f2", "f4", "f5", "o.x", "o.y", "v"]);
    good(&s, "DELETE /a/_doc/1?refresh=true", "");
    assert_eq!(names(), ["f1", "f2", "o.x"]);
}
