//! Aggregations whose parameters are read by the type of the field, as Elasticsearch 9.5.7 answered them.
use crate::api::Server;
use crate::medium_tests::{call, good, refused};
use serde_json::{json, Map, Value as J};

fn server() -> Server {
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"n":{"type":"long"},"f":{"type":"double"},"d":{"type":"date"},
        "dd":{"type":"date","format":"dd/MM/yyyy"},"b":{"type":"boolean"},"k":{"type":"keyword"},"ip":{"type":"ip"}}}}"#;
    good(&s, "PUT /a", map);
    for (id, doc) in [
        r#"{"n":1,"f":1.0,"d":"2020-01-01T05:00:00Z","dd":"01/01/2020","b":true,"k":"a","ip":"1.2.3.4"}"#,
        r#"{"n":2,"f":2.5,"d":"2020-01-03T23:30:00Z","dd":"03/01/2020","b":false,"k":"b","ip":"10.0.0.1"}"#,
        r#"{"n":5,"f":1.0,"d":"2020-02-05T00:00:00Z","dd":"05/02/2020","b":true,"k":"a"}"#,
        r#"{"k":"c"}"#,
    ]
    .iter()
    .enumerate()
    {
        good(&s, &format!("PUT /a/_doc/{id}?refresh=true"), doc);
    }
    s
}

fn agg(s: &Server, index: &str, body: J) -> J {
    let body = json!({"size": 0, "aggs": {"r": body}}).to_string();
    good(s, &format!("POST /{index}/_search"), &body)["aggregations"]["r"].clone()
}

/// The buckets as `key: count`.
fn buckets(s: &Server, index: &str, body: J) -> Vec<(J, u64)> {
    let r = agg(s, index, body);
    let of = |b: &J| (b["key"].clone(), b["doc_count"].as_u64().unwrap());
    r["buckets"].as_array().unwrap().iter().map(of).collect()
}

fn no(s: &Server, body: J, what: &str) {
    let body = json!({"size": 0, "aggs": {"r": body}}).to_string();
    refused(s, "POST /a/_search", &body, 400, what);
}

#[test]
fn parameters_are_read_as_what_they_stand_for() {
    let s = server();
    let terms = |more: J| {
        let mut t = json!({"field": "k"});
        t.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        json!({ "terms": t })
    };
    assert_eq!(buckets(&s, "a", terms(json!({"size": "1"}))), [(json!("a"), 2)]);
    no(
        &s,
        terms(json!({"size": 0})),
        "[size] must be greater than 0. Found [0] in [r]",
    );
    no(&s, terms(json!({"size": -1})), "must be greater than 0. Found [-1]");
    no(&s, terms(json!({"sizes": 1})), "[terms] unknown field [sizes]");
    // (a script of the values of the field)
    let twice = terms(json!({"script": "_value + _value"}));
    assert_eq!(buckets(&s, "a", twice)[0], (json!("aa"), 2));
    no(
        &s,
        terms(json!({"order": {"_key": "up"}})),
        "Unknown order direction [up]",
    );
    no(
        &s,
        json!({"sum": {"field": "n", "foo": 1}}),
        "[sum] unknown field [foo]",
    );
    let old = json!({"date_histogram": {"field": "d", "interval": "1d"}});
    no(&s, old, "did you mean [fixed_interval]?");
    no(
        &s,
        json!({"range": {"field": "n", "ranges": []}}),
        "No [ranges] specified for the [r] aggregation",
    );
}

#[test]
fn missing_and_lists_are_values_of_the_field() {
    let s = server();
    let t = |field: &str, key: &str, v: J| json!({"terms": {"field": field, key: v}});
    assert_eq!(
        buckets(&s, "a", t("b", "missing", json!("true"))),
        [(json!(1), 3), (json!(0), 1)]
    );
    let first = buckets(&s, "a", t("n", "missing", json!("1")));
    assert_eq!(first[0], (json!(1), 2));
    no(&s, t("n", "missing", json!("x")), "For input string");
    no(&s, t("b", "missing", json!("x")), "Cannot parse boolean [x]");
    // (a fraction among integers: all of them are doubles then)
    let keys = buckets(&s, "a", t("n", "missing", json!(1.5)));
    assert_eq!(
        keys,
        [(json!(1.0), 1), (json!(1.5), 1), (json!(2.0), 1), (json!(5.0), 1)]
    );
    assert_eq!(buckets(&s, "a", t("f", "include", json!([1.0]))), [(json!(1.0), 2)]);
    assert_eq!(buckets(&s, "a", t("b", "include", json!([true]))), [(json!(1), 2)]);
    assert_eq!(buckets(&s, "a", t("dd", "exclude", json!(["01/01/2020"]))).len(), 2);
    no(&s, t("n", "include", json!("1.*")), "only be applied to string fields");
    let ip = json!({"multi_terms": {"terms": [{"field": "ip", "missing": "1.2.3.4"}, {"field": "_index"}]}});
    assert_eq!(buckets(&s, "a", ip)[0], (json!(["1.2.3.4", "a"]), 3));

    let h = json!({"histogram": {"field": "n", "interval": 2, "missing": "5", "min_doc_count": 1}});
    assert_eq!(buckets(&s, "a", h), [(json!(0.0), 1), (json!(2.0), 1), (json!(4.0), 2)]);
    let r = json!({"range": {"field": "n", "missing": 3, "ranges": [{"from": 3}, {"to": 3}, {"from": 2, "to": 4}]}});
    // (and the ranges come by their bounds)
    assert_eq!(
        buckets(&s, "a", r),
        [(json!("*-3.0"), 2), (json!("2.0-4.0"), 2), (json!("3.0-*"), 2)]
    );
    let r = json!({"date_range": {"field": "dd", "missing": "01/01/2019", "ranges": [{"to": "01/01/2020"}]}});
    assert_eq!(buckets(&s, "a", r)[0].1, 1);
}

#[test]
fn bounds_and_offsets_of_histograms() {
    let s = server();
    let keys = |more: J| -> Vec<(String, u64)> {
        let mut h = json!({"field": "d", "fixed_interval": "1d", "min_doc_count": 0});
        h.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let r = agg(&s, "a", json!({ "date_histogram": h }));
        let of = |b: &J| {
            (
                b["key_as_string"].as_str().unwrap()[..13].to_string(),
                b["doc_count"].as_u64().unwrap(),
            )
        };
        r["buckets"].as_array().unwrap().iter().map(of).collect()
    };
    let all = keys(json!({"offset": "+6h"}));
    assert_eq!((all[0].clone(), all.len()), (("2019-12-31T06".into(), 1), 36));
    assert_eq!(keys(json!({"offset": 21_600_000})), all);
    assert_eq!(
        keys(json!({"offset": "6h", "hard_bounds": {"min": "2020-01-01", "max": "2020-01-05"}})),
        [("2020-01-03T06".to_string(), 1)]
    );
    // a side that is not given extends nothing
    let all = keys(json!({}));
    let more = keys(json!({"extended_bounds": {"min": "2019-12-30"}}));
    assert_eq!((more[0].0.as_str(), more.len()), ("2019-12-30T00", all.len() + 2));
    assert_eq!(
        keys(json!({"field": "none", "extended_bounds": {"min": "2020-01-01"}})),
        []
    );
    assert_eq!(
        keys(json!({"field": "none", "offset": "6h", "extended_bounds": {"min": "2019-12-31", "max": "2020-01-01"}})),
        [("2019-12-31T06".to_string(), 0), ("2020-01-01T06".to_string(), 0)]
    );
    // the bounds are read by the format of the field and in the zone of the aggregation
    let h = json!({"date_histogram": {"field": "dd", "calendar_interval": "day", "time_zone": "+05:00",
        "hard_bounds": {"min": "01/02/2020"}}});
    assert_eq!(agg(&s, "a", h)["buckets"][0]["key_as_string"], "05/02/2020");
    let bad = json!({"date_histogram": {"field": "d", "fixed_interval": "1d", "offset": "x"}});
    no(&s, bad, "unit is missing or unrecognized");
    let page = json!({"composite": {"sources": [{"d": {"date_histogram": {"field": "d", "fixed_interval": "1d", "offset": "6h"}}}],
        "after": {"d": 1_577_772_000_000i64}}});
    assert_eq!(
        agg(&s, "a", page)["buckets"][0]["key"]["d"],
        json!(1_578_031_200_000i64)
    );
}

#[test]
fn a_missing_value_of_a_composite_stands_where_it_is_told() {
    let s = server();
    let page = |order: &str, at: &str| -> Vec<J> {
        let of = json!({"terms": {"field": "n", "missing_bucket": true, "missing_order": at, "order": order}});
        let r = agg(&s, "a", json!({"composite": {"sources": [{"k": of}]}}));
        let of = |b: &J| b["key"]["k"].clone();
        r["buckets"].as_array().unwrap().iter().map(of).collect()
    };
    assert_eq!(page("asc", "last"), [json!(1), json!(2), json!(5), J::Null]);
    assert_eq!(page("desc", "first"), [J::Null, json!(5), json!(2), json!(1)]);
    assert_eq!(page("asc", "default"), [J::Null, json!(1), json!(2), json!(5)]);
    assert_eq!(page("desc", "last"), [json!(5), json!(2), json!(1), J::Null]);
    let twice = json!({"composite": {"sources": [{"k": {"terms": {"field": "n"}}}, {"k": {"terms": {"field": "f"}}}]}});
    no(
        &s,
        twice,
        "Composite source names must be unique, found duplicates: [k]",
    );
}

#[test]
fn indices_with_other_types_come_together() {
    let s = server();
    good(&s, "PUT /o", r#"{"mappings":{"properties":{"n":{"type":"double"}}}}"#);
    good(&s, "PUT /t", r#"{"mappings":{"properties":{"n":{"type":"keyword"}}}}"#);
    for (at, v) in [("o/_doc/1", 1.0), ("o/_doc/2", 1.5), ("t/_doc/1", 1.0)] {
        good(&s, &format!("PUT /{at}?refresh=true"), &json!({ "n": v }).to_string());
    }
    let t = json!({"terms": {"field": "n"}});
    let want = [(json!(1.0), 2), (json!(1.5), 1), (json!(2.0), 1), (json!(5.0), 1)];
    assert_eq!(buckets(&s, "a,o", t.clone()), want);
    assert_eq!(buckets(&s, "o,a", t.clone()), want);
    let m = json!({"multi_terms": {"terms": [{"field": "n"}, {"field": "n"}]}});
    assert_eq!(buckets(&s, "a,o", m.clone())[0], (json!([1.0, 1.0]), 2));
    for (agg, what) in [(t, "the field you gave"), (m, "the field in position1")] {
        let body = json!({"size": 0, "aggs": {"r": agg}}).to_string();
        refused(&s, "POST /o,t/_search", &body, 400, what);
    }
}

#[test]
fn pipelines_run_over_all_lists_of_buckets() {
    let s = server();
    let subs = json!({"m": {"sum": {"field": "n"}},
        "x": {"bucket_script": {"buckets_path": {"m": "m"}, "script": "params.m * params.by"}},
        "s": {"bucket_sort": {"sort": [{"m": "desc"}], "size": 1}}});
    let mut subs = subs;
    subs["x"]["bucket_script"]["script"] = json!({"source": "params.m * params.by", "params": {"by": 2}});
    let q = |k: &str| json!({"term": {"k": k}});
    for (of, key) in [
        (
            json!({"filters": {"filters": {"one": q("a"), "two": q("b")}}}),
            Some("one"),
        ),
        (json!({"filters": {"filters": [q("b"), q("a")]}}), None),
        (
            json!({"adjacency_matrix": {"filters": {"one": q("a"), "two": q("b")}}}),
            None,
        ),
        (
            json!({"range": {"field": "f", "keyed": true, "ranges": [{"key": "one", "to": 2}, {"from": 2}]}}),
            Some("one"),
        ),
        (
            json!({"range": {"field": "f", "ranges": [{"to": 2}, {"from": 2}]}}),
            None,
        ),
        (
            json!({"ip_range": {"field": "ip", "ranges": [{"to": "2.0.0.0"}, {"from": "2.0.0.0"}]}}),
            None,
        ),
    ] {
        let mut of = of;
        of["aggs"] = subs.clone();
        let r = agg(&s, "a", of.clone())["buckets"].clone();
        let b = match key {
            Some(k) => {
                assert_eq!(r.as_object().unwrap().len(), 1, "{of}: {r}");
                assert!(r[k].get("key").is_none());
                r[k].clone()
            }
            None => {
                assert_eq!(r.as_array().unwrap().len(), 1, "{of}: {r}");
                r[0].clone()
            }
        };
        let want = if of.get("ip_range").is_some() { 4.0 } else { 12.0 };
        assert_eq!(b["x"]["value"], want, "{of}: {r}");
    }
    let one = json!({"filter": q("a"), "aggs": subs});
    no(
        &s,
        one,
        "Expected a multi bucket aggregation but got [InternalFilter] for aggregation",
    );
    let sum = json!({"m": {"cumulative_sum": {"buckets_path": "_count"}}});
    let under = json!({"terms": {"field": "k"}, "aggs": sum});
    no(
        &s,
        under,
        "must have a histogram, date_histogram or auto_date_histogram",
    );
    let gaps = json!({"histogram": {"field": "n", "interval": 1, "min_doc_count": 1}, "aggs": sum});
    no(&s, gaps, "must have min_doc_count of 0");
}

#[test]
fn fields_computed_by_the_search_are_sources() {
    let s = server();
    let ask = |agg: J| {
        let script = json!({"source": "emit(doc['n'].size() == 0 ? 0 : doc['n'].value * 2)"});
        let body =
            json!({"size": 0, "runtime_mappings": {"r": {"type": "long", "script": script}}, "aggs": {"r": agg}});
        good(&s, "POST /a/_search", &body.to_string())["aggregations"]["r"].clone()
    };
    let r = ask(json!({"composite": {"sources": [{"k": {"terms": {"field": "r"}}}]}}));
    assert_eq!(r["buckets"].as_array().unwrap().len(), 4, "{r}");
    let r = ask(json!({"multi_terms": {"terms": [{"field": "r"}, {"field": "k"}]}}));
    assert_eq!(r["buckets"][0]["key"], json!([0, "c"]), "{r}");
    let r = ask(json!({"weighted_avg": {"value": {"field": "r"}, "weight": {"field": "n"}}}));
    assert_eq!(r["value"], 7.5);
}

#[test]
fn the_error_of_a_bucket_is_that_of_the_shards_without_it() {
    let s = crate::oracle::server();
    for (index, docs) in [("x", ["a", "a", "a", "b", "b"]), ("y", ["b", "b", "b", "c", "c"])] {
        good(
            &s,
            &format!("PUT /{index}"),
            r#"{"mappings":{"properties":{"k":{"type":"keyword"}}}}"#,
        );
        for (i, k) in docs.iter().enumerate() {
            good(
                &s,
                &format!("PUT /{index}/_doc/{i}?refresh=true"),
                &json!({ "k": k }).to_string(),
            );
        }
    }
    let of = |more: J| {
        let mut t = json!({"field": "k", "size": 2, "shard_size": 2, "show_term_doc_count_error": true});
        t.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let r = agg(&s, "x,y", json!({ "terms": t }));
        let each = |b: &J| b["doc_count_error_upper_bound"].as_i64().unwrap();
        (
            r["doc_count_error_upper_bound"].as_i64().unwrap(),
            r["buckets"].as_array().unwrap().iter().map(each).collect::<Vec<_>>(),
        )
    };
    // (`b` came from both shards, `a` from one: the other may have left out as many as its smallest bucket has)
    assert_eq!(of(json!({})), (4, vec![0, 2]));
    assert_eq!(of(json!({"order": {"_count": "asc"}})), (-1, vec![-1, -1]));
    assert_eq!(of(json!({"order": {"_key": "asc"}})), (0, vec![0, 0]));
}

#[test]
fn long_work_over_buckets_ends_in_time() {
    let s = server();
    // a window over all buckets gives what one bucket over all of them gives
    let n = 200;
    let mut bulk = String::new();
    for i in 0..n {
        bulk += &format!("{{\"index\":{{}}}}\n{{\"n\":{i},\"v\":{}}}\n", (i * 37) % 101);
    }
    good(&s, "POST /w/_bulk?refresh=true", &bulk);
    let p = json!({"percentiles": {"field": "v", "percents": [10, 50, 95]}});
    let all = agg(&s, "w", p.clone());
    for window in [1i64, 2, 7, 64, 199] {
        let of = json!({"histogram": {"field": "n", "interval": 1}, "aggs": {"p": p,
            "m": {"moving_percentiles": {"buckets_path": "p", "window": window, "shift": 1}}}});
        let r = agg(&s, "w", of);
        for at in [0, 5, 63, 150, n - 1] {
            let low = (at as i64 - window + 1).max(0);
            let body = json!({"size": 0, "query": {"range": {"n": {"gte": low, "lte": at}}}, "aggs": {"r": p}});
            let want = good(&s, "POST /w/_search", &body.to_string())["aggregations"]["r"].clone();
            assert_eq!(r["buckets"][at]["m"], want, "{window} {at}");
        }
    }
    assert!(all["values"]["50.0"].is_number());
    // 65,536 buckets with a parameter of a megabyte in the script of each
    let big = "x".repeat(1 << 20);
    let body = json!({"size": 0, "aggs": {"h": {
        "histogram": {"field": "n", "interval": 1, "extended_bounds": {"min": 0, "max": 60_000}},
        "aggs": {"s": {"bucket_script": {"buckets_path": {"c": "_count"},
            "script": {"source": "params.c + 1", "params": {"big": big}}}}}}}});
    let t = std::time::Instant::now();
    let (status, _) = call(&s, "POST /w/_search", &body.to_string());
    assert_eq!(status, 200);
    assert!(t.elapsed().as_secs() < 60, "{:?}", t.elapsed());
}

/// The columns of scripts have some rows of a segment at a time (in the tests few of them): the answers are those of the
/// columns of the index.
#[test]
fn scripts_over_rows_in_pieces() {
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"n":{"type":"integer"},"i":{"type":"integer"},"k":{"type":"keyword"},"f":{"type":"double"},"d":{"type":"date"},"is":{"type":"integer"},"ks":{"type":"keyword"},"ip":{"type":"ip"}}}}"#;
    good(&s, "PUT /p", map);
    let mut bulk = String::new();
    for n in 0..700u32 {
        let r = n.wrapping_mul(2654435761) >> 7;
        let mut doc = json!({"n": n, "i": r % 50, "is": [r % 7, r % 11], "ks": [format!("k{}", r % 5), format!("k{}", r % 3)],
            "ip": format!("10.0.{}.{}", r % 3, r % 200)});
        if n % 5 > 0 {
            doc["k"] = format!("w{}", r % 40).into();
            doc["d"] = json!(1_577_836_800_000u64 + (r % 5000) as u64 * 3_600_000);
        }
        // (none for whole pieces)
        if n / 100 != 3 {
            doc["f"] = json!((r % 1000) as f64 / 4.0);
        }
        bulk += &format!("{{\"index\":{{\"_id\":\"{n}\"}}}}\n{doc}\n");
    }
    good(&s, "POST /p/_bulk?refresh=true", &bulk);
    good(&s, "POST /p/_forcemerge?max_num_segments=1", "");
    let v = |f: &str| json!({"field": f});
    // (a script that gives the values of the field)
    let of = |f: &str| match f {
        "is" | "ks" => format!("doc['{f}']"),
        _ => format!("if (doc['{f}'].size() == 0) {{ return null }} return doc['{f}'].value"),
    };
    let sums =
        json!({"a": {"sum": v("i")}, "b": {"avg": v("f")}, "c": {"cardinality": v("k")}, "e": {"stats": v("is")}});
    let with = |mut a: J, subs: &J| {
        a["aggs"] = subs.clone();
        a
    };
    let cases = [
        json!({"stats": v("f")}),
        json!({"extended_stats": v("i")}),
        json!({"sum": v("is")}),
        json!({"min": {"field": "f", "missing": -3}}),
        json!({"percentiles": {"field": "i", "percents": [1, 50, 99]}}),
        json!({"cardinality": v("k")}),
        json!({"cardinality": v("i")}),
        json!({"cardinality": v("ks")}),
        json!({"missing": v("k")}),
        json!({"value_count": v("ks")}),
        json!({"terms": {"field": "k", "size": 100}}),
        json!({"terms": {"field": "k", "size": 7, "missing": "none"}}),
        json!({"terms": {"field": "k", "size": 100, "min_doc_count": 0}}),
        with(json!({"terms": {"field": "i", "size": 100}}), &sums),
        with(json!({"terms": {"field": "ks", "size": 100}}), &sums),
        with(json!({"terms": {"field": "k", "size": 100}}), &sums),
        with(json!({"histogram": {"field": "f", "interval": 20}}), &sums),
        with(
            json!({"histogram": {"field": "f", "interval": 20, "missing": 5}}),
            &sums,
        ),
        json!({"histogram": {"field": "is", "interval": 2}}),
        with(
            json!({"range": {"field": "f", "ranges": [{"to": 50}, {"from": 50, "to": 100}, {"from": 90}]}}),
            &sums,
        ),
        json!({"range": {"field": "is", "ranges": [{"to": 3}, {"from": 2}]}}),
        with(
            json!({"filters": {"filters": {"x": {"range": {"i": {"lt": 20}}}, "y": {"exists": v("k")}}}}),
            &sums,
        ),
        with(json!({"filter": {"range": {"i": {"gte": 45}}}}), &sums),
        with(
            json!({"composite": {"size": 1000, "sources": [{"i": {"terms": v("i")}}, {"k": {"terms": {"field": "k", "missing_bucket": true}}}]}}),
            &sums,
        ),
        with(json!({"global": {}}), &sums),
    ];
    fn scripted(a: &J, of: &dyn Fn(&str) -> String) -> J {
        match a {
            J::Object(o) => J::Object(
                o.iter()
                    .map(|(k, v)| match (k.as_str(), v) {
                        ("field", J::String(f)) => ("script".to_string(), json!(of(f))),
                        ("exists", v) => (k.clone(), v.clone()),
                        _ => (k.clone(), scripted(v, of)),
                    })
                    .collect(),
            ),
            J::Array(l) => l.iter().map(|x| scripted(x, of)).collect(),
            x => x.clone(),
        }
    }
    // (the values of a script are not typed: numbers of doubles, keys of texts)
    fn plain(a: &J) -> J {
        match a {
            J::Object(o) => o
                .iter()
                .map(|(k, v)| (k.clone(), if k == "key" { json!(plain_key(v)) } else { plain(v) }))
                .collect(),
            J::Array(l) => l.iter().map(plain).collect(),
            J::Number(n) => json!(n.as_f64()),
            x => x.clone(),
        }
    }
    fn plain_key(v: &J) -> J {
        match v {
            J::String(s) => s.parse::<f64>().map_or(v.clone(), |x| json!(x)),
            v => plain(v),
        }
    }
    for query in [
        json!({"match_all": {}}),
        json!({"range": {"i": {"lt": 9}}}),
        json!({"ids": {"values": ["130", "131", "400", "699"]}}),
        json!({"bool": {"must_not": {"exists": {"field": "f"}}}}),
    ] {
        for a in &cases {
            let ask = |a: &J| {
                let body = json!({"size": 0, "query": query, "aggs": {"r": a}});
                plain(&good(&s, "POST /p/_search", &body.to_string())["aggregations"]["r"])
            };
            let mut by_script = scripted(a, &of);
            // (the keys of a composite are texts unless it is told what they are)
            if let Some(t) = by_script.pointer_mut("/composite/sources/0/i/terms") {
                t["value_type"] = json!("long");
            }
            let (mut want, mut is) = (ask(a), ask(&by_script));
            // (of buckets with one count the order is that of their keys, as numbers or as texts)
            for r in [&mut want, &mut is] {
                if let (true, Some(b)) = (
                    a.get("terms").is_some_and(|t| t["size"] == 100),
                    r["buckets"].as_array_mut(),
                ) {
                    b.sort_by_key(|b| b["key"].to_string());
                }
            }
            assert_eq!(is, want, "{query} {a}");
        }
    }
    // a script that fails for one row far in the segment
    let body =
        json!({"size": 0, "aggs": {"r": {"sum": {"script": "doc['i'].value / (doc['n'].value == 650 ? 0 : 1)"}}}});
    let (status, r) = call(&s, "POST /p/_search", &body.to_string());
    assert_eq!(status, 400, "{r}");
    assert!(r.to_string().contains("/ by zero"), "{r}");
    let body = json!({"size": 0, "aggs": {"f": {"filter": {"bool": {"must_not": {"ids": {"values": ["650"]}}}}, "aggs": body["aggs"]}}});
    good(&s, "POST /p/_search", &body.to_string());
}

/// The tests that turn plans off or count them.
static PLANS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// What a `scripted_metric` most often does for a row, to add a value to a set or a list of its state, has a short way.
#[test]
fn adding_to_a_state_is_planned() {
    let _alone = PLANS.lock().unwrap_or_else(|e| e.into_inner());
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /a",
        r#"{"mappings":{"properties":{"l":{"type":"long"},"k":{"type":"keyword"}}}}"#,
    );
    for i in 0..60 {
        let doc = match i % 7 {
            0 => json!({"k": format!("t{}", i % 5)}),
            1 => json!({"l": [i % 11, 3]}),
            _ => json!({"l": i % 11, "k": format!("t{}", i % 5)}),
        };
        good(&s, "POST /a/_doc", &doc.to_string());
    }
    good(&s, "POST /a/_refresh", "");
    let ask = |state: &str, map: &str| {
        let of = json!({"init_script": format!("state.x = {state}"), "map_script": map,
            "combine_script": "return state.x", "reduce_script": "def r = []; for (x in states) { r.addAll(x) } return r"});
        let q = json!({"size": 0, "query": {"exists": {"field": "k"}}, "aggs": {"m": {"scripted_metric": of},
            "t": {"terms": {"field": "k"}, "aggs": {"m": {"scripted_metric": of}}}}});
        let (_, mut r) = call(&s, "POST /a/_search", &q.to_string());
        r["took"] = J::Null;
        r
    };
    for state in [
        "new HashSet()",
        "new TreeSet()",
        "[]",
        "new LinkedHashSet()",
        "[:]",
        "null",
        "'t'",
    ] {
        for value in [
            "doc['k'].value",
            "doc['l'].value",
            "doc['l'].size() == 0 ? null : doc['l'].value",
            "doc['l'].size()",
            "doc['l'].size() == 0 ? 0L : doc['l'].value * 2",
        ] {
            for map in [
                format!("state.x.add({value})"),
                format!("state['x'].add({value})"),
                format!("state.y.add({value})"),
            ] {
                let _ = crate::scriptdoc::was_planned(&map);
                let is = ask(state, &map);
                let planned = crate::scriptdoc::was_planned(&map);
                // (the same with a statement no plan has)
                let want = ask(state, &format!("for (int i = 0; i < 1; i++) {{ {map} }}"));
                if is["error"].is_null() && want["error"].is_null() {
                    assert_eq!(is, want, "{state} {map}");
                    assert!(planned, "{state} {map}");
                }
                assert_eq!(is["error"]["type"], want["error"]["type"], "{state} {map}");
            }
        }
    }
}

/// A script that groups, which adds a value to what its state has for a key, has a short way for the keys that are there.
#[test]
fn grouping_in_a_state_is_planned() {
    let _alone = PLANS.lock().unwrap_or_else(|e| e.into_inner());
    use std::sync::atomic::Ordering::Relaxed;
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"l":{"type":"long"},"f":{"type":"double"},"k":{"type":"keyword"},"d":{"type":"date"}}}}"#;
    good(&s, "PUT /g", map);
    for i in 0..80 {
        let mut doc = json!({"l": i % 4 - 1, "f": (i % 3) as f64 - 0.5, "k": format!("é{}", i % 5), "d": i % 2});
        if i % 40 == 39 {
            doc = json!({"k": "", "f": -0.0, "d": 1});
        }
        good(&s, "POST /g/_doc", &doc.to_string());
    }
    good(&s, "POST /g/_refresh", "");
    let ask = |state: &str, map: &str, all: bool| {
        let of = json!({"init_script": format!("state.x = {state}"), "map_script": map, "params": {"p": "q"},
            "combine_script": "return state.x",
            "reduce_script": "def r = []; for (x in states) { for (e in x.entrySet()) { r.add([e.getKey(), e.getValue()]) } } return r"});
        let query = match all {
            true => json!({"match_all": {}}),
            false => json!({"exists": {"field": "l"}}),
        };
        let q = json!({"size": 0, "query": query, "aggs": {"m": {"scripted_metric": of},
            "t": {"terms": {"field": "k"}, "aggs": {"m": {"scripted_metric": of}}}}});
        let (_, mut r) = call(&s, "POST /g/_search", &q.to_string());
        r["took"] = J::Null;
        r
    };
    let keys = [
        "String k = String.valueOf(doc['l'].value);",
        "String k = doc['k'].value;",
        "def k = doc['l'].value;",
        "long k = doc['l'].value * 2;",
        "String k = doc['l'].value + ' ' + doc['k'].value;",
        "def n = doc['k'].value; String k = params.p + n + 1;",
        "def k = doc['l'].size() == 0 ? null : doc['l'].value;",
        "def k = doc['f'].value;",
        "String k = '' + doc['f'].value;",
        "String k = String.valueOf(doc['d'].value);",
        "String k = String.valueOf(doc['l'].value > 0);",
    ];
    let ways = [
        "Set s = state.x.get(k); if (s == null) { s = new HashSet(); state.x.put(k, s); } s.add(V)",
        "def s = state.x[k]; if (s == null) { s = []; state.x[k] = s; } s.add(V)",
        "Map m = state.x; List s = m.get(k); if (s == null) { s = new ArrayList(); m.put(k, s); } s.add(V)",
        "HashSet s = state.x.get(k); if (s == null) { s = new HashSet(); state.x.put(k, s); } s.add(V)",
        "if (!state.x.containsKey(k)) { state.x.put(k, new TreeSet()); } state.x.get(k).add(V)",
        "if (state.x.containsKey(k) == false) { state.x[k] = new HashSet() } state.x[k].add(V)",
        "state.x.computeIfAbsent(k, x -> new HashSet()).add(V)",
        // (some that are not the same though they look like it)
        "Set s = state.x.get(k); if (s == null) { s = new HashSet(); state.x.put(k, s); } else { s = new HashSet() } s.add(V)",
        "def s = state.x.get(k); def z = 1 / doc['l'].value; if (s == null) { s = []; state.x.put(k, s); } s.add(V)",
        "TreeSet s = state.x.get(k); if (s == null) { state.x.put(k, new HashSet()); return } s.add(V)",
        "if (!state.x.containsKey(k)) { state.x.put(k, 5) } state.x.get(k).add(V)",
        "if (!state.x.containsKey(k)) { state.x.put(k, []) } state.x.get('é1').add(V)",
        "state.x.computeIfAbsent(k, () -> new HashSet()).add(V)",
    ];
    let (mut wrong, mut short) = (Vec::new(), 0);
    for state in [
        "new HashMap()",
        "new TreeMap()",
        "['é1': [], '1': new HashSet()]",
        "Collections.emptyMap()",
    ] {
        for (i, key) in keys.iter().enumerate() {
            for (j, way) in ways.iter().enumerate() {
                let value = ["doc['l'].value", "doc['k'].value", "doc['l'].size()"][(i + j) % 3];
                let one = format!("{key} {}", way.replace('V', value));
                for all in [false, true] {
                    let _ = crate::scriptdoc::was_planned(&one);
                    let is = ask(state, &one, all);
                    let planned = crate::scriptdoc::was_planned(&one);
                    crate::scriptdoc::NO_PLANS.store(true, Relaxed);
                    let want = ask(state, &one, all);
                    crate::scriptdoc::NO_PLANS.store(false, Relaxed);
                    short += planned as usize;
                    if is != want {
                        wrong.push(format!("{state} {one}\n  plan {is}\n  run  {want}"));
                    }
                    // (every way but the last ones, for the keys a plan can make: not of a sum of two values of no known type)
                    if !all && state == "new HashMap()" && j < 7 && j != 5 && ![5, 8, 9].contains(&i) {
                        assert!(planned, "{one}");
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} differ:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(5)].join("\n")
    );
    assert!(short > 200, "{short}");
}

/// The short way a script takes ([`crate::painless::plan`]) gives what the interpreter gives: values, types and errors.
#[test]
fn plans_give_what_the_interpreter_gives() {
    let _alone = PLANS.lock().unwrap_or_else(|e| e.into_inner());
    use std::sync::atomic::Ordering::Relaxed;
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"n":{"type":"long"},"l":{"type":"long"},"i":{"type":"integer"},"f":{"type":"double"},"h":{"type":"float"},"d":{"type":"date"},"b":{"type":"boolean"},"k":{"type":"keyword"},"u":{"type":"unsigned_long"},"ip":{"type":"ip"},"v":{"type":"version"}}}}"#;
    good(&s, "PUT /q", map);
    let docs = [
        r#"{"l":9223372036854775807,"i":7,"f":0.5,"h":0.1,"d":"2020-02-29T23:59:59.999Z","b":true,"k":"Apple \u00a0","u":9223372036854775807,"ip":"::1","v":"1.2.3"}"#,
        r#"{"l":-9223372036854775808,"i":-7,"f":-0.0,"h":3.5,"d":"1969-12-31T23:59:59.999Z","b":false,"k":"","u":5,"ip":"1.2.3.4","v":"1.10"}"#,
        r#"{"l":0,"i":0,"f":1e300,"h":-2,"d":0,"b":true,"k":"\ud83d\ude00 b \u001c"}"#,
        r#"{"l":[3,1,2],"i":[5,5],"f":[2.5,1.5],"d":["2024-12-31T00:00:00Z","2001-01-01T10:20:30Z"],"b":[true,false],"k":["b","a"]}"#,
        r#"{"i":1}"#,
        r#"{"l":4611686018427387904,"f":3,"k":"null"}"#,
        r#"{}"#,
    ];
    for (id, doc) in docs.iter().enumerate() {
        let doc = doc.replacen('{', &format!("{{\"n\":{id}{}", if *doc == "{}" { "" } else { "," }), 1);
        good(&s, &format!("PUT /q/_doc/{id}"), &doc);
    }
    good(&s, "POST /q/_forcemerge?max_num_segments=1", "");
    good(&s, "POST /q/_refresh", "");
    let mut scripts: Vec<String> = Vec::new();
    let mut add = |s: &str| scripts.push(s.to_string());
    let values = [
        "doc['l'].value",
        "doc['i'].value",
        "doc.f.value",
        "doc['h'].value",
        "doc['b'].value",
        "doc['k'].value",
        "doc['d'].value",
        "doc[params.f].value",
        "params.n",
        "params.x",
        "params.none",
        "params['t']",
        "1",
        "2L",
        "2.5",
        "0",
        "null",
        "'a'",
        "true",
        "doc['u'].value",
        "doc['ip'].value",
        "doc['v'].value",
    ];
    for a in values {
        add(a);
        for op in ["+", "-", "*", "/", "%", "==", "!=", "<", ">=", "==="] {
            for b in values {
                add(&format!("return {a} {op} {b}"));
            }
        }
        for t in ["int", "long", "double", "boolean", "String", "float", "short"] {
            add(&format!("{t} x = {a}; return x"));
            add(&format!("return ({t}) {a}"));
        }
        for x in [
            format!("-{a}"),
            format!("!{a}"),
            format!("{a} ?: 5"),
            format!("{a} ? 1 : 2.0"),
            format!("{a} && {a}"),
            format!("{a} || true"),
            format!("Math.log({a})"),
            format!("Math.max({a}, 3)"),
            format!("Math.abs({a})"),
            format!("Math.round({a})"),
            format!("{a}.length()"),
            format!("{a}.getYear()"),
            format!("{a}.hour"),
            format!("{a}.toInstant().toEpochMilli()"),
            format!("{a}.monthValue"),
            format!("{a}.dayOfMonth"),
            format!("{a}.second"),
            format!("{a}.getMinute()"),
            format!("{a} == null"),
            format!("null != {a}"),
        ] {
            add(&x);
        }
        for f in ["isNull", "isNotNull", "not", "nullSafeFilter", "neg", "abs", "length"] {
            add(&format!("InternalSqlScriptUtils.{f}({a})"));
        }
        for f in [
            "add", "sub", "mul", "div", "mod", "eq", "neq", "lt", "gte", "and", "or", "nulleq",
        ] {
            for b in [
                "1",
                "doc['i'].value",
                "2.5",
                "null",
                "InternalQlScriptUtils.docValue(doc, 'l')",
                "true",
            ] {
                add(&format!("InternalSqlScriptUtils.{f}({a}, {b})"));
            }
        }
        for p in [
            "MINUTE_OF_HOUR",
            "HOUR_OF_DAY",
            "SECOND_OF_MINUTE",
            "MINUTE_OF_DAY",
            "YEAR",
            "DAY_OF_YEAR",
            "ISO_DAY_OF_WEEK",
            "ISO_WEEK_OF_YEAR",
            "MONTH_OF_YEAR",
            "DAY_OF_MONTH",
            "NOPE",
        ] {
            add(&format!("InternalSqlScriptUtils.dateTimeExtract({a}, 'Z', '{p}')"));
        }
        add(&format!(
            "InternalSqlScriptUtils.dateTimeExtract({a}, 'Europe/Paris', 'HOUR_OF_DAY')"
        ));
        for u in ["second", "minute", "hour", "Day", "week", "year", "x"] {
            add(&format!("InternalSqlScriptUtils.dateTrunc('{u}', {a}, 'Z')"));
        }
    }
    for f in ["l", "i", "f", "b", "k", "d", "u", "ip", "zz"] {
        for x in [
            format!("doc['{f}'].size()"),
            format!("doc['{f}'].length"),
            format!("doc['{f}'].empty"),
            format!("doc['{f}'].isEmpty() ? 0 : 1"),
            format!("doc.containsKey('{f}')"),
            format!("if (doc['{f}'].size() == 0) {{ return -1 }} return doc['{f}'].value"),
            format!("InternalQlScriptUtils.docValue(doc, '{f}')"),
            "InternalSqlScriptUtils.length(InternalQlScriptUtils.docValue(doc, params.t))".to_string(),
            format!("InternalSqlScriptUtils.dateTimeExtract(InternalQlScriptUtils.docValue(doc, '{f}'), 'Z', 'YEAR')"),
            format!("InternalSqlScriptUtils.add(InternalQlScriptUtils.docValue(doc, '{f}'), 1)"),
            format!("field('{f}').get(3)"),
            format!("field('{f}').get(null)"),
            format!("def x = doc['{f}']; return x.value"),
        ] {
            add(&x);
        }
    }
    for x in [
        "def x = doc['i'].value; def y = x * 2; if (y > 5) { return y } else if (y < 0) { return 0 } return x",
        "def x = doc['l'].value; return 1",
        "def x = 1 / (doc['i'].value - 7); return 2",
        "int x = 5; if (doc['i'].value > 3) { x = 6 } return x",
        "int x = 5; x += 2; return x",
        "def x = doc['i'].value; if (x > 0) { def y = 3; return x + y } def y = 4; return x - y",
        "if (doc['i'].value > 3) { return 1 }",
        "for (int i = 0; i < 3; i++) { return i } return 9",
        "def a = params.n; params = [:]; return params.n",
        "def f = x -> x + doc['i'].value; return f(3)",
        "long x = 2147483647 + 1; return x",
        "2147483647 + doc['i'].value",
        "doc['i'].value > 0 && doc['l'].value > 0 || doc['f'].value < 1",
        "Math.PI * doc['i'].value",
        "Math.pow(doc['i'].value, 2) + Math.sqrt(2)",
        "doc['i'].value + ''",
        "'' + doc['f'].value",
        "return",
        "true ? doc['i'].value : doc['zz'].value",
    ] {
        add(x);
    }
    let ask = |one: &str| {
        // (a row at a time, or one that fails hides the others)
        let mut out = Vec::new();
        for id in 0..docs.len() {
            let script = json!({"source": one, "params": {"n": 3, "x": 1.5, "t": "k", "f": "i"}});
            let body = json!({"query": {"term": {"n": id}}, "script_fields": {"x": {"script": script}},
                "aggs": {"t": {"terms": {"script": script, "size": 5}}}});
            let (_, mut r) = call(&s, "POST /q/_search", &body.to_string());
            r["took"] = J::Null;
            out.push(r.to_string());
        }
        out
    };
    let (mut planned, mut wrong) = (0, Vec::new());
    for one in &scripts {
        let _ = crate::scriptdoc::was_planned(one);
        let is = ask(one);
        planned += crate::scriptdoc::was_planned(one) as usize;
        crate::scriptdoc::NO_PLANS.store(true, Relaxed);
        let want = ask(one);
        crate::scriptdoc::NO_PLANS.store(false, Relaxed);
        if is != want {
            let k = (0..is.len()).find(|k| is[*k] != want[*k]).unwrap_or(0);
            wrong.push(format!("{one} [{k}]\n  plan {}\n  run  {}", is[k], want[k]));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
    assert!(planned > scripts.len() / 4, "{planned} of {}", scripts.len());
}

/// The requests of `testdata/es_recorded_agg_scripts.jsonl` (body, status, answer) get the recorded answers of
/// Elasticsearch 9.5.7. Of an error: what a shard said, without its script and positions.
#[test]
fn scripts_answer_as_elasticsearch_did() {
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"i":{"type":"integer"},"l":{"type":"long"},"f":{"type":"double"},"d":{"type":"date"},"dd":{"type":"date","format":"dd/MM/yyyy"},"b":{"type":"boolean"},"k":{"type":"keyword"},"ks":{"type":"keyword"},"is":{"type":"integer"},"ip":{"type":"ip"},"t":{"type":"text"},"g":{"type":"geo_point"},"v":{"type":"version"},"u":{"type":"unsigned_long"},"r":{"type":"integer_range"}}}}"#;
    good(&s, "PUT /aggscr-t", map);
    let docs = [
        r##"{"i": 1, "l": 10, "f": 1.5, "d": "2020-01-01T05:06:07.089Z", "dd": "01/01/2020", "b": true, "k": "Apple", "ks": ["x", "y"], "is": [3, 1, 3], "ip": "1.2.3.4", "t": "one two", "g": {"lat": 10, "lon": 20}}"##,
        r##"{"i": 2, "l": 20, "f": 2.5, "d": "2020-01-03T23:30:00Z", "dd": "03/01/2020", "b": false, "k": "banana", "ks": ["y"], "is": [2], "ip": "10.0.0.1", "t": "two", "g": {"lat": 11, "lon": 21}}"##,
        r##"{"i": 3, "l": 30, "f": -1.0, "d": "2020-02-05T00:00:00Z", "dd": "05/02/2020", "b": true, "k": "Cherry", "ks": ["z", "x"], "is": [5, 4], "ip": "::1", "t": "three"}"##,
        r##"{"i": 4, "l": 40, "f": 100.25, "d": "2021-02-05T12:00:00Z", "b": true, "k": "Apple", "is": [1]}"##,
        r##"{"i": 5, "l": -7, "k": "éclair"}"##,
        r##"{"k": "none"}"##,
    ];
    for (id, doc) in docs.iter().enumerate() {
        good(&s, &format!("PUT /aggscr-t/_doc/{id}"), doc);
    }
    good(&s, "POST /aggscr-t/_refresh", "");
    good(&s, "POST /aggscr-t/_forcemerge?max_num_segments=1", "");
    let mut wrong = Vec::new();
    for line in include_str!("testdata/es_recorded_agg_scripts.jsonl").lines() {
        let case: J = crate::jsonin::from_str(line).unwrap();
        let (status, r) = call(&s, "POST /aggscr-t/_search", case[0].as_str().unwrap());
        let r = match status {
            200 => r["aggregations"].clone(),
            _ => said(&r["error"]),
        };
        // (the chance of a `t_test` comes out of two series, and its last digit out of the order of their steps)
        let p = |r: &J| r.pointer("/r/value").and_then(|v| v.as_f64());
        let near = match (p(&r), p(&case[2])) {
            (Some(a), Some(b)) if case[0].as_str().unwrap().contains("t_test") => (a - b).abs() <= b.abs() * 1e-14,
            _ => r == case[2],
        };
        if json!(status) != case[1] || !near {
            wrong.push(format!("{}\n  ES {} {}\n  is {status} {r}", case[0], case[1], case[2]));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

/// The scripts of `testdata/es_recorded_painless.jsonl` (source, status, answer) through `_scripts/painless/_execute`,
/// and the requests of `testdata/es_recorded_script_requests.jsonl` (request, body, answer; `null`: known to differ, only
/// run, for what comes after it) say what Elasticsearch 9.5.7 said, with the places of errors.
#[test]
fn painless_answers_as_elasticsearch_did() {
    let s = crate::oracle::server();
    let mut wrong = Vec::new();
    let params =
        r#"{"n": 3, "s": "str", "d": 1.5, "l": [1, 2, 3], "m": {"a": 1, "b": "x"}, "b": true, "big": 5000000000}"#;
    let params: J = crate::jsonin::from_str(params).unwrap();
    for line in include_str!("testdata/es_recorded_painless.jsonl").lines() {
        let case: J = crate::jsonin::from_str(line).unwrap();
        let body = json!({"script": {"source": case[0], "params": params}});
        let (status, r) = call(&s, "POST /_scripts/painless/_execute", &body.to_string());
        let r = match status {
            200 => r,
            _ => json!({"error": answered(&r["error"])}),
        };
        if json!(status) != case[1] || !alike(&r, &case[2]) {
            wrong.push(format!("{}\n  ES {} {}\n  is {status} {r}", case[0], case[1], case[2]));
        }
    }
    let map = r#"{"settings": {"number_of_shards": 1, "number_of_replicas": 0}, "mappings": {"properties": {"n": {"type": "long"}, "i": {"type": "integer"}, "f": {"type": "float"}, "x": {"type": "double"}, "b": {"type": "boolean"}, "k": {"type": "keyword"}, "ks": {"type": "keyword"}, "is": {"type": "integer"}, "d": {"type": "date"}, "g": {"type": "geo_point"}, "r": {"type": "integer_range"}, "dr": {"type": "date_range"}, "v": {"type": "dense_vector", "dims": 3, "index": false}, "ip": {"type": "ip"}, "ver": {"type": "version"}, "t": {"type": "text"}, "msm": {"type": "long"}}}}"#;
    good(&s, "PUT /ctx", map);
    let docs = [
        r#"{"n": 1, "i": 3, "f": 1.5, "x": 0.1, "b": true, "k": "a", "ks": ["red", "blue"], "is": [3, 1, 2], "d": "2020-01-02T03:04:05Z", "g": {"lat": 10, "lon": 20}, "r": {"gte": 1, "lte": 5}, "dr": {"gte": "2020-01-01", "lte": "2020-01-31"}, "v": [1, 2, 3], "ip": "1.2.3.4", "ver": "1.10.0", "t": "quick brown fox", "msm": 2, "o": {"p": [1, 2]}}"#,
        r#"{"n": 20, "i": 7, "f": 2.25, "x": 2.5, "b": false, "k": "bb", "ks": ["green"], "is": [9], "d": "2021-06-15T12:00:00Z", "g": {"lat": -5, "lon": 100}, "r": {"gte": 10, "lt": 20}, "v": [-1, 0.5, 2], "ip": "10.0.0.1", "ver": "1.9.0", "t": "lazy dog quick", "msm": 1}"#,
        r#"{"n": 300, "i": -2, "f": -0.5, "x": 10000000000.0, "b": true, "k": "ccc", "ks": ["blue", "green", "red"], "is": [5, 5], "d": "1969-12-31T23:59:59.999Z", "ver": "1.10.0-beta", "t": "brown bear", "msm": 3, "v": [0, 0, 1]}"#,
        r#"{"n": 4, "k": "d", "t": "quick quick quick"}"#,
    ];
    for (id, doc) in docs.iter().enumerate() {
        good(&s, &format!("PUT /ctx/_doc/{}", id + 1), doc);
    }
    good(&s, "POST /ctx/_refresh", "");
    good(&s, "POST /ctx/_forcemerge?max_num_segments=1", "");
    for line in include_str!("testdata/es_recorded_script_requests.jsonl").lines() {
        let case: J = crate::jsonin::from_str(line).unwrap();
        let (status, r) = call(&s, case[0].as_str().unwrap(), case[1].as_str().unwrap());
        let r = match (status >= 400, r["error"].is_object()) {
            (true, true) => match r.pointer("/error/failed_shards/0/reason") {
                Some(why) => json!({"status": status, "SHARD": answered(why)}),
                None => json!({"status": status, "E": answered(&r["error"])}),
            },
            _ => json!({"status": status, "R": answered(&r)}),
        };
        // (what only prepares has to be done, and what is known to differ is no failure of the server)
        let prepares = !case[0].as_str().unwrap().contains("/_") && !case[0].as_str().unwrap().starts_with("DELETE");
        let fails = case[2].is_null() && (status >= 500 || prepares && status >= 300);
        if fails || !case[2].is_null() && !alike(&r, &case[2]) {
            wrong.push(format!("{} {}\n  ES {}\n  is {r}", case[0], case[1], case[2]));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

/// What of the allowed methods is not there ends with an error that names it, and docs/compatibility.md names it too.
#[test]
fn methods_that_are_not_there_are_named() {
    let s = crate::oracle::server();
    let docs = include_str!("../../../docs/compatibility.md");
    let begin = docs.find("## Painless").unwrap();
    let docs = &docs[begin..begin + docs[begin + 5..].find("\n## ").unwrap()];
    let m = "Matcher m = /a/.matcher('a');";
    let f = "DecimalFormat f = new DecimalFormat('0.0');";
    let d = "SimpleDateFormat f = new SimpleDateFormat('yyyy');";
    for (script, class, method) in [
        (format!("{m} return m.hitEnd()"), "Matcher", "hitEnd"),
        (format!("{m} return m.requireEnd()"), "Matcher", "requireEnd"),
        (format!("{m} return m.usePattern(/b/)"), "Matcher", "usePattern"),
        (
            format!("{m} return m.useAnchoringBounds(true)"),
            "Matcher",
            "useAnchoringBounds",
        ),
        (
            format!("{m} return m.useTransparentBounds(true)"),
            "Matcher",
            "useTransparentBounds",
        ),
        (
            format!("{f} f.applyPattern('0'); return 1"),
            "DecimalFormat",
            "applyPattern",
        ),
        (
            format!("{f} return f.getMultiplier()"),
            "DecimalFormat",
            "getMultiplier",
        ),
        (
            format!("{f} f.setMaximumFractionDigits(1); return 1"),
            "NumberFormat",
            "setMaximumFractionDigits",
        ),
        (
            "return NumberFormat.getCurrencyInstance().format(1)".into(),
            "NumberFormat",
            "getCurrencyInstance",
        ),
        (
            format!("{d} f.applyPattern('MM'); return 1"),
            "SimpleDateFormat",
            "applyPattern",
        ),
        (format!("{d} f.setLenient(false); return 1"), "DateFormat", "setLenient"),
        (
            format!("{d} f.setTimeZone(null); return 1"),
            "DateFormat",
            "setTimeZone",
        ),
        ("return TimeZone.getTimeZone('UTC')".into(), "TimeZone", "getTimeZone"),
        (
            "return Base64.getMimeEncoder(4, new byte[1])".into(),
            "Base64",
            "getMimeEncoder",
        ),
        ("return Calendar.getInstance()".into(), "Calendar", "getInstance"),
        ("return Collator.getInstance()".into(), "Collator", "getInstance"),
        (
            "return Normalizer.normalize('a', Normalizer.Form.NFC)".into(),
            "Normalizer",
            "normalize",
        ),
        (
            "return BreakIterator.getWordInstance()".into(),
            "BreakIterator",
            "getWordInstance",
        ),
        ("return Currency.getInstance('EUR')".into(), "Currency", "getInstance"),
    ] {
        let body = json!({"script": {"source": script}});
        let (status, r) = call(&s, "POST /_scripts/painless/_execute", &body.to_string());
        let said = r.to_string();
        assert!(
            status == 400 && said.contains("not supported by this server"),
            "{script}: {status} {said}"
        );
        assert!(said.contains(&format!("{method}] in a script")), "{script}: {said}");
        assert!(docs.contains(class), "docs/compatibility.md: {class}");
    }
}

/// A `missing` that is no address is refused, whether a document asks for it or not.
#[test]
fn a_missing_address_is_looked_at_before_the_documents() {
    let s = crate::oracle::server();
    let m = r#"{"mappings":{"properties":{"a":{"type":"ip"},"k":{"type":"keyword"}}}}"#;
    good(&s, "PUT /mi", m);
    good(&s, "PUT /mi/_doc/1?refresh=true", r#"{"k":"x"}"#);
    for kind in ["value_count", "cardinality"] {
        for id in ["1", "none"] {
            let of = |m: J| {
                let a = json!({kind: {"field": "a", "missing": m}});
                let all = json!({"k": {"terms": {"field": "k"}, "aggs": {"a": a}}});
                json!({"size": 0, "query": {"ids": {"values": [id]}}, "aggs": all}).to_string()
            };
            let (status, r) = call(&s, "POST /mi/_search", &of(json!(0.0)));
            assert!(
                status == 400 && r.to_string().contains("'0.0' is not an IP string literal."),
                "{kind} {id}: {status} {r}"
            );
            good(&s, "POST /mi/_search", &of(json!("::1")));
        }
    }
}

/// What would go on for ever, or take all memory or stack, ends with an error soon, and the server goes on.
#[test]
fn scripts_without_an_end_are_ended() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /e",
        r#"{"mappings":{"properties":{"n":{"type":"long"},"k":{"type":"keyword"}}}}"#,
    );
    good(
        &s,
        "PUT /e/_doc/1?refresh=true",
        &format!(r#"{{"n":1,"k":"{}"}}"#, "a".repeat(5000)),
    );
    let scripts = [
        "int i = 0; while (i < 10) { i += 0 } return i",
        "for (;;) { doc['n'].value; if (params.x == 1) { return 1 } }",
        "int f(int x) { return f(x + 1) } return f(0)",
        "int f(int x) { try { return f(x + 1) } catch (Exception e) { return f(x) } } return f(0)",
        "int i = 0; while (true) { try { while (true) { i++; if (i < 0) { break } } } catch (Exception e) { i = 0 } if (i == -7) { return i } }",
        "def l = []; for (int i = 0; i < 1000000000; i++) { l.add('abc' + i) } return l.size()",
        "String x = 'ab'; for (int i = 0; i < 60; i++) { x += x } return x.length()",
        "def b = new StringBuilder('ab'); for (int i = 0; i < 60; i++) { b.append(b.toString()) } return b.length()",
        "return new int[2000000000].length",
        "return new long[100000][100000].length",
        "def l = []; l.add(l); return l.hashCode()",
        "def l = []; l.add(l); return l.toString()",
        "def m = [:]; for (int i = 0; i < 100000; i++) { m = ['a': m] } return m.toString()",
        "return doc['k'].value + 'b' ==~ /(a+)+/",
        "return doc['k'].value + 'b' ==~ /(a|aa)*c/",
        "return doc['k'].value + 'b' =~ /(a*)*(a*)*(a*)*x\\1/",
        "return /(.*)(.*)(.*)(.*)(.*)(.*)y/.matcher(doc['k'].value).find()",
        "return doc['k'].value.replaceAll(/a/, m -> m.group() * 1000)",
        "return IntStream.range(0, 2000000000).map(x -> x * 2).sum()",
        "return IntStream.iterate(0, x -> x + 1).filter(x -> x < 0).findFirst()",
        "return Stream.generate(() -> 1).count()",
        "return String.format('%2000000000d', new def[] {1})",
        "return new BigDecimal('1e2000000000').toPlainString()",
        "return new BigInteger('9').pow(2000000000)",
        "def x = new BigDecimal('1.1'); for (int i = 0; i < 100; i++) { x = x.multiply(x) } return x",
    ];
    for one in scripts {
        for body in [
            json!({"query": {"script": {"script": {"source": format!("{one} == null"), "params": {"x": 2}}}}}),
            json!({"script_fields": {"f": {"script": {"source": one, "params": {"x": 2}}}}}),
            // (these may go on as long as the request)
            json!({"size": 0, "timeout": "1s", "aggs": {"s": {"scripted_metric": {"map_script": {"source": one.replace("return ", "state.x = "), "params": {"x": 2}},
                "combine_script": "return 1", "reduce_script": "return 1"}}}}),
        ] {
            let at = std::time::Instant::now();
            let (status, r) = call(&s, "POST /e/_search", &body.to_string());
            let took = at.elapsed();
            assert!(took.as_secs() < 30, "{one}: {took:?}");
            let cut = r["timed_out"] == true || r["_shards"]["failed"] == 1;
            assert!(
                status != 200 || cut || one.contains("==~") || one.contains("=~") || one.contains("matcher"),
                "{body}: {r}"
            );
            assert!(status == 200 || r["error"]["type"].is_string(), "{body}: {status} {r}");
        }
    }
    good(
        &s,
        "POST /e/_search",
        r#"{"query":{"script":{"script":"doc['n'].value == 1"}}}"#,
    );
}

/// The same answer, where `1` and `1.0` are the same number; two whole numbers are the same to the last digit.
fn alike(a: &J, b: &J) -> bool {
    match (a, b) {
        (J::Number(x), J::Number(y)) => x == y || (x.is_f64() || y.is_f64()) && x.as_f64() == y.as_f64(),
        (J::Array(x), J::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(a, b)| alike(a, b)),
        (J::Object(x), J::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, a)| y.get(k).is_some_and(|b| alike(a, b)))
        }
        _ => a == b,
    }
}

/// An answer without what is another every time, and without the frames of Java in a `script_stack`.
fn answered(x: &J) -> J {
    const LEFT: &[&str] = &[
        "took",
        "_shards",
        "timed_out",
        "node",
        "root_cause",
        "_seq_no",
        "_primary_term",
        "index_uuid",
        "timestamp",
        "throttled_millis",
        "requests_per_second",
        "throttled_until_millis",
        "grouped",
    ];
    match x {
        J::Object(o) => {
            let mut out: Map<String, J> = Map::new();
            for (k, v) in o.iter().filter(|(k, _)| !LEFT.contains(&k.as_str())) {
                let v = match (k.as_str(), v) {
                    ("script_stack", J::Array(l)) => {
                        let java = |s: &J| {
                            s.as_str()
                                .is_some_and(|s| s.starts_with("org.") || s.starts_with("java."))
                        };
                        l.iter().filter(|s| !java(s)).cloned().collect()
                    }
                    _ => answered(v),
                };
                out.insert(k.clone(), v);
            }
            if let Some(J::Array(f)) = x.pointer("/_shards/failures") {
                out.insert("SHF".into(), f.iter().map(|f| answered(&f["reason"])).collect());
            }
            J::Object(out)
        }
        J::Array(l) => l.iter().map(answered).collect(),
        x => x.clone(),
    }
}

/// An error as the recorded answers have it.
fn said(e: &J) -> J {
    fn slim(x: &J) -> J {
        let left = |k: &str| {
            let out = [
                "script_stack",
                "root_cause",
                "position",
                "node",
                "stack_trace",
                "lang",
                "script",
            ];
            !out.contains(&k)
        };
        match x {
            J::Object(o) => o
                .iter()
                .filter(|(k, _)| left(k))
                .map(|(k, v)| (k.clone(), slim(v)))
                .collect(),
            x => x.clone(),
        }
    }
    match e.pointer("/failed_shards/0/reason") {
        Some(why) => json!({ "SHARD": slim(why) }),
        None => slim(e),
    }
}

/// Scripts that are only arithmetic are computed for many rows at once in `f64`: what they give is what they give a row
/// at a time, also around the numbers an `f64`, an `int` and a `long` end at.
#[test]
fn columns_give_what_rows_give() {
    use std::sync::atomic::Ordering::Relaxed;
    let _alone = PLANS.lock().unwrap_or_else(|e| e.into_inner());
    let s = crate::oracle::server();
    let map = r#"{"mappings":{"properties":{"n":{"type":"long"},"l":{"type":"long"},"m":{"type":"long"},"i":{"type":"integer"},"d":{"type":"double"},"t":{"type":"date"},
        "s":{"type":"short"},"b":{"type":"byte"},"f":{"type":"float"},"h":{"type":"half_float"}}}}"#;
    good(&s, "PUT /cr", map);
    let edges: Vec<i64> = [0, 31, 32, 52, 53, 54, 62, 63]
        .iter()
        .flat_map(|b| (-2i128..=2).flat_map(move |x| [(1i128 << b) + x, -(1i128 << b) + x]))
        .filter_map(|x| i64::try_from(x).ok())
        .collect();
    // (a generator of its own: the same scripts each time)
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut any = move |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed >> 11) as usize % n
    };
    const DOCS: usize = 150;
    for id in 0..DOCS {
        let (l, m) = (edges[id % edges.len()], edges[any(edges.len())]);
        let i = edges[any(edges.len())] as i32;
        let d = [0.5, -1.5, 9007199254740993.0, 1e300, 3.0, -0.0][any(6)];
        let mut doc = json!({"n": id, "l": l, "m": m, "i": i, "d": d, "t": any(1 << 40)});
        doc["s"] = json!([32767, -32768, 0, 300][any(4)]);
        doc["b"] = json!([127, -128, 0, 5][any(4)]);
        doc["f"] = json!([0.1, 16777217.0, -0.0, 3e38][any(4)]);
        doc["h"] = json!([0.1, 65504.0, -1.5][any(3)]);
        // (some have none of one)
        if let (Some(d), 0) = (doc.as_object_mut(), any(4)) {
            d.remove(["i", "s", "b", "f", "h", "d", "l"][any(7)]);
        }
        good(&s, &format!("PUT /cr/_doc/{id}"), &doc.to_string());
    }
    good(&s, "POST /cr/_refresh", "");
    good(&s, "POST /cr/_forcemerge?max_num_segments=1", "");
    let mut one = |depth: usize| {
        let mut out: Vec<String> = Vec::new();
        for _ in 0..1 + depth {
            out.push(match any(15) {
                0..=2 => "doc['l'].value".into(),
                3 | 4 => "doc['m'].value".into(),
                5 => "doc['i'].value".into(),
                6 => "doc['d'].value".into(),
                7 => "doc['t'].value.toInstant().toEpochMilli()".into(),
                8 => ["params.p", "params.q", "params.r"][any(3)].into(),
                9 => format!("{}L", edges[any(edges.len())].max(i64::MIN + 1)),
                10 => [
                    "1",
                    "2",
                    "10",
                    "-3",
                    "2147483647",
                    "7L",
                    "-2147483648",
                    "5l",
                    "0x7fffffff",
                    "010",
                    "-2147483648L",
                ][any(11)]
                .into(),
                11 => [
                    "0.5",
                    "3.0",
                    "1e18",
                    "-2.25",
                    "0.1f",
                    "1D",
                    "2f",
                    "1e3f",
                    ".5",
                    "0.1d",
                    "16777217F",
                    "1e400",
                ][any(12)]
                .into(),
                _ => {
                    let f = ["i", "s", "b", "l", "f", "h", "d"][any(7)];
                    let or = [
                        "0",
                        "0L",
                        "1.5",
                        "0.1f",
                        "2147483647",
                        "(byte) 3",
                        "(short) 3",
                        "'a'",
                        "true",
                        "null",
                    ];
                    // (mostly of a type it takes)
                    let or = match any(4) {
                        0 => or[any(or.len())],
                        _ => ["0", "7", "-1"][any(3)],
                    };
                    match any(4) {
                        0 => format!("doc['{f}'].value"),
                        _ => format!("field('{f}').get({or})"),
                    }
                }
            });
        }
        while out.len() > 1 {
            let (a, b) = (out.remove(any(out.len())), out.remove(any(out.len())));
            out.push(match any(14) {
                0..=8 => format!("({a} {} {b})", ["+", "-", "*", "/", "%"][any(5)]),
                9 => format!("Math.pow({a}, {b})"),
                10 => format!("Math.max({a}, {b})"),
                11 => format!("(Math.round({a}) - {b})"),
                12 => format!("(-{a} % ({b}))"),
                _ => format!("((long) ({a}) / {b})"),
            });
        }
        out.remove(0)
    };
    let scripts: Vec<String> = [
        "doc['l'].value % 10",
        "1000000000000000003L % doc['l'].value",
        "9007199254740993L - doc['l'].value",
        "doc['l'].value / 2",
        "Math.pow(doc['l'].value, 2)",
        "Math.pow(doc['l'].value, 0.5)",
        "params.p % 10",
        "field('i').get(0) + 1",
        "field('s').get(0) * 70000",
        "field('b').get(0) * 20000000",
        "field('l').get(0) + 1",
        "field('f').get(0.0)",
        "field('f').get(0) * 2",
        "field('h').get(0.0) + 1",
        "field('i').get(0L)",
        "field('b').get(1000)",
        "doc['d'].value * 0.1f",
        "(-2147483648 * params.q) * params.q",
        "-2147483648 - doc['l'].value",
        "010 * doc['d'].value",
    ]
    .map(String::from)
    .into_iter()
    .chain((0..900).map(|k| one(1 + k % 3)))
    .collect();
    let ask = |script: &str| {
        let by = json!({"type": "number", "script": {"source": script, "params": {"p": 9007199254740993i64, "q": 3, "r": 1.5}}});
        // (rows of which the script has an answer: the first that has none hides the others)
        let mut out = Vec::new();
        for from in (0..DOCS).step_by(10) {
            let body = json!({"size": 10, "_source": false, "sort": [{"_script": by}, "n"],
                "query": {"range": {"n": {"gte": from, "lt": from + 10}}}});
            let (status, r) = call(&s, "POST /cr/_search", &body.to_string());
            out.push(match status {
                200 => r["hits"]["hits"].to_string(),
                _ => r["error"]["root_cause"].to_string(),
            });
        }
        out
    };
    let mut wrong = Vec::new();
    for script in &scripts {
        let is = ask(script);
        crate::scriptdoc::NO_PLANS.store(true, Relaxed);
        let want = ask(script);
        crate::scriptdoc::NO_PLANS.store(false, Relaxed);
        if let Some(k) = (0..is.len()).find(|k| is[*k] != want[*k]) {
            wrong.push(format!("{script}\n  columns {}\n  rows    {}", is[k], want[k]));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

/// Runtime fields that read each other: each is computed once, and the sixth of a chain is refused (as Elasticsearch
/// 9.5.7 does, whose words these are).
#[test]
fn runtime_fields_of_runtime_fields() {
    let s = crate::oracle::server();
    good(&s, "PUT /rc", r#"{"mappings":{"properties":{"v":{"type":"long"}}}}"#);
    for id in 0..300 {
        good(&s, &format!("PUT /rc/_doc/{id}"), &json!({ "v": id }).to_string());
    }
    good(&s, "POST /rc/_refresh", "");
    let chain = |n: usize, script: &dyn Fn(usize) -> String| {
        let all = (0..n).map(|i| {
            let src = if i == 0 {
                "emit(doc['v'].value)".into()
            } else {
                script(i)
            };
            (format!("r{i}"), json!({"type": "long", "script": src}))
        });
        J::Object(all.collect())
    };
    let last = |i: usize| format!("emit(doc['r{}'].value + 1)", i - 1);
    let sorted = |fields: J, by: &str| {
        let body = json!({"runtime_mappings": fields, "size": 1, "sort": [{by: "desc"}]});
        call(&s, "POST /rc/_search", &body.to_string())
    };
    let (status, r) = sorted(chain(5, &last), "r4");
    assert_eq!((status, &r["hits"]["hits"][0]["sort"]), (200, &json!([303])), "{r}");
    let why = "Field requires resolving too many dependent fields: r5 -> r4 -> r3 -> r2 -> r1 -> r0";
    let failed = |body: J| {
        let (status, r) = call(&s, "POST /rc/_search", &body.to_string());
        assert_eq!(status, 400, "{r}");
        let e = &r["error"]["root_cause"][0];
        assert_eq!(
            (&e["type"], &e["reason"]),
            (&json!("script_exception"), &json!("runtime error")),
            "{r}"
        );
        assert_eq!(e["script"], json!("emit(doc['r0'].value + 1)"), "{r}");
        r["error"].to_string()
    };
    let six = chain(6, &last);
    for body in [
        json!({"runtime_mappings": six, "sort": ["r5"]}),
        json!({"runtime_mappings": six, "query": {"term": {"r5": 5}}}),
        json!({"runtime_mappings": six, "fields": ["r5"]}),
        json!({"runtime_mappings": six, "aggs": {"s": {"sum": {"field": "r5"}}}}),
        json!({"runtime_mappings": six, "script_fields": {"s": {"script": "doc['r5'].value"}}}),
        // (the one before it is there already)
        json!({"runtime_mappings": six, "aggs": {"a": {"sum": {"field": "r4"}}, "s": {"sum": {"field": "r5"}}}}),
    ] {
        assert!(failed(body.clone()).contains(why), "{body}");
    }
    // many mentions of many fields, which were `30^4` columns of 300 rows
    let mut all = serde_json::Map::new();
    for level in 0..5 {
        for k in 0..30 {
            let src = match level {
                0 => format!("emit(doc['v'].value + {k})"),
                _ => {
                    let each: Vec<String> = (0..30).map(|j| format!("doc['f{}_{j}'].value", level - 1)).collect();
                    format!("emit(({}) % 1000003)", each.join(" + "))
                }
            };
            all.insert(format!("f{level}_{k}"), json!({"type": "long", "script": src}));
        }
    }
    let t = std::time::Instant::now();
    let (status, r) = sorted(J::Object(all), "f4_0");
    assert_eq!(status, 200, "{r}");
    assert!(t.elapsed().as_secs() < 60, "{:?}", t.elapsed());
}

/// `-0.0` is below `0.0` wherever a smallest and a largest value are told (`Math.min`, `Math.max`): in any order of the
/// documents, in one segment and in many, over a column, in buckets and by a script, on every processor.
#[test]
fn the_smallest_and_largest_of_two_zeros() {
    let s = crate::oracle::server();
    let metrics = |v: J| {
        json!({"min": {"min": v}, "max": {"max": v}, "stats": {"stats": v}, "ext": {"extended_stats": v},
            "box": {"boxplot": v}})
    };
    let by = |m: J| {
        let mut all = m.clone();
        all["t"] = json!({"terms": {"field": "k"}, "aggs": m.clone()});
        all["h"] = json!({"histogram": {"field": "n", "interval": 1000}, "aggs": m.clone()});
        all["f"] = json!({"filter": {"range": {"n": {"gte": 0}}}, "aggs": m});
        all["one"] = json!({"terms": {"field": "n"}, "aggs": {"m": {"min": {"field": "d"}}}});
        all["over"] = json!({"stats_bucket": {"buckets_path": "one>m"}});
        all
    };
    let mut wrong = Vec::new();
    let orders = [
        "0.0 -0.0",
        "-0.0 0.0",
        "0.0 0.0 -0.0",
        "-0.0 -0.0 0.0",
        "0.0 -0.0 0.0 0.0 0.0 0.0 0.0",
    ];
    for (i, order) in orders.iter().enumerate() {
        for apart in [false, true] {
            let index = format!("z{i}{apart}");
            let map = r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"d":{"type":"double"},"n":{"type":"long"},"k":{"type":"keyword"}}}}"#;
            good(&s, &format!("PUT /{index}"), map);
            for (n, x) in order.split(' ').enumerate() {
                let path = format!("PUT /{index}/_doc/{n}?refresh={apart}");
                good(&s, &path, &format!(r#"{{"d":{x},"n":{n},"k":"a"}}"#));
            }
            good(&s, &format!("POST /{index}/_refresh"), "");
            for v in [
                json!({"field": "d"}),
                json!({"script": "doc['d'].value"}),
                json!({"field": "d", "missing": 0.0}),
            ] {
                let body = json!({"size": 0, "aggs": by(metrics(v))}).to_string();
                let r = good(&s, &format!("POST /{index}/_search"), &body)["aggregations"].clone();
                let mut see = |at: String, m: &J| {
                    let is = [
                        &m["min"]["value"],
                        &m["max"]["value"],
                        &m["stats"]["min"],
                        &m["stats"]["max"],
                        &m["ext"]["min"],
                        &m["ext"]["max"],
                        &m["box"]["min"],
                        &m["box"]["max"],
                    ];
                    let is: Vec<String> = is.iter().map(|x| x.to_string()).collect();
                    if is != ["-0.0", "0.0"].repeat(4) {
                        wrong.push(format!("{order} {apart} {at}: {is:?} {body}"));
                    }
                };
                see("all".into(), &r);
                see("terms".into(), &r["t"]["buckets"][0]);
                see("histogram".into(), &r["h"]["buckets"][0]);
                see("filter".into(), &r["f"]);
                let over = (r["over"]["min"].to_string(), r["over"]["max"].to_string());
                if over != ("-0.0".into(), "0.0".into()) {
                    wrong.push(format!("{order} {apart} over buckets: {over:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

/// Zeros with a sign in doc values, `_source`, parameters and results of scripts, as Elasticsearch 9.5.7 has them:
/// `-0` is the whole 0, `-0.0` is a double below `0.0`. (`testdata/es_recorded_script_zeros.jsonl`: request, answer.)
#[test]
fn scripts_tell_the_zeros_apart() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /zz",
        r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"d":{"type":"double"},"f":{"type":"float"},"n":{"type":"long"}}}}"#,
    );
    for (i, x) in ["-0.0", "-0", "0.0", "0", "-0e0"].iter().enumerate() {
        let doc = format!(r#"{{"n":{i},"d":{x},"f":{x},"l":[{x}]}}"#);
        good(&s, &format!("PUT /zz/_doc/{i}?refresh=true"), &doc);
    }
    let mut wrong = Vec::new();
    for line in include_str!("testdata/es_recorded_script_zeros.jsonl").lines() {
        let case: J = crate::jsonin::from_str(line).unwrap();
        let body = case[0].as_str().unwrap();
        let (status, r) = call(&s, "POST /zz/_search", body);
        let hits = r["hits"]["hits"].as_array().into_iter().flatten();
        let is = match status {
            200 if body.contains("script_fields") => hits.map(|h| h["fields"]["s"][0].clone()).collect(),
            200 => json!([
                hits.map(|h| json!([h["_id"], h["sort"], h["_score"], h["fields"]]))
                    .collect::<Vec<_>>(),
                r["aggregations"]
            ]),
            _ => r["error"]["root_cause"][0]["reason"].clone(),
        };
        // (as text: the numbers are equal)
        let want: J = crate::jsonin::from_str(case[1].as_str().unwrap()).unwrap();
        let text = |j: &J| j.to_string();
        if text(&is) != text(&want) {
            wrong.push(format!("{body}\n  ES {want}\n  is {is}"));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

/// Numbers at the ends of their types, `NaN` and the infinities, dates far off, sorted maps, malformed scripts: requests
/// of `testdata/es_recorded_script_edges.jsonl` (request, body, status and answer of Elasticsearch 9.5.7; `null`: only
/// run, for what comes after it or as it is known to differ).
#[test]
fn scripts_at_the_edges_answer_as_elasticsearch_did() {
    let s = crate::oracle::server();
    let causes = |e: &J| {
        let mut all = Vec::new();
        let mut at = e;
        while at.is_object() {
            let of = |k: &str| at[k].as_str().unwrap_or("None").to_string();
            all.push(format!("{}: {}", of("type"), of("reason")));
            at = &at["caused_by"];
        }
        all[all.len().saturating_sub(2)..].join(" <- ")
    };
    let mut wrong = Vec::new();
    for line in include_str!("testdata/es_recorded_script_edges.jsonl").lines() {
        let case: J = crate::jsonin::from_str(line).unwrap();
        let (request, body) = (case[0].as_str().unwrap(), case[1].as_str().unwrap());
        let (status, r) = call(&s, request, body);
        let Some(want) = case[2].as_str() else {
            assert!(status < 500, "{request} {body}: {status} {r}");
            continue;
        };
        let is = if status >= 400 && r["error"].is_object() {
            let shard = r.pointer("/error/failed_shards/0/reason");
            format!("{status} {}", causes(shard.unwrap_or(&r["error"])))
        } else if body.contains("\"script_fields\": {\"x\": {\"script\": {\"source\"") && want.starts_with(['[', 'n']) {
            r["hits"]["hits"][0]["fields"]["x"].to_string()
        } else if r["hits"].is_object() {
            let mut out = json!({});
            if r["aggregations"].is_object() {
                out["aggs"] = r["aggregations"].clone();
            }
            let hits = r["hits"]["hits"].as_array().into_iter().flatten().map(|h| {
                let kept = |k: &&str| !h[*k].is_null();
                let all = ["_id", "sort", "fields", "_score"].iter().filter(|k| kept(k));
                J::Object(all.map(|k| (k.to_string(), h[*k].clone())).collect())
            });
            out["hits"] = hits.collect();
            format!("{status} {out}")
        } else {
            format!("{status} {r}")
        };
        // (as text: 0.0 and -0.0 are equal numbers)
        let plain = |t: &str| -> String {
            let (status, rest) = t.split_once(' ').unwrap_or(("", t));
            let (status, rest) = if t.starts_with('[') { ("", t) } else { (status, rest) };
            match crate::jsonin::from_str::<J>(rest) {
                Ok(j) => format!("{status} {j}"),
                Err(_) => t.to_string(),
            }
        };
        if plain(&is) != plain(want) {
            wrong.push(format!("{request} {body}\n  ES {want}\n  is {is}"));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

/// Scripts of scores that are arithmetic over columns are computed for many rows at once, not run row by row.
#[test]
fn arithmetic_is_not_run_row_by_row() {
    // (other tests switch the short ways off for a while)
    let _alone = PLANS.lock().unwrap_or_else(|e| e.into_inner());
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /ar",
        r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"n":{"type":"long"},"f":{"type":"float"},"d":{"type":"date"},"g":{"type":"geo_point"},"v":{"type":"dense_vector","dims":3},"few":{"type":"long"}}}}"#,
    );
    for i in 0..50 {
        let mut doc = json!({"n": i * 100, "f": i as f64 / 4.0, "d": 1_000_000_000_000i64 + i * 1000, "g": [i, i + 1], "v": [1, i, 2]});
        if i % 2 == 0 {
            doc["few"] = json!(i);
        }
        good(&s, &format!("PUT /ar/_doc/{i}"), &doc.to_string());
    }
    good(&s, "POST /ar/_refresh", "");
    let geo =
        json!({"origin": "52.37, 4.8951", "scale": "500km", "offset": "0km", "decay": 0.1, "q": [1, 2, 3], "a": 2});
    let decay =
        |f: &str| format!("decayGeo{f}(params.origin, params.scale, params.offset, params.decay, doc['g'].value)");
    let of = |f: &str| format!("{f}(params.q, 'v') + 1.0");
    let painless = [
        "Math.abs(Math.log(Math.abs((int)((List)doc.n).get(0)) + 1) + (double)(doc.g.lon) * (double)(doc.g.lat))/_score",
        "Math.abs(Math.log(Math.abs(doc['n'].value) + 1) + doc['g'].lon * doc['g'].lat)/_score",
        "Math.log10(doc['n'].value * 1.2 + 2)",
        "doc['f'].value * params.a + 1",
        "doc['d'].value.toInstant().toEpochMilli() / 1000.0",
        "Math.max(doc['n'].value, doc['f'].value)",
        &decay("Gauss"),
        &decay("Exp"),
        &decay("Linear"),
        &of("cosineSimilarity"),
        &of("dotProduct"),
        &of("l1norm"),
        &of("l2norm"),
    ]
    .map(|s| (s.to_string(), "painless"));
    let expressions = [
        "abs(ln(abs(doc['n']) + 1) + doc['g'].lon + doc['g'].lat) * _score",
        "doc['few'] + 1",
    ]
    .map(|s| (s.to_string(), "expression"));
    for (i, (src, lang)) in painless.iter().chain(&expressions).enumerate() {
        for whole in [true, false] {
            // (a source no other test has)
            let src = format!("{src}{}", " ".repeat(101 + 2 * i + whole as usize));
            let script = json!({"source": src, "lang": lang, "params": geo});
            let q = match whole {
                true => json!({"script_score": {"query": {"match_all": {}}, "script": script}}),
                false => {
                    json!({"function_score": {"query": {"match_all": {}}, "functions": [{"script_score": {"script": script}}]}})
                }
            };
            let r = good(&s, "POST /ar/_search", &json!({ "query": q }).to_string());
            assert_eq!(r["hits"]["total"]["value"], json!(50), "{r}");
            let ran = crate::rowscript::RAN.lock().unwrap();
            let key = json!(src).to_string();
            let how: Vec<bool> = ran.iter().filter(|r| r.0 == key).map(|r| r.1).collect();
            assert!(!how.is_empty() && how.iter().all(|all| *all), "{src}: {how:?}");
        }
    }
}

/// A script a client sends cannot say of itself that it is a stored one (those from before 1.4 are read less strictly),
/// wherever a script may stand; nor may it have keys that mean nothing.
#[test]
fn a_client_says_nothing_of_a_script_but_what_there_is_to_say() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /m",
        r#"{"mappings":{"properties":{"n":{"type":"long"},"q":{"type":"percolator"}}}}"#,
    );
    good(&s, "PUT /m/_doc/1?refresh=true", r#"{"n":1}"#);
    let mut open = Vec::new();
    for (key, value) in [("__stored", json!(true)), ("foo", json!(1))] {
        let sc = |src: &str| {
            let mut o = json!({ "source": src });
            o[key] = value.clone();
            o
        };
        let filter = json!({"script": {"script": sc("true")}});
        let agg = |a: J| json!({"size": 0, "aggs": {"a": a}});
        let bulk = format!(
            "{}\n{}\n",
            json!({"update": {"_index": "m", "_id": "1"}}),
            json!({"script": sc("ctx._source.x = 1")})
        );
        let msearch = format!("{}\n{}\n", json!({"index": "m"}), json!({ "query": filter }));
        let cases = [
            ("POST /m/_search", json!({ "query": filter }).to_string()),
            (
                "POST /m/_search",
                json!({"query": {"bool": {"must_not": [{"bool": {"filter": [filter]}}]}}}).to_string(),
            ),
            ("POST /m/_search", json!({ "post_filter": filter }).to_string()),
            (
                "POST /m/_search",
                json!({"query": {"script_score": {"query": {"match_all": {}}, "script": sc("1")}}}).to_string(),
            ),
            (
                "POST /m/_search",
                json!({"query": {"function_score": {"script_score": {"script": sc("1")}}}}).to_string(),
            ),
            (
                "POST /m/_search",
                json!({"query": {"terms_set": {"n": {"terms": [1], "minimum_should_match_script": sc("1")}}}})
                    .to_string(),
            ),
            (
                "POST /m/_search",
                json!({"sort": {"_script": {"type": "number", "script": sc("1")}}}).to_string(),
            ),
            (
                "POST /m/_search",
                json!({"script_fields": {"x": {"script": sc("1")}}}).to_string(),
            ),
            (
                "POST /m/_search",
                json!({"runtime_mappings": {"r": {"type": "long", "script": sc("emit(1)")}}, "fields": ["r"]})
                    .to_string(),
            ),
            (
                "POST /m/_search",
                agg(json!({"terms": {"script": sc("1")}})).to_string(),
            ),
            (
                "POST /m/_search",
                agg(json!({"scripted_metric": {"map_script": sc("state.x = 1"), "combine_script": "1", "reduce_script": "1"}}))
                    .to_string(),
            ),
            (
                "POST /m/_search",
                agg(json!({"scripted_metric": {"map_script": "state.x = 1", "combine_script": "1", "reduce_script": sc("1")}}))
                    .to_string(),
            ),
            (
                "POST /m/_search",
                json!({"rescore": {"window_size": 1, "query": {"rescore_query": filter}}}).to_string(),
            ),
            ("POST /m/_count", json!({ "query": filter }).to_string()),
            ("POST /m/_validate/query", json!({ "query": filter }).to_string()),
            ("POST /m/_explain/1", json!({ "query": filter }).to_string()),
            (
                "POST /m/_update/1",
                json!({"script": sc("ctx._source.x = 1")}).to_string(),
            ),
            ("POST /_bulk", bulk),
            ("POST /_msearch", msearch),
            (
                "POST /m/_update_by_query",
                json!({"script": sc("ctx._source.x = 1")}).to_string(),
            ),
            ("POST /m/_update_by_query", json!({ "query": filter }).to_string()),
            ("POST /m/_delete_by_query", json!({ "query": filter }).to_string()),
            (
                "POST /_reindex",
                json!({"source": {"index": "m"}, "dest": {"index": "m2"}, "script": sc("ctx._source.x = 1")})
                    .to_string(),
            ),
            (
                "POST /_reindex",
                json!({"source": {"index": "m", "query": filter}, "dest": {"index": "m2"}}).to_string(),
            ),
            ("PUT /m/_alias/f", json!({ "filter": filter }).to_string()),
            (
                "POST /_aliases",
                json!({"actions": [{"add": {"index": "m", "alias": "f", "filter": filter}}]}).to_string(),
            ),
            ("PUT /m/_doc/q", json!({ "q": filter }).to_string()),
            (
                "PUT /_ingest/pipeline/p",
                json!({"processors": [{"script": sc("ctx.x = 1")}]}).to_string(),
            ),
            (
                "POST /_scripts/painless/_execute",
                json!({"script": sc("1")}).to_string(),
            ),
        ];
        for (request, body) in cases {
            let (status, r) = call(&s, request, &body);
            let text = r.to_string();
            let refused = status >= 400
                || text.contains("\"errors\":true")
                || text.contains("\"status\":400")
                || r["valid"] == json!(false);
            if !refused {
                open.push(format!("{request} {body}\n  {status} {text}"));
            }
        }
    }
    assert!(open.is_empty(), "{} are taken:\n{}", open.len(), open.join("\n"));
    let (status, r) = call(&s, "GET /m/_doc/1", "");
    assert_eq!((status, &r["_source"]), (200, &json!({"n": 1})));
    // (of a field that has the name of the parameters of a script)
    good(
        &s,
        "PUT /_scripts/one",
        r#"{"script":{"lang":"painless","source":"1"}}"#,
    );
    let named = |script: J| json!({"script_fields": {"params": {"script": script}}}).to_string();
    let r = good(&s, "POST /m/_search", &named(json!({"id": "one"})));
    assert_eq!(r["hits"]["hits"][0]["fields"]["params"], json!([1]), "{r}");
    for key in ["__stored", "__own"] {
        let mut of = json!({"source": "1"});
        of[key] = json!(true);
        let (status, r) = call(&s, "POST /m/_search", &named(of.clone()));
        assert_eq!(status, 400, "{r}");
        assert!(r.to_string().contains(&format!("unknown field [{key}]")), "{r}");
        of["source"] = json!("emit(1)");
        let field = json!({"mappings": {"properties": {"a": {"type": "long", "script": of}}}});
        let (status, r) = call(&s, "PUT /mm", &field.to_string());
        assert_eq!(status, 400, "{r}");
        assert!(r.to_string().contains(&format!("Unsupported field [{key}]")), "{r}");
    }
    // (of a stored one ES passes over what it does not know: nothing of it is kept)
    for key in ["__stored", "foo"] {
        let mut of = json!({"lang": "painless", "source": "1"});
        of[key] = json!(true);
        good(&s, "PUT /_scripts/s", &json!({ "script": of }).to_string());
        let kept = good(&s, "GET /_scripts/s", "");
        assert_eq!(kept["script"], json!({"lang": "painless", "source": "1"}));
    }
}

/// A script measures small distances as `function_score` does, and as Elasticsearch: these are its scores.
#[test]
fn a_script_measures_as_the_functions_do() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /near",
        r#"{"mappings":{"properties":{"g":{"type":"geo_point"}}}}"#,
    );
    good(&s, "PUT /near/_doc/0?refresh=true", r#"{"g":{"lat":0,"lon":0}}"#);
    let script = |src: &str| json!({"script_score": {"query": {"match_all": {}}, "script": {"source": src}}});
    let decay = "decayGeoLinear('0,0.000117', '20m', '0m', 0.5, doc['g'].value)";
    for query in [
        script(decay),
        // (not the short way of a single expression)
        script(&format!("def d = {decay}; return d")),
        json!({"function_score": {"linear": {"g": {"origin": "0,0.000117", "scale": "20m", "offset": "0m", "decay": 0.5}}}}),
    ] {
        let r = good(&s, "POST /near/_search", &json!({ "query": query }).to_string());
        assert_eq!(r["hits"]["hits"][0]["_score"], json!(0.67475086), "{query}");
    }
}

/// Whichever way a script goes to the values of a range field, it is told that they cannot be given.
#[test]
fn the_values_of_a_range_field_are_refused_everywhere() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /rg",
        r#"{"mappings":{"properties":{"r":{"type":"integer_range"}}}}"#,
    );
    good(&s, "PUT /rg/_doc/1?refresh=true", r#"{"r":{"gte":1,"lte":5}}"#);
    let ask = |src: &str| {
        let body = json!({"script_fields": {"x": {"script": src}}});
        call(&s, "POST /rg/_search", &body.to_string())
    };
    for src in [
        "doc['r'].value",
        "doc['r'].get(0)",
        "doc['r'][0]",
        "doc['r']",
        "doc['r'].toString()",
        "def l = []; for (x in doc['r']) { l.add(x) } return l",
        "doc['r'].contains(1)",
        "doc['r'].stream().count()",
        "new ArrayList(doc['r'])",
        "doc['r'] == [1]",
        "doc['r'].hashCode()",
        "field('r').get(null)",
        "$('r', null)",
    ] {
        let (status, r) = ask(src);
        let said = r.to_string().contains("the values of the range field [r] in a script");
        assert!(status == 400 && said, "{src}: {status} {r}");
    }
    for (src, want) in [("doc['r'].size()", json!([1])), ("doc['r'].isEmpty()", json!([false]))] {
        assert_eq!(ask(src).1["hits"]["hits"][0]["fields"]["x"], want, "{src}");
    }
}

/// Text a script makes without a statement for each byte counts as what it takes.
#[test]
fn text_that_grows_in_one_step_counts() {
    let s = crate::oracle::server();
    good(&s, "PUT /tg", r#"{"mappings":{"dynamic":false}}"#);
    good(&s, "PUT /tg/_doc/1?refresh=true", r#"{"a":1}"#);
    for src in [
        "def j = new StringJoiner(','); String t = 'x'; for (int i = 0; i < 20; i++) { t += t } for (int i = 0; i < 100000; i++) { j.add(t) } return j.length()",
        "def l = []; for (int i = 0; i < 100000; i++) { l.add(String.format('%100000%', new def[0])) } return l.size()",
        "def l = []; for (int i = 0; i < 100000; i++) { l.add(String.format('%-100000d', new def[] {1})) } return l.size()",
    ] {
        let t = std::time::Instant::now();
        let (status, r) = call(&s, "POST /_scripts/painless/_execute", &json!({"script": src}).to_string());
        assert!((400..500).contains(&status), "{src}: {status} {}", r.to_string().chars().take(300).collect::<String>());
        assert!(t.elapsed().as_secs() < 30, "{src}: {:?}", t.elapsed());
    }
    // (a path of 200000 names makes as many maps, one in the other)
    let src = "String p = 'a'; for (int i = 0; i < 200000; i++) { p += '.a' } field(p).set(1)"
        .replace("p += '.a'", "if (i < 17) { p = p + '.' + p }");
    let (status, r) = call(&s, "POST /tg/_update/1", &json!({"script": src}).to_string());
    assert!(
        (400..500).contains(&status),
        "{status} {}",
        r.to_string().chars().take(300).collect::<String>()
    );
    assert_eq!(call(&s, "GET /tg/_doc/1", "").1["_source"], json!({"a": 1}));
}

/// Nothing that is kept of one request is seen by another: columns a script computed, programs, parameters, runtime
/// fields, whole answers; nor what the filter of an alias hides.
#[test]
fn what_is_kept_is_kept_apart() {
    let s = crate::oracle::server();
    let filter = |of: &str| json!({"filter": {"script": {"script": {"source": "doc['n'].value % 2 == params.p", "params": {"p": of.parse::<i64>().unwrap()}}}}});
    good(
        &s,
        "PUT /k",
        &json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {"n": {"type": "long"}}}, "aliases": {"even": filter("0"), "odd": filter("1")}}).to_string(),
    );
    let docs: String = (0..200)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    good(&s, "POST /k/_bulk?refresh=true", &docs);
    let sum = |on: &str, body: &J| {
        good(&s, &format!("POST /{on}/_search?request_cache=true"), &body.to_string())["aggregations"]["a"]["value"]
            .clone()
    };
    for _ in 0..3 {
        // the same request through two filters
        let q = json!({"size": 0, "aggs": {"a": {"sum": {"script": "doc['n'].value * 2"}}}});
        assert_eq!(
            (sum("k", &q), sum("even", &q), sum("odd", &q)),
            (json!(39800.0), json!(19800.0), json!(20000.0))
        );
        // the same script with other parameters
        for by in [3, 5] {
            let q = json!({"size": 0, "aggs": {"a": {"sum": {"script": {"source": "doc['n'].value * params.x", "params": {"x": by}}}}}});
            assert_eq!(sum("k", &q), json!(19900.0 * by as f64));
            // the same name for another runtime field, read by the same script
            let q = json!({"size": 0, "runtime_mappings": {"r": {"type": "long", "script": {"source": "emit(doc['n'].value * params.x)", "params": {"x": by}}}},
                "aggs": {"a": {"sum": {"script": "doc['r'].value + 1"}}}});
            assert_eq!(sum("k", &q), json!(19900.0 * by as f64 + 200.0));
        }
        // a script does not see a row the filter hides: it fails on the odd ones
        let q = json!({"size": 0, "aggs": {"a": {"sum": {"script": "if (doc['n'].value % 2 == 1) { throw new Exception('odd') } return doc['n'].value"}}}});
        assert_eq!(sum("even", &q), json!(9900.0));
        assert_eq!(call(&s, "POST /odd/_search", &q.to_string()).0, 400);
        for body in [
            json!({"sort": {"_script": {"type": "number", "script": "if (doc['n'].value % 2 == 1) { throw new Exception('odd') } return doc['n'].value"}}}),
            json!({"query": {"script_score": {"query": {"match_all": {}}, "script": {"source": "if (doc['n'].value % 2 == 1) { throw new Exception('odd') } return doc['n'].value"}}}}),
            json!({"query": {"function_score": {"query": {"match_all": {}}, "script_score": {"script": "if (doc['n'].value % 2 == 1) { throw new Exception('odd') } return doc['n'].value"}}}}),
            json!({"query": {"function_score": {"query": {"match_all": {}}, "script_score": {"script": "doc['n'].value % 2 == 1 ? -1 : 1"}}}}),
            json!({"query": {"bool": {"should": [{"script_score": {"query": {"match_all": {}}, "script": {"source": "doc['n'].value % 2 == 1 ? -1 : 1"}}}]}}}),
        ] {
            assert_eq!(
                good(&s, "POST /even/_search", &body.to_string())["hits"]["total"]["value"],
                json!(100)
            );
            assert_eq!(call(&s, "POST /odd/_search", &body.to_string()).0, 400);
        }
    }
    // a stored script that is another now
    for by in [2, 7] {
        good(
            &s,
            "PUT /_scripts/st",
            &json!({"script": {"lang": "painless", "source": format!("doc['n'].value * {by}")}}).to_string(),
        );
        let q = json!({"size": 0, "aggs": {"a": {"sum": {"script": {"id": "st"}}}}});
        assert_eq!(sum("k", &q), json!(19900.0 * by as f64));
        assert_eq!(sum("k", &q), json!(19900.0 * by as f64));
    }
    // and chance is another each time
    for src in [
        "Math.random()",
        "new Random().nextDouble()",
        "def l = [1, 2, 3, 4, 5, 6, 7, 8]; Collections.shuffle(l); return l.hashCode()",
    ] {
        let q = json!({"size": 0, "aggs": {"a": {"sum": {"script": src}}}});
        assert_ne!(sum("k", &q), sum("k", &q), "{src}");
        good(
            &s,
            "PUT /_scripts/st",
            &json!({"script": {"lang": "painless", "source": src}}).to_string(),
        );
        let q = json!({"size": 0, "aggs": {"a": {"sum": {"script": {"id": "st"}}}}});
        assert_ne!(sum("k", &q), sum("k", &q), "{src}");
    }
}

/// Which error is told, and in which order equal ones come, does not depend on which thread is done first.
#[test]
fn many_threads_say_the_same_each_time() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /mt",
        r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"n":{"type":"long"}}}}"#,
    );
    for part in 0..4 {
        let docs: String = (part * 10_000..(part + 1) * 10_000)
            .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i}}}\n"))
            .collect();
        good(&s, "POST /mt/_bulk", &docs);
    }
    good(&s, "POST /mt/_forcemerge?max_num_segments=1", "");
    good(&s, "POST /mt/_refresh", "");
    let fails = "if (doc['n'].value > 5000) { throw new Exception('at ' + doc['n'].value) } return 1";
    let same = "def x = doc['n'].value; if (x < 0) { return 7 } return x % 3";
    let bodies = |src: &str| {
        [
            json!({"query": {"script_score": {"query": {"match_all": {}}, "script": {"source": src}}}}),
            json!({"query": {"function_score": {"query": {"match_all": {}}, "functions": [{"script_score": {"script": src}}]}}}),
            json!({"sort": {"_script": {"type": "number", "order": "desc", "script": src}}}),
            json!({"sort": {"_script": {"type": "string", "order": "desc", "script": format!("def f = 0; {}", src.replace("return ", "return '' + "))}}}),
            json!({"size": 3, "aggs": {"a": {"terms": {"script": src}}}}),
        ]
    };
    for (of, status) in [(fails, 400), (same, 200)] {
        for body in bodies(of) {
            let told: Vec<String> = (0..6)
                .map(|_| {
                    let (got, mut r) = call(&s, "POST /mt/_search?request_cache=false", &body.to_string());
                    assert_eq!(got, status, "{body}: {r}");
                    if let Some(o) = r.as_object_mut() {
                        o.remove("took");
                    }
                    r.to_string()
                })
                .collect();
            assert!(told.iter().all(|t| *t == told[0]), "{body}: {}\n{}", told[0], told[1]);
            if status == 400 && body["aggs"].is_null() {
                assert!(told[0].contains("at 5001"), "{body}: {}", told[0]);
            }
        }
    }
}

/// No thread that ran a script keeps the segment it ran over: the files of an index that is deleted go at once, and not
/// when the thread has another script or ends.
#[test]
fn a_script_that_is_over_holds_no_segment() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /hs",
        r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"n":{"type":"long"}}}}"#,
    );
    let docs: String = (0..40_000)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    good(&s, "POST /hs/_bulk?refresh=true", &docs);
    let index = s.catalog.read().unwrap().indices.get("hs").cloned().unwrap();
    let segs: Vec<_> = index.shards[0]
        .snapshot()
        .segs
        .iter()
        .map(|st| rdb_common::sync::Arc::downgrade(&st.seg))
        .collect();
    drop(index);
    assert!(!segs.is_empty());
    // (a loop is no arithmetic: the interpreter runs it)
    let src = "long x = 0; for (int i = 0; i < 2; i++) { x += doc['n'].value } return x";
    for body in [
        json!({"query": {"script_score": {"query": {"match_all": {}}, "script": {"source": src}}}}),
        json!({"query": {"function_score": {"query": {"match_all": {}}, "script_score": {"script": src}}}}),
        json!({"query": {"script": {"script": src.replace("return x", "return x > 9")}}}),
        json!({"sort": {"_script": {"type": "number", "script": src}}}),
        json!({"sort": {"_script": {"type": "string", "script": src.replace("return x", "return '' + x")}}}),
        json!({"script_fields": {"f": {"script": src}}}),
        json!({"size": 0, "aggs": {"a": {"sum": {"script": src}}, "t": {"terms": {"script": src}}}}),
        json!({"size": 0, "runtime_mappings": {"r": {"type": "long", "script": src.replace("return x", "emit(x)")}}, "aggs": {"a": {"sum": {"field": "r"}}}}),
    ] {
        good(&s, "POST /hs/_search?request_cache=false", &body.to_string());
    }
    good(&s, "DELETE /hs", "");
    let held = || segs.iter().map(|w| w.strong_count()).sum::<usize>();
    for _ in 0..100 {
        if held() == 0 {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    panic!("{} still hold a segment", held());
}

/// The origin of a geo decay function, as Elasticsearch 9.5.7 reads it, in every way a script is run.
#[test]
fn the_origin_of_a_decay_is_a_point() {
    let _alone = PLANS.lock().unwrap_or_else(|e| e.into_inner());
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /og",
        r#"{"mappings":{"properties":{"g":{"type":"geo_point"}}}}"#,
    );
    good(&s, "PUT /og/_doc/1?refresh=true", r#"{"g":[4,52]}"#);
    let parse = |why: &str| ("parse_exception", why.to_string());
    let long = "Exception parsing coordinates: found Z value [3.0] but [ignore_z_value] parameter is [false]";
    let wrong = [
        ("no", "200km", parse("unsupported symbol [o] in geohash [no]")),
        ("U1", "200km", parse("unsupported symbol [U] in geohash [U1]")),
        ("", "200km", parse("empty geohash")),
        ("a,b", "200km", parse("latitude must be a number")),
        ("1, x", "200km", parse("longitude must be a number")),
        ("1,2,3", "200km", parse(long)),
        ("POINT(1", "200km", parse("Invalid WKT format")),
        ("1,", "200km", ("script_exception", "runtime error".into())),
        ("1,2", "5furlong", ("script_exception", "runtime error".into())),
    ];
    let ask = |origin: &str, scale: &str, more: &str| {
        let src = format!("{more} return decayGeoGauss(params.o, params.s, '0km', 0.5, doc['g'].value)");
        let sc = json!({"source": src, "params": {"o": origin, "s": scale}});
        let q = json!({"query": {"script_score": {"query": {"match_all": {}}, "script": sc}}});
        call(&s, "POST /og/_search", &q.to_string())
    };
    for more in ["", "for (int i = 0; i < 1; i++) { }"] {
        for (origin, scale, (typ, why)) in &wrong {
            let (status, r) = ask(origin, scale, more);
            let root = &r["error"]["root_cause"][0];
            assert_eq!(
                (status, &root["type"], &root["reason"]),
                (400, &json!(typ), &json!(why)),
                "{origin} {r}"
            );
            assert_eq!(
                r["error"]["failed_shards"][0]["reason"]["type"],
                json!("script_exception"),
                "{r}"
            );
        }
        // (a geohash longer than twelve is read as far as that)
        for (origin, score) in [
            ("u1", 0.17485365),
            ("u173zq37x014x", 0.9104095),
            ("91,0", 0.0),
            ("POINT(1 2)", 0.0),
        ] {
            let (status, r) = ask(origin, "200km", more);
            let got = r["hits"]["hits"][0]["_score"].as_f64().unwrap_or(-1.0);
            assert!(status == 200 && (got - score).abs() < 1e-7, "{origin} {r}");
        }
    }
}
