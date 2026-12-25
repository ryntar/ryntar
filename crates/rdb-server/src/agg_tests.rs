//! Aggregations whose parameters are read by the type of the field, as Elasticsearch 9.5.7 answered them.
use crate::api::Server;
use crate::medium_tests::{call, good, refused};
use serde_json::{json, Value as J};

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
        let case: J = serde_json::from_str(line).unwrap();
        let (status, r) = call(&s, "POST /aggscr-t/_search", case[0].as_str().unwrap());
        let r = match status {
            200 => r["aggregations"].clone(),
            _ => said(&r["error"]),
        };
        if json!(status) != case[1] || r != case[2] {
            wrong.push(format!("{}\n  ES {} {}\n  is {status} {r}", case[0], case[1], case[2]));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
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
