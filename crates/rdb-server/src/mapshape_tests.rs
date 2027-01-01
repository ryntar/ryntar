//! The form in which the values of a field come back: as sort values and in `search_after`, by `stored_fields`, in
//! `_field_caps` (the answers are those of Elasticsearch 9.5.7 on the same documents).
use crate::oracle::server;
use crate::regress::{call, good};
use serde_json::{json, Value as J};

type Server = crate::api::Server;

#[track_caller]
fn filled(def: J, docs: J) -> Server {
    let s = server();
    let body = json!({"mappings": {"properties": {"x": def}}});
    good(&s, "PUT /p", &body.to_string());
    for (i, d) in docs.as_array().unwrap().iter().enumerate() {
        good(&s, &format!("PUT /p/_doc/{i}"), &json!({ "x": d }).to_string());
    }
    good(&s, "POST /p/_refresh", "");
    s
}

#[track_caller]
fn search(s: &Server, body: J) -> J {
    good(s, "POST /p/_search", &body.to_string())
}

#[track_caller]
fn refused(s: &Server, body: J, why: &str) {
    let (status, v) = call(s, "POST /p/_search", &body.to_string());
    assert!(status == 400 && v.to_string().contains(why), "{body}: {status} {v}");
}

/// The hits as `[_id, sort value]`.
#[track_caller]
fn sorted(s: &Server, sort: J, after: Option<J>, want: J) {
    let mut body = json!({ "sort": [sort] });
    if let Some(a) = after {
        body["search_after"] = json!([a]);
    }
    let v = search(s, body.clone());
    let hits = v["hits"]["hits"].as_array().unwrap();
    let got: Vec<J> = hits.iter().map(|h| json!([h["_id"], h["sort"][0]])).collect();
    assert_eq!(J::Array(got), want, "{body}");
}

/// The values of `x` in the `fields` of every hit, by the option that asks for them.
#[track_caller]
fn shown(s: &Server, option: &str, want: J) {
    let v = search(s, json!({option: ["x"], "sort": ["_doc"], "size": 50}));
    let hits = v["hits"]["hits"].as_array().unwrap();
    let got: Vec<J> = hits.iter().map(|h| h["fields"]["x"].clone()).collect();
    assert_eq!(J::Array(got), want, "{option}");
}

#[test]
fn a_float_sorts_by_the_digits_it_prints() {
    let s = filled(json!({"type": "float"}), json!([2.7, 1, null, [5.1, 0.1]]));
    let asc = json!({"x": "asc"});
    sorted(
        &s,
        asc.clone(),
        None,
        json!([["3", 0.1], ["1", 1.0], ["0", 2.7], ["2", "Infinity"]]),
    );
    // what a hit gave goes on after that hit
    sorted(&s, asc.clone(), Some(json!(2.7)), json!([["2", "Infinity"]]));
    sorted(&s, asc.clone(), Some(json!("2.7")), json!([["2", "Infinity"]]));
    sorted(&s, asc, Some(json!(1)), json!([["0", 2.7], ["2", "Infinity"]]));
    let filled_in = json!({"x": {"order": "asc", "missing": 3.3}});
    sorted(&s, filled_in.clone(), Some(json!(2.7)), json!([["2", 3.3]]));
    sorted(&s, filled_in, Some(json!(3.3)), json!([]));
    let avg = json!({"x": {"order": "desc", "mode": "avg"}});
    sorted(
        &s,
        avg.clone(),
        Some(json!(2.7)),
        json!([["3", 2.6], ["1", 1.0], ["2", "-Infinity"]]),
    );
    sorted(&s, avg, Some(json!(2.6)), json!([["1", 1.0], ["2", "-Infinity"]]));
    let s = filled(json!({"type": "half_float", "store": true}), json!([2.7, 1]));
    sorted(&s, json!({"x": "desc"}), None, json!([["0", 2.6992188], ["1", 1.0]]));
    shown(&s, "stored_fields", json!([[2.7], [1.0]]));
}

#[test]
fn date_nanos_sort_in_nanoseconds() {
    let docs = json!(["2026-01-02", 1767312000123i64, null, "1970-01-01"]);
    let s = filled(json!({"type": "date_nanos"}), docs);
    let (a, b) = (1767312000000000000i64, 1767312000123000000i64);
    let last = i64::MAX;
    let asc = json!({"x": "asc"});
    sorted(
        &s,
        asc.clone(),
        None,
        json!([["3", 0], ["0", a], ["1", b], ["2", last]]),
    );
    sorted(&s, asc.clone(), Some(json!(a)), json!([["1", b], ["2", last]]));
    sorted(&s, asc.clone(), Some(json!(a + 1)), json!([["1", b], ["2", last]]));
    sorted(
        &s,
        asc.clone(),
        Some(json!("2026-01-02")),
        json!([["1", b], ["2", last]]),
    );
    sorted(&s, asc, Some(json!(last)), json!([]));
    let desc = json!({"x": "desc"});
    sorted(&s, desc.clone(), None, json!([["1", b], ["0", a], ["2", 0], ["3", 0]]));
    sorted(
        &s,
        desc.clone(),
        Some(json!(a + 1)),
        json!([["0", a], ["2", 0], ["3", 0]]),
    );
    sorted(&s, desc, Some(json!(a)), json!([["2", 0], ["3", 0]]));
    let ms = json!({"x": {"order": "asc", "numeric_type": "date"}});
    sorted(
        &s,
        ms,
        Some(json!(1767312000000i64)),
        json!([["1", 1767312000123i64], ["2", last]]),
    );
}

#[test]
fn unsigned_numbers_have_the_bounds_of_their_type() {
    let s = filled(
        json!({"type": "unsigned_long", "store": true}),
        json!([1, null, [3, 2]]),
    );
    sorted(
        &s,
        json!({"x": "asc"}),
        None,
        json!([["0", 1], ["2", 2], ["1", u64::MAX]]),
    );
    sorted(&s, json!({"x": "asc"}), Some(json!(u64::MAX)), json!([]));
    sorted(&s, json!({"x": "desc"}), None, json!([["2", 3], ["0", 1], ["1", 0]]));
    shown(&s, "stored_fields", json!([["1"], null, ["3", "2"]]));
}

#[test]
fn numeric_type_says_what_the_keys_are() {
    let of = |t: &str| json!({"x": {"order": "asc", "numeric_type": t}});
    let s = filled(json!({"type": "integer"}), json!([3, 1, null, [7, 2]]));
    sorted(
        &s,
        of("double"),
        None,
        json!([["1", 1.0], ["3", 2.0], ["0", 3.0], ["2", "Infinity"]]),
    );
    sorted(
        &s,
        of("double"),
        Some(json!(2.5)),
        json!([["0", 3.0], ["2", "Infinity"]]),
    );
    sorted(&s, of("long"), Some(json!(2)), json!([["0", 3], ["2", i64::MAX]]));
    let desc = json!({"x": {"order": "desc", "numeric_type": "double"}});
    sorted(
        &s,
        desc,
        None,
        json!([["3", 7.0], ["0", 3.0], ["1", 1.0], ["2", "-Infinity"]]),
    );
    refused(&s, json!({"sort": [of("int")]}), "invalid value for [numeric_type]");
    refused(
        &s,
        json!({"sort": [of("date_nanos")]}),
        "nanosecond one, wrong field used?",
    );
    let s = filled(json!({"type": "double"}), json!([2.7, 2.2, -1.5, null]));
    sorted(
        &s,
        of("long"),
        None,
        json!([["2", -1], ["0", 2], ["1", 2], ["3", i64::MAX]]),
    );
    sorted(&s, of("long"), Some(json!(2)), json!([["3", i64::MAX]]));
    let s = filled(json!({"type": "date"}), json!(["2020-01-01"]));
    sorted(&s, of("date_nanos"), None, json!([["0", 1577836800000000000i64]]));
    let s = filled(json!({"type": "keyword"}), json!(["a"]));
    refused(
        &s,
        json!({"sort": [of("long")]}),
        "cannot be set on a non-numeric field, got keyword",
    );
}

#[test]
fn nested_sorts_print_the_values_of_the_field() {
    let nested = |typ: &str, a: J, b: J| {
        let s = server();
        let map = json!({"mappings": {"properties": {"n": {"type": "nested", "properties": {"x": {"type": typ}}}}}});
        good(&s, "PUT /p", &map.to_string());
        good(&s, "PUT /p/_doc/0", &json!({"n": [{"x": a}, {"x": b}]}).to_string());
        good(&s, "PUT /p/_doc/1?refresh=true", &json!({"n": {"x": b}}).to_string());
        s
    };
    let by = |order: &str| json!({"n.x": {"order": order, "nested": {"path": "n"}}});
    // (up to 1.5.2 every document had the key 0)
    let s = nested("version", json!("1.2.0"), json!("1.10.0"));
    sorted(&s, by("asc"), None, json!([["0", "1.2.0"], ["1", "1.10.0"]]));
    sorted(&s, by("asc"), Some(json!("1.2.0")), json!([["1", "1.10.0"]]));
    sorted(&s, by("desc"), None, json!([["0", "1.10.0"], ["1", "1.10.0"]]));
    let s = nested("ip", json!("1.2.3.4"), json!("::1"));
    sorted(&s, by("asc"), None, json!([["0", "::1"], ["1", "::1"]]));
    sorted(&s, by("desc"), None, json!([["0", "1.2.3.4"], ["1", "::1"]]));
    let s = nested("float", json!(2.7), json!(1));
    sorted(&s, by("desc"), None, json!([["0", 2.7], ["1", 1.0]]));
    sorted(&s, by("desc"), Some(json!(2.7)), json!([["1", 1.0]]));
}

#[test]
fn top_hits_print_the_sort_values_of_a_search() {
    for (typ, value, want) in [
        ("float", json!(2.7), json!(2.7)),
        ("date_nanos", json!("2020-01-01"), json!(1577836800000000000i64)),
        ("version", json!("1.10.0"), json!("1.10.0")),
        ("ip", json!("1.2.3.4"), json!("1.2.3.4")),
    ] {
        let s = filled(json!({ "type": typ }), json!([value]));
        let v = search(
            &s,
            json!({"size": 0, "aggs": {"a": {"top_hits": {"sort": [{"x": "asc"}], "_source": false}}}}),
        );
        let hit = &v["aggregations"]["a"]["hits"]["hits"][0];
        assert_eq!(hit["sort"], json!([want]), "{typ}");
    }
}

#[test]
fn stored_fields_have_the_form_of_the_index() {
    let points = json!([[2.5, 1.5], [[2.5, 1.5], [3, 4]], {"lat": 1.5, "lon": 2.5}, null]);
    let s = filled(json!({"type": "geo_point", "store": true}), points);
    let one = "1.5, 2.5";
    shown(&s, "stored_fields", json!([[one], [one, "4.0, 3.0"], [one], null]));
    let ranges = |typ: &str, docs: J, want: J| {
        let s = filled(json!({"type": typ, "store": true}), docs);
        shown(&s, "stored_fields", want);
    };
    ranges(
        "integer_range",
        json!([{"gte": 1, "lt": 5}, {"gt": 1, "lte": 5}, {"lt": 3}, {}, [{"gte": 1, "lte": 2}, {"gte": 5}]]),
        json!([
            ["[1 : 5)"],
            ["(1 : 5]"],
            ["[-2147483648 : 3)"],
            ["[-2147483648 : 2147483647]"],
            ["[1 : 2]", "[5 : 2147483647]"]
        ]),
    );
    ranges(
        "float_range",
        json!([{"gte": 1.5, "lt": 2.7}, {"gt": 1}, {"lte": 3}]),
        json!([["[1.5 : 2.7)"], ["(1.0 : Infinity]"], ["[-Infinity : 3.0]"]]),
    );
    ranges(
        "date_range",
        json!([{"gte": "2020-01-01", "lt": "2021-01-01"}]),
        json!([["[1577836800000 : 1609459200000)"]]),
    );
    ranges(
        "ip_range",
        json!(["10.0.0.0/8", {"gte": "::1"}]),
        json!([
            ["[10.0.0.0 : 10.255.255.255]"],
            ["[::1 : ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff]"]
        ]),
    );
    let shapes = json!(["POINT (1 2)", {"type": "Point", "coordinates": [1, 1, 5]}]);
    let s = filled(json!({"type": "geo_shape", "store": true}), shapes);
    let flat = "AQEAAAAAAAAAAADwPwAAAAAAAABA";
    let high = "AekDAAAAAAAAAADwPwAAAAAAAPA/AAAAAAAAFEA=";
    shown(&s, "stored_fields", json!([[flat], [high]]));
}

#[test]
fn a_null_point_is_the_null_value_in_the_index() {
    for given in [json!([2.5, 1.5]), json!("1.5,2.5"), json!("POINT (2.5 1.5)")] {
        let s = filled(
            json!({"type": "geo_point", "null_value": given}),
            json!([[2.5, 1.5], null]),
        );
        let m = good(&s, "GET /p/_mapping", "");
        let kept = &m["p"]["mappings"]["properties"]["x"]["null_value"];
        assert_eq!(*kept, json!({"lat": 1.5, "lon": 2.5}));
        shown(
            &s,
            "docvalue_fields",
            json!([
                ["1.4999999944120646, 2.4999999348074198"],
                ["1.4999999944120646, 2.4999999348074198"]
            ]),
        );
        shown(
            &s,
            "fields",
            json!([[{"type": "Point", "coordinates": [2.5, 1.5]}], null]),
        );
    }
    let s = server();
    for (bad, why) in [
        (json!({"lat": 95, "lon": 0}), "illegal latitude value [95.0]"),
        (json!("bad"), "unsupported symbol [a] in geohash [bad]"),
        (json!({"a": 1}), "field [a] not supported"),
    ] {
        let body = json!({"mappings": {"properties": {"x": {"type": "geo_point", "null_value": bad}}}});
        let (status, v) = call(&s, "PUT /bad", &body.to_string());
        assert!(status == 400 && v.to_string().contains(why), "{body}: {status} {v}");
    }
}

#[test]
fn malformed_points_are_put_on_the_map() {
    let docs = json!([{"lat": 95, "lon": 200}, [-181, 0], [0, -91], [541, 0], [-180, 45], "x,y"]);
    let s = filled(json!({"type": "geo_point", "ignore_malformed": true}), docs);
    let at = |lon: f64, lat: f64| json!([{"type": "Point", "coordinates": [lon, lat]}]);
    shown(
        &s,
        "fields",
        json!([
            at(20.0, 85.0),
            at(179.0, 0.0),
            at(180.0, -89.0),
            at(-179.0, 0.0),
            at(-180.0, 45.0),
            null
        ]),
    );
    let v = search(
        &s,
        json!({"query": {"exists": {"field": "_ignored"}}, "aggs": {"n": {"global": {}, "aggs": {
            "all": {"value_count": {"field": "x"}}, "apart": {"cardinality": {"field": "x"}}}}}}),
    );
    assert_eq!(v["hits"]["total"]["value"], 1);
    let n = &v["aggregations"]["n"];
    // (two of them have the same latitude: they are two points)
    assert_eq!((&n["all"]["value"], &n["apart"]["value"]), (&json!(5), &json!(5)));
}

#[test]
fn a_malformed_histogram_is_passed_over() {
    let docs = json!([{"values": [1, 2], "counts": [3, 4]}, {"values": [2, 1], "counts": [3, 4]}, 5]);
    let s = filled(json!({"type": "histogram", "ignore_malformed": true}), docs);
    let v = search(
        &s,
        json!({"query": {"exists": {"field": "x"}}, "aggs": {"n": {"value_count": {"field": "x"}}}}),
    );
    assert_eq!(
        (&v["hits"]["total"]["value"], &v["aggregations"]["n"]["value"]),
        (&json!(1), &json!(7))
    );
    let v = search(&s, json!({"query": {"exists": {"field": "_ignored"}}}));
    assert_eq!(v["hits"]["total"]["value"], 2);
}

#[test]
fn aggregations_refuse_fields_without_values() {
    let value = json!({"size": 0, "aggs": {"a": {"value_count": {"field": "x"}}}});
    let s = filled(json!({"type": "geo_shape"}), json!(["POINT (1 2)"]));
    let why = "Field [x] of type [geo_shape] is not supported for aggregation [value_count]";
    refused(&s, value.clone(), why);
    let s = filled(json!({"type": "binary"}), json!(["aGk="]));
    refused(&s, value.clone(), "fielddata is unsupported on fields of type [binary]");
    let s = filled(json!({"type": "completion"}), json!(["a"]));
    refused(
        &s,
        value,
        "Fielddata is not supported on field [x] of type [completion]",
    );
}

#[test]
fn collapse_takes_a_single_value() {
    let by = json!({"collapse": {"field": "x"}});
    let s = filled(json!({"type": "long"}), json!([1, [2, 3], 1]));
    refused(&s, by.clone(), "the grouping field must be single valued");
    let one = json!({"collapse": {"field": "x"}, "query": {"term": {"x": 1}}});
    assert_eq!(search(&s, one)["hits"]["hits"].as_array().unwrap().len(), 1);
    // (a keyword given twice is one value)
    let s = filled(json!({"type": "keyword"}), json!(["a", ["b", "b"]]));
    assert_eq!(search(&s, by.clone())["hits"]["hits"].as_array().unwrap().len(), 2);
    let s = filled(json!({"type": "scaled_float", "scaling_factor": 10}), json!([1]));
    refused(
        &s,
        by,
        "collapse is not supported for the field [x] of the type [scaled_float]",
    );
}

#[test]
fn field_caps_tell_the_meta_of_all_indices() {
    let s = filled(json!({"type": "long", "meta": {"unit": "ms"}}), json!([1]));
    let other = json!({"mappings": {"properties": {"x": {"type": "long", "meta": {"unit": "s", "metric": "gauge"}}}}});
    good(&s, "PUT /q", &other.to_string());
    let v = good(&s, "GET /p,q/_field_caps?fields=x", "");
    let want = json!({"unit": ["ms", "s"], "metric": ["gauge"]});
    assert_eq!(v["fields"]["x"]["long"]["meta"], want);
}

#[test]
fn field_caps_name_the_type_of_a_field() {
    for (def, typ, searchable, aggregatable) in [
        (json!({"type": "histogram"}), "histogram", false, true),
        (json!({"type": "rank_feature"}), "rank_feature", true, false),
        (json!({"type": "rank_features"}), "rank_features", true, false),
        (json!({"type": "sparse_vector"}), "sparse_vector", true, false),
        (json!({"type": "dense_vector", "dims": 2}), "dense_vector", true, false),
        (json!({"type": "completion"}), "completion", true, false),
        (json!({"type": "search_as_you_type"}), "search_as_you_type", true, false),
        (json!({"type": "binary"}), "binary", false, false),
        (json!({"type": "shape"}), "shape", true, true),
        (json!({"type": "wildcard"}), "keyword", true, true),
        (json!({"type": "constant_keyword"}), "keyword", true, true),
    ] {
        let s = filled(def, json!([]));
        let v = good(&s, "GET /p/_field_caps?fields=x*", "");
        let c = &v["fields"]["x"][typ];
        assert_eq!(
            (&c["searchable"], &c["aggregatable"]),
            (&json!(searchable), &json!(aggregatable)),
            "{v}"
        );
        let parts = if typ == "search_as_you_type" { 4 } else { 1 };
        assert_eq!(v["fields"].as_object().unwrap().len(), parts, "{v}");
    }
    let s = filled(json!({"type": "text", "index_phrases": true}), json!([]));
    let v = good(&s, "GET /p/_field_caps?fields=*&filters=-metadata", "");
    assert_eq!(v["fields"].as_object().unwrap().len(), 1, "{v}");
}

#[test]
fn copy_to_takes_no_objects() {
    let s = server();
    let map = json!({"mappings": {"properties": {
        "x": {"type": "geo_point", "copy_to": "y"}, "y": {"type": "geo_point"}, "n": {"type": "long", "copy_to": "m"},
        "r": {"type": "rank_features", "copy_to": "m"}}}});
    good(&s, "PUT /p", &map.to_string());
    for bad in [
        json!({"x": [1, 2]}),
        json!({"x": {"lat": 1, "lon": 2}}),
        json!({"r": {"a": 1}}),
    ] {
        let (status, v) = call(&s, "PUT /p/_doc/0", &bad.to_string());
        let why = "Copy-to currently only works for value-type fields, not objects.";
        assert!(status == 400 && v.to_string().contains(why), "{bad}: {v}");
    }
    good(
        &s,
        "PUT /p/_doc/1?refresh=true",
        &json!({"x": "1,2", "n": [1, 2]}).to_string(),
    );
    let v = search(
        &s,
        json!({"query": {"bool": {"filter": [{"exists": {"field": "y"}}, {"term": {"m": 2}}]}}}),
    );
    assert_eq!(v["hits"]["total"]["value"], 1);
}

#[test]
fn completion_keeps_the_beginning_of_an_input() {
    let given = |def: J, docs: J, prefix: &str| {
        let s = filled(def, docs);
        let v = search(
            &s,
            json!({"suggest": {"s": {"prefix": prefix, "completion": {"field": "x"}}}}),
        );
        let all = v["suggest"]["s"][0]["options"].as_array().unwrap().clone();
        all.iter()
            .map(|o| o["text"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    let two = json!({"type": "completion", "max_input_length": 2});
    let docs = json!(["abcd", "ab", "a\u{1f600}b"]);
    assert_eq!(given(two.clone(), docs.clone(), "ab"), ["ab", "ab"]);
    assert_eq!(given(two.clone(), docs.clone(), "abc"), [""; 0]);
    // (a character of two units is not cut)
    assert_eq!(given(two, docs, "a").last().unwrap(), "a\u{1f600}");
    let long = "a".repeat(60);
    assert_eq!(
        given(json!({"type": "completion"}), json!([long]), "a"),
        ["a".repeat(50)]
    );
}
