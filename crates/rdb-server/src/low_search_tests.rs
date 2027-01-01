//! Searches, aggregations and analysis: what differed from Elasticsearch 9.5.7 in small ways (each answer here is
//! compared with its own).
use crate::api::Server;
use crate::medium_tests::{call, good, refused};
use serde_json::{json, Value as J};
use std::collections::HashMap;

/// An index with a document for each of `docs`, by their places.
pub(crate) fn index(s: &Server, name: &str, mapping: J, docs: &[J]) {
    let body = json!({"mappings": {"properties": mapping}, "settings": {"number_of_shards": 1}});
    good(s, &format!("PUT /{name}"), &body.to_string());
    let line = |(i, d): (usize, &J)| format!("{}\n{d}\n", json!({"index": {"_id": i.to_string()}}));
    if docs.is_empty() {
        return;
    }
    let lines: String = docs.iter().enumerate().map(line).collect();
    let r = good(s, &format!("POST /{name}/_bulk?refresh=true"), &lines);
    assert_eq!(r["errors"], false, "{r}");
}

pub(crate) fn search(s: &Server, of: &str, body: J) -> J {
    good(s, &format!("POST /{of}/_search"), &body.to_string())
}

pub(crate) fn agg(s: &Server, of: &str, a: J) -> J {
    search(s, of, json!({"size": 0, "aggs": {"z": a}}))["aggregations"]["z"].clone()
}

fn ids(r: &J) -> String {
    let hits = r["hits"]["hits"].as_array().unwrap();
    hits.iter()
        .map(|h| h["_id"].as_str().unwrap())
        .collect::<Vec<_>>()
        .join(",")
}

fn found(s: &Server, of: &str, query: J) -> String {
    ids(&search(s, of, json!({"query": query, "sort": ["_doc"], "size": 100})))
}

fn no_search(s: &Server, of: &str, body: J, what: &str) {
    refused(s, &format!("POST /{of}/_search"), &body.to_string(), 400, what);
}

fn typed(s: &Server) {
    let map = json!({
        "n": {"type": "long"}, "d": {"type": "double"}, "b": {"type": "boolean"}, "t": {"type": "date"},
        "k": {"type": "keyword"}, "x": {"type": "text"}
    });
    let docs = [
        json!({"n": 10, "d": 1.5, "b": true, "t": "2026-01-01", "k": "a", "x": "one"}),
        json!({"n": 25, "d": 2.5, "b": false, "t": "2026-02-01", "k": "b", "x": "two"}),
        json!({"n": 9007199254740993i64, "k": "c"}),
    ];
    index(s, "a", map, &docs);
}

#[test]
fn aggregations_read_values_as_the_field_does() {
    let s = crate::oracle::server();
    typed(&s);
    let page = |source: J, after: J| {
        let c = json!({"sources": [{"s": source}], "after": {"s": after}});
        json!({"size": 0, "aggs": {"z": {"composite": c}}})
    };
    let first = |r: J| r["aggregations"]["z"]["buckets"][0]["key"]["s"].clone();
    let terms = |f: &str| json!({"terms": {"field": f}});
    assert_eq!(first(search(&s, "a", page(terms("n"), json!("10")))), 25);
    assert_eq!(first(search(&s, "a", page(terms("b"), json!(false)))), true);
    no_search(&s, "a", page(terms("n"), json!("q")), "q");
    no_search(&s, "a", page(terms("k"), json!(5)), "");
    // (dates by their text, in the format given)
    let of = |f: &str, ranges: J, format: Option<&str>| {
        let mut r = json!({"field": f, "ranges": ranges});
        if let Some(x) = format {
            r["format"] = json!(x);
        }
        let b = agg(&s, "a", json!({"range": r}))["buckets"].clone();
        (b[0]["key"].clone(), b[0]["doc_count"].clone())
    };
    let (key, n) = of("t", json!([{"from": "2026-02", "to": "2026-01||+2M"}]), Some("yyyy-MM"));
    assert_eq!((key, n), (json!("2026-02-2026-03"), json!(1)));
    assert_eq!(of("d", json!([{"from": "2"}]), None).1, 1);
    // (a value for documents without one, of the kind of the field)
    let missing = |kind: &str, f: &str, m: J| agg(&s, "a", json!({kind: {"field": f, "missing": m}}))["value"].clone();
    assert_eq!(missing("value_count", "k", json!("N/A")), 3);
    assert_eq!(missing("max", "t", json!("2026-05-01")), 1777593600000.0);
    assert_eq!(missing("cardinality", "b", json!("true")), 2);
    let auto = agg(&s, "a", json!({"auto_date_histogram": {"field": "b", "buckets": 3}}));
    assert_eq!(auto["buckets"][0]["doc_count"], 2, "{auto}");
    // (a document takes part when all of the fields have a value, given or their own)
    let matrix = |missing: J| json!({"matrix_stats": {"fields": ["d", "n"], "missing": missing}});
    assert_eq!(agg(&s, "a", matrix(json!({})))["doc_count"], 2);
    assert_eq!(agg(&s, "a", matrix(json!({"d": 7})))["doc_count"], 3);
    let of_none = json!({"z": {"matrix_stats": {"fields": ["d", "zq"], "missing": {"zq": 3}}}});
    no_search(
        &s,
        "a",
        json!({ "aggs": of_none }),
        "is not supported for aggregation [z]",
    );
}

#[test]
fn included_terms_keep_their_counts_and_what_is_below() {
    let s = crate::oracle::server();
    let docs: Vec<J> = (0..300)
        .map(|i| json!({"k": format!("k{:03}", i % 100), "n": i}))
        .collect();
    index(&s, "a", json!({"k": {"type": "keyword"}, "n": {"type": "long"}}), &docs);
    for (key, of) in [
        ("include", json!(["k007", "k042"])),
        ("include", json!("k0(07|42)")),
        ("exclude", json!("k[^0].*|k0([^04]|0[^7]|4[^2]).*")),
    ] {
        let t = json!({"terms": {"field": "k", key: of}, "aggs": {"m": {"max": {"field": "n"}}, "h": {"top_hits": {"size": 1, "sort": [{"n": "desc"}]}}}});
        let r = agg(&s, "a", t);
        let seen: Vec<_> = r["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| {
                (
                    b["key"].clone(),
                    b["doc_count"].clone(),
                    b["m"]["value"].clone(),
                    b["h"]["hits"]["hits"][0]["sort"][0].clone(),
                )
            })
            .collect();
        assert_eq!(
            json!(seen),
            json!([["k007", 3, 207.0, 207], ["k042", 3, 242.0, 242]]),
            "{key}"
        );
        assert_eq!(r["sum_other_doc_count"], 0, "{key}");
    }
}

#[test]
fn a_change_of_params_stays_for_the_shard() {
    let s = crate::oracle::server();
    // (two segments: a script has the map of its parameters anew for each, with the same values in it)
    let doc = |n: u64| json!({"n": n, "k": n % 2});
    let map = json!({"n": {"type": "long"}, "k": {"type": "long"}});
    index(&s, "a", map, &(0..500).map(doc).collect::<Vec<_>>());
    let more: String = (500..800)
        .map(|n| format!("{{\"index\":{{}}}}\n{}\n", doc(n)))
        .collect();
    good(&s, "POST /a/_bulk?refresh=true", &more);
    let m = json!({"scripted_metric": {
        "params": {"seen": 0, "o": {"seen": 0}},
        "init_script": "state.a = 0; state.b = 0; params.o.seen += 100",
        "map_script": "params.seen += 1; params.o.seen += 1; \
            if (params.seen > state.a) state.a = params.seen; state.b = params.o.seen",
        "combine_script": "return [state.a, state.b]", "reduce_script": "return states[0]"
    }});
    assert_eq!(agg(&s, "a", m.clone())["value"], json!([500, 900]));
    // (and every bucket has its own)
    let r = agg(&s, "a", json!({"terms": {"field": "k"}, "aggs": {"m": m}}));
    for b in r["buckets"].as_array().unwrap() {
        assert_eq!(b["m"]["value"], json!([250, 500]), "{r}");
    }
}

#[test]
fn a_shingle_and_its_gaps() {
    let s = crate::oracle::server();
    let settings = json!({"settings": {"analysis": {
        "filter": {"st": {"type": "stop", "stopwords": ["the"]}, "sh": {"type": "shingle", "output_unigrams": false}},
        "analyzer": {"a": {"tokenizer": "whitespace", "filter": ["st", "sh"]}, "w": {"tokenizer": "whitespace", "filter": ["st"]}}
    }}, "mappings": {"properties": {"y": {"type": "search_as_you_type", "analyzer": "w"}}}});
    good(&s, "PUT /a", &settings.to_string());
    let terms = |of: J| -> String {
        let r = good(&s, "POST /a/_analyze", &of.to_string());
        let t = r["tokens"].as_array().unwrap().iter();
        t.map(|t| format!("{}@{}", t["token"].as_str().unwrap(), t["end_offset"]))
            .collect::<Vec<_>>()
            .join("|")
    };
    // (a word that is the filler is a word)
    assert_eq!(
        terms(json!({"analyzer": "a", "text": "_ b the c"})),
        "_ b@3|b _@8|_ c@9"
    );
    assert_eq!(terms(json!({"analyzer": "a", "text": "b the"})), "b _@5");
    assert_eq!(terms(json!({"field": "y._2gram", "text": "quick the fox"})), "quick @5");
}

#[test]
fn queries_read_their_options_or_refuse_them() {
    let s = crate::oracle::server();
    typed(&s);
    let score = |q: J| search(&s, "a", json!({"query": q}))["hits"]["max_score"].clone();
    assert_eq!(score(json!({"match_all": {"boost": "2"}})), 2.0);
    assert_eq!(
        score(json!({"constant_score": {"filter": {"match_all": {}}, "boost": "3"}})),
        3.0
    );
    let phrase = json!({"match_phrase": {"x": {"query": "one", "slop": "1", "boost": "1e0"}}});
    assert_eq!(found(&s, "a", phrase), "0");
    for q in [
        json!({"match_phrase": {"x": {"query": "one", "sloop": 1}}}),
        json!({"match_phrase_prefix": {"x": {"query": "one", "sloop": 1}}}),
        json!({"match_bool_prefix": {"x": {"query": "one", "sloop": 1}}}),
        json!({"fuzzy": {"x": {"value": "one", "sloop": 1}}}),
        json!({"dis_max": {"queries": [{"match_all": {}}], "sloop": 1}}),
        json!({"constant_score": {"filter": {"match_all": {}}, "sloop": 1}}),
        json!({"match_all": {"sloop": 1}}),
        json!({"span_term": {"x": {"value": "one", "sloop": 1}}}),
    ] {
        no_search(&s, "a", json!({ "query": q }), "sloop");
    }
    for (q, what) in [
        (json!({"match_all": {"boost": "x"}}), "boost"),
        (json!({"match_all": {"boost": true}}), "boost"),
        (json!({"match_phrase": {"x": {"slop": 1}}}), "requires query value"),
        (json!({"match": {"x": {"query": "one", "lenient": "maybe"}}}), "maybe"),
        (json!({"dis_max": {"queries": []}}), "malformed"),
    ] {
        no_search(&s, "a", json!({ "query": q }), what);
    }
}

#[test]
fn terms_of_a_text_are_no_clauses() {
    let s = crate::oracle::server();
    typed(&s);
    let many: Vec<String> = (0..5000).map(|i| format!("w{i}")).chain(["two".to_string()]).collect();
    assert_eq!(found(&s, "a", json!({"terms": {"x": many}})), "1");
}

#[test]
fn a_lone_score_is_no_sort() {
    let s = crate::oracle::server();
    typed(&s);
    let q = json!({"match": {"x": "one"}});
    for sort in [
        json!(["_score"]),
        json!("_score"),
        json!([{"_score": {"order": "desc"}}]),
    ] {
        let r = search(&s, "a", json!({"query": q, "sort": sort}));
        let hits = &r["hits"];
        assert!(
            hits["max_score"].is_number() && hits["hits"][0].get("sort").is_none(),
            "{r}"
        );
        let top = agg(&s, "a", json!({"top_hits": {"sort": sort}}));
        assert!(
            top["hits"]["max_score"].is_number() && top["hits"]["hits"][0].get("sort").is_none(),
            "{top}"
        );
        no_search(
            &s,
            "a",
            json!({"sort": sort, "search_after": [1.0]}),
            "Sort must contain at least one field.",
        );
    }
    let r = search(&s, "a", json!({"query": q, "sort": [{"_score": "asc"}]}));
    assert!(r["hits"]["max_score"].is_null() && r["hits"]["hits"][0]["sort"][0].is_number());
    // (in a point in time every sort ends with the place of the document)
    let pit = good(&s, "POST /a/_pit?keep_alive=1m", "")["id"].clone();
    let page = |body: J| {
        let mut b = json!({"pit": {"id": pit}, "size": 1, "query": {"match_all": {}}});
        b.as_object_mut().unwrap().extend(body.as_object().unwrap().clone());
        good(&s, "POST /_search", &b.to_string())["hits"]["hits"][0].clone()
    };
    let first = page(json!({"sort": ["_score"]}));
    assert_eq!(first["sort"], json!([1.0, 0]));
    assert_eq!(
        page(json!({"sort": ["_score"], "search_after": first["sort"]}))["sort"],
        json!([1.0, 1])
    );
    assert_eq!(page(json!({"sort": [{"_shard_doc": "desc"}]}))["sort"], json!([2]));
}

#[test]
fn places_beyond_the_globe() {
    let s = crate::oracle::server();
    let map = json!({"g": {"type": "geo_point"}, "s": {"type": "geo_shape"}, "at": {"type": "date"}});
    let docs = [
        json!({"g": [10, 10], "s": {"type": "point", "coordinates": [10, 10]}, "at": ["2020-01-01", "2026-01-01"]}),
        json!({"g": [-170, 0], "s": {"type": "point", "coordinates": [-179.9, 65]}, "at": "2025-12-20"}),
    ];
    index(&s, "a", map, &docs);
    let circle = |distance: J, at: J, how: &str| json!({"geo_distance": {"distance": distance, "g": at, "validation_method": how}});
    let boxed = |a: J, b: J, how: &str| json!({"geo_bounding_box": {"g": {"top_left": a, "bottom_right": b}, "validation_method": how}});
    for d in [json!("1e2km"), json!("1.0E5"), json!("1e2 km"), json!(100000)] {
        assert_eq!(found(&s, "a", circle(d, json!([10, 10]), "STRICT")), "0");
    }
    for q in [
        circle(json!("1km"), json!([190, 0]), "STRICT"),
        circle(json!("1km"), json!([10, 95]), "STRICT"),
        boxed(json!([0, 95]), json!([20, 0]), "STRICT"),
        boxed(json!([0, 95]), json!([20, 0]), "IGNORE_MALFORMED"),
        json!({"geo_shape": {"g": {"shape": {"type": "envelope", "coordinates": [[190, 10], [200, -10]]}}}}),
    ] {
        let r = call(&s, "POST /a/_search", &json!({ "query": q }).to_string());
        assert_eq!(
            (r.0, &r.1["error"]["type"]),
            (400, &json!("search_phase_execution_exception")),
            "{r:?}"
        );
        assert_eq!(r.1["error"]["root_cause"][0]["type"], "query_shard_exception", "{q}");
    }
    assert_eq!(found(&s, "a", circle(json!("1km"), json!([190, 0]), "COERCE")), "1");
    assert_eq!(
        found(&s, "a", boxed(json!([180, 10]), json!([200, -10]), "COERCE")),
        "1"
    );
    // (what lies on an edge is inside)
    assert_eq!(found(&s, "a", boxed(json!([10, 20]), json!([20, 10]), "STRICT")), "0");
    assert_eq!(found(&s, "a", boxed(json!([-170, 1]), json!([-160, 0]), "STRICT")), "1");
    // a polygon over the date line, and the cells that cross it
    let ring = json!([[[170, -5], [195, -5], [195, 5], [170, 5], [170, -5]]]);
    let shape = json!({"geo_shape": {"g": {"shape": {"type": "polygon", "coordinates": ring}}}});
    assert_eq!(found(&s, "a", shape), "1");
    let grid = json!({"geohex_grid": {"field": "s", "precision": 0}});
    let cells = agg(&s, "a", grid)["buckets"].as_array().unwrap().clone();
    assert_eq!(cells.len(), 2);
    for b in &cells {
        let of = found(&s, "a", json!({"geo_grid": {"s": {"geohex": b["key"]}}}));
        assert_eq!(of.split(',').count() as u64, b["doc_count"].as_u64().unwrap(), "{b}");
    }
    let sort = json!([{"_geo_distance": {"g": [190, 0]}}]);
    no_search(&s, "a", json!({ "sort": sort }), "illegal longitude value [190.0]");
    // the nearest of the dates of a document
    let near = json!({"distance_feature": {"field": "at", "origin": "2026-01-01", "pivot": "1d"}});
    assert_eq!(ids(&search(&s, "a", json!({ "query": near }))), "0,1");
}

#[test]
fn values_keep_their_digits_in_scripts_and_fields() {
    let s = crate::oracle::server();
    typed(&s);
    let one = |src: &str| {
        let b = json!({"query": {"term": {"k": "c"}}, "script_fields": {"v": {"script": src}}});
        search(&s, "a", b)["hits"]["hits"][0]["fields"]["v"][0].clone()
    };
    for (src, v) in [
        ("doc['n'].value", json!(9007199254740993i64)),
        ("doc['n'].value + 2", json!(9007199254740995i64)),
        ("-doc['n'].value", json!(-9007199254740993i64)),
        ("doc['n'].value % 10", json!(3)),
        ("doc['n'].value / 3", json!(3002399751580331i64)),
        ("doc['n'].value == 9007199254740992L", json!(false)),
        ("doc['n'].value + 0.5", json!(9007199254740992.0)),
        ("doc['n'].value + ''", json!("9007199254740993")),
    ] {
        assert_eq!(one(src), v, "{src}");
    }
    let near = |x: i64| {
        let q = json!({"script": {"script": {"source": "doc['k'].value == 'c' && doc['n'].value == params.x", "params": {"x": x}}}});
        found(&s, "a", q)
    };
    assert_eq!(
        (near(9007199254740992), near(9007199254740993)),
        (String::new(), "2".into())
    );
}

#[test]
fn completions_look_where_the_request_does() {
    let s = crate::oracle::server();
    let docs = [
        json!({"c": "apple", "a": 1, "b": 2}),
        json!({"c": "apricot", "a": 3, "b": 4}),
    ];
    index(&s, "a", json!({"c": {"type": "completion"}}), &docs);
    good(&s, "PUT /a/_settings", r#"{"index": {"max_result_window": 100}}"#);
    let body = json!({"suggest": {"s": {"prefix": "ap", "completion": {"field": "c"}}}}).to_string();
    for (url, source) in [
        ("/a/_search", json!({"c": "apple", "a": 1, "b": 2})),
        (
            "/a,none/_search?ignore_unavailable=true",
            json!({"c": "apple", "a": 1, "b": 2}),
        ),
        ("/a/_search?_source_includes=a", json!({"a": 1})),
        ("/a/_search?_source=a,b&_source_excludes=a", json!({"b": 2})),
    ] {
        let r = good(&s, &format!("POST {url}"), &body);
        let options = &r["suggest"]["s"][0]["options"];
        assert_eq!(
            (options.as_array().map(Vec::len), &options[0]["_source"]),
            (Some(2), &source),
            "{url}"
        );
    }
    refused(&s, "POST /a,none/_search", &body, 404, "no such index [none]");
    // (the same of a query that is made of a search)
    let up = json!({"query": {"terms": {"a": {"index": "a", "id": "0", "path": "a"}}}}).to_string();
    let r = good(&s, "POST /a,none/_search?ignore_unavailable=true", &up);
    assert_eq!(ids(&r), "0");
}

#[test]
fn a_term_suggestion_without_a_prefix() {
    let s = crate::oracle::server();
    let docs = [json!({"x": "lucene lucena"}), json!({"x": "lucne alucene other"})];
    index(&s, "a", json!({"x": {"type": "text"}}), &docs);
    let t = json!({"field": "x", "prefix_length": 0, "suggest_mode": "always"});
    let r = search(&s, "a", json!({"suggest": {"s": {"text": "lucenes", "term": t}}}));
    let o = r["suggest"]["s"][0]["options"].as_array().unwrap();
    let seen: Vec<_> = o.iter().map(|x| x["text"].as_str().unwrap()).collect();
    assert_eq!(seen, ["lucene", "alucene", "lucena", "lucne"]);
}

#[test]
fn a_reindex_does_not_read_what_it_writes() {
    let s = crate::oracle::server();
    typed(&s);
    let many = json!({"actions": [{"add": {"index": "a", "alias": "one"}}]});
    good(&s, "POST /_aliases", &many.to_string());
    let of = |from: &str, to: &str| json!({"source": {"index": from}, "dest": {"index": to}}).to_string();
    for (from, to) in [("a", "a"), ("one", "a"), ("a", "one"), ("a*", "a"), ("a*", "one")] {
        refused(
            &s,
            "POST /_reindex",
            &of(from, to),
            400,
            "reindex cannot write into an index its reading from [a]",
        );
    }
    assert_eq!(good(&s, "POST /_reindex", &of("one", "a2"))["created"], 3);
}

#[test]
fn a_text_like_the_mark_of_a_vector_stays() {
    let s = crate::oracle::server();
    let vec = json!({"type": "dense_vector", "dims": 2, "similarity": "l2_norm"});
    let like = "\u{0}v:1";
    let text = |s: &J| s["t"].clone();
    // an object beside its vector
    let nested = json!({"o": {"type": "nested", "properties": {"v": vec, "t": {"type": "keyword"}}}});
    index(&s, "a", nested, &[json!({"o": [{"v": [1, 2], "t": like}]})]);
    let q = json!({"nested": {"path": "o", "query": {"match_all": {}}, "inner_hits": {}}});
    let r = search(&s, "a", json!({ "query": q }));
    assert_eq!(
        text(&r["hits"]["hits"][0]["inner_hits"]["o"]["hits"]["hits"][0]["_source"]),
        like,
        "{r}"
    );
    // a segment from before there were vectors, merged with one that has some
    index(&s, "b", json!({"t": {"type": "keyword"}}), &[json!({"t": like})]);
    good(&s, "PUT /b/_mapping", &json!({"properties": {"v": vec}}).to_string());
    good(&s, "PUT /b/_doc/9?refresh=true", r#"{"v": [3, 4]}"#);
    good(&s, "POST /b/_forcemerge?max_num_segments=1", "");
    assert_eq!(text(&good(&s, "GET /b/_doc/0", "")["_source"]), like);
}

#[test]
fn conversions_of_esql_that_fail_give_null_and_a_warning() {
    let s = crate::oracle::server();
    let run = |q: &str| {
        let r = s.handle(&crate::http::Request {
            method: "POST".into(),
            path: "/_query".into(),
            query: vec![],
            headers: vec![],
            body: json!({ "query": q }).to_string().into_bytes(),
        });
        let v: J = crate::jsonin::from_slice(&r.body).unwrap();
        let w: Vec<_> = r
            .headers
            .iter()
            .filter(|(k, _)| k == "Warning")
            .map(|x| x.1.clone())
            // (told of every query that has no `LIMIT`, as by Elasticsearch)
            .filter(|w| !w.contains("No limit defined"))
            .collect();
        (v["values"][0].clone(), w, v["documents_found"].clone())
    };
    let (v, w, _) =
        run("ROW a = 1e30, b = -2.5, c = 2.5 | EVAL x = TO_LONG(a), y = TO_LONG(b), z = TO_INTEGER(c) | KEEP x, y, z");
    assert_eq!(v, json!([null, -2, 3]));
    assert_eq!(w.len(), 2, "{w:?}");
    assert!(
        w[0].contains("Line 1:44: evaluation of [TO_LONG(a)] failed, treating result as null."),
        "{w:?}"
    );
    assert!(
        w[1].contains("InvalidArgumentException: [1.0E30] out of [long] range"),
        "{w:?}"
    );
    let (v, w, _) = run("ROW a = 9223372036854775807, b = 0 | EVAL x = a + 1, y = a / b | KEEP x, y");
    assert_eq!(v, json!([null, null]));
    assert!(w[1].contains("long overflow") && w[3].contains("/ by zero"), "{w:?}");
    // (what fails with every row the same is null before a row is read)
    let docs = [json!({"n": 1, "p": [1, 1]}), json!({"n": 2, "p": [2, 2]})];
    index(
        &s,
        "e",
        json!({"n": {"type": "integer"}, "p": {"type": "geo_point"}}),
        &docs,
    );
    for (cond, at, why) in [
        (
            r#"ST_INTERSECTS(p, TO_GEOSHAPE("BBOX((-0.1, 15.0, 61.0, 48.0))"))"#,
            "1:33",
            "Failed to parse WKT",
        ),
        ("n > 1 / 0", "1:20", "/ by zero"),
    ] {
        let (v, w, found) = run(&format!("FROM e | WHERE {cond} | LIMIT 10"));
        assert_eq!((v, found), (J::Null, json!(0)), "{cond}");
        assert_eq!(w.len(), 2, "{w:?}");
        assert!(w[0].contains(&format!("Line {at}: evaluation of [")), "{w:?}");
        assert!(w[1].contains(why), "{w:?}");
    }
    let (v, w, _) = run("FROM e | EVAL x = 1 / 0, y = n / 0 | KEEP x, y");
    assert_eq!((v, w.len()), (json!([null, null]), 4), "{w:?}");
}

#[test]
fn a_long_and_a_double_have_one_order() {
    use crate::search::{cmp_keys, SearchReq, SK};
    use std::cmp::Ordering::{Equal, Greater, Less};
    let sort = SearchReq::parse(&json!({"sort": ["n"]}), &[]).unwrap().sort;
    let two53 = 1i64 << 53;
    // (rounded to a double both longs were equal to it)
    for (i, d, how) in [
        (two53, two53 as f64, Equal),
        (two53 + 1, two53 as f64, Greater),
        (-two53 - 1, -(two53 as f64), Less),
        (3, 2.5, Greater),
        (-3, -2.5, Less),
        (i64::MAX, 2f64.powi(63), Less),
        (i64::MIN, f64::NEG_INFINITY, Greater),
    ] {
        assert_eq!(cmp_keys(&sort, &[SK::I(i)], &[SK::F(d)]), how, "{i} {d}");
        assert_eq!(cmp_keys(&sort, &[SK::F(d)], &[SK::I(i)]), how.reverse(), "{d} {i}");
    }
}

#[test]
fn a_random_sample_is_the_same_in_a_point_in_time() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /a",
        r#"{"settings": {"number_of_shards": 3}, "mappings": {"properties": {"n": {"type": "long"}}}}"#,
    );
    let docs: String = (0..3000)
        .map(|n| format!("{{\"index\":{{\"_id\":\"{n}\"}}}}\n{{\"n\":{n}}}\n"))
        .collect();
    good(&s, "POST /a/_bulk?refresh=true", &docs);
    let pit = good(&s, "POST /a/_pit?keep_alive=1m", "")["id"].clone();
    let sampled = |seed: u64| {
        let sample =
            json!({"random_sampler": {"probability": 0.1, "seed": seed}, "aggs": {"m": {"sum": {"field": "n"}}}});
        json!({"size": 0, "aggs": {"z": sample}})
    };
    let plain: Vec<J> = (1..5)
        .map(|x| search(&s, "a", sampled(x))["aggregations"].clone())
        .collect();
    // (the point in time stays behind)
    let after: String = (0..30)
        .map(|n| format!("{{\"index\":{{}}}}\n{{\"n\":{n}}}\n"))
        .collect();
    good(&s, "POST /a/_bulk?refresh=true", &after);
    for (seed, plain) in (1..5).zip(plain) {
        let mut body = sampled(seed);
        body["pit"] = json!({ "id": pit });
        assert_eq!(
            good(&s, "POST /_search", &body.to_string())["aggregations"],
            plain,
            "{seed}"
        );
    }
}

#[test]
fn a_shard_that_fails_or_is_late_takes_nothing_from_the_others() {
    let s = crate::oracle::server();
    let put = |to: &str, of: std::ops::Range<i64>| {
        let line = |n| format!("{{\"index\":{{\"_id\":\"{n}\"}}}}\n{{\"n\":{n}}}\n");
        good(
            &s,
            &format!("POST /{to}/_bulk?refresh=true"),
            &of.map(line).collect::<String>(),
        );
    };
    // (the best values are in one segment of a shard, and what fails is in the next)
    put("a", 1000..1100);
    put("a", -2000..1);
    put("b", 100..200);
    let asked = |script: &str, timeout: &str| {
        let query = json!({"script": {"script": script}});
        json!({"size": 10, "timeout": timeout, "query": query, "sort": [{"n": "desc"}]})
    };
    for _ in 0..20 {
        let r = search(&s, "a,b", asked("doc['n'].value > 0 || doc['none'].value > 0", "1m"));
        assert_eq!(r["_shards"]["failed"], 1, "{r}");
        assert_eq!(
            ids(&r),
            (190..200).rev().map(|n| n.to_string()).collect::<Vec<_>>().join(",")
        );
    }
    // (out of time in the last segment, which would take many times as long as there is: what the others gave stays)
    let slow =
        "if (doc['n'].value > 0) { emit(1); return; } long x = 0; for (int i = 0; i < 300000; i++) { x += i } emit(x)";
    let late = json!({
        "size": 300, "timeout": "1s", "runtime_mappings": {"slow": {"type": "long", "script": slow}},
        "query": {"range": {"slow": {"gte": 0}}}, "aggs": {"m": {"max": {"field": "n"}}}
    });
    let r = search(&s, "a,b", late);
    assert_eq!(r["timed_out"], true, "{r}");
    assert_eq!(r["hits"]["total"]["value"], 200, "{r}");
    assert_eq!(r["aggregations"]["m"]["value"], 1099.0, "{r}");
}

/// A word that ends with `*` is a word, and not the start of others.
#[test]
fn a_star_in_a_word_is_marked_as_it_is() {
    let s = crate::oracle::server();
    index(
        &s,
        "a",
        json!({"k": {"type": "keyword"}}),
        &[json!({"k": ["C*", "CPU", "*"]})],
    );
    for (query, want) in [
        (json!({"term": {"k": "C*"}}), json!(["<em>C*</em>"])),
        (json!({"match": {"k": "*"}}), json!(["<em>*</em>"])),
        (json!({"prefix": {"k": "C"}}), json!(["<em>C*</em>", "<em>CPU</em>"])),
    ] {
        let r = search(&s, "a", json!({"query": query, "highlight": {"fields": {"k": {}}}}));
        assert_eq!(r["hits"]["hits"][0]["highlight"]["k"], want, "{query}");
    }
}

/// The explanation of a hit says what was asked, but not all of a long list for every hit.
#[test]
fn an_explanation_has_an_end() {
    let s = crate::oracle::server();
    index(
        &s,
        "a",
        json!({"k": {"type": "keyword"}}),
        &[json!({"k": "v1"}), json!({"k": "v2"})],
    );
    let many: Vec<String> = (0..30_000).map(|i| format!("v{i}")).collect();
    let q = json!({"bool": {"filter": [{"terms": {"k": many}}]}});
    let r = search(&s, "a", json!({"query": q, "explain": true}));
    for hit in r["hits"]["hits"].as_array().unwrap() {
        let n = hit["_explanation"].to_string().len();
        assert!((1000..100_000).contains(&n), "{n}");
    }
    assert_eq!(ids(&r), "0,1");
}

/// What only the server asks of itself is nothing a client may ask, however it is wrapped.
#[test]
fn requests_of_the_server_to_itself_are_its_own() {
    use base64::Engine;
    let s = crate::oracle::server();
    index(&s, "a", json!({"n": {"type": "long"}}), &[json!({"n": 1})]);
    for (name, body) in [
        ("_eql_condition", json!({"steps": [{"value": true}]})),
        ("_listed", json!({"ids": [["0", -5]]})),
        ("__runtime", json!({})),
    ] {
        let q = json!({name: body});
        let wrapped = base64::engine::general_purpose::STANDARD.encode(q.to_string());
        for q in [
            q.clone(),
            json!({"bool": {"must": [q]}}),
            json!({"wrapper": {"query": wrapped}}),
        ] {
            no_search(&s, "a", json!({"query": q}), &format!("[{name}]"));
        }
    }
    for key in ["__runtime_cols", "__runtime_fields"] {
        let (status, r) = call(&s, "POST /a/_search", &json!({key: {}}).to_string());
        assert!(status == 400 && r.to_string().contains(key), "{r}");
    }
}

/// The settings that errors name are those the limits follow.
#[test]
fn limits_follow_the_settings_of_the_index() {
    let s = crate::oracle::server();
    let map = json!({"k": {"type": "keyword"}, "o": {"type": "nested", "properties": {"n": {"type": "long"}}}});
    index(&s, "a", map, &[json!({"k": "a", "o": [{"n": 1}]})]);
    let terms = |n: usize| json!({"query": {"terms": {"k": (0..n).map(|i| i.to_string()).collect::<Vec<_>>()}}});
    let top = |n: usize| json!({"size": 0, "aggs": {"t": {"top_hits": {"size": n}}}});
    let inner =
        |n: usize| json!({"query": {"nested": {"path": "o", "query": {"match_all": {}}, "inner_hits": {"size": n}}}});
    let asks = [
        (&terms as &dyn Fn(usize) -> J, 3, "index.max_terms_count"),
        (&top, 101, "max_inner_result_window"),
        (&inner, 101, "max_inner_result_window"),
    ];
    for (body, n, _) in &asks[1..] {
        no_search(&s, "a", body(*n), "max_inner_result_window");
    }
    search(&s, "a", terms(3));
    good(
        &s,
        "PUT /a/_settings",
        r#"{"index.max_terms_count": 2, "index.max_inner_result_window": 500}"#,
    );
    no_search(&s, "a", terms(3), asks[0].2);
    for body in [&top as &dyn Fn(usize) -> J, &inner] {
        search(&s, "a", body(500));
        no_search(&s, "a", body(501), "max_inner_result_window");
    }
}

/// The document of a `percolate` is read as the index maps it, also where its metadata may not be read.
#[test]
fn a_block_of_metadata_does_not_change_what_percolates() {
    let s = crate::oracle::server();
    let map = json!({"q": {"type": "percolator"}, "k": {"type": "keyword"}});
    index(&s, "a", map, &[json!({"q": {"term": {"k": "A b"}}})]);
    let q = json!({"percolate": {"field": "q", "document": {"k": "A b"}}});
    assert_eq!(found(&s, "a", q.clone()), "0");
    good(&s, "PUT /a/_settings", r#"{"index.blocks.metadata": true}"#);
    assert_eq!(found(&s, "a", q), "0");
}

/// A join field takes the keys it has, an index one such field, and inner hits one name each.
#[test]
fn a_join_field_is_strict() {
    let s = crate::oracle::server();
    let join = json!({"type": "join", "relations": {"p": "c"}});
    index(&s, "a", json!({"j": join}), &[json!({"j": "p"})]);
    refused(&s, "PUT /a/_doc/9", r#"{"j":{"name":"p","foo":1}}"#, 400, "foo");
    let two = json!({"properties": {"i": {"type": "join", "relations": {"x": "y"}}}});
    refused(&s, "PUT /a/_mapping", &two.to_string(), 400, "one [parent-join] field");
    let both = json!({"mappings": {"properties": {"j": join, "i": {"type": "join", "relations": {"x": "y"}}}}});
    refused(&s, "PUT /b", &both.to_string(), 400, "one [parent-join] field");
    let child = |with: J| {
        let mut q = json!({"type": "c", "query": {"match_all": {}}});
        q.as_object_mut().unwrap().extend(with.as_object().unwrap().clone());
        json!({"has_child": q})
    };
    let twice = json!({"bool": {"should": [child(json!({"inner_hits": {}})), child(json!({"inner_hits": {}}))]}});
    let (status, r) = call(&s, "POST /a/_search", &json!({"query": twice}).to_string());
    assert!(status == 400 && r.to_string().contains("[c]"), "{r}");
    for with in [json!({"boost": "abc"}), json!({"score_mode": 5})] {
        let (status, _) = call(
            &s,
            "POST /a/_search",
            &json!({"query": child(with.clone())}).to_string(),
        );
        assert_eq!(status, 400, "{with}");
    }
}

/// The shards of a search, of which one fails in one of the phases.
struct Failing<'a> {
    of: crate::search::Local<'a>,
    query: Option<usize>,
    fetch: Option<usize>,
}

impl crate::search::ShardExec for Failing<'_> {
    fn shards(&self) -> usize {
        self.of.shards()
    }
    fn query(
        &self,
        i: usize,
        req: &crate::search::SearchReq,
        specs: &[crate::search::SortSpec],
        k: usize,
        after: Option<&Vec<crate::search::SK>>,
    ) -> crate::error::EsResult<crate::search::ShardResult> {
        if self.query == Some(i) {
            // (after the others, which leave out what those before them have better)
            std::thread::sleep(std::time::Duration::from_millis(5));
            return Err(crate::error::EsError::illegal("the index cannot be asked this"));
        }
        self.of.query(i, req, specs, k, after)
    }
    fn fetch(
        &self,
        page: &[crate::search::Cand],
        req: &crate::search::SearchReq,
        specs: &[crate::search::SortSpec],
    ) -> crate::error::EsResult<Vec<J>> {
        if page.iter().any(|c| Some(c.shard_idx) == self.fetch) {
            return Err(crate::error::EsError::new(503, "node_disconnected_exception", "gone"));
        }
        self.of.fetch(page, req, specs)
    }
    fn describe(&self, i: usize) -> (String, u32, String) {
        self.of.describe(i)
    }
    fn index_uuid(&self, i: usize) -> String {
        self.of.index_uuid(i)
    }
    fn of_group<'b>(
        &'b self,
        group: &J,
        page: &serde_json::Map<String, J>,
        end: Option<std::time::Instant>,
    ) -> Box<dyn crate::search::ShardExec + 'b> {
        self.of.of_group(group, page, end)
    }
}

/// A shard that fails takes nothing from the others: neither what they left out for its sake, nor the page when it cannot
/// give its hits.
#[test]
fn a_failed_shard_leaves_the_hits_of_the_others() {
    let s = crate::oracle::server();
    for (name, shards, from) in [("a", 2, 1000), ("b", 1, 0)] {
        let body =
            json!({"settings": {"number_of_shards": shards}, "mappings": {"properties": {"n": {"type": "long"}}}});
        good(&s, &format!("PUT /{name}"), &body.to_string());
        let lines: String = (0..300)
            .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{}}}\n", from + i))
            .collect();
        good(&s, &format!("POST /{name}/_bulk?refresh=true"), &lines);
    }
    let asked = crate::http::Request {
        method: "POST".into(),
        path: "/a,b/_search".into(),
        query: vec![],
        headers: vec![],
        body: vec![],
    };
    let targets = s.targets("a,b", &asked).unwrap();
    let pool = rayon::ThreadPoolBuilder::new().num_threads(3).build().unwrap();
    let body = json!({"size": 10, "sort": [{"n": "desc"}]});
    let req = crate::search::SearchReq::parse(&body, &[]).unwrap();
    let run = |query, fetch| {
        let of = crate::search::Local(&targets, None);
        let all = Failing { of, query, fetch };
        crate::search::search_with(&all, &req, &pool, true).unwrap().0
    };
    for _ in 0..20 {
        // (the other shard of its index goes with it)
        let r = run(Some(0), None);
        assert_eq!(r["_shards"]["failed"], 2, "{r}");
        assert_eq!(ids(&r), "299,298,297,296,295,294,293,292,291,290");
    }
    let all = run(None, None);
    let r = run(None, Some(1));
    assert_eq!(r["_shards"]["failed"], 1, "{r}");
    let left = r["hits"]["hits"].as_array().unwrap();
    assert!(!left.is_empty() && left.len() < 10, "{r}");
    assert!(
        left.iter().all(|h| all["hits"]["hits"].as_array().unwrap().contains(h)),
        "{r}"
    );
}

/// An index without documents refuses what one with them does.
#[test]
fn an_empty_index_checks_every_field_of_a_search() {
    let s = crate::oracle::server();
    index(&s, "e", json!({"n": {"type": "integer"}, "t": {"type": "text"}}), &[]);
    for typ in ["best_fields", "most_fields", "cross_fields"] {
        let q = json!({"multi_match": {"query": "red", "fields": ["t", "n"], "type": typ}});
        no_search(&s, "e", json!({"query": q}), "For input string");
    }
    let q = json!({"multi_match": {"query": "red", "fields": ["t", "n"], "lenient": true}});
    assert_eq!(found(&s, "e", q), "");
}

/// A word that is like the one asked for counts in all shards, where the statistics are those of all shards.
#[test]
fn words_alike_have_the_statistics_of_all_shards() {
    let s = crate::oracle::server();
    let body = json!({"settings": {"number_of_shards": 3}, "mappings": {"properties": {"t": {"type": "text"}}}});
    good(&s, "PUT /a", &body.to_string());
    let lines: String = (0..20)
        .map(|i| {
            let word = ["brown", "crown", "other"][i % 3];
            format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"t\":\"{word}\"}}\n")
        })
        .collect();
    good(&s, "POST /a/_bulk?refresh=true", &lines);
    for q in [
        json!({"match": {"t": {"query": "brown", "fuzziness": 1}}}),
        json!({"fuzzy": {"t": "brown"}}),
    ] {
        let body = json!({"query": q, "size": 20}).to_string();
        let r = good(&s, "POST /a/_search?search_type=dfs_query_then_fetch", &body);
        let mut scores: HashMap<String, std::collections::HashSet<String>> = HashMap::new();
        for h in r["hits"]["hits"].as_array().unwrap() {
            let word = h["_source"]["t"].to_string();
            scores.entry(word).or_default().insert(h["_score"].to_string());
        }
        assert_eq!(scores.len(), 2, "{r}");
        assert!(scores.values().all(|s| s.len() == 1), "{scores:?}");
    }
}

/// The groups of a search that had no time for them are not all there is, and it says so.
#[test]
fn groups_without_time_end_the_search_late() {
    let s = crate::oracle::server();
    let map = json!({"k": {"type": "keyword"}, "n": {"type": "long"}});
    let docs: Vec<J> = (0..200).map(|n| json!({"k": "a", "n": n})).collect();
    index(&s, "a", map, &docs);
    let slow = "long x = 0; for (int i = 0; i < 300000; i++) { x += i } return x + doc['n'].value";
    let body = |timeout: &str, group: J| json!({"timeout": timeout, "collapse": {"field": "k", "inner_hits": group}});
    let r = search(
        &s,
        "a",
        body(
            "100ms",
            json!({"name": "g", "sort": [{"_script": {"type": "number", "script": slow}}]}),
        ),
    );
    assert_eq!(r["timed_out"], true, "{r}");
    let r = search(&s, "a", body("1m", json!({"name": "g", "sort": [{"n": "desc"}]})));
    assert_eq!(r["timed_out"], false, "{r}");
}

/// The distances between the points of a document and those asked for take no room, and end with the time there is.
#[test]
fn many_points_end_in_time() {
    let s = crate::oracle::server();
    let points = |n: i32| J::from((0..n).map(|i| json!([i % 180, i % 90])).collect::<Vec<_>>());
    index(
        &s,
        "a",
        json!({"p": {"type": "geo_point"}}),
        &[json!({"p": points(8000)})],
    );
    for mode in ["min", "avg"] {
        let sort = json!([{"_geo_distance": {"p": points(4000), "mode": mode}}]);
        let r = search(&s, "a", json!({"timeout": "100ms", "sort": sort, "_source": false}));
        assert_eq!(r["timed_out"], true, "{mode}");
    }
}

/// The vectors of the objects of a document are shown where they are asked for, also among the top hits.
#[test]
fn top_objects_show_their_vectors() {
    let s = crate::oracle::server();
    let vec = json!({"type": "dense_vector", "dims": 2});
    let map = json!({"o": {"type": "nested", "properties": {"v": vec, "n": {"type": "long"}}}});
    index(&s, "a", map, &[json!({"o": [{"n": 1, "v": [1.0, 2.0]}]})]);
    for (without, shown) in [(true, false), (false, true)] {
        let top = json!({"top_hits": {"_source": {"exclude_vectors": without}}});
        let r = agg(&s, "a", json!({"nested": {"path": "o"}, "aggs": {"t": top}}));
        let source = &r["t"]["hits"]["hits"][0]["_source"];
        assert_eq!(source["n"], 1, "{r}");
        assert_eq!(source.get("v").is_some(), shown, "{r}");
    }
}

/// A script that had no memory or no time ends the request; one that fails has no values.
#[test]
fn only_a_failed_script_has_no_values() {
    use crate::error::EsError;
    use crate::fieldscript::or_none;
    let of = |status| crate::memgov::guarded(|| Ok(or_none(Err(EsError::new(status, "x", "y")))));
    assert_eq!(of(400).unwrap(), Vec::<J>::new());
    for status in [429, 504] {
        assert_eq!(of(status).unwrap_err().status, status);
    }
}

/// What is asked about roles and users is read as any other query, and refused as one.
#[test]
fn queries_of_roles_are_strict() {
    let s = crate::oracle::server();
    let ask = |body: J| {
        let req = crate::oracle::request("POST", "/x", &body.to_string());
        let roles = vec![json!({"name": "superuser"}), json!({"name": "other"})];
        crate::secquery::run(&s, &req, false, roles)
    };
    for q in [
        json!({"simple_query_string": {"query": "super*", "fields": ["name"]}}),
        json!({"bool": {"filter": [{"term": {"name": "superuser"}}]}}),
    ] {
        assert_eq!(ask(json!({ "query": q })).unwrap()["total"], 1, "{q}");
    }
    for q in [
        json!({"range": {"name": {"gtt": "zzz"}}}),
        json!({"bool": 5}),
        json!({"nope": {}}),
    ] {
        assert_eq!(ask(json!({ "query": q })).unwrap_err().status, 400, "{q}");
    }
    assert_eq!(ask(json!([1])).unwrap_err().status, 400);
}

/// A search application takes the parameters it knows, and is created once.
#[test]
fn a_search_application_is_strict() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", "{}");
    let put = |with: &str| {
        call(
            &s,
            &format!("PUT /_application/search_application/app{with}"),
            r#"{"indices":["a"]}"#,
        )
        .0
    };
    assert_eq!((put("?create=true"), put("?create=true"), put("")), (200, 409, 200));
    let (status, r) = call(
        &s,
        "POST /_application/search_application/app/_search",
        r#"{"parms":{"query_string":"x"}}"#,
    );
    assert!(status == 400 && r.to_string().contains("parms"), "{r}");
    refused(&s, "GET /_application/search_application?size=abc", "", 400, "abc");
}

/// A term too long for the index is refused where the document comes, as by Elasticsearch, whatever made it; a tokenizer that
/// cuts long words makes none.
#[test]
fn a_term_too_long_is_refused() {
    let s = crate::oracle::server();
    let body = json!({
        "settings": {"analysis": {
            "tokenizer": {"ws": {"type": "whitespace", "max_token_length": 100000}},
            "analyzer": {"w": {"tokenizer": "ws"}}
        }},
        "mappings": {"properties": {
            "k": {"type": "text", "analyzer": "keyword"}, "w": {"type": "text", "analyzer": "w"}, "s": {"type": "text"}
        }}
    });
    good(&s, "PUT /a", &body.to_string());
    for (field, text, fits) in [
        ("k", "ab ".repeat(13_000), false),
        ("k", "ab ".repeat(10_000), true),
        ("w", format!("ab {}", "b".repeat(40_000)), false),
        ("w", "ab ".repeat(13_000), true),
        ("s", "b".repeat(40_000), true),
    ] {
        let doc = json!({field: text}).to_string();
        if fits {
            good(&s, "PUT /a/_doc/1", &doc);
        } else {
            refused(&s, "PUT /a/_doc/1", &doc, 400, "at least one immense term in field=");
        }
    }
}

/// An empty value moves the next one by the gap alone, and the words a filter took from the end of a value keep their
/// places, in the index and in highlights.
#[test]
fn values_follow_each_other_as_in_lucene() {
    let s = crate::oracle::server();
    let map = json!({
        "t": {"type": "text", "position_increment_gap": 0},
        "p": {"type": "text", "analyzer": "stop", "position_increment_gap": 0}
    });
    let docs = [json!({"t": ["foo", "", "bar"]}), json!({"p": ["foo the", "bar"]})];
    index(&s, "a", map, &docs);
    for (field, slop, want) in [("t", 0, "0"), ("p", 0, ""), ("p", 1, "1")] {
        let q = json!({"match_phrase": {field: {"query": "foo bar", "slop": slop}}});
        let r = search(
            &s,
            "a",
            json!({"query": q, "highlight": {"fields": {field: {"number_of_fragments": 0}}}}),
        );
        assert_eq!(ids(&r), want, "{field} {slop}");
        if let Some(hit) = r["hits"]["hits"].get(0) {
            assert!(hit["highlight"][field].to_string().contains("<em>foo"), "{hit}");
        }
    }
}

/// Equal requests that come together are worked at once: the others wait for the answer, and go on by themselves when
/// there is none.
#[test]
fn one_makes_the_answer_others_wait_for() {
    let making = crate::search::Making::default();
    let first = making.begin("k").unwrap();
    assert!(making.begin("other").is_some());
    let (waits, came) = std::sync::mpsc::channel();
    rdb_common::thread::scope(|scope| {
        for _ in 0..3 {
            let (making, waits) = (&making, waits.clone());
            scope.spawn(move || {
                let alone = making.begin("k").is_some();
                waits.send(alone).unwrap();
            });
        }
        assert!(came.recv_timeout(std::time::Duration::from_millis(120)).is_err());
        drop(first);
        for _ in 0..3 {
            assert!(!came.recv().unwrap());
        }
    });
    assert!(making.begin("k").is_some());
    // (a long request is a short key, an own one for each)
    let key = |c: &str| crate::search::short_key(c.repeat(5000));
    assert!(key("a").len() < 100 && key("a") != key("b"));
}

/// A script field prints a double as one: 2.0 for 1.0 * 2.
#[test]
fn doubles_of_script_fields() {
    let s = crate::oracle::server();
    index(
        &s,
        "a",
        json!({"n": {"type": "long"}, "v": {"type": "double"}}),
        &[json!({"n": 1, "v": 1.0}), json!({"n": 2, "v": 2.0})],
    );
    let show = |script: J, doc: &str| {
        let body = json!({"query": {"ids": {"values": [doc]}}, "script_fields": {"f": {"script": script}}});
        search(&s, "a", body)["hits"]["hits"][0]["fields"]["f"][0].to_string()
    };
    for (src, doc, text) in [
        ("doc['v'].value * 2", "0", "2.0"),
        ("doc['n'].value * 2", "0", "2"),
        ("1", "0", "1"),
        ("2.0", "0", "2.0"),
        ("(double) doc['n'].value", "1", "2.0"),
        ("(int) doc['v'].value", "1", "2"),
        ("Math.max(1, 2)", "0", "2.0"),
        ("Math.round(doc['v'].value)", "1", "2"),
        ("doc['v'].size()", "0", "1"),
        ("doc['n'].value > 1.5 ? 2 : 3", "1", "2"),
    ] {
        assert_eq!(show(json!(src), doc), text, "{src}");
    }
    let params = json!({"source": "params.a * params.b", "params": {"a": 1, "b": 2.0}});
    assert_eq!(show(params, "0"), "2.0");
    assert_eq!(show(json!({"source": "1 + 1", "lang": "expression"}), "0"), "2.0");
}

/// Requests with the answers of Elasticsearch 9.5.7 (`testdata/es_recorded_low_search.jsonl`; the indices of one group `g`
/// belong together).
#[test]
fn recorded_searches() {
    /// An answer as it was recorded: an error is its first cause, and numbers of the run are left out.
    fn brief(j: &J) -> J {
        if let Some(e) = j.get("error").filter(|e| e.is_object()) {
            let first = e["root_cause"].get(0).unwrap_or(e);
            let why = first["reason"].as_str().unwrap_or("null");
            let place = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit() || b == b':');
            let why = match why.strip_prefix('[').and_then(|w| w.split_once("] ")) {
                Some((at, rest)) if place(at) => rest,
                _ => why,
            };
            let why = why.split("\n at [").next().unwrap_or(why);
            let mut words = why.split(' ').peekable();
            let mut out: Vec<&str> = Vec::new();
            while let Some(w) = words.next() {
                match w == "at" && words.peek().is_some_and(|p| p.contains(':') && place(p)) {
                    true => drop(words.next()),
                    false => out.push(w),
                }
            }
            return brief(&json!(format!(
                "{}: {}",
                first["type"].as_str().unwrap_or("null"),
                out.join(" ")
            )));
        }
        const RUN: [&str; 7] = [
            "took",
            "_shards",
            "_seq_no",
            "_primary_term",
            "timed_out",
            "profile",
            "_version",
        ];
        match j {
            J::Object(o) => o
                .iter()
                .filter(|(k, _)| !RUN.contains(&k.as_str()))
                .map(|(k, v)| (k.clone(), brief(v)))
                .collect::<serde_json::Map<_, _>>()
                .into(),
            J::Array(a) => a.iter().map(brief).collect(),
            // (a whole number may be written as either)
            J::Number(n) => json!(n.as_f64()),
            // (what follows is the query as the builders of Elasticsearch print it, and a place in the text)
            J::String(s) => [" are not allowed in [", " clause found at ["]
                .iter()
                .find_map(|cut| s.split_once(cut))
                .map_or(s.as_str(), |(first, _)| first)
                .into(),
            v => v.clone(),
        }
    }
    let (mut wrong, mut n) = (Vec::new(), 0);
    let mut servers: std::collections::HashMap<String, Server> = Default::default();
    for line in include_str!("testdata/es_recorded_low_search.jsonl").lines() {
        let d: J = crate::jsonin::from_str(line).unwrap();
        let text = |k: &str| d[k].as_str().unwrap().to_string();
        let s = servers.entry(text("g")).or_insert_with(crate::oracle::server);
        let body = d.get("b").map_or(String::new(), J::to_string);
        let (status, j) = crate::oracle::http(s, &text("m"), &text("p"), body.as_bytes());
        n += 1;
        let (mut got, mut want) = (brief(&j), d.get("a").map(brief));
        // (where a document is in an index is the business of its merges)
        if d["b"]["sort"] == json!(["_doc"]) {
            for a in [Some(&mut got), want.as_mut()].into_iter().flatten() {
                if let Some(hits) = a.pointer_mut("/hits/hits").and_then(J::as_array_mut) {
                    hits.sort_by_key(|h| h["_id"].to_string());
                }
            }
        }
        if d["s"] != json!(status) || want.as_ref().is_some_and(|w| *w != got) {
            let want = want.unwrap_or_default();
            wrong.push(format!(
                "{} {} {body}\n  es {} {want}\n  we {status} {got}",
                text("m"),
                text("p"),
                d["s"]
            ));
        }
    }
    assert!(wrong.is_empty(), "{} of {n} differ:\n{}", wrong.len(), wrong.join("\n"));
    assert!(n > 250, "{n}");
}
