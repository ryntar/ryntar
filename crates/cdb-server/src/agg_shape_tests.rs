//! End-to-end checks of `variable_width_histogram`, `random_sampler`, `scripted_metric` and
//! `adjacency_matrix` against the rules of Elasticsearch 9.5.7's code (see `aggs/vwh.rs`, `aggs/rsampler.rs`).

use crate::oracle::{http, server};
use serde_json::{json, Value as J};

/// A server with the index `ix` of `shards` shards holding `docs` (ids 0, 1, ...), written in one bulk
/// request and one refresh: one segment per shard, documents in id order.
fn index(ix: &str, shards: u32, props: J, docs: &[J]) -> crate::api::Server {
    let s = server();
    add(&s, ix, shards, props, docs);
    s
}

fn add(s: &crate::api::Server, ix: &str, shards: u32, props: J, docs: &[J]) {
    let body = json!({"settings": {"number_of_shards": shards}, "mappings": {"properties": props}});
    let (st, r) = http(s, "PUT", &format!("/{ix}"), body.to_string().as_bytes());
    assert_eq!(st, 200, "{r}");
    if !docs.is_empty() {
        let mut b = String::new();
        for (i, d) in docs.iter().enumerate() {
            b.push_str(&json!({"index": {"_id": i.to_string()}}).to_string());
            b.push('\n');
            b.push_str(&d.to_string());
            b.push('\n');
        }
        let (st, r) = http(s, "POST", &format!("/{ix}/_bulk"), b.as_bytes());
        assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
    }
    let (st, _) = http(s, "POST", &format!("/{ix}/_refresh"), b"");
    assert_eq!(st, 200);
}

fn search(s: &crate::api::Server, ix: &str, body: J) -> (u16, J) {
    let (st, r) = http(s, "POST", &format!("/{ix}/_search"), body.to_string().as_bytes());
    (st, r)
}

fn ok(s: &crate::api::Server, ix: &str, body: J) -> J {
    let (st, r) = search(s, ix, body.clone());
    assert_eq!(st, 200, "{body}\n{r}");
    r["aggregations"].clone()
}

/// (min, key, max, doc_count) of the buckets of a `variable_width_histogram`.
fn vbuckets(a: &J) -> Vec<(f64, f64, f64, u64)> {
    a["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| {
            (
                b["min"].as_f64().unwrap(),
                b["key"].as_f64().unwrap(),
                b["max"].as_f64().unwrap(),
                b["doc_count"].as_u64().unwrap(),
            )
        })
        .collect()
}

fn vals(v: &[f64]) -> Vec<J> {
    v.iter().map(|x| json!({"v": x, "k": "a"})).collect()
}

fn props() -> J {
    json!({"v": {"type": "double"}, "n": {"type": "long"}, "k": {"type": "keyword"}, "t": {"type": "text"},
        "d": {"type": "date"}})
}

#[test]
fn vwh_fewer_values_than_buckets_one_bucket_per_value() {
    let s = index("vw", 1, props(), &vals(&[3.0, 1.0, 2.0, 2.0, 10.0]));
    let a = ok(
        &s,
        "vw",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "v"}}}}),
    );
    assert_eq!(
        vbuckets(&a["h"]),
        vec![
            (1.0, 1.0, 1.0, 1),
            (2.0, 2.0, 2.0, 2),
            (3.0, 3.0, 3.0, 1),
            (10.0, 10.0, 10.0, 1)
        ]
    );
    // the keys of a bucket, in Elasticsearch's order
    let first: Vec<&String> = a["h"]["buckets"][0].as_object().unwrap().keys().collect();
    assert_eq!(first, ["min", "key", "max", "doc_count"]);
    // a number field of whole numbers prints doubles too
    let s = index("vl", 1, props(), &[json!({"n": 5}), json!({"n": 7})]);
    let a = ok(
        &s,
        "vl",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "n"}}}}),
    );
    assert_eq!(a["h"]["buckets"][0]["key"], json!(5.0));
}

#[test]
fn vwh_merges_nearest_buckets_and_keeps_buffer_document_mapping() {
    // ascending values: the documents of a bucket are its own
    let s = index("va", 1, props(), &vals(&[1.0, 2.0, 3.0, 4.0]));
    let body = json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "v", "buckets": 2,
        "shard_size": 4, "initial_buffer": 100}, "aggs": {"s": {"sum": {"field": "v"}}}}}});
    let a = ok(&s, "va", body.clone());
    assert_eq!(vbuckets(&a["h"]), vec![(1.0, 1.5, 2.0, 2), (3.0, 3.5, 4.0, 2)]);
    assert_eq!(a["h"]["buckets"][0]["s"]["value"], json!(3.0));
    assert_eq!(a["h"]["buckets"][1]["s"]["value"], json!(7.0));
    // the same values in another order: the counts are those of the clusters, the sub-aggregations see the
    // documents Elasticsearch's merge map gives them (slot b → sorted[b] / 2)
    let s = index("vb", 1, props(), &vals(&[2.0, 4.0, 1.0, 3.0]));
    let a = ok(&s, "vb", body);
    assert_eq!(vbuckets(&a["h"]), vec![(1.0, 1.5, 2.0, 2), (3.0, 3.5, 4.0, 2)]);
    assert_eq!(a["h"]["buckets"][0]["s"]["value"], json!(7.0));
    assert_eq!(a["h"]["buckets"][1]["s"]["value"], json!(3.0));
    // nearest centroids merge down to `buckets`
    let s = index("vc", 1, props(), &vals(&[151.0, 200.0, 39.0, 60.0, 60.0, 200.0]));
    let a = ok(
        &s,
        "vc",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "v", "buckets": 2}}}}),
    );
    assert_eq!(
        vbuckets(&a["h"]),
        vec![(39.0, 53.0, 60.0, 3), (151.0, 551.0 / 3.0, 200.0, 3)]
    );
}

#[test]
fn vwh_missing_unmapped_format_and_multi_values() {
    let mut docs = vals(&[1.0, 5.0]);
    docs.push(json!({"k": "b"}));
    docs.push(json!({"v": [7.0, 7.0, 9.0]}));
    let s = index("vm", 1, props(), &docs);
    // a document collects each distinct value once
    let a = ok(
        &s,
        "vm",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "v"}}}}),
    );
    assert_eq!(
        vbuckets(&a["h"]),
        vec![
            (1.0, 1.0, 1.0, 1),
            (5.0, 5.0, 5.0, 1),
            (7.0, 7.0, 7.0, 1),
            (9.0, 9.0, 9.0, 1)
        ]
    );
    let a = ok(
        &s,
        "vm",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "v", "missing": 5, "format": "0.00"}}}}),
    );
    assert_eq!(a["h"]["buckets"][1]["doc_count"], json!(2));
    assert_eq!(a["h"]["buckets"][1]["min_as_string"], json!("5.00"));
    let keys: Vec<&String> = a["h"]["buckets"][1].as_object().unwrap().keys().collect();
    assert_eq!(
        keys,
        [
            "min",
            "min_as_string",
            "key",
            "key_as_string",
            "max",
            "max_as_string",
            "doc_count"
        ]
    );
    // a field nobody maps: no buckets, or the missing value for every document
    let a = ok(
        &s,
        "vm",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "nope"}}}}),
    );
    assert_eq!(a["h"], json!({"buckets": []}));
    let a = ok(
        &s,
        "vm",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "nope", "missing": 2}}}}),
    );
    assert_eq!(vbuckets(&a["h"]), vec![(2.0, 2.0, 2.0, 4)]);
    // an empty index
    let s = index("ve", 1, props(), &[]);
    let a = ok(
        &s,
        "ve",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "v"}}}}),
    );
    assert_eq!(a["h"], json!({"buckets": []}));
}

#[test]
fn vwh_over_shards_merges_equal_centroids() {
    let docs = vals(&[1.0, 2.0, 3.0, 1.0, 2.0, 3.0, 8.0, 8.0]);
    let s = index("vs", 3, props(), &docs);
    let a = ok(
        &s,
        "vs",
        json!({"size": 0, "aggs": {"h": {"variable_width_histogram": {"field": "v"}}}}),
    );
    assert_eq!(
        vbuckets(&a["h"]),
        vec![
            (1.0, 1.0, 1.0, 2),
            (2.0, 2.0, 2.0, 2),
            (3.0, 3.0, 3.0, 2),
            (8.0, 8.0, 8.0, 2)
        ]
    );
}

#[test]
fn vwh_refuses_what_elasticsearch_refuses() {
    let s = index("vr", 1, props(), &[json!({"v": 1.0, "t": "x", "k": "a"})]);
    let err = |body: J| -> J {
        let (st, r) = search(&s, "vr", body.clone());
        assert_eq!(st, 400, "{body}\n{r}");
        r["error"].clone()
    };
    let vwh = |x: J| json!({"size": 0, "aggs": {"h": {"variable_width_histogram": x}}});
    let e = err(vwh(json!({"field": "v", "buckets": 0})));
    assert_eq!(e["type"], "x_content_parse_exception");
    assert!(
        e["reason"]
            .as_str()
            .unwrap()
            .ends_with("[variable_width_histogram] failed to parse field [buckets]"),
        "{e}"
    );
    assert_eq!(e["caused_by"]["reason"], "buckets must be greater than [0] for [h]");
    let e = err(vwh(json!({"field": "v", "shard_size": 1})));
    assert_eq!(e["caused_by"]["reason"], "shard_size must be greater than [1] for [h]");
    let e = err(vwh(json!({"field": "v", "initial_buffer": 0})));
    assert_eq!(
        e["caused_by"]["reason"],
        "initial_buffer must be greater than [0] for [h]"
    );
    let e = err(vwh(json!({"field": "v", "nope": 1})));
    assert!(
        e["reason"]
            .as_str()
            .unwrap()
            .ends_with("[variable_width_histogram] unknown field [nope]"),
        "{e}"
    );
    let shard = |x: J| -> String {
        let e = err(vwh(x));
        assert_eq!(e["type"], "search_phase_execution_exception", "{e}");
        e["failed_shards"][0]["reason"]["reason"].as_str().unwrap().to_string()
    };
    assert_eq!(
        shard(json!({"field": "v", "buckets": 20, "initial_buffer": 10})),
        "initial_buffer must be at least buckets but was [10<20] for [h]"
    );
    assert_eq!(
        shard(json!({"field": "v", "buckets": 20, "shard_size": 20})),
        "3/4 of shard_size must be at least buckets but was [15<20] for [h]"
    );
    assert_eq!(
        shard(json!({"field": "k"})),
        "Field [k] of type [keyword] is not supported for aggregation [variable_width_histogram]"
    );
    assert_eq!(
        shard(json!({"field": "d"})),
        "Field [d] of type [date] is not supported for aggregation [variable_width_histogram]"
    );
    assert!(shard(json!({"field": "t"})).starts_with("Fielddata is disabled on [t] in [vr]"));
    // below an aggregation of several buckets
    let e = err(json!({"size": 0, "aggs": {"t": {"terms": {"field": "k"}, "aggs": {"h":
        {"variable_width_histogram": {"field": "v"}}}}}}));
    assert_eq!(
        e["failed_shards"][0]["reason"]["reason"],
        "[variable_width_histogram] cannot be nested inside an aggregation that collects more than a single bucket."
    );
    // below a single bucket it is fine
    ok(
        &s,
        "vr",
        json!({"size": 0, "aggs": {"f": {"filter": {"match_all": {}}, "aggs": {"h": {"variable_width_histogram": {"field": "v"}}}}}}),
    );
    // the checks of the shard hold for an empty index too
    let s = index("vr2", 1, props(), &[]);
    let (st, r) = search(
        &s,
        "vr2",
        vwh(json!({"field": "v", "buckets": 20, "initial_buffer": 10})),
    );
    assert_eq!(st, 400, "{r}");
}

#[test]
fn random_sampler_probability_one_counts_every_document() {
    let docs: Vec<J> = (0..50)
        .map(|i| json!({"v": i as f64, "k": if i % 2 == 0 {"a"} else {"b"}}))
        .collect();
    let s = index("rs", 1, props(), &docs);
    let a = ok(
        &s,
        "rs",
        json!({"size": 0, "query": {"term": {"k": "a"}}, "aggs": {"r": {"random_sampler": {"probability": 1.0, "seed": 42},
            "aggs": {"avg": {"avg": {"field": "v"}}, "c": {"value_count": {"field": "v"}}}}}}),
    );
    let keys: Vec<&String> = a["r"].as_object().unwrap().keys().collect();
    assert_eq!(keys, ["seed", "probability", "doc_count", "avg", "c"]);
    assert_eq!(a["r"]["seed"], json!(42));
    assert_eq!(a["r"]["probability"], json!(1.0));
    assert_eq!(a["r"]["doc_count"], json!(25));
    assert_eq!(a["r"]["avg"]["value"], json!(24.0));
    assert_eq!(a["r"]["c"]["value"], json!(25));
    // `shard_seed` is printed when given; a sub-aggregation of an unmapped field collects nothing, and the
    // sampler counts nothing either
    let a = ok(
        &s,
        "rs",
        json!({"size": 0, "aggs": {"r": {"random_sampler": {"probability": 1, "seed": 1, "shard_seed": 7},
            "aggs": {"m": {"max": {"field": "nope"}}}}}}),
    );
    assert_eq!(a["r"]["shard_seed"], json!(7));
    assert_eq!(a["r"]["doc_count"], json!(0));
}

#[test]
fn random_sampler_samples_and_scales_up() {
    let n = 4000;
    let docs: Vec<J> = (0..n)
        .map(|i| json!({"v": (i % 10) as f64, "k": format!("k{}", i % 3)}))
        .collect();
    let s = index("rp", 1, props(), &docs);
    let body = json!({"size": 0, "aggs": {"r": {"random_sampler": {"probability": 0.1, "seed": 5, "shard_seed": 9},
        "aggs": {"c": {"value_count": {"field": "v"}}, "s": {"sum": {"field": "v"}}, "mx": {"max": {"field": "v"}},
            "t": {"terms": {"field": "k"}}, "st": {"stats": {"field": "v"}}}}}});
    let a = ok(&s, "rp", body.clone());
    // the same seeds draw the same sample
    assert_eq!(ok(&s, "rp", body), a);
    let r = &a["r"];
    let count = r["doc_count"].as_u64().unwrap();
    assert!((300..500).contains(&count), "{r}");
    // counts are scaled up by 1 / p (rounded), the doc count of the sampler is not
    let up = |c: u64| (c as f64 * 10.0).round() as u64;
    assert_eq!(r["c"]["value"], json!(up(count)));
    assert_eq!(r["st"]["count"], json!(up(count)));
    let terms: u64 = r["t"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["doc_count"].as_u64().unwrap())
        .sum();
    assert!(terms.abs_diff(up(count)) <= 3, "{r}");
    assert_eq!(r["mx"]["value"], json!(9.0));
    // the sample is the one of Elasticsearch's sampling query over the rows of the segment
    assert_eq!(crate::aggs::sample_len(0.1, 5, 9, n), count);
}

#[test]
fn random_sampler_refuses_what_elasticsearch_refuses() {
    let s = index("rr", 1, props(), &[json!({"v": 1.0, "k": "a"})]);
    let err = |body: J| -> J {
        let (st, r) = search(&s, "rr", body.clone());
        assert_eq!(st, 400, "{body}\n{r}");
        r["error"].clone()
    };
    let rs = |x: J, aggs: J| json!({"size": 0, "aggs": {"r": {"random_sampler": x, "aggs": aggs}}});
    let sub = json!({"m": {"max": {"field": "v"}}});
    let e = err(rs(json!({"probability": 0.7}), sub.clone()));
    assert_eq!(e["type"], "x_content_parse_exception");
    assert_eq!(
        e["caused_by"]["reason"],
        "[probability] must be between 0.0 and 0.5 or exactly 1.0, was [0.7]"
    );
    let e = err(rs(json!({"probability": 0}), sub.clone()));
    assert_eq!(
        e["caused_by"]["reason"],
        "[probability] must be greater than 0.0, was [0.0]"
    );
    let shard = |body: J| -> String {
        let e = err(body);
        assert_eq!(e["type"], "search_phase_execution_exception", "{e}");
        e["failed_shards"][0]["reason"]["reason"].as_str().unwrap().to_string()
    };
    assert_eq!(
        shard(rs(json!({"seed": 1}), sub.clone())),
        "[random_sampler] aggregation [r] must have [probability] set"
    );
    assert_eq!(
        shard(json!({"size": 0, "aggs": {"r": {"random_sampler": {"probability": 0.1}}}})),
        "[random_sampler] aggregation [r] must have sub-aggregations"
    );
    assert_eq!(
        shard(
            json!({"size": 0, "aggs": {"t": {"terms": {"field": "k"}, "aggs": {"r": {"random_sampler": {"probability": 0.1},
            "aggs": {"m": {"max": {"field": "v"}}}}}}}})
        ),
        "[random_sampler] aggregation [r] cannot have a parent aggregation"
    );
    assert_eq!(
        shard(rs(
            json!({"probability": 0.1}),
            json!({"f": {"filter": {"match_all": {}}, "aggs": {"g": {"missing": {"field": "v"}}}}})
        )),
        "[random_sampler] aggregation [r] does not support sampling [missing] aggregation [g]"
    );
}

#[test]
fn scripted_metric_refuses_as_elasticsearch() {
    let s = index("sm", 1, props(), &[json!({"v": 1.0})]);
    let req = |x: J| json!({"size": 0, "aggs": {"p": {"scripted_metric": x}}});
    let (st, r) = search(&s, "sm", req(json!({"map_script": "state.x = 1", "nope": 1})));
    assert_eq!(st, 400);
    let reason = r["error"]["reason"].as_str().unwrap();
    assert!(
        reason.starts_with("[1:") && reason.ends_with("] [scripted_metric] unknown field [nope]"),
        "{r}"
    );
    let (st, r) = search(
        &s,
        "sm",
        req(json!({"combine_script": "return 1", "reduce_script": "return 1"})),
    );
    assert_eq!(st, 400);
    assert_eq!(r["error"]["reason"], "Required [map_script]", "{r}");
    let (st, r) = search(
        &s,
        "sm",
        req(json!({"map_script": "state.x = 1", "reduce_script": "return 1"})),
    );
    assert_eq!(st, 400);
    assert_eq!(
        r["error"]["failed_shards"][0]["reason"]["reason"], "[combine_script] must not be null: [p]",
        "{r}"
    );
    let (st, r) = search(
        &s,
        "sm",
        req(json!({"map_script": "state.x = 1", "combine_script": "return 1"})),
    );
    assert_eq!(st, 400);
    assert_eq!(
        r["error"]["failed_shards"][0]["reason"]["reason"], "[reduce_script] must not be null: [p]",
        "{r}"
    );
    let (st, r) = search(
        &s,
        "sm",
        req(
            json!({"map_script": {"source": "state.x = params.a", "params": {"a": 1}}, "combine_script": "return 1",
            "reduce_script": "return 1", "params": {"a": 2}}),
        ),
    );
    assert_eq!(st, 400);
    assert_eq!(
        r["error"]["failed_shards"][0]["reason"]["reason"],
        "Parameter name \"a\" used in both aggregation and script parameters",
        "{r}"
    );
}

#[test]
fn adjacency_matrix_parses_as_elasticsearch() {
    let s = index("am", 1, props(), &[json!({"k": "a"}), json!({"k": "b"})]);
    let am = |x: J| json!({"size": 0, "aggs": {"m": {"adjacency_matrix": x}}});
    let (st, r) = search(&s, "am", am(json!({"filters": [{"a": {"term": {"k": "a"}}}]})));
    assert_eq!(st, 400);
    assert_eq!(r["error"]["type"], "x_content_parse_exception");
    assert_eq!(
        r["error"]["caused_by"]["reason"],
        "[filters] doesn't support arrays. Use a single object with multiple fields."
    );
    let (st, r) = search(&s, "am", am(json!({"filters": {}})));
    assert_eq!(
        (st, &r["error"]["type"]),
        (500, &json!("illegal_state_exception")),
        "{r}"
    );
    assert_eq!(r["error"]["reason"], "[m] is missing : filters parameter");
    let (st, r) = search(
        &s,
        "am",
        am(json!({"filters": {"a": {"match_all": {}}}, "separator": 1})),
    );
    assert_eq!(st, 400);
    assert!(
        r["error"]["reason"]
            .as_str()
            .unwrap()
            .ends_with("[adjacency_matrix] separator doesn't support values of type: VALUE_NUMBER"),
        "{r}"
    );
    // keys in the order of Java strings (UTF-16 units): U+1F600 (a surrogate pair from 0xD83D) before U+FF5E
    let a = ok(
        &s,
        "am",
        am(json!({"filters": {"\u{1F600}": {"match_all": {}}, "\u{FF5E}": {"term": {"k": "a"}}}})),
    );
    let keys: Vec<&str> = a["m"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["key"].as_str().unwrap())
        .collect();
    assert_eq!(keys, ["\u{1F600}", "\u{1F600}&\u{FF5E}", "\u{FF5E}"]);
}

#[test]
fn random_sampler_scales_the_counts_of_centroids_and_matrices() {
    let docs: Vec<J> = (0..2000)
        .map(|i| json!({"v": (i % 10) as f64, "g": {"lat": 10.0, "lon": 20.0}}))
        .collect();
    let s = index(
        "rg",
        1,
        json!({"v": {"type": "double"}, "g": {"type": "geo_point"}}),
        &docs,
    );
    let a = ok(
        &s,
        "rg",
        json!({"size": 0, "aggs": {"r": {"random_sampler": {"probability": 0.5, "seed": 5, "shard_seed": 9},
            "aggs": {"g": {"geo_centroid": {"field": "g"}}, "m": {"matrix_stats": {"fields": ["v"]}}}}}}),
    );
    let twice = json!(a["r"]["doc_count"].as_u64().unwrap() * 2);
    assert_eq!(a["r"]["g"]["count"], twice, "{a}");
    assert_eq!(a["r"]["m"]["doc_count"], twice, "{a}");
    assert_eq!(a["r"]["m"]["fields"][0]["count"], twice, "{a}");
}
