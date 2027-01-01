//! Aggregations: what differed from Elasticsearch 9.5.7 in small ways, and what went wrong at the edges.
use crate::low_search_tests::{agg, index};
use crate::medium_tests::{call, good};
use serde_json::{json, Map, Value as J};

/// An answer without what is another every time; numbers as doubles.
fn kept(x: &J) -> J {
    match x {
        J::Object(o) => {
            let out = o
                .iter()
                .filter(|(k, _)| !matches!(k.as_str(), "took" | "_shards" | "timed_out" | "_index"));
            let out: Map<String, J> = out.map(|(k, v)| (k.clone(), kept(v))).collect();
            // (an answer without hits is kept without their number)
            let hits = |k: &str, v: &J| k != "hits" || v["hits"].as_array().is_none_or(|h| !h.is_empty());
            J::Object(out.into_iter().filter(|(k, v)| hits(k, v)).collect())
        }
        J::Array(l) => l.iter().map(kept).collect(),
        J::Number(n) => json!(n.as_f64()),
        x => x.clone(),
    }
}

/// The innermost reason of an error.
fn reason(r: &J) -> J {
    let (mut at, mut last) = (&r["error"], J::Null);
    while at.is_object() {
        if at["reason"].is_string() {
            last = at["reason"].clone();
        }
        at = match at["caused_by"].is_object() {
            true => &at["caused_by"],
            false => at.pointer("/failed_shards/0/reason").unwrap_or(&J::Null),
        };
    }
    last
}

/// The requests of a file of `testdata` (request, body, status, answer; `null`: only the status) get
/// the recorded answers of Elasticsearch 9.5.7. `known`: parts of bodies whose answer is known to differ,
/// with `~` before them where the status does too.
pub(crate) fn recorded(lines: &str, known: &[&str]) {
    let s = crate::oracle::server();
    let (mut wrong, mut seen) = (Vec::new(), 0);
    for line in lines.lines() {
        let case: J = crate::jsonin::from_str(line).unwrap();
        let (request, body) = (case[0].as_str().unwrap(), case[1].as_str().unwrap());
        let (status, r) = call(&s, &request.replace("%20", " "), body);
        let want = &case[3];
        // (the server takes no wildcard there, unless a setting allows it)
        if request.starts_with("DELETE /la_") && request.contains('*') {
            continue;
        }
        let has = |k: &str| body.contains(k) || request.contains(k);
        if want.is_null() || known.iter().any(|k| has(k.trim_start_matches('~'))) {
            let differs = known.iter().any(|k| k.strip_prefix('~').is_some_and(has));
            if status >= 500 && case[2].as_u64() < Some(500) || !differs && json!(status) != case[2] {
                wrong.push(format!("{request} {body}\n  ES {}\n  is {status} {r}", case[2]));
            }
            continue;
        }
        seen += 1;
        let is = match want {
            _ if status >= 400 && want["E"].is_string() => json!({ "E": reason(&r) }),
            _ if want["bulk"].is_array() => {
                let items = r["items"].as_array().into_iter().flatten();
                let of = |i: &J| {
                    i.as_object()
                        .and_then(|o| o.values().next())
                        .map(|i| i["status"].clone())
                };
                json!({"bulk": items.filter_map(of).collect::<Vec<_>>()})
            }
            _ => r,
        };
        if json!(status) != case[2] || kept(&is) != kept(want) {
            let (is, want) = (kept(&is), kept(want));
            wrong.push(format!("{request} {body}\n  ES {} {want}\n  is {status} {is}", case[2]));
        }
    }
    assert!(seen > 10);
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn aggregations_answer_as_elasticsearch_did() {
    let known = [
        // a class cast of Elasticsearch
        r#"~{"diversified_sampler":{"field":"k","missing":"a""#,
        r#"~{"diversified_sampler":{"field":"s2","missing":"5""#,
        // a null pointer of Elasticsearch: a range of texts and numbers
        r#"~[{"key":"q","to":"#,
        r#"~[{"from":-5,"to":"200"}]"#,
        r#"~{"key":"*-Infinity","from":"Infinity"}"#,
        // what is no number is none in JSON
        r#"[{"from":"NaN","to":"200"}]"#,
        r#"~{"metrics":{"script":"1"}"#,
        // it does not read its own format there
        r#"~"format":"yyyy/MM/dd","include":["2020/01/02"]"#,
        // the words, or the place in the request, differ
        r#""bounds":{"wkt":"POINT (1 2)"}"#,
        r#""ranges":[5]"#,
        r#""jlh":5"#,
        r#""gnd":null"#,
        r#"{"rate":{"field":5}}"#,
        r#"{"rate":{"field":["n"]}}"#,
        r#""missing":{"n":[7]}"#,
        r#""metrics":["n"]"#,
        r#"LINESTRING (1 2, 3 4)"#,
        r#""p":"U4PRUY""#,
        r#""include":["2020-01-02"]"#,
        r#""bounds":{"wkt":"BBOX (0, 10, 0, 10)"}"#,
        r#""bounds":5"#,
        r#""bounds":{"top":"x""#,
        r#"{"field":"n","missing":4},"sort":{"k":"asc"}"#,
        // it takes bounds without one corner, and a null pointer and a count of none for a field nobody has
        r#"~"bounds":{"top":10,"left":0,"right":10}"#,
        r#"~"random_sampler":{"probability":1,"seed":7}"#,
    ];
    recorded(include_str!("testdata/es_recorded_low_aggs.jsonl"), &known);
}

#[test]
fn documents_answer_as_elasticsearch_did() {
    let known = [
        // the words differ
        r#"{"g":"POLYGON ((0 0, 1 0, 1 1, 0 1))"}"#,
        r#"{"n":"1e400"}"#,
        r#"{"r":{"a":"abc"}}"#,
        r#"["2024x01x02"]"#,
        "garbage",
        r#"{"n":"asc"}],"search_after":["2024-01-02"]"#,
        r#""is_write_index":"yes"}}]"#,
        // the order of two blocks
        r#"{"n":1}"#,
    ];
    recorded(include_str!("testdata/es_recorded_low_index.jsonl"), &known);
}

#[test]
fn mappings_answer_as_elasticsearch_did() {
    let known = [
        // not supported
        r#"~"dynamic":"runtime""#,
        r#"~{"_source":{"excludes":["log0.*"]}"#,
        // a class cast of Elasticsearch
        r#""mapping":5"#,
        r#"[5]"#,
        r#"[{"a":5}]"#,
        // the words differ
        r#"{"g":{"type":"binary"}}"#,
        r#""path_match":"(""#,
        r#""null_value":1e30"#,
        r#""null_value":"abc""#,
        // it shows an empty `locale` there
        "GET /la_m44/_mapping",
    ];
    recorded(include_str!("testdata/es_recorded_low_mapping.jsonl"), &known);
}

/// Scripts of aggregations, fields and sorts over values of `unsigned_long` above the longs, and over versions.
#[test]
fn scripts_over_large_numbers_and_versions_answer_as_elasticsearch_did() {
    let known = [
        // `_value` of these two fields is a double with a text of its own there, and the value as it is stored
        r#"{"field": "u", "script": {"source": "_value"}}"#,
        r#"{"terms": {"field": "v", "script": {"source": "_value"}}}"#,
    ];
    recorded(include_str!("testdata/es_recorded_low_scripts.jsonl"), &known);
}

/// The hits of many buckets on objects two levels down are read without a list of all the objects for each of them.
#[test]
fn hits_of_nested_buckets_do_not_join_all_objects_again() {
    let s = crate::oracle::server();
    let of = json!({"nested": {"type": "nested", "properties": {"b": {"type": "nested", "properties":
        {"c": {"type": "nested", "properties": {"k": {"type": "keyword"}}}}}}}});
    // (a number of objects no other test has)
    let docs: Vec<J> = (0..67)
        .map(|i| {
            let c: Vec<J> = (0..19).map(|n| json!({"k": format!("k{}", i * 19 + n)})).collect();
            json!({"nested": {"b": {"c": c}}})
        })
        .collect();
    index(&s, "deep", of, &docs);
    let hits = json!({"terms": {"field": "nested.b.c.k", "size": 300}, "aggs": {"h": {"top_hits": {"size": 1}}}});
    let down = json!({"nested": {"path": "nested.b.c"}, "aggs": {"t": hits}});
    let r = agg(&s, "deep", json!({"nested": {"path": "nested"}, "aggs": {"c": down}}));
    let buckets = r["c"]["t"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 300);
    for b in buckets {
        let hit = &b["h"]["hits"]["hits"][0];
        assert_eq!(hit["_source"]["k"], b["key"], "{b}");
    }
    let joined = crate::nested::JOINED
        .lock()
        .unwrap()
        .iter()
        .filter(|n| **n == 67 * 19)
        .count();
    assert!(joined < 10, "{joined} lists of all the objects");
}

/// A histogram with nearly a bucket for each row is not counted bucket by bucket in the index of the values.
#[test]
fn a_histogram_of_few_rows_a_bucket_walks_the_blocks() {
    use std::sync::atomic::Ordering::Relaxed;
    let s = crate::oracle::server();
    let docs: Vec<J> = (0..12_000u64).map(|i| json!({"n": i * 7919 % 48_611})).collect();
    index(&s, "fine", json!({"n": {"type": "long"}}), &docs);
    good(&s, "POST /fine/_forcemerge?max_num_segments=1", "");
    let left = || crate::aggs::block_cov::VIX_LEFT.load(Relaxed);
    let before = left();
    let fine = json!({"histogram": {"field": "n", "interval": 4, "min_doc_count": 1}});
    let is = agg(&s, "fine", fine.clone());
    assert!(left() > before);
    let want = crate::exec::with_legacy(true, || agg(&s, "fine", fine));
    assert_eq!(is, want);
    let n: u64 = is["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["doc_count"].as_u64().unwrap())
        .sum();
    assert_eq!(n, 12_000);
}
