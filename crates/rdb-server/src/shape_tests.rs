//! End-to-end checks of query and aggregation shapes of an agent-log workload (flat documents with keyword,
//! numeric, date and boolean fields): results as ES gives them, and the same through the legacy executor and
//! the clause executor.

use crate::oracle::{http, server};
use serde_json::{json, Value as J};

const IX: &str = "/xb";

/// A server holding `docs` in two segments (a refresh in the middle) plus one deleted document.
fn setup(docs: &[J]) -> crate::api::Server {
    let s = server();
    let mapping = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {
        "model": {"type": "keyword"}, "status": {"type": "keyword"}, "top_doc": {"type": "keyword"},
        "lower": {"type": "keyword", "normalizer": "lowercase"},
        "latency_ms": {"type": "long"}, "cost_usd": {"type": "double"}, "cache_hit": {"type": "boolean"}
    }}});
    let (st, r) = http(&s, "PUT", IX, mapping.to_string().as_bytes());
    assert_eq!(st, 200, "{r}");
    let half = docs.len() / 2;
    for (part, range) in [(0, 0..half), (1, half..docs.len())] {
        let mut b = String::new();
        for i in range {
            b.push_str(&json!({"index": {"_id": i.to_string()}}).to_string());
            b.push('\n');
            b.push_str(&docs[i].to_string());
            b.push('\n');
        }
        if part == 1 {
            b.push_str("{\"delete\": {\"_id\": \"0\"}}\n");
        }
        let (st, r) = http(&s, "POST", &format!("{IX}/_bulk"), b.as_bytes());
        assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
        let (st, _) = http(&s, "POST", &format!("{IX}/_refresh"), b"");
        assert_eq!(st, 200);
    }
    s
}

fn docs(n: usize) -> Vec<J> {
    let models = [
        "claude-haiku-4-5",
        "claude-haiku-4-6",
        "claude-sonnet-4-5",
        "gpt-4o",
        "claude-haiku-4",
    ];
    let statuses = ["ok", "ok", "ok", "error", "timeout"];
    let tops = ["runbook/a", "runbook/b", "faq/x", "Runbook/c", "runbooks"];
    (0..n)
        .map(|i| {
            let mut d = json!({
                "model": models[i % 5],
                "status": statuses[(i / 3) % 5],
                "top_doc": tops[(i / 7) % 5],
                "lower": tops[(i / 2) % 5],
                "latency_ms": (i * 37) % 2000,
                "cache_hit": i % 4 == 0,
            });
            if i % 6 != 0 {
                d["cost_usd"] = json!((i % 100) as f64 / 10.0);
            }
            d
        })
        .collect()
}

/// Runs `body` with both executors, checks they agree (`took` ignored), returns the response.
fn search(s: &crate::api::Server, body: &J) -> J {
    let path = format!("{IX}/_search");
    let bytes = body.to_string().into_bytes();
    let (sa, mut a) = crate::exec::with_legacy(true, || http(s, "POST", &path, &bytes));
    let (sb, mut b) = crate::exec::with_legacy(false, || http(s, "POST", &path, &bytes));
    assert_eq!((sa, sb), (200, 200), "{body}\n{a}\n{b}");
    a.as_object_mut().map(|o| o.remove("took"));
    b.as_object_mut().map(|o| o.remove("took"));
    assert_eq!(a, b, "executors differ for {body}");
    a
}

fn total(r: &J) -> u64 {
    r["hits"]["total"]["value"].as_u64().expect("total")
}

fn ids(r: &J) -> Vec<String> {
    r["hits"]["hits"]
        .as_array()
        .expect("hits")
        .iter()
        .map(|h| h["_id"].as_str().expect("id").to_string())
        .collect()
}

#[test]
fn match_bool_prefix_on_keyword_is_a_prefix_query() {
    let d = docs(200);
    let s = setup(&d);
    let r = search(
        &s,
        &json!({"query": {"match_bool_prefix": {"top_doc": "runbook"}}, "size": 3}),
    );
    // "runbook/a", "runbook/b", "runbooks" (not "Runbook/c": no normalizer); doc 0 is deleted
    let want = (1..200).filter(|i| ![2, 3].contains(&((i / 7) % 5))).count() as u64;
    assert_eq!(total(&r), want);
    assert_eq!(r["hits"]["max_score"], json!(1.0));
    let r = search(
        &s,
        &json!({"query": {"match_bool_prefix": {"top_doc": {"query": "runbook/", "boost": 2.5}}}}),
    );
    assert_eq!(total(&r), (1..200).filter(|i| (i / 7) % 5 < 2).count() as u64);
    assert_eq!(r["hits"]["hits"][0]["_score"], json!(2.5));
    // the normalizer applies to the query text
    let r = search(&s, &json!({"query": {"match_bool_prefix": {"lower": "RUNBOOK/"}}}));
    assert_eq!(
        total(&r),
        (1..200).filter(|i| ![2, 4].contains(&((i / 2) % 5))).count() as u64
    );
    // multi_match of type bool_prefix over keyword fields
    let r = search(
        &s,
        &json!({"query": {"multi_match": {"query": "faq", "type": "bool_prefix", "fields": ["top_doc"]}}}),
    );
    assert_eq!(total(&r), (1..200).filter(|i| (i / 7) % 5 == 2).count() as u64);
    let r = search(&s, &json!({"query": {"match_bool_prefix": {"top_doc": "nothing"}}}));
    assert_eq!(total(&r), 0);
    let _ = ids(&r);
}

#[test]
fn bool_with_constant_parts_stops_at_its_score_bound() {
    let d = docs(3000);
    let s = setup(&d);
    let bool_q = |should: J, boost: f32| {
        json!({"bool": {
            "must": [{"match": {"status": "ok"}}],
            "filter": [{"range": {"latency_ms": {"lte": 1000}}}],
            "should": should,
            "must_not": [{"term": {"cache_hit": true}}],
            "boost": boost
        }})
    };
    let want = |i: usize| {
        let x = &d[i];
        i != 0 && x["status"] == "ok" && x["latency_ms"].as_u64().unwrap() <= 1000 && x["cache_hit"] == false
    };
    let n = (0..3000).filter(|&i| want(i)).count() as u64;
    for (should, boost) in [
        (json!([{"term": {"model": "claude-haiku-4-5"}}]), 1.0),
        (
            json!([{"term": {"model": "claude-haiku-4-5"}}, {"term": {"top_doc": "faq/x"}}]),
            2.0,
        ),
        (json!([{"match": {"model": "gpt-4o"}}]), 0.0),
        // rare optional matches far from the first rows
        (
            json!([{"range": {"latency_ms": {"gte": 990, "boost": 3.0}}}, {"term": {"model": "gpt-4o"}}]),
            1.0,
        ),
        (json!([]), 1.0),
    ] {
        // what each optional clause adds to the score of a document, asked for on its own
        let adds: Vec<(J, f64)> = (should.as_array().unwrap().iter())
            .map(|c| {
                let r = search(&s, &json!({"query": c, "size": 1}));
                (c.clone(), r["hits"]["max_score"].as_f64().unwrap() * boost as f64)
            })
            .collect();
        let has = |x: &J, c: &J| {
            let (_, of) = c.as_object().unwrap().iter().next().unwrap();
            let (field, v) = of.as_object().unwrap().iter().next().unwrap();
            match v.get("gte") {
                Some(least) => x[field].as_u64() >= least.as_u64(),
                None => x[field] == *v,
            }
        };
        let optional = |x: &J| adds.iter().filter(|(c, _)| has(x, c)).fold(0.0, |all, (_, s)| all + s);
        for (size, track) in [(10, json!(true)), (3, json!(10)), (1, json!(false)), (200, json!(true))] {
            let body = json!({"query": bool_q(should.clone(), boost), "size": size, "track_total_hits": track});
            let r = search(&s, &body);
            if track == json!(true) {
                assert_eq!(total(&r), n, "{body}");
            }
            // the best rows match the optional clauses: ties broken by document order
            let mut best: Vec<(f64, usize)> = (0..3000).filter(|&i| want(i)).map(|i| (optional(&d[i]), i)).collect();
            best.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
            let best: Vec<String> = best[..size].iter().map(|b| b.1.to_string()).collect();
            assert_eq!(ids(&r), best, "{body}");
        }
    }
}

#[test]
fn bool_of_constant_parts_counts_from_rows() {
    let d = docs(3000);
    let s = setup(&d);
    let cnt = |f: &dyn Fn(&J) -> bool| (1..3000).filter(|&i| f(&d[i])).count() as u64;
    let lat = |x: &J| x["latency_ms"].as_u64().unwrap();
    let cases: Vec<(J, u64)> = vec![
        // optional clauses only: one of them
        (
            json!({"bool": {"should": [{"term": {"model": "gpt-4o"}}, {"term": {"status": "error"}}]}}),
            cnt(&|x| x["model"] == "gpt-4o" || x["status"] == "error"),
        ),
        // only exclusions: every other live row
        (
            json!({"bool": {"must_not": [{"term": {"cache_hit": true}}, {"range": {"latency_ms": {"gt": 1500}}}]}}),
            cnt(&|x| x["cache_hit"] == false && lat(x) <= 1500),
        ),
        // a filter with a required optional clause
        (
            json!({"bool": {"filter": [{"range": {"latency_ms": {"lt": 700}}}],
                "should": [{"term": {"model": "gpt-4o"}}, {"match": {"top_doc": "faq/x"}}], "minimum_should_match": 1}}),
            cnt(&|x| lat(x) < 700 && (x["model"] == "gpt-4o" || x["top_doc"] == "faq/x")),
        ),
        // two required optional clauses: counted by the scorer
        (
            json!({"bool": {"must": [{"term": {"status": "ok"}}],
                "should": [{"term": {"model": "gpt-4o"}}, {"term": {"cache_hit": true}}, {"term": {"top_doc": "faq/x"}}],
                "minimum_should_match": 2}}),
            cnt(&|x| {
                x["status"] == "ok"
                    && [x["model"] == "gpt-4o", x["cache_hit"] == true, x["top_doc"] == "faq/x"]
                        .iter()
                        .filter(|b| **b)
                        .count()
                        >= 2
            }),
        ),
        // nothing matches the required clauses
        (
            json!({"bool": {"must": [{"term": {"status": "nope"}}], "should": [{"term": {"model": "gpt-4o"}}]}}),
            0,
        ),
    ];
    for (q, n) in cases {
        for (size, track) in [(10, json!(true)), (5, json!(100)), (1000, json!(true))] {
            let body = json!({"query": q, "size": size, "track_total_hits": track});
            let r = search(&s, &body);
            if track == json!(true) {
                assert_eq!(total(&r), n, "{body}");
            }
            assert_eq!(ids(&r).len() as u64, n.min(size), "{body}");
        }
    }
}

#[test]
fn fuzzy_on_keyword_scores_by_expanded_term() {
    let mut d = docs(3000);
    d.push(json!({"model": "claude-haiku-4-7", "status": "ok"}));
    d.push(json!({"model": "claude-haikv-4-6", "status": "ok"}));
    let s = setup(&d);
    for fuzzy in [
        json!({"model": {"value": "claude-haiku-4-6", "fuzziness": 1}}),
        json!({"model": {"value": "claude-haiku-4-6", "fuzziness": 2, "boost": 1.5}}),
        json!({"model": {"value": "claude-haiku-4-6", "fuzziness": "AUTO", "prefix_length": 14}}),
        json!({"model": {"value": "claude-haiku-4-6", "fuzziness": 2, "max_expansions": 1}}),
        json!({"model": {"value": "gpt-4", "fuzziness": 1, "transpositions": false}}),
        json!({"model": {"value": "nothing-like-it", "fuzziness": 1}}),
        json!({"status": "ko"}),
    ] {
        for (size, track) in [(10, json!(true)), (3, json!(5)), (2000, json!(false))] {
            let body = json!({"query": {"fuzzy": fuzzy}, "size": size, "track_total_hits": track});
            search(&s, &body);
            let body = json!({"query": {"bool": {"must": [{"fuzzy": fuzzy}], "should": [{"term": {"top_doc": "faq/x"}}]}},
                "size": size, "track_total_hits": track});
            search(&s, &body);
        }
    }
    let r = search(
        &s,
        &json!({"query": {"fuzzy": {"model": {"value": "claude-haiku-4-6", "fuzziness": 1}}}}),
    );
    // "claude-haiku-4-5", "claude-haiku-4-6", "claude-haiku-4-7", "claude-haikv-4-6" (not "claude-haiku-4": two edits)
    assert_eq!(total(&r), (1..3000).filter(|i| i % 5 < 2).count() as u64 + 2);
}

#[test]
fn fuzzy_on_multi_valued_keyword_keeps_the_legacy_scores() {
    let mut d = docs(40);
    d.push(json!({"model": ["claude-haiku-4-6", "claude-haiku-4-5"]}));
    let s = setup(&d);
    let r = search(
        &s,
        &json!({"query": {"fuzzy": {"model": {"value": "claude-haiku-4-6", "fuzziness": 1}}}}),
    );
    assert_eq!(ids(&r)[0], "40", "two expanded terms of one row add up");
}

#[test]
fn global_aggregation_over_every_live_row() {
    let mut d = docs(3000);
    // a document without most fields, and one with only a cost
    d.push(json!({"status": "error"}));
    d.push(json!({"cost_usd": 1.5}));
    let s = setup(&d);
    let live = |f: &dyn Fn(&J) -> bool| (1..d.len()).filter(|&i| f(&d[i])).count() as u64;
    // global under a query: every live document
    let r = search(
        &s,
        &json!({"size": 0, "query": {"term": {"status": "error"}}, "track_total_hits": true,
        "aggs": {"all": {"global": {}, "aggs": {
            "c": {"value_count": {"field": "model"}},
            "lat": {"stats": {"field": "latency_ms"}},
            "by": {"terms": {"field": "status"}},
            "ok": {"filter": {"term": {"status": "ok"}}}
        }}}}),
    );
    assert_eq!(r["aggregations"]["all"]["doc_count"], json!(live(&|_| true)));
    assert_eq!(
        r["aggregations"]["all"]["c"]["value"],
        json!(live(&|x| x.get("model").is_some()))
    );
    assert_eq!(total(&r), live(&|x| x["status"] == "error"));
    // global without sub-aggregations, and next to a query aggregation
    let r = search(
        &s,
        &json!({"size": 0, "query": {"range": {"latency_ms": {"lt": 10}}},
            "aggs": {"all": {"global": {}}, "m": {"terms": {"field": "model"}}}}),
    );
    assert_eq!(r["aggregations"]["all"]["doc_count"], json!(live(&|_| true)));
}

#[test]
fn missing_and_filters_aggregations() {
    let mut d = docs(3000);
    d.push(json!({"status": "error"}));
    d.push(json!({"cost_usd": 1.5}));
    let s = setup(&d);
    let live = |f: &dyn Fn(&J) -> bool| (1..d.len()).filter(|&i| f(&d[i])).count() as u64;
    // missing: keyword, double, with sub-aggregations, under a query
    for (field, q) in [
        ("cost_usd", json!({"match_all": {}})),
        ("model", json!({"match_all": {}})),
        ("cost_usd", json!({"term": {"status": "ok"}})),
        ("latency_ms", json!({"range": {"latency_ms": {"gte": 0}}})),
        ("no_such_field", json!({"match_all": {}})),
    ] {
        let r = search(
            &s,
            &json!({"size": 0, "query": q, "aggs": {
                "m": {"missing": {"field": field}},
                "ms": {"missing": {"field": field}, "aggs": {"a": {"avg": {"field": "latency_ms"}}, "t": {"terms": {"field": "status"}}}},
                "mv": {"missing": {"field": field, "missing": "x"}}
            }}),
        );
        if q == json!({"match_all": {}}) {
            let want = live(&|x| x.get(field).is_none());
            assert_eq!(r["aggregations"]["m"]["doc_count"], json!(want), "{field}");
            assert_eq!(r["aggregations"]["ms"]["doc_count"], json!(want), "{field}");
        }
        assert_eq!(r["aggregations"]["mv"]["doc_count"], json!(0));
    }
    // filters: counts only, with a sub-aggregation, anonymous, under a query
    for q in [json!({"match_all": {}}), json!({"range": {"latency_ms": {"lte": 900}}})] {
        let r = search(
            &s,
            &json!({"size": 0, "query": q, "aggs": {
                "f": {"filters": {"filters": {"ok": {"term": {"status": "ok"}}, "err": {"term": {"status": "error"}},
                    "none": {"term": {"status": "nope"}}}}},
                "fs": {"filters": {"filters": [{"term": {"status": "ok"}}, {"range": {"latency_ms": {"lt": 300}}}]},
                    "aggs": {"c": {"sum": {"field": "latency_ms"}}}},
                "one": {"filter": {"term": {"model": "gpt-4o"}}}
            }}),
        );
        if q == json!({"match_all": {}}) {
            assert_eq!(
                r["aggregations"]["f"]["buckets"]["ok"]["doc_count"],
                json!(live(&|x| x["status"] == "ok"))
            );
            assert_eq!(
                r["aggregations"]["f"]["buckets"]["err"]["doc_count"],
                json!(live(&|x| x["status"] == "error"))
            );
            assert_eq!(r["aggregations"]["f"]["buckets"]["none"]["doc_count"], json!(0));
            assert_eq!(
                r["aggregations"]["one"]["doc_count"],
                json!(live(&|x| x["model"] == "gpt-4o"))
            );
        }
    }
}

#[test]
fn missing_aggregation_on_multi_valued_and_partly_mapped_fields() {
    let mut d = docs(50);
    d.push(json!({"model": ["a", "b"], "status": "ok"}));
    d.push(json!({"model": [], "status": "ok"}));
    let s = setup(&d);
    let r = search(&s, &json!({"size": 0, "aggs": {"m": {"missing": {"field": "model"}}}}));
    assert_eq!(r["aggregations"]["m"]["doc_count"], json!(1));
    let r = search(
        &s,
        &json!({"size": 0, "aggs": {"m": {"missing": {"field": "cost_usd"}}}}),
    );
    assert_eq!(
        r["aggregations"]["m"]["doc_count"],
        json!((1..d.len()).filter(|&i| d[i].get("cost_usd").is_none()).count())
    );
}

#[test]
fn multi_term_queries_on_keyword_are_native_and_equal_legacy() {
    let mut d = docs(300);
    d.push(json!({"model": ["claude-x", "gpt-5"], "status": "ok", "top_doc": "runbook/z"}));
    d.push(json!({"model": ["gpt-5", "zeta\u{ff}"], "status": "ok"}));
    let s = setup(&d);
    let n = d.len();
    let models = |i: usize| -> Vec<String> {
        match &d[i]["model"] {
            J::String(m) => vec![m.clone()],
            J::Array(a) => a.iter().map(|m| m.as_str().unwrap().to_string()).collect(),
            _ => vec![],
        }
    };
    let count = |f: &dyn Fn(&str) -> bool| (1..n).filter(|&i| models(i).iter().any(|m| f(m))).count() as u64;
    let cases: Vec<(J, u64)> = vec![
        (
            json!({"prefix": {"model": "claude-"}}),
            count(&|m| m.starts_with("claude-")),
        ),
        (
            json!({"prefix": {"model": "claude-haiku-4"}}),
            count(&|m| m.starts_with("claude-haiku-4")),
        ),
        (json!({"prefix": {"model": ""}}), count(&|_| true)),
        (json!({"prefix": {"model": "zeta\u{ff}"}}), 1),
        (json!({"prefix": {"model": "nothing"}}), 0),
        (
            json!({"prefix": {"model": {"value": "CLAUDE-H", "case_insensitive": true}}}),
            count(&|m| m.starts_with("claude-h")),
        ),
        (
            json!({"wildcard": {"model": "claude-*-4-5"}}),
            count(&|m| m.starts_with("claude-") && m.ends_with("-4-5")),
        ),
        (
            json!({"wildcard": {"model": {"value": "*5"}}}),
            count(&|m| m.ends_with('5')),
        ),
        (
            json!({"wildcard": {"model": "g?t-*"}}),
            count(&|m| m.starts_with("gpt-")),
        ),
        (
            json!({"regexp": {"model": "claude-[a-z]+.*"}}),
            count(&|m| m.starts_with("claude-") && m.len() > 7),
        ),
        (
            json!({"regexp": {"model": "(gpt|zeta).*"}}),
            count(&|m| m.starts_with("gpt") || m.starts_with("zeta")),
        ),
        (
            json!({"match_bool_prefix": {"model": "claude-s"}}),
            count(&|m| m.starts_with("claude-s")),
        ),
    ];
    for (q, want) in cases {
        for extra in [
            json!({}),
            json!({"track_total_hits": true}),
            json!({"track_total_hits": 7}),
        ] {
            let mut body = json!({"query": q.clone(), "size": 5});
            for (k, v) in extra.as_object().unwrap() {
                body[k] = v.clone();
            }
            let r = search(&s, &body);
            let tth = extra.get("track_total_hits");
            if tth == Some(&json!(7)) && want > 7 {
                assert_eq!(r["hits"]["total"], json!({"value": 7, "relation": "gte"}), "{body}");
            } else {
                assert_eq!(total(&r), want, "{body}");
            }
            if want > 0 {
                assert_eq!(r["hits"]["max_score"], json!(1.0), "{body}");
            }
        }
        // scored inside a bool, as a filter, with a boost, sorted, with aggregations
        let mut boosted = q.clone();
        let (kind, inner) = boosted.as_object_mut().unwrap().iter_mut().next().unwrap();
        let kind = kind.clone();
        let (_, v) = inner.as_object_mut().unwrap().iter_mut().next().unwrap();
        if !v.is_object() {
            *v = json!({if kind == "match_bool_prefix" { "query" } else { "value" }: v.clone()});
        }
        v["boost"] = json!(2.5);
        for body in [
            json!({"query": boosted, "size": 3}),
            json!({"query": {"bool": {"must": [q.clone()], "should": [{"term": {"status": "ok"}}]}}, "size": 4}),
            json!({"query": {"bool": {"filter": [q.clone()], "must_not": [{"term": {"status": "error"}}]}}, "track_total_hits": true}),
            json!({"query": q.clone(), "sort": [{"latency_ms": "desc"}], "size": 3}),
            json!({"query": q.clone(), "size": 0, "aggs": {"m": {"terms": {"field": "model"}}, "s": {"sum": {"field": "latency_ms"}}}}),
            json!({"query": {"constant_score": {"filter": q.clone(), "boost": 3}}, "size": 2}),
        ] {
            search(&s, &body);
        }
    }
}

/// The value of aggregation `name` in a response, under `filter` bucket `f` when given.
fn agg_val<'a>(r: &'a J, f: Option<&str>, name: &str) -> &'a J {
    match f {
        Some(f) => &r["aggregations"][f][name],
        None => &r["aggregations"][name],
    }
}

#[test]
fn stats_percentiles_and_cardinality_equal_the_row_by_row_collectors() {
    // values whose squares (and sums) stay exact, then some that leave the exact range: both paths
    for big in [false, true] {
        let mut d = docs(400);
        if big {
            for (i, x) in d.iter_mut().enumerate() {
                if i % 3 == 0 {
                    x["latency_ms"] = json!(300_000_000i64 + i as i64 * 7919);
                }
                if i % 5 == 0 {
                    x["latency_ms"] = json!(-(1i64 << 40) - i as i64);
                }
            }
        }
        d.push(json!({"status": "ok"}));
        let s = setup(&d);
        let metrics = json!({
            "es": {"extended_stats": {"field": "latency_ms"}},
            "esd": {"extended_stats": {"field": "cost_usd", "sigma": 1.5}},
            "p": {"percentiles": {"field": "latency_ms", "percents": [1, 50, 95, 99.9]}},
            "pd": {"percentiles": {"field": "cost_usd"}},
            "pr": {"percentile_ranks": {"field": "latency_ms", "values": [200, 500, 1900]}},
            "mad": {"median_absolute_deviation": {"field": "latency_ms"}},
            "madd": {"median_absolute_deviation": {"field": "cost_usd", "compression": 50}},
            "c": {"cardinality": {"field": "top_doc"}},
            "cm": {"cardinality": {"field": "model"}},
            "sum": {"sum": {"field": "cost_usd"}},
            "st": {"stats": {"field": "cost_usd"}},
        });
        for q in [
            json!({"match_all": {}}),
            json!({"term": {"status": "ok"}}),
            json!({"range": {"latency_ms": {"gte": 100}}}),
        ] {
            let mut aggs = metrics.clone();
            // the same metrics below a filter that takes every row: collected row by row
            aggs["all"] = json!({"filter": {"match_all": {}}, "aggs": metrics.clone()});
            let r = search(&s, &json!({"size": 0, "query": q, "aggs": aggs}));
            for name in metrics.as_object().unwrap().keys() {
                assert_eq!(
                    agg_val(&r, None, name),
                    agg_val(&r, Some("all"), name),
                    "{name} under {q}"
                );
            }
            if q == json!({"match_all": {}}) {
                let n = (1..d.len()).filter(|&i| d[i].get("latency_ms").is_some()).count();
                assert_eq!(r["aggregations"]["es"]["count"], json!(n));
                assert_eq!(r["aggregations"]["c"]["value"], json!(5));
            }
        }
    }
}

#[test]
fn percentiles_over_a_whole_segment_equal_the_row_by_row_collectors() {
    // the second segment: every row live and with a value (the run of longs is added at once)
    let d = docs(3000);
    let s = setup(&d);
    let metrics = json!({
        "p": {"percentiles": {"field": "latency_ms", "tdigest": {"compression": 20}}},
        "p100": {"percentiles": {"field": "latency_ms", "percents": [0, 1, 50, 99.9, 100]}},
        "pr": {"percentile_ranks": {"field": "latency_ms", "values": [3, 500, 1999]}},
        "mad": {"median_absolute_deviation": {"field": "latency_ms", "compression": 15}}
    });
    let mut aggs = metrics.clone();
    aggs["all"] = json!({"filter": {"match_all": {}}, "aggs": metrics.clone()});
    let r = search(&s, &json!({"size": 0, "aggs": aggs}));
    for name in metrics.as_object().unwrap().keys() {
        assert_eq!(agg_val(&r, None, name), agg_val(&r, Some("all"), name), "{name}");
    }
}

#[test]
fn terms_with_percentiles_equal_the_row_by_row_collectors() {
    // enough values per bucket for the digests to fold (compression 20 keeps 400 values exactly)
    let mut d = docs(3000);
    d.push(json!({"status": "ok"}));
    let s = setup(&d);
    let terms = json!({"terms": {"field": "model"}, "aggs": {
        "p": {"percentiles": {"field": "latency_ms", "tdigest": {"compression": 20}}},
        "pd": {"percentiles": {"field": "cost_usd", "percents": [5, 50, 99]}},
        "pr": {"percentile_ranks": {"field": "cost_usd", "values": [1, 5]}},
        "m": {"avg": {"field": "latency_ms"}}
    }});
    for q in [json!({"match_all": {}}), json!({"range": {"latency_ms": {"gte": 100}}})] {
        // the same terms below a filter that takes every row: collected row by row
        let aggs = json!({"t": terms, "all": {"filter": {"match_all": {}}, "aggs": {"t": terms}}});
        let r = search(&s, &json!({"size": 0, "query": q, "aggs": aggs}));
        let b = r["aggregations"]["t"]["buckets"].as_array().unwrap();
        assert_eq!(b.len(), 5, "{r}");
        assert_eq!(agg_val(&r, None, "t"), agg_val(&r, Some("all"), "t"), "under {q}");
    }
}

#[test]
fn adjacency_matrix_buckets_by_key() {
    let d = docs(120);
    let s = setup(&d);
    let live = |f: &dyn Fn(&J) -> bool| (1..d.len()).filter(|&i| f(&d[i])).count() as u64;
    let ok = |x: &J| x["status"] == "ok";
    let fast = |x: &J| x["latency_ms"].as_u64().unwrap() < 100;
    let gpt = |x: &J| x["model"] == "gpt-4o";
    let r = search(
        &s,
        &json!({"size": 0, "aggs": {"a": {"adjacency_matrix": {"filters": {
            "ok": {"term": {"status": "ok"}},
            "fast": {"range": {"latency_ms": {"lt": 100}}},
            "gpt": {"term": {"model": "gpt-4o"}},
            "none": {"term": {"model": "nothing"}}
        }}, "aggs": {"c": {"sum": {"field": "latency_ms"}}}}}}),
    );
    let b = r["aggregations"]["a"]["buckets"].as_array().unwrap();
    let mut want = vec![
        ("fast", live(&fast)),
        ("fast&gpt", live(&|x| fast(x) && gpt(x))),
        ("fast&ok", live(&|x| fast(x) && ok(x))),
        ("gpt", live(&gpt)),
        ("gpt&ok", live(&|x| gpt(x) && ok(x))),
        ("ok", live(&ok)),
    ];
    want.retain(|w| w.1 > 0);
    let got: Vec<(String, u64)> = b
        .iter()
        .map(|x| (x["key"].as_str().unwrap().to_string(), x["doc_count"].as_u64().unwrap()))
        .collect();
    assert_eq!(got, want.iter().map(|(k, n)| (k.to_string(), *n)).collect::<Vec<_>>());
    let sum_ok: u64 = (1..d.len())
        .filter(|&i| ok(&d[i]))
        .map(|i| d[i]["latency_ms"].as_u64().unwrap())
        .sum();
    let okb = b.iter().find(|x| x["key"] == "ok").unwrap();
    assert_eq!(okb["c"]["value"], json!(sum_ok as f64));
    // a separator of its own, under a query
    let r = search(
        &s,
        &json!({"size": 0, "query": {"term": {"status": "ok"}}, "aggs": {"a": {"adjacency_matrix": {"separator": "|",
            "filters": {"b": {"term": {"model": "gpt-4o"}}, "a": {"range": {"latency_ms": {"lt": 100}}}}}}}}),
    );
    let keys: Vec<&str> = r["aggregations"]["a"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["key"].as_str().unwrap())
        .collect();
    assert_eq!(keys.first(), Some(&"a"));
    assert!(keys.iter().all(|k| ["a", "a|b", "b"].contains(k)), "{keys:?}");
    let (st, _) = http(
        &s,
        "POST",
        &format!("{IX}/_search"),
        br#"{"aggs": {"a": {"adjacency_matrix": {"filters": [{"match_all": {}}]}}}}"#,
    );
    assert_eq!(st, 400);
}

#[test]
fn query_string_over_keyword_fields_equals_legacy() {
    let d = docs(250);
    let s = setup(&d);
    for q in [
        json!({"query_string": {"query": "model:claude-haiku-4-5 AND status:ok"}}),
        json!({"query_string": {"query": "model:claude-haiku-4-5 OR status:error^2"}}),
        json!({"query_string": {"query": "model:claude-h* -status:ok"}}),
        json!({"query_string": {"query": "claude-haiku-4-5", "fields": ["model", "top_doc^3"]}}),
        json!({"simple_query_string": {"query": "ok", "fields": ["status"]}}),
        json!({"simple_query_string": {"query": "ok | error", "fields": ["status", "model"]}}),
        json!({"simple_query_string": {"query": "gpt-4o +ok", "fields": ["status", "model"], "default_operator": "and"}}),
    ] {
        for extra in [
            json!({}),
            json!({"track_total_hits": true}),
            json!({"track_total_hits": 3}),
        ] {
            let mut body = json!({"query": q.clone(), "size": 7});
            for (k, v) in extra.as_object().unwrap() {
                body[k] = v.clone();
            }
            search(&s, &body);
        }
    }
}

#[test]
fn scripted_metric_runs_init_map_combine_and_reduce() {
    let d = docs(120);
    let s = setup(&d);
    let lat = |i: usize| d[i]["latency_ms"].as_u64().unwrap() as f64;
    let want_all: f64 = (1..d.len()).map(lat).sum();
    let want_ok: f64 = (1..d.len()).filter(|&i| d[i]["status"] == "ok").map(lat).sum();
    let r = search(
        &s,
        &json!({"size": 0, "aggs": {"p": {"scripted_metric": {
            "init_script": "state.t = []",
            "map_script": "if (doc['status'].value == params.st) { state.t.add(doc['latency_ms'].value * params.k) }",
            "combine_script": "double s = 0; for (x in state.t) { s += x } return s",
            "reduce_script": "double s = 0; for (a in states) { s += a } return s",
            "params": {"st": "ok", "k": 1}
        }}}}),
    );
    assert_eq!(r["aggregations"]["p"]["value"].as_f64(), Some(want_ok), "{r}");
    // `double s = 0` holds a double, so the value is rendered as one (as Elasticsearch: 1234.0)
    assert!(r["aggregations"]["p"]["value"].is_f64(), "{r}");
    // under a query, without init script, `doc.field` access, as a sub-aggregation
    let r = search(
        &s,
        &json!({"size": 0, "aggs": {"m": {"terms": {"field": "status"}, "aggs": {"p": {"scripted_metric": {
            "map_script": "state.n = (state.n == null ? 0 : state.n) + doc.latency_ms.value",
            "combine_script": "return state.n == null ? 0 : state.n",
            "reduce_script": "double s = 0; for (a in states) { s += a } return s"
        }}}}}}),
    );
    let total: f64 = r["aggregations"]["m"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["p"]["value"].as_f64().unwrap())
        .sum();
    assert_eq!(total, want_all, "{r}");
    // the scripts it needs
    let (st, _) = http(
        &s,
        "POST",
        &format!("{IX}/_search"),
        br#"{"aggs": {"p": {"scripted_metric": {"map_script": "state.x = 1"}}}}"#,
    );
    assert_eq!(st, 400);
}

/// The time of a search is over when its shards end: what they found is still put together.
#[test]
fn a_search_out_of_time_keeps_what_it_found() {
    let s = setup(&docs(200));
    let body = json!({"size": 0, "timeout": "1micros", "aggs": {
        "h": {"histogram": {"field": "latency_ms", "interval": 100}, "aggs": {
            "c": {"sum": {"field": "latency_ms"}},
            "m": {"moving_fn": {"buckets_path": "c", "window": 3, "script": "MovingFunctions.max(values)"}}}},
        "k": {"terms": {"field": "model"}}}});
    let path = format!("{IX}/_search");
    // (a shard whose thread waits long for its turn finds nothing before its time is over: then it is asked again)
    let mut last = J::Null;
    for _ in 0..50 {
        let (st, r) = http(&s, "POST", &path, body.to_string().as_bytes());
        assert_eq!((st, &r["timed_out"]), (200, &json!(true)), "{r}");
        let found = |a: &str| {
            r["aggregations"][a]["buckets"]
                .as_array()
                .is_some_and(|b| !b.is_empty())
        };
        if found("h") && found("k") {
            return;
        }
        last = r;
    }
    panic!("nothing was ever found: {last}");
}
