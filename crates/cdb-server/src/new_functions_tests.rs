//! Requests through the whole server for the functions the Rally tracks need: nearest nested objects, sparse
//! vectors, compound retrievers, query rules, search applications, templates, `time_series`, `LIMIT BY`.
//! Expected answers of the functions free in Elasticsearch are those of version 9.5.7 for the same requests.
use crate::api::{Server, ServerConf};
use crate::http::Request;
use cdb_format::cache::BlockCache;
use serde_json::{json, Value as J};
use std::sync::Arc;

struct Dir(std::path::PathBuf);

struct S(Server, Arc<Dir>);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl S {
    fn new() -> S {
        let dir = std::env::temp_dir().join(format!("cdbs-test-{}", crate::util::new_id()));
        S::open(Arc::new(Dir(dir)))
    }

    fn open(dir: Arc<Dir>) -> S {
        let storage = Arc::new(cdb_format::storage::LocalFs::new(&dir.0).expect("fs"));
        let budget = cdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        S(Server::new(conf, storage, cache, pool, budget), dir)
    }

    fn call(&self, method: &str, path: &str, body: &str) -> (u16, J) {
        let (path, q) = path.split_once('?').unwrap_or((path, ""));
        let query = q
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let r = self.0.handle(&Request {
            method: method.into(),
            path: path.into(),
            query,
            headers: vec![],
            body: body.as_bytes().to_vec(),
        });
        (r.status, serde_json::from_slice(&r.body).unwrap_or(J::Null))
    }

    fn ok(&self, method: &str, path: &str, body: J) -> J {
        let (st, r) = self.call(method, path, &body.to_string());
        assert!(st < 300, "{method} {path}: {st} {r}");
        r
    }

    fn bulk(&self, index: &str, docs: impl Iterator<Item = (String, J)>) {
        let body: String = docs
            .map(|(id, d)| format!("{}\n{d}\n", json!({"index": {"_id": id}})))
            .collect();
        let (st, r) = self.call("POST", &format!("/{index}/_bulk?refresh=true"), &body);
        assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
    }

    fn found(&self, index: &str, body: J) -> Vec<(String, f64)> {
        let r = self.ok("POST", &format!("/{index}/_search"), body);
        let hit = |h: &J| {
            (
                h["_id"].as_str().unwrap_or("").to_string(),
                h["_score"].as_f64().unwrap_or(0.0),
            )
        };
        r["hits"]["hits"].as_array().expect("hits").iter().map(hit).collect()
    }

    fn ids(&self, index: &str, body: J) -> Vec<String> {
        self.found(index, body).into_iter().map(|h| h.0).collect()
    }
}

/// Vectors by a fixed formula: `n` numbers in 0..1.
fn vector(seed: u64, n: usize) -> Vec<f32> {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let next = |_| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x % 1000) as f32 / 1000.0 + 0.001
    };
    (0..n).map(next).collect()
}

#[test]
fn nearest_nested_objects() {
    let mut s = S::new();
    let v = json!({"type": "dense_vector", "dims": 2, "similarity": "l2_norm"});
    s.ok(
        "PUT",
        "/n",
        json!({"mappings": {"properties": {"g": {"type": "keyword"}, "p": {"type": "nested", "properties": {
            "x": {"type": "integer"}, "v": v, "q": {"type": "nested", "properties": {"v": v}}}}}}}),
    );
    // distances from [0, 0]: document 1 — 1 and 2, document 2 — 3, document 3 — 4 and 5, document 4 — none
    let docs = [
        json!({"g": "a", "p": [{"x": 1, "v": [0, 2]}, {"x": 2, "v": [1, 0], "q": [{"v": [9, 0]}, {"v": [8, 0]}]}]}),
        json!({"g": "b", "p": {"x": 3, "v": [3, 0], "q": {"v": [7, 0]}}}),
        json!({"g": "a", "p": [{"x": 4, "v": [0, 4]}, {"x": 5, "v": [5, 0]}]}),
        json!({"g": "b", "p": [{"x": 6}]}),
    ];
    let numbered = docs.iter().enumerate().map(|(i, d)| ((i + 1).to_string(), d.clone()));
    s.bulk("n", numbered.clone().take(2));
    s.bulk("n", numbered.skip(2));
    let score = |d: f32| (1.0 / (1.0 + d * d)) as f64;
    let near = |a: &[(String, f64)], b: &[(&str, f64)]| {
        assert_eq!(a.len(), b.len(), "{a:?} {b:?}");
        for (a, b) in a.iter().zip(b) {
            assert!(a.0 == b.0 && (a.1 - b.1).abs() < 1e-6, "{a:?} {b:?}");
        }
    };
    let knn = |field: &str, k: usize, extra: J| {
        let mut o = json!({"field": field, "query_vector": [0, 0], "k": k, "num_candidates": 10});
        for (key, x) in extra.as_object().into_iter().flatten() {
            o[key] = x.clone();
        }
        o
    };
    let mut first = None;
    for stage in ["segments", "merged", "reopened"] {
        if stage == "reopened" {
            s.0.save_catalog().expect("catalog");
            // (the first server stays alive: a segment that is dropped takes its files with it)
            let again = S::open(s.1.clone());
            first = Some(std::mem::replace(&mut s, again));
            assert_eq!(s.0.load_catalog().expect("catalog"), 1);
        }
        if stage == "merged" {
            s.ok("POST", "/n/_forcemerge?max_num_segments=1", json!({}));
        }
        // `k` counts documents, each found by its nearest object
        let r = s.found("n", json!({"knn": knn("p.v", 2, json!({}))}));
        near(&r, &[("1", score(1.0)), ("2", score(3.0))]);
        let r = s.found("n", json!({"knn": knn("p.q.v", 5, json!({}))}));
        near(&r, &[("2", score(7.0)), ("1", score(8.0))]);
        // filters on the documents, on their objects, on both
        let gte = |x: i32| json!({"range": {"p.x": {"gte": x}}});
        let r = s.found(
            "n",
            json!({"knn": knn("p.v", 5, json!({"filter": {"term": {"g": "a"}}}))}),
        );
        near(&r, &[("1", score(1.0)), ("3", score(4.0))]);
        let r = s.found("n", json!({"knn": knn("p.v", 5, json!({"filter": gte(5)}))}));
        near(&r, &[("3", score(5.0))]);
        let whole = json!([{"term": {"g": "a"}}, {"nested": {"path": "p", "query": gte(5)}}]);
        let r = s.found("n", json!({"knn": knn("p.v", 5, json!({"filter": whole}))}));
        near(&r, &[("3", score(4.0))]);
        let r = s.found("n", json!({"knn": knn("p.v", 5, json!({"similarity": 3.5}))}));
        near(&r, &[("1", score(1.0)), ("2", score(3.0))]);
        // inside a `nested` query; outside of it an object is not a document
        let q = json!({"nested": {"path": "p", "score_mode": "sum", "query": {"knn": knn("p.v", 5, json!({}))}}});
        let r = s.found("n", json!({"query": q}));
        near(&r, &[("1", score(1.0)), ("2", score(3.0)), ("3", score(4.0))]);
        assert!(s
            .ids("n", json!({"query": {"knn": knn("p.v", 5, json!({}))}}))
            .is_empty());
        // `inner_hits` are all objects of the document, scored
        let r = s.ok(
            "POST",
            "/n/_search",
            json!({"knn": knn("p.v", 1, json!({"inner_hits": {}}))}),
        );
        let inner = &r["hits"]["hits"][0]["inner_hits"]["p"]["hits"];
        assert_eq!(inner["total"]["value"], json!(2), "{stage} {r}");
        assert_eq!(inner["hits"][0]["_nested"], json!({"field": "p", "offset": 1}));
        assert_eq!(inner["hits"][1]["_source"], json!({"x": 1}));
        // vectors are not in `_source`, `fields` have them
        let r = s.ok(
            "POST",
            "/n/_search",
            json!({"query": {"ids": {"values": ["2"]}}, "fields": ["p.v"]}),
        );
        assert_eq!(
            r["hits"]["hits"][0]["_source"],
            json!({"g": "b", "p": {"x": 3, "q": {}}}),
            "{r}"
        );
        assert_eq!(r["hits"]["hits"][0]["fields"], json!({"p": [{"v": [3.0, 0.0]}]}));
    }
    drop(first);
    // the objects of a deleted document are gone
    s.ok("DELETE", "/n/_doc/1?refresh=true", json!({}));
    let r = s.found("n", json!({"knn": knn("p.v", 1, json!({}))}));
    near(&r, &[("2", score(3.0))]);
    let two = json!([
        knn("p.v", 1, json!({"inner_hits": {}})),
        knn("p.v", 2, json!({"inner_hits": {}}))
    ]);
    assert_eq!(s.call("POST", "/n/_search", &json!({"knn": two}).to_string()).0, 400);
}

#[test]
fn nearest_nested_objects_by_graph() {
    let s = S::new();
    s.ok(
        "PUT",
        "/g",
        json!({"mappings": {"properties": {"p": {"type": "nested", "properties": {
            "v": {"type": "dense_vector", "dims": 8, "similarity": "cosine"}}}}}}),
    );
    // three objects a document
    let doc = |d: u64| json!({"p": (0..3).map(|o| json!({"v": vector(d * 3 + o, 8)})).collect::<Vec<_>>()});
    s.bulk("g", (0..3000).map(|d| (d.to_string(), doc(d))));
    s.ok("POST", "/g/_forcemerge?max_num_segments=1", json!({}));
    let q = vector(1_000_003, 8);
    let cos = |v: &[f32]| {
        let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(a, b)| (a * b) as f64).sum::<f64>();
        (1.0 + dot(&q, v) / (dot(&q, &q) * dot(v, v)).sqrt()) / 2.0
    };
    let mut exact: Vec<(f64, String)> = (0..3000u64)
        .map(|d| {
            let best = (0..3).map(|o| cos(&vector(d * 3 + o, 8))).fold(0.0, f64::max);
            (best, d.to_string())
        })
        .collect();
    exact.sort_by(|a, b| b.0.total_cmp(&a.0));
    let knn = json!({"field": "p.v", "query_vector": q, "k": 10, "num_candidates": 100});
    let r = s.found("g", json!({"knn": knn}));
    assert_eq!(r.len(), 10);
    let hit = r.iter().filter(|h| exact[..10].iter().any(|e| e.1 == h.0)).count();
    assert!(
        hit >= 8,
        "{hit} of 10 nearest documents found: {r:?} {:?}",
        &exact[..10]
    );
    assert!((r[0].1 - exact[0].0).abs() < 1e-5);
}

#[test]
fn sparse_vectors() {
    let s = S::new();
    s.ok(
        "PUT",
        "/s",
        json!({"mappings": {"properties": {"e": {"type": "sparse_vector", "store": true}}}}),
    );
    s.bulk(
        "s",
        [json!({"a": 1.0, "b": 2.0}), json!({"a": 3.0}), json!({"c": 1.0})]
            .into_iter()
            .enumerate()
            .map(|(i, e)| (i.to_string(), json!({"e": e}))),
    );
    let q = json!({"sparse_vector": {"field": "e", "query_vector": {"a": 1.0, "b": 0.5}}});
    let r = s.found("s", json!({"query": q}));
    assert_eq!(r, [("1".to_string(), 3.0), ("0".to_string(), 2.0)]);
    let m = s.ok("GET", "/s/_mapping", json!({}));
    assert_eq!(m["s"]["mappings"]["properties"]["e"], json!({"type": "sparse_vector"}));
    let aggs = json!({"aggs": {"t": {"terms": {"field": "e"}}}});
    assert_eq!(s.call("POST", "/s/_search", &aggs.to_string()).0, 400);
}

#[test]
fn rules_retrievers_templates_and_applications() {
    let s = S::new();
    s.ok(
        "PUT",
        "/d",
        json!({"mappings": {"properties": {"t": {"type": "text"}, "n": {"type": "integer"}}}}),
    );
    let text = |i: usize| "cat ".repeat(1 + i) + "dog";
    s.bulk("d", (0..6).map(|i| (i.to_string(), json!({"t": text(i), "n": i}))));
    // reciprocal rank fusion: 1 / (60 + rank) of every list, summed
    let by = |order: &str| json!({"standard": {"query": {"match_all": {}}, "sort": [{"n": order}]}});
    let r = s.found(
        "d",
        json!({"size": 2, "retriever": {"rrf": {"retrievers": [by("asc"), by("asc")], "rank_constant": 60}}}),
    );
    assert_eq!((&r[0].0[..], &r[1].0[..]), ("0", "1"));
    assert!((r[0].1 - 2.0 / 61.0).abs() < 1e-6, "{r:?}");
    // a rule pins a document and hides another
    let on = |v: &str| json!([{"type": "exact", "metadata": "q", "values": [v]}]);
    s.ok(
        "PUT",
        "/_query_rules/rs",
        json!({"rules": [
            {"rule_id": "p", "type": "pinned", "criteria": on("cat"), "actions": {"ids": ["0"]}},
            {"rule_id": "x", "type": "exclude", "criteria": on("cat"), "actions": {"ids": ["5"]}}]}),
    );
    let rule = |q: &str| {
        json!({"query": {"rule": {"organic": {"match": {"t": "cat"}}, "ruleset_ids": ["rs"],
                       "match_criteria": {"q": q}}}})
    };
    let plain = s.ids("d", json!({"query": {"match": {"t": "cat"}}}));
    assert_eq!(s.ids("d", rule("other")), plain);
    let mut pinned: Vec<String> = plain.iter().filter(|i| *i != "0" && *i != "5").cloned().collect();
    pinned.insert(0, "0".into());
    assert_eq!(s.ids("d", rule("cat")), pinned);
    s.ok("DELETE", "/_query_rules/rs", json!({}));
    assert_eq!(s.call("GET", "/_query_rules/rs", "").0, 404);
    // templates
    let t = json!({"source": {"size": "{{n}}", "query": {"term": {"n": "{{v}}"}}}, "params": {"n": 1, "v": 4}});
    let r = s.ok("POST", "/d/_search/template", t);
    assert_eq!(r["hits"]["hits"][0]["_id"], json!("4"), "{r}");
    s.ok(
        "PUT",
        "/_application/search_application/app",
        json!({"indices": ["d"], "template": {"script": {
            "source": {"query": {"term": {"n": "{{v}}"}}}, "params": {"v": 2}}}}),
    );
    let run = |b: J| s.ok("POST", "/_application/search_application/app/_search", b)["hits"]["hits"][0]["_id"].clone();
    assert_eq!(run(json!({})), json!("2"));
    assert_eq!(run(json!({"params": {"v": 3}})), json!("3"));
    s.ok("DELETE", "/_application/search_application/app", json!({}));
}

#[test]
fn series_groups_and_operators() {
    let s = S::new();
    s.ok(
        "PUT",
        "/ts",
        json!({"settings": {"index": {"mode": "time_series", "routing_path": ["h"],
                   "time_series": {"start_time": "2026-01-01T00:00:00Z", "end_time": "2026-02-01T00:00:00Z"}}},
               "mappings": {"properties": {"@timestamp": {"type": "date"},
                   "h": {"type": "keyword", "time_series_dimension": true},
                   "v": {"type": "double", "time_series_metric": "gauge"}}}}),
    );
    let body: String = (0..6)
        .map(|i| {
            let d = json!({"@timestamp": format!("2026-01-02T00:00:0{i}Z"), "h": format!("h{}", i % 2), "v": i});
            format!("{}\n{d}\n", json!({"create": {}}))
        })
        .collect();
    let (st, r) = s.call("POST", "/ts/_bulk?refresh=true", &body);
    assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
    let r = s.ok(
        "POST",
        "/ts/_search",
        json!({"size": 0, "aggs": {"s": {"time_series": {}, "aggs": {"m": {"sum": {"field": "v"}}}}}}),
    );
    let series = &r["aggregations"]["s"]["buckets"];
    let list: Vec<&J> = match series {
        J::Array(a) => a.iter().collect(),
        J::Object(o) => o.values().collect(),
        _ => vec![],
    };
    let mut sums: Vec<(String, f64, u64)> = list
        .iter()
        .map(|b| {
            (
                b["key"]["h"].to_string(),
                b["m"]["value"].as_f64().unwrap_or(-1.0),
                b["doc_count"].as_u64().unwrap_or(0),
            )
        })
        .collect();
    sums.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        sums,
        [("\"h0\"".to_string(), 6.0, 3), ("\"h1\"".to_string(), 9.0, 3)],
        "{r}"
    );
    // the first rows of every group
    let r = s.ok(
        "POST",
        "/_query",
        json!({"query": "FROM ts | SORT v DESC | LIMIT 1 BY h | KEEP h, v | SORT v"}),
    );
    assert_eq!(r["values"], json!([["h0", 4.0], ["h1", 5.0]]), "{r}");
    // a space after the colon of a query string
    let q = |q: &str| s.ids("ts", json!({"query": {"query_string": {"query": q}}})).len();
    assert_eq!((q("h: h0"), q("h: (h0 OR h1)"), q("v: [2 TO 4]")), (3, 6, 3));
}
