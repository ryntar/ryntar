//! Requests through the whole server for the functions the Rally tracks need: nearest nested objects, sparse
//! vectors, compound retrievers, query rules, search applications, templates, `time_series`, `LIMIT BY`.
//! Expected answers of the functions free in Elasticsearch are those of version 9.5.7 for the same requests.
use crate::api::{Server, ServerConf};
use crate::http::Request;
use rdb_common::sync::Arc;
use rdb_format::cache::BlockCache;
use serde_json::{json, Value as J};

struct Dir(std::path::PathBuf);

struct S(Server, Arc<Dir>);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl S {
    fn new() -> S {
        let dir = std::env::temp_dir().join(format!("rdbs-test-{}", crate::util::new_id()));
        S::open(Arc::new(Dir(dir)))
    }

    fn open(dir: Arc<Dir>) -> S {
        let storage = Arc::new(rdb_format::storage::LocalFs::new(&dir.0).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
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
        (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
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

/// Centroids over whole segments, segments with deleted documents and parts of blocks: every answer is the sum of
/// the points themselves, whichever of the totals of the blocks it could take.
#[test]
fn centroids_of_selections() {
    let s = S::new();
    s.ok(
        "PUT",
        "/c",
        json!({"mappings": {"properties": {"loc": {"type": "geo_point"}, "n": {"type": "integer"}}}}),
    );
    // every 7th document has no point
    let point = |d: u64| {
        let v = vector(d, 2);
        (d % 7 != 3).then(|| (v[0] as f64 * 170.0 - 85.0, v[1] as f64 * 350.0 - 175.0))
    };
    let docs = 40_000u64;
    let all: Vec<(String, J)> = (0..docs)
        .map(|d| match point(d) {
            Some((lat, lon)) => (d.to_string(), json!({"n": d, "loc": {"lat": lat, "lon": lon}})),
            None => (d.to_string(), json!({"n": d})),
        })
        .collect();
    s.bulk("c", all.into_iter());
    s.ok("POST", "/c/_forcemerge?max_num_segments=1", json!({}));
    let check = |keep: &dyn Fn(u64) -> bool, filter: J, cond: &str| {
        let (mut lat, mut lon, mut n) = (0i128, 0i128, 0u64);
        for (a, o) in (0..docs).filter(|d| keep(*d)).filter_map(point) {
            lat += crate::geo::enc_lat(a) as i128 * 45;
            lon += crate::geo::enc_lon(o) as i128 * 90;
            n += 1;
        }
        let mean = |t: i128| t as f64 / (1u64 << 30) as f64 / n as f64;
        // (twice: the first answer may build the totals the second one takes)
        for _ in 0..2 {
            let r = s.ok(
                "POST",
                "/c/_search",
                json!({"size": 0, "query": filter, "aggs": {"c": {"geo_centroid": {"field": "loc"}}}}),
            );
            let c = &r["aggregations"]["c"];
            assert_eq!(c["count"], json!(n), "{cond}");
            if n == 0 {
                assert!(c.get("location").is_none(), "{cond}: {c}");
                let r = s.ok(
                    "POST",
                    "/_query",
                    json!({"query": format!("FROM c {cond} | STATS c = ST_CENTROID_AGG(loc), k = COUNT(loc)")}),
                );
                assert_eq!(r["values"], json!([[null, 0]]), "{cond}");
                continue;
            }
            let near = |x: &J, y: f64| (x.as_f64().unwrap_or(f64::NAN) - y).abs() <= y.abs() * 4.0 * f64::EPSILON;
            assert!(
                near(&c["location"]["lat"], mean(lat)) && near(&c["location"]["lon"], mean(lon)),
                "{cond}: {c} {} {}",
                mean(lat),
                mean(lon)
            );
            let r = s.ok(
                "POST",
                "/_query",
                json!({"query": format!("FROM c {cond} | STATS c = ST_CENTROID_AGG(loc), k = COUNT(loc)")}),
            );
            assert_eq!(r["values"][0][1], json!(n), "{cond}");
            assert_eq!(
                r["values"][0][0],
                json!(format!("POINT ({} {})", mean(lon), mean(lat))),
                "{cond}"
            );
        }
    };
    let range = |a: u64, b: u64| json!({"range": {"n": {"gte": a, "lt": b}}});
    let part = |a: u64, b: u64| format!("| WHERE n >= {a} AND n < {b}");
    // a small selection before anything is built, then all, then parts of blocks
    check(&|d| (100..160).contains(&d), range(100, 160), &part(100, 160));
    check(&|_| true, json!({"match_all": {}}), "");
    check(&|d| (100..160).contains(&d), range(100, 160), &part(100, 160));
    check(&|d| (50..39_000).contains(&d), range(50, 39_000), &part(50, 39_000));
    check(
        &|d| (5000..23_456).contains(&d),
        range(5000, 23_456),
        &part(5000, 23_456),
    );
    // regions of the field itself: the geo index totals them
    let boxes = [
        (60.0, -120.0, -50.0, 130.0),
        (10.0, 5.0, 8.0, 9.0),
        (89.0, -179.0, -89.0, 179.0),
    ];
    let inside = |d: u64, (top, left, bottom, right): (f64, f64, f64, f64)| {
        point(d).is_some_and(|(a, o)| a > bottom && a < top && o > left && o < right)
    };
    let regions = |live: &dyn Fn(u64) -> bool| {
        for b in boxes {
            let (t, l, d, r) = b;
            let ring = json!([[[l, d], [r, d], [r, t], [l, t], [l, d]]]);
            let wkt = format!("POLYGON(({l} {d}, {r} {d}, {r} {t}, {l} {t}, {l} {d}))");
            for (relation, f, within) in [
                ("intersects", "ST_INTERSECTS", true),
                ("disjoint", "ST_DISJOINT", false),
            ] {
                check(
                    &|x| live(x) && point(x).is_some() && inside(x, b) == within,
                    json!({"geo_shape": {"loc": {"relation": relation, "shape": {"type": "polygon", "coordinates": ring}}}}),
                    &format!("| WHERE {f}(loc, TO_GEOSHAPE(\"{wkt}\"))"),
                );
            }
        }
    };
    regions(&|_| true);
    // deleted documents are not in the totals
    let gone = |d: u64| d.is_multiple_of(977) || (30_000..36_000).contains(&d);
    let body: String = (0..docs)
        .filter(|d| gone(*d))
        .map(|d| format!("{}\n", json!({"delete": {"_id": d.to_string()}})))
        .collect();
    assert_eq!(s.call("POST", "/c/_bulk?refresh=true", &body).0, 200);
    check(&|d| !gone(d), json!({"match_all": {}}), "");
    check(
        &|d| !gone(d) && (50..39_000).contains(&d),
        range(50, 39_000),
        &part(50, 39_000),
    );
    regions(&|d| !gone(d));
    // a few deleted: taken off the totals of the index
    s.ok("POST", "/c/_forcemerge?max_num_segments=1", json!({}));
    let few = |d: u64| d.is_multiple_of(613);
    let body: String = (0..docs)
        .filter(|d| few(*d) && !gone(*d))
        .map(|d| format!("{}\n", json!({"delete": {"_id": d.to_string()}})))
        .collect();
    assert_eq!(s.call("POST", "/c/_bulk?refresh=true", &body).0, 200);
    regions(&|d| !gone(d) && !few(d));
}

#[test]
fn pinned_documents_are_those_of_their_index() {
    let s = S::new();
    for i in ["pa", "pb"] {
        s.ok("PUT", &format!("/{i}/_doc/1?refresh=true"), json!({"t": "x"}));
    }
    let docs = json!([{"_index": "pb", "_id": "1"}]);
    let q = json!({"query": {"pinned": {"docs": docs, "organic": {"match_none": {}}}}});
    let r = s.ok("POST", "/pa,pb/_search", q);
    let l = r["hits"]["hits"].as_array().unwrap();
    assert_eq!((l.len(), &l[0]["_index"]), (1, &json!("pb")), "{r}");
    let q = json!({"query": {"pinned": {"ids": ["1"], "organic": {"match_none": {}}}}});
    let r = s.ok("POST", "/pa,pb/_search", q);
    assert_eq!(r["hits"]["total"]["value"], 2, "{r}");
}

#[test]
fn a_rescorer_drops_what_scores_too_little() {
    let s = S::new();
    for i in 1..=4 {
        s.ok("PUT", &format!("/rs/_doc/{i}?refresh=true"), json!({"n": i, "t": "x"}));
    }
    let r = s.ok(
        "POST",
        "/rs/_search",
        json!({"retriever": {"rescorer": {
            "min_score": 3,
            "retriever": {"standard": {"query": {"match": {"t": "x"}}}},
            "rescore": {"window_size": 10, "query": {"query_weight": 0, "rescore_query": {
                "function_score": {"field_value_factor": {"field": "n"}, "boost_mode": "replace"}}}}
        }}}),
    );
    let ids: Vec<&str> = r["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|h| h["_id"].as_str())
        .collect();
    assert_eq!((ids, &r["hits"]["total"]["value"]), (vec!["4", "3"], &json!(2)), "{r}");
}

#[test]
fn a_field_over_the_limit_does_not_stay_in_the_mapping() {
    let s = S::new();
    s.ok("PUT", "/lim", json!({"settings": {"index.mapping.total_fields.limit": 3}, "mappings": {"properties": {"a": {"type": "long"}}}}));
    // (a text and its keyword)
    s.ok("PUT", "/lim/_doc/1", json!({"b": "x"}));
    for _ in 0..2 {
        let (st, r) = s.call("PUT", "/lim/_doc/2", r#"{"c":1}"#);
        assert_eq!(st, 400, "{r}");
        assert!(
            r.to_string().contains("Limit of total fields [3] has been exceeded"),
            "{r}"
        );
    }
    let m = s.ok("GET", "/lim/_mapping", J::Null);
    let f = m["lim"]["mappings"]["properties"].as_object().unwrap();
    assert_eq!(f.keys().collect::<Vec<_>>(), ["a", "b"], "{m}");
    s.ok("PUT", "/lim/_doc/3", json!({"a": 5, "b": "y"}));
}

#[test]
fn a_new_mapping_is_not_answered_from_the_cache() {
    let s = S::new();
    s.ok(
        "PUT",
        "/cm",
        json!({"mappings": {"dynamic": false, "properties": {"a": {"type": "keyword"}}}}),
    );
    s.ok("PUT", "/cm/_doc/1?refresh=true", json!({"a": "x"}));
    let q = json!({"size": 0, "query": {"match_all": {}}, "aggs": {"m": {"missing": {"field": "a.sub"}}, "v": {"terms": {"field": "a.sub"}}}});
    let before = s.ok("POST", "/cm/_search?request_cache=true", q.clone());
    assert_eq!(before, {
        let mut r = s.ok("POST", "/cm/_search?request_cache=true", q.clone());
        r["took"] = before["took"].clone();
        r
    });
    let g = |s: &S| s.0.cat().indices["cm"].mapping.generation();
    let old = g(&s);
    s.ok(
        "PUT",
        "/cm/_mapping",
        json!({"properties": {"a": {"type": "keyword", "fields": {"sub": {"type": "keyword"}}}}}),
    );
    assert!(g(&s) > old);
    let of = |cache: &str| {
        let mut r = s.ok("POST", &format!("/cm/_search?request_cache={cache}"), q.clone());
        r["took"] = J::Null;
        r
    };
    s.ok("PUT", "/cm/_doc/2?refresh=true", json!({"a": "y"}));
    assert_eq!(of("true")["aggregations"]["v"]["buckets"].as_array().unwrap().len(), 1);
    // (and one that nothing but the mapping changed for)
    let q2 = json!({"size": 0, "query": {"match": {"b": "1"}}});
    let ask = || s.ok("POST", "/cm/_search?request_cache=true", q2.clone())["hits"]["total"]["value"].clone();
    s.ok("PUT", "/cm/_doc/3?refresh=true", json!({"a": "z", "b": 1}));
    assert_eq!(ask(), 0);
    s.ok(
        "PUT",
        "/cm/_mapping",
        json!({"runtime": {}, "properties": {"b": {"type": "alias", "path": "a"}}}),
    );
    assert_eq!(ask(), 0);
    assert_eq!(of("true"), of("false"));
}

#[test]
fn vectors_that_are_no_numbers_are_refused_in_base64_too() {
    let s = S::new();
    s.ok(
        "PUT",
        "/nan",
        json!({"mappings": {"properties": {"v": {"type": "dense_vector", "dims": 2, "similarity": "l2_norm"}}}}),
    );
    let enc = |v: [f32; 2]| {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(v.iter().flat_map(|f| f.to_be_bytes()).collect::<Vec<u8>>())
    };
    s.ok("PUT", "/nan/_doc/1", json!({"v": enc([1.0, 2.0])}));
    for v in [[f32::NAN, 1.0], [1.0, f32::INFINITY]] {
        let (st, r) = s.call("PUT", "/nan/_doc/2", &json!({"v": enc(v)}).to_string());
        assert_eq!(st, 400, "{r}");
        assert!(r.to_string().contains("do not support"), "{r}");
    }
}

/// Stop words can take a part of every way through a graph of synonyms: nothing is searched then.
#[test]
fn a_graph_without_a_way_matches_nothing() {
    let s = S::new();
    s.ok(
        "PUT",
        "/gr",
        json!({
        "settings": {"analysis": {
            "filter": {"syn": {"type": "synonym_graph", "synonyms": ["ab => the of, of the"]}, "st": {"type": "stop"}},
            "analyzer": {"q": {"tokenizer": "standard", "filter": ["syn", "st"]}}}},
        "mappings": {"properties": {"t": {"type": "text", "search_analyzer": "q"}}}}),
    );
    s.ok("PUT", "/gr/_doc/1?refresh=true", json!({"t": "ab the of"}));
    for q in [
        json!({"match": {"t": "ab"}}),
        json!({"match_phrase": {"t": "ab"}}),
        json!({"match_phrase": {"t": {"query": "ab", "slop": 2}}}),
        json!({"intervals": {"t": {"match": {"query": "ab"}}}}),
    ] {
        let r = s.ok("POST", "/gr/_search", json!({"query": q}));
        assert_eq!(r["hits"]["total"]["value"], 0, "{r}");
    }
}

#[test]
fn top_hits_of_many_rows_are_the_best_ones() {
    let s = S::new();
    let n = 700;
    let b: String = (0..n)
        .map(|i| {
            format!(
                "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{},\"g\":{}}}\n",
                (i * 37) % 101,
                i % 2
            )
        })
        .collect();
    let (st, r) = s.call("POST", "/th/_bulk?refresh=true", &b);
    assert!(st == 200 && r["errors"] == json!(false), "{r}");
    let r = s.ok(
        "POST",
        "/th/_search",
        json!({"size": 0, "aggs": {"g": {"terms": {"field": "g"}, "aggs": {"t": {"top_hits": {
            "size": 5, "from": 1, "sort": [{"n": {"order": "desc", "missing": "_last"}}], "version": true,
            "script_fields": {"twice": {"script": "doc['n'].value * 2"}}
        }}}}}}),
    );
    for b in r["aggregations"]["g"]["buckets"].as_array().unwrap() {
        let g = b["key"].as_i64().unwrap();
        // (rows of the same value in the order they were indexed)
        let mut want: Vec<(i64, i64)> = (0..n).filter(|i| i % 2 == g).map(|i| ((i * 37) % 101, i)).collect();
        want.sort_by_key(|(v, i)| (-v, *i));
        let hits = b["t"]["hits"]["hits"].as_array().unwrap();
        let got: Vec<(i64, i64)> = hits
            .iter()
            .map(|h| {
                (
                    h["sort"][0].as_i64().unwrap(),
                    h["_id"].as_str().unwrap().parse().unwrap(),
                )
            })
            .collect();
        assert_eq!(got, want[1..6], "{b}");
        assert_eq!(hits[0]["fields"]["twice"][0], json!(got[0].0 * 2));
        assert_eq!(b["t"]["hits"]["total"]["value"], 350);
    }
}

#[test]
fn a_scripted_metric_sees_every_row_once_and_in_order() {
    let s = S::new();
    let b: String = (0..3000)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    let (st, bulk) = s.call("POST", "/sm/_bulk?refresh=true", &b);
    assert!(st == 200 && bulk["errors"] == json!(false), "{st}");
    let q = |map: &str| {
        json!({"size": 0, "aggs": {"m": {"scripted_metric": {
            "init_script": "state.l = []", "map_script": map, "params": {"f": 2},
            "combine_script": "def s = 0; def last = -1; for (x in state.l) { if (x <= last) { return 'out of order' } last = x; s += x } return [s, state.l.size()]",
            "reduce_script": "return states"}}}})
    };
    let t = std::time::Instant::now();
    let r = s.ok("POST", "/sm/_search", q("state.l.add(doc['n'].value * params.f)"));
    assert_eq!(r["aggregations"]["m"]["value"], json!([[2999 * 3000, 3000]]), "{r}");
    assert!(t.elapsed().as_secs() < 20, "{:?}", t.elapsed());
    // an error, on the first row or a late one
    for map in ["state.l.nothing()", "if (doc['n'].value == 2999) { state.l.nothing() }"] {
        let (st, r) = s.call("POST", "/sm/_search", &q(map).to_string());
        assert!(st == 400 && r.to_string().contains("script_exception"), "{st} {r}");
    }
}

#[test]
fn many_terms_on_a_double_field() {
    let s = S::new();
    s.ok(
        "PUT",
        "/df",
        json!({"mappings": {"properties": {"d": {"type": "double"}}}}),
    );
    let b: String = (0..400)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"d\":[{},{}]}}\n", i as f64 / 4.0, -(i as f64)))
        .collect();
    s.call("POST", "/df/_bulk?refresh=true", &b);
    s.ok("PUT", "/df/_doc/z?refresh=true", json!({"d": -0.0}));
    let terms: Vec<f64> = (0..50).map(|i| i as f64).collect();
    let r = s.ok("POST", "/df/_count", json!({"query": {"terms": {"d": terms}}}));
    // (`-0.0` is another value; Elasticsearch counts the same)
    assert_eq!(r["count"], 50, "{r}");
}

#[test]
fn a_sampler_takes_an_int() {
    let s = S::new();
    s.ok("PUT", "/sa/_doc/1?refresh=true", json!({"t": "x"}));
    let q = |n: u64| {
        json!({"size": 0, "aggs": {"s": {"sampler": {"shard_size": n}, "aggs": {"c": {"terms": {"field": "t.keyword"}}}}}}).to_string()
    };
    assert_eq!(s.call("POST", "/sa/_search", &q(1 << 62)).0, 400);
    s.ok(
        "POST",
        "/sa/_search",
        crate::jsonin::from_str(&q(i32::MAX as u64)).unwrap(),
    );
}

/// Requests whose answers were wrong in small ways: status, a part of the answer; as Elasticsearch 9.5.7 has them.
#[test]
fn small_findings_answer_as_elasticsearch() {
    let s = S::new();
    s.ok(
        "PUT",
        "/t",
        json!({"mappings": {"properties": {
            "k": {"type": "keyword"}, "n": {"type": "long"}, "h": {"type": "histogram"},
            "sf": {"type": "scaled_float", "scaling_factor": 100}, "ig": {"type": "keyword", "ignore_above": 3}
        }}}),
    );
    s.ok("PUT", "/t/_doc/1", json!({"n": 9007199254740993i64, "k": "a"}));
    s.ok("PUT", "/t/_doc/2", json!({"n": [-3, -2], "k": "b", "sf": 1e308}));
    s.ok("PUT", "/t/_doc/3?refresh=true", json!({"k": "c", "ig": "😀😀"}));
    let many = |n: usize| {
        (0..n)
            .map(|i| (format!("s{i}"), json!({"script": "1"})))
            .collect::<serde_json::Map<_, _>>()
    };
    let field = |n: usize| (0..n).map(|i| json!(format!("f{i}"))).collect::<Vec<_>>();
    let of = |name: &str, d: J| json!({"settings": {"analysis": {name: {"x": d}}}});
    let sigma = |v: J| {
        json!({"size": 0, "aggs": {"h": {"histogram": {"field": "n", "interval": 1e16}, "aggs": {"m": {"max": {"field": "n"}}}},
            "e": {"extended_stats_bucket": {"buckets_path": "h>m", "sigma": v}}}})
    };
    let sub = |d: J| json!({"mappings": {"properties": {"a": {"type": "keyword", "fields": {"b": d}}}}});
    let cases: Vec<(&str, &str, J, u16, &str)> = vec![
        ("POST", "/t/_search", json!({"script_fields": many(32)}), 200, "hits"),
        (
            "POST",
            "/t/_search",
            json!({"script_fields": many(33)}),
            400,
            "Must be less than or equal to: [32] but was [33]",
        ),
        (
            "POST",
            "/t/_search",
            json!({"docvalue_fields": field(101)}),
            400,
            "too many docvalue_fields",
        ),
        (
            "POST",
            "/t/_search",
            json!({"docvalue_fields": vec!["n"; 200]}),
            200,
            "hits",
        ),
        (
            "PUT",
            "/x",
            of("analyzer", json!({"type": "custom"})),
            400,
            "Custom Analyzer [x] must be configured with a tokenizer",
        ),
        (
            "PUT",
            "/x",
            of("analyzer", json!({"filter": ["lowercase"]})),
            400,
            "analyzer [x] must specify either an analyzer type, or a tokenizer",
        ),
        (
            "PUT",
            "/x",
            of("filter", json!({"type": "shingle", "output_unigrams": "yes"})),
            400,
            "Failed to parse value [yes] as only [true] or [false] are allowed.",
        ),
        (
            "POST",
            "/t/_search",
            json!({"size": 0, "track_total_hits": "2"}),
            200,
            "\"relation\":\"gte\"",
        ),
        (
            "POST",
            "/t/_search",
            json!({"size": 0, "track_total_hits": "x"}),
            400,
            "For input string: \\\"x\\\"",
        ),
        (
            "POST",
            "/t/_search",
            json!({"query": {"exists": {"field": "ig"}}}),
            200,
            "\"value\":0",
        ),
        (
            "POST",
            "/t/_search",
            sigma(json!(-1)),
            400,
            "sigma must be a non-negative double",
        ),
        ("POST", "/t/_search", sigma(json!("x")), 400, "parsing_exception"),
        (
            "PUT",
            "/x",
            sub(json!({"type": "object"})),
            400,
            "Type [object] cannot be used in multi field",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"type": "geo_shape"})),
            400,
            "Failed to parse mapping: Type [geo_shape] cannot be used in multi field",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"type": "percolator"})),
            400,
            "Failed to parse mapping: Type [percolator] cannot be used in multi field",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"type": "passthrough"})),
            400,
            "Failed to parse mapping: Type [passthrough] cannot be used in multi field",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"type": "rank_features"})),
            400,
            "Failed to parse mapping: Field [b] of type [rank_features] can't be used in multifields",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"type": "sparse_vector"})),
            400,
            "Failed to parse mapping: Field [b] of type [sparse_vector] can't be used in multifields",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"type": "histogram"})),
            400,
            "Failed to parse mapping: Field [b] of type [histogram] can't be used in multifields",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"type": "aggregate_metric_double"})),
            400,
            "Failed to parse mapping: Field [b] of type [aggregate_metric_double] can't be used in multifields",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"type": "join", "relations": {"p": "c"}})),
            400,
            "join field [a.b] cannot be added inside an object or in a multi-field",
        ),
        (
            "PUT",
            "/x",
            sub(json!({"ignore_above": 3})),
            400,
            "no type specified for property [b]",
        ),
        (
            "PUT",
            "/t/_doc/h",
            json!({"h": [{"values": [1], "counts": [1]}, {"values": [2], "counts": [1]}]}),
            400,
            "failed to parse field [h] of type [histogram]",
        ),
        (
            "POST",
            "/t/_search",
            json!({"docvalue_fields": ["sf"], "query": {"exists": {"field": "sf"}}}),
            200,
            "[9.223372036854776e+16]",
        ),
        (
            "POST",
            "/t/_search",
            json!({"sort": [{"n": {"order": "desc", "missing": 9007199254740993i64}}]}),
            200,
            "[9007199254740993]",
        ),
        (
            "POST",
            "/t/_search",
            json!({"rescore": {"query": {"rescore_query": {"match_all": {}}, "rescore_query_weight": 1e39}}}),
            400,
            "must be a finite float",
        ),
        (
            "POST",
            "/t/_field_caps?fields=*",
            json!({"runtime_mappings": {"r": {"type": "long"}}}),
            400,
            "runtime_mappings",
        ),
    ];
    for (method, path, body, status, part) in cases {
        let (st, r) = s.call(method, path, &body.to_string());
        let r = r.to_string();
        assert!(
            st == status && r.contains(part),
            "{method} {path} {body}: {st} {r}, expected {part}"
        );
    }
    // ranks between the values are interpolated
    for (i, n) in [1, 1, 2, 5].iter().enumerate() {
        s.ok("PUT", &format!("/pr/_doc/{i}?refresh=true"), json!({ "n": n }));
    }
    let ranks = json!({"size": 0, "aggs": {"a": {"percentile_ranks": {"field": "n", "values": [0, 1, 1.5, 2, 4, 6]}}}});
    let r = s.ok("POST", "/pr/_search", ranks);
    let want = json!({"0.0": 0.0, "1.0": 25.0, "1.5": 50.0, "2.0": 56.25, "4.0": 79.16666666666666, "6.0": 100.0});
    assert_eq!(r["aggregations"]["a"]["values"], want);
    // the versions of a document that is not there go on
    for want in [1, 2] {
        assert_eq!(s.call("DELETE", "/t/_doc/zz", "").1["_version"], want);
    }
    assert_eq!(s.ok("PUT", "/t/_doc/zz", json!({"k": "x"}))["_version"], 3);
    // a write that no search sees is not there for _explain
    let (st, r) = s.call("POST", "/t/_explain/zz", r#"{"query":{"match_all":{}}}"#);
    assert!(st == 404 && r["matched"] == false, "{st} {r}");
    // a filtered alias tells nothing of the documents it hides
    s.ok(
        "POST",
        "/_aliases",
        json!({"actions": [{"add": {"index": "t", "alias": "f", "filter": {"term": {"k": "a"}}}}]}),
    );
    assert_eq!(s.call("GET", "/f/_ryntar/termstats?field=k&term=b", "").0, 400);
}

#[test]
fn a_verbose_simulation_tells_of_each_processor() {
    let s = S::new();
    s.ok(
        "PUT",
        "/_ingest/pipeline/in1",
        json!({"processors": [{"set": {"field": "i", "value": 1}}]}),
    );
    let run = |processors: J| {
        let body = json!({"pipeline": {"processors": processors}, "docs": [{"_source": {"n": 5}}]});
        let r = s.ok("POST", "/_ingest/pipeline/_simulate?verbose=true", body);
        r["docs"][0]["processor_results"].as_array().unwrap().clone()
    };
    let of = |r: &[J]| {
        let one = |x: &J| {
            format!(
                "{} {}",
                x["processor_type"].as_str().unwrap(),
                x["status"].as_str().unwrap()
            )
        };
        r.iter().map(one).collect::<Vec<_>>()
    };
    let r = run(json!([
        {"set": {"field": "a", "value": 1, "tag": "t1"}},
        {"set": {"if": "false", "field": "b", "value": 2}},
        {"rename": {"field": "zz", "target_field": "y", "ignore_failure": true}},
        {"pipeline": {"name": "in1"}},
        {"uppercase": {"field": "n", "on_failure": [{"set": {"field": "err", "value": "{{_ingest.on_failure_message}}"}}]}},
        {"fail": {"message": "boom"}}, {"set": {"field": "c", "value": 3}}
    ]));
    let want = [
        "set success",
        "set skipped",
        "rename error_ignored",
        "pipeline success",
        "set success",
        "uppercase error",
        "set success",
        "fail error",
    ];
    assert_eq!(of(&r), want, "{r:?}");
    assert_eq!(
        (&r[0]["tag"], &r[0]["doc"]["_source"]),
        (&json!("t1"), &json!({"a": 1, "n": 5}))
    );
    assert_eq!(r[1]["if"], json!({"condition": "false", "result": false}));
    assert_eq!(r[2]["ignored_error"]["error"]["type"], "illegal_argument_exception");
    assert_eq!(r[4]["doc"]["_ingest"]["pipeline"], "in1");
    assert_eq!(r[7]["error"]["reason"], "boom");
    let r = run(json!([{"pipeline": {"name": "nope"}}]));
    assert_eq!(of(&r), ["pipeline error"], "{r:?}");
    let r = run(json!([{"drop": {}}, {"set": {"field": "c", "value": 3}}]));
    assert_eq!(of(&r), ["drop dropped"], "{r:?}");
}

/// A mapping that asks for what is not done is refused wherever a request can bring one, and leaves nothing behind.
#[test]
fn a_mapping_that_is_not_carried_out_is_refused_everywhere() {
    let s = S::new();
    let m = json!({"mappings": {"enabled": false}});
    let why = "not supported by this server";
    s.ok("PUT", "/logs-1", json!({"aliases": {"logs": {"is_write_index": true}}}));
    for (method, path, body) in [
        ("PUT", "/new", m.clone()),
        ("PUT", "/logs-1/_mapping", m["mappings"].clone()),
        (
            "PUT",
            "/_index_template/t",
            json!({"index_patterns": ["n*"], "template": m}),
        ),
        ("PUT", "/_component_template/t", json!({"template": m})),
        (
            "PUT",
            "/_template/t",
            json!({"index_patterns": ["n*"], "mappings": m["mappings"]}),
        ),
        ("POST", "/logs/_rollover", m.clone()),
        (
            "POST",
            "/_index_template/_simulate",
            json!({"index_patterns": ["n*"], "template": m}),
        ),
    ] {
        let (status, answer) = s.call(method, path, &body.to_string());
        assert!(
            status == 400 && answer.to_string().contains(why),
            "{method} {path}: {status} {answer}"
        );
    }
    for path in ["/new", "/logs-000002", "/_index_template/t", "/_component_template/t"] {
        assert_eq!(s.call("GET", path, "").0, 404, "{path}");
    }
}

/// Templates an earlier version stored with settings that are refused now can be put right one after another.
#[test]
fn old_templates_can_be_put_right_one_by_one() {
    use crate::templates::{Kind, Templates};
    let c = json!({"template": {"mappings": {"enabled": false}}});
    let t = json!({"index_patterns": ["n*"], "composed_of": ["c"],
        "template": {"mappings": {"subobjects": false}}});
    let mut old = Templates::default();
    old.put(Kind::Component, "c", Arc::new(c.clone()), false).unwrap();
    old.put(Kind::Index, "t", Arc::new(t.clone()), false).unwrap();
    old.check(Kind::Component, "c", &json!({"template": {}})).unwrap();
    old.check(
        Kind::Index,
        "t",
        &json!({"index_patterns": ["n*"], "composed_of": ["c"]}),
    )
    .unwrap();
    assert!(old.check(Kind::Component, "c", &c).is_err());
    assert!(old.check(Kind::Index, "t", &t).is_err());
}

/// The fields within a `binary` field have its text, those within a `geo_point` the geohash, and those within shapes, vectors
/// and histograms nothing, as in Elasticsearch (asked of 9.5.7).
#[test]
fn fields_within_points_binaries_and_shapes() {
    let s = S::new();
    let subs = json!({"k": {"type": "keyword"}, "t": {"type": "text"}});
    let of = |ty: &str| json!({"type": ty, "fields": subs});
    let mut g = of("geo_point");
    g["null_value"] = json!("5,6");
    g["fields"]["p"] = json!({"type": "geo_point"});
    let mut v = of("dense_vector");
    v["dims"] = json!(2);
    let fields = json!({"b": of("binary"), "g": g, "s": of("geo_shape"), "h": of("histogram"), "sp": of("sparse_vector"), "v": v,
        "fl": {"type": "flattened"}, "r": {"type": "integer_range"}});
    let mut properties = fields.clone();
    properties["n"] = json!({"type": "nested", "properties": fields});
    let made = json!({"mappings": {"dynamic_templates": [{"d": {"match": "d*", "mapping": of("binary")}}], "properties": properties}});
    s.ok("PUT", "/t", made);
    let doc = json!({"b": "c29tZQ==", "g": [[2, 1], null], "s": "POINT(1 2)", "h": {"values": [1], "counts": [2]}, "sp": {"a": 1},
        "v": [1, 2], "fl": {"a": "x"}, "r": {"gte": 1, "lt": 5}, "d1": "YQ=="});
    let mut whole = doc.clone();
    whole["n"] = json!([doc.clone(), {"g": {"lat": 12.5, "lon": 30.25}}]);
    whole["n"][0].as_object_mut().unwrap().remove("d1");
    s.ok("PUT", "/t/_doc/1?refresh=true", whole);
    s.ok(
        "PUT",
        "/t/_doc/2?refresh=true",
        json!({"g": null, "b": ["YQ==", "Yg=="]}),
    );

    let shown = s.ok("GET", "/t/_mapping", json!({}));
    let shown = &shown["t"]["mappings"]["properties"];
    assert_eq!(shown["b"], of("binary"));
    assert_eq!(shown["d1"], of("binary"));
    assert_eq!(shown["n"]["properties"]["s"]["fields"], subs);

    let ids = |q: J| -> Vec<String> {
        let r = s.ok("POST", "/t/_search", json!({"query": q, "sort": "_doc"}));
        let hits = r["hits"]["hits"].as_array().unwrap().iter();
        hits.map(|h| h["_id"].as_str().unwrap().to_string()).collect()
    };
    let nested = |q: J| json!({"nested": {"path": "n", "query": q}});
    // (from the documents as they came, and from the segment that is made of both)
    for merged in [false, true] {
        if merged {
            s.ok("POST", "/t/_forcemerge?max_num_segments=1", json!({}));
        }
        for (field, word, want) in [
            ("b.k", "c29tZQ==", vec!["1"]),
            ("b.t", "yg", vec!["2"]),
            ("d1.k", "YQ==", vec!["1"]),
            ("g.k", "s01mtw037ms0", vec!["1"]),
            ("g.k", "s02equ04ven0", vec![]),
            ("g.t", "s01mtw037ms0", vec!["1"]),
        ] {
            assert_eq!(ids(json!({"match": {field: word}})), want, "{field} {word} {merged}");
        }
        assert_eq!(ids(json!({"exists": {"field": "g.t"}})), ["1", "2"], "{merged}");
        assert_eq!(ids(json!({"exists": {"field": "g.k"}})), ["1", "2"], "{merged}");
        // (a field that has nothing in the index is not there because of the fields within it)
        assert_eq!(ids(json!({"exists": {"field": "b"}})), [""; 0], "{merged}");
        assert_eq!(
            ids(json!({"geo_distance": {"distance": "1m", "g.p": "5,6"}})),
            ["1", "2"],
            "{merged}"
        );
        for f in ["s", "h", "sp", "v"] {
            for sub in ["k", "t"] {
                let there = json!({"exists": {"field": format!("{f}.{sub}")}});
                assert_eq!(ids(there), [""; 0], "{f}.{sub} {merged}");
            }
        }
        for (field, word) in [
            ("n.b.k", "c29tZQ=="),
            ("n.g.k", "sdjx07e3u0fu"),
            ("n.g.t", "sdjx07e3u0fu"),
        ] {
            assert_eq!(ids(nested(json!({"match": {field: word}}))), ["1"], "{field} {merged}");
        }
    }

    let fields = |f: J| {
        let r = s.ok(
            "POST",
            "/t/_search",
            json!({"_source": false, "sort": "_doc", "fields": f}),
        );
        r["hits"]["hits"][0]["fields"].clone()
    };
    let point = |lon: f64, lat: f64| json!([{"coordinates": [lon, lat], "type": "Point"}]);
    assert_eq!(fields(json!(["g"])), json!({"g": point(2.0, 1.0)}));
    let of_nested = json!({"n": [
        {"b": ["c29tZQ=="], "b.k": ["c29tZQ=="], "g": point(2.0, 1.0), "g.k": ["2", "1"], "s": point(1.0, 2.0),
            "r": [{"gte": 1, "lt": 5}], "fl": [{"a": "x"}]},
        {"g": point(30.25, 12.5), "g.k": ["{lat=12.5, lon=30.25}"]}]});
    let asked = json!(["n.b", "n.b.k", "n.g", "n.g.k", "n.s", "n.r", "n.fl"]);
    assert_eq!(fields(asked), of_nested);
    assert_eq!(fields(json!(["n.fl.a"])), json!({"n": [{"fl.a": ["x"]}]}));
}

/// Points and shapes have no order and are the key of nothing: up to 1.5.2 their latitudes were taken.
#[test]
fn points_are_neither_sorted_nor_keys() {
    let s = S::new();
    let fields = json!({"g": {"type": "geo_point"}, "s": {"type": "geo_shape"}});
    s.ok("PUT", "/t", json!({"mappings": {"properties": fields}}));
    s.ok("PUT", "/t/_doc/1?refresh=true", json!({"g": "1,2", "s": "POINT(1 2)"}));
    for (f, ty) in [("g", "geo_point"), ("s", "geo_shape")] {
        let source = json!([{"x": {"terms": {"field": f}}}]);
        for (name, agg) in [
            ("terms", json!({"terms": {"field": f}})),
            ("max", json!({"max": {"field": f}})),
            ("stats", json!({"stats": {"field": f}})),
            ("boxplot", json!({"boxplot": {"field": f}})),
            ("histogram", json!({"histogram": {"field": f, "interval": 1}})),
            ("terms", json!({"composite": {"sources": source}})),
            (
                "multi_terms",
                json!({"multi_terms": {"terms": [{"field": f}, {"field": f}]}}),
            ),
        ] {
            let body = json!({"size": 0, "aggs": {"x": agg}}).to_string();
            let (status, answer) = s.call("POST", "/t/_search", &body);
            let why = format!("Field [{f}] of type [{ty}] is not supported for aggregation [{name}]");
            assert!(status == 400 && answer.to_string().contains(&why), "{body}: {answer}");
        }
        let (status, answer) = s.call("POST", "/t/_search", &json!({"sort": [f]}).to_string());
        assert!(
            status == 400 && answer.to_string().contains("can't sort on geo_"),
            "{answer}"
        );
    }
    let counts = json!({"size": 0, "aggs": {"c": {"value_count": {"field": "g"}}, "d": {"cardinality": {"field": "g"}},
        "m": {"missing": {"field": "g"}}}});
    let r = s.ok("POST", "/t/_search", counts);
    let r = &r["aggregations"];
    assert_eq!([&r["c"]["value"], &r["d"]["value"], &r["m"]["doc_count"]], [1, 1, 0]);
}

/// Documents that bring the same new field at the same time are all taken: up to 1.5.2 one that saw the `keyword` within a text
/// before the text itself took the field for an object, and was refused.
#[test]
fn a_new_field_that_comes_from_all_sides() {
    let s = S::new();
    let words = [json!("some words"), json!(["one", null, "two"])];
    let next = std::sync::atomic::AtomicUsize::new(0);
    rdb_common::thread::scope(|scope| {
        for t in 0..4 {
            let (s, words, next) = (&s, &words, &next);
            scope.spawn(move || {
                let mut round = 0;
                while round < 400 {
                    // (all of them come to the next index together)
                    next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    while next.load(std::sync::atomic::Ordering::SeqCst) < 4 * (round + 1) {
                        std::hint::spin_loop();
                    }
                    let mut doc = serde_json::Map::new();
                    for f in 0..6 {
                        doc.insert(format!("f{f}"), words[(t + f) % 2].clone());
                    }
                    let path = format!("/n{}/_doc/{round}-{t}", round / 20);
                    let mut doc = json!({ format!("r{round}"): doc });
                    doc["same"] = json!(t);
                    let (status, r) = s.call("PUT", &path, &doc.to_string());
                    if status != 201 {
                        next.store(usize::MAX / 2, std::sync::atomic::Ordering::SeqCst);
                    }
                    assert_eq!(status, 201, "{r}");
                    round += 1;
                }
            });
        }
    });
}
