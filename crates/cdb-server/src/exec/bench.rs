//! Micro-benchmark of the clause executor against the legacy evaluator on one segment of 2M documents:
//! `cargo test --release -p cdb-server exec_bench -- --ignored --nocapture` (`EXEC_BENCH_DOCS` to change the
//! size). Both sides produce the live match bitmap of the segment in filter context; the results are checked
//! equal.

use super::*;
use crate::index::Index;
use crate::oracle::{self, http};
use crate::query::{parse, ShardCtx};
use cdb_common::sync::Arc;
use serde_json::json;
use std::time::Instant;

struct R(u64);
impl R {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const BASE_MS: i64 = 1_600_000_000_000;

fn load(s: &crate::api::Server, docs: u64) {
    let mapping = json!({
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {"properties": {
            "ts": {"type": "date"},
            "n_rand": {"type": "long"},
            "kw_low": {"type": "keyword"},
            "kw_high": {"type": "keyword"},
            "status": {"type": "integer"},
            "sparse": {"type": "long"},
        }}
    });
    let (st, r) = http(s, "PUT", "/b", mapping.to_string().as_bytes());
    assert_eq!(st, 200, "{r}");
    let mut rng = R(0x2545_F491_4F6C_DD1D);
    let mut body = String::new();
    for i in 0..docs {
        let status = [200, 200, 200, 200, 200, 200, 200, 304, 404, 500][rng.below(10) as usize];
        let low = ["a", "b", "c", "d", "e"][rng.below(5) as usize];
        let mut d = json!({
            "ts": BASE_MS + i as i64 * 1000 + rng.below(1000) as i64,
            "n_rand": rng.below(1_000_000_000),
            "kw_low": low,
            "kw_high": format!("h{:06}", rng.below(200_000)),
            "status": status,
        });
        if rng.below(20) == 0 {
            d["sparse"] = json!(rng.below(1000));
        }
        body.push_str("{\"index\":{}}\n");
        body.push_str(&d.to_string());
        body.push('\n');
        if (i + 1) % 50_000 == 0 || i + 1 == docs {
            let (st, r) = http(s, "POST", "/b/_bulk", body.as_bytes());
            assert_eq!(st, 200);
            assert_ne!(r["errors"], json!(true));
            body.clear();
        }
        if (i + 1) % 500_000 == 0 {
            http(s, "POST", "/b/_refresh", b"");
        }
    }
    let (st, _) = http(s, "POST", "/b/_refresh", b"");
    assert_eq!(st, 200);
    let (st, r) = http(s, "POST", "/b/_forcemerge?max_num_segments=1", b"");
    assert_eq!(st, 200, "{r}");
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.total_cmp(b));
    v[v.len() / 2]
}

#[test]
#[ignore]
fn exec_bench() {
    let docs: u64 = std::env::var("EXEC_BENCH_DOCS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2_000_000);
    let s = oracle::server();
    let t = Instant::now();
    load(&s, docs);
    eprintln!("loaded {docs} docs in {:.1} s", t.elapsed().as_secs_f64());
    let index: Arc<Index> = s.cat().write_index("b").expect("index").expect("index");
    let snap = index.shards[0].snapshot();
    let mapping = index.mapping().clone();
    assert_eq!(snap.segs.len(), 1);
    let ts = |pct: f64| BASE_MS + (docs as f64 * 1000.0 * pct) as i64;
    let terms100: Vec<String> = (0..100).map(|i| format!("h{:06}", i * 1999)).collect();
    let cases: Vec<(&str, serde_json::Value)> = vec![
        ("term low-card (20%)", json!({"term": {"kw_low": "c"}})),
        ("term high-card (~10 rows)", json!({"term": {"kw_high": "h012345"}})),
        ("term integer (status 404, 10%)", json!({"term": {"status": 404}})),
        ("terms 100 values", json!({"terms": {"kw_high": terms100}})),
        (
            "range clustered 1%",
            json!({"range": {"ts": {"gte": ts(0.40), "lt": ts(0.41)}}}),
        ),
        (
            "range clustered 50%",
            json!({"range": {"ts": {"gte": ts(0.25), "lt": ts(0.75)}}}),
        ),
        (
            "range unclustered 1%",
            json!({"range": {"n_rand": {"gte": 400_000_000, "lt": 410_000_000}}}),
        ),
        (
            "range unclustered 50%",
            json!({"range": {"n_rand": {"gte": 250_000_000, "lt": 750_000_000}}}),
        ),
        (
            "bool term AND range",
            json!({"bool": {"filter": [{"term": {"kw_low": "c"}}, {"range": {"n_rand": {"gte": 250_000_000, "lt": 750_000_000}}}]}}),
        ),
        (
            "bool rare term AND range",
            json!({"bool": {"filter": [{"term": {"kw_high": "h012345"}}, {"range": {"ts": {"gte": ts(0.0), "lt": ts(0.5)}}}]}}),
        ),
        (
            "bool range must_not term",
            json!({"bool": {"filter": [{"range": {"ts": {"gte": ts(0.25), "lt": ts(0.75)}}}], "must_not": [{"term": {"status": 200}}]}}),
        ),
        ("exists (5%)", json!({"exists": {"field": "sparse"}})),
    ];
    let iters = 9;
    eprintln!("\n| query | matches | legacy ms | new ms | speed-up | top clause |\n|---|---|---|---|---|---|");
    for (name, body) in cases {
        let q = parse(&body).expect("parse");
        let st = &snap.segs[0];
        let (mut tl, mut tn) = (Vec::new(), Vec::new());
        let (mut nl, mut nn) = (0, 0);
        let mut top = "";
        for i in 0..iters + 2 {
            // a new context per run: per-request caches are not carried over
            let ctx = ShardCtx::new(&index, &snap, &mapping, false);
            let t = Instant::now();
            let a = ctx.eval(&q, st, false).expect("eval").docs;
            let dl = t.elapsed().as_secs_f64() * 1e3;
            let ctx = ShardCtx::new(&index, &snap, &mapping, false);
            let t = Instant::now();
            let c = compile(&ctx, &q, st, false).expect("compile");
            let b = live_matches(&*c, st, None).expect("bitmap");
            let dn = t.elapsed().as_secs_f64() * 1e3;
            assert_eq!(a, b, "{name}");
            top = c.name();
            (nl, nn) = (a.len(), b.len());
            if i >= 2 {
                tl.push(dl);
                tn.push(dn);
            }
        }
        assert_eq!(nl, nn);
        let (l, n) = (median(tl), median(tn));
        eprintln!("| {name} | {nl} | {l:.3} | {n:.3} | {:.1}x | {top} |", l / n.max(1e-9));
    }
}
