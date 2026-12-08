//! End-to-end checks of query and aggregation shapes from the XERJ benchmark (flat documents with keyword,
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
