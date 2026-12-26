//! Text analysis and the queries of token graphs against recorded answers of Elasticsearch.
use crate::api::{Server, ServerConf};
use crate::http::Request;
use rdb_common::sync::Arc;
use serde_json::{json, Value as J};

/// An answer with what differs from run to run left out, and its keys in order.
fn plain(text: &str) -> String {
    fn walk(v: J) -> J {
        match v {
            J::Object(o) => {
                let mut all: Vec<(String, J)> = o
                    .into_iter()
                    .filter(|(k, _)| k != "took")
                    .map(|(k, v)| (k, walk(v)))
                    .collect();
                all.sort_by(|a, b| a.0.cmp(&b.0));
                J::Object(all.into_iter().collect())
            }
            J::Array(a) => J::Array(a.into_iter().map(walk).collect()),
            v => v,
        }
    }
    crate::jsonin::from_str(text).map_or_else(|_| text.to_string(), |v| walk(v).to_string())
}

/// The requests of `testdata/es_recorded_analysis.json` get the recorded answers of Elasticsearch 9.5.7 (with its
/// analysis plugins): tokens, hits, scores to the last digit, highlights and errors.
#[test]
fn es_recorded_answers() {
    let data: J = crate::jsonin::from_str(include_str!("testdata/es_recorded_analysis.json")).unwrap();
    let dir = std::env::temp_dir().join(format!("anarec-{}", crate::util::new_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let fs = rdb_format::storage::LocalFs::with_options(&dir, false, false).unwrap();
    let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
    let cache = rdb_format::BlockCache::new(64 << 20, budget.clone());
    let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap());
    let conf = ServerConf {
        version: "9.5.7".into(),
        cluster_name: "t".into(),
        node_name: "n".into(),
    };
    let s = Server::new(conf, Arc::new(fs), cache, pool, budget);
    let call = |step: &J| {
        let (path, query) = crate::http::parse_target(step["path"].as_str().unwrap());
        let r = s.handle(&Request {
            method: step["method"].as_str().unwrap().into(),
            path,
            query,
            headers: vec![],
            body: match &step["body"] {
                J::Null => vec![],
                J::String(s) => s.clone().into_bytes(),
                b => b.to_string().into_bytes(),
            },
        });
        (r.status, String::from_utf8(r.body.to_vec()).unwrap())
    };
    for step in data["setup"].as_array().unwrap() {
        let (status, text) = call(step);
        assert!(
            status == 200 && !text.contains("\"errors\":true"),
            "{}: {text}",
            step["path"]
        );
    }
    let mut wrong = Vec::new();
    for step in data["requests"].as_array().unwrap() {
        let (status, text) = call(step);
        let answer = plain(step["answer"].as_str().unwrap());
        if step["status"] != json!(status) || answer != plain(&text) {
            wrong.push(format!(
                "{} {}\n  es     {} {answer}\n  ryntar {status} {}",
                step["name"],
                step["body"],
                step["status"],
                plain(&text)
            ));
        }
    }
    let _ = std::fs::remove_dir_all(dir);
    assert!(wrong.is_empty(), "{} differ\n{}", wrong.len(), wrong.join("\n"));
}
