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

/// The stems of `testdata/es_recorded_stems.tsv` are those of Elasticsearch 9.5.7, for every language: words with each of
/// the endings the algorithms know; and what its lists of stop words leave. A line: the filter, its language, the words,
/// their stems (`=`: the word itself, `-`: nothing; `@x` for the words: as the `stemmer` x).
#[test]
fn stems_of_every_language() {
    use std::collections::HashMap;
    let version = crate::analysis::VERSION;
    let (mut wrong, mut words, mut languages, mut refused) = (Vec::new(), 0, 0, 0);
    let mut seen: HashMap<&str, (&str, &str)> = HashMap::new();
    for line in include_str!("testdata/es_recorded_stems.tsv").lines() {
        let f: Vec<&str> = line.split('\t').collect();
        let (kind, name) = (f[0], f[1]);
        let (given, want) = match f[2].strip_prefix('@') {
            Some(of) => seen[of],
            None => (f[2], f[3]),
        };
        if kind == "stemmer" {
            seen.insert(name, (given, want));
        }
        let filter = match kind {
            "stop" => json!({"type": kind, "stopwords": name}),
            _ => json!({"type": kind, "language": name}),
        };
        let analysis =
            json!({"filter": {"f": filter}, "analyzer": {"a": {"tokenizer": "whitespace", "filter": ["f"]}}});
        let all = match crate::analysis::Registry::new(&analysis, version, &Default::default()) {
            Ok(r) => r,
            Err(e) if e.reason == format!("not supported by this server: stemmer language [{name}]") => {
                refused += 1;
                continue;
            }
            Err(e) => {
                wrong.push(format!("{kind} {name}: {}", e.reason));
                continue;
            }
        };
        let tokens = all.get("a").unwrap().analyze(given);
        let words_of: Vec<&str> = given.split(' ').collect();
        (words, languages) = (words + words_of.len(), languages + 1);
        if kind == "stop" {
            let left: Vec<&str> = tokens.iter().map(|t| &*t.term).collect();
            if left.join(" ") != want {
                wrong.push(format!("{kind} {name}: {left:?} instead of {want}"));
            }
            continue;
        }
        let mut got = vec![""; words_of.len()];
        tokens.iter().for_each(|t| got[t.pos as usize] = &t.term);
        for ((w, want), got) in words_of.iter().zip(want.split(' ')).zip(got) {
            let want = match want {
                "=" => w,
                "-" => "",
                x => x,
            };
            if got != want {
                wrong.push(format!("{kind} {name}: {w} is {got}, not {want}"));
            }
        }
    }
    assert_eq!(refused, 18);
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(300)].join("\n")
    );
    assert!(words > 15_000 && languages > 100, "{words} {languages}");
}
