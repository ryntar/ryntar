//! Double columns written before 1.4.0, when `-0.0` and `0.0` were one value, and `-0` was read as `-0.0`.
use crate::api::{Server, ServerConf};
use crate::oracle::http;
use rdb_common::sync::Arc;
use rdb_format::storage::{MemStorage, Storage};
use serde_json::{json, Value as J};

fn server(storage: Arc<dyn Storage>) -> Server {
    let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
    let cache = rdb_format::BlockCache::new(64 << 20, budget.clone());
    let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
    let conf = ServerConf {
        version: "9.5.7".into(),
        cluster_name: "t".into(),
        node_name: "n".into(),
    };
    Server::new(conf, storage, cache, pool, budget)
}

fn ok(s: &Server, method: &str, path: &str, body: &str) -> J {
    let (st, r) = http(s, method, path, body.as_bytes());
    assert!(st == 200 || st == 201, "{method} {path} {body}: {st} {r}");
    r
}

const DIR_ENTRY: usize = 24;
const FOOTER: usize = 48;

/// The places of the marks of the double columns in a segment file, and what is there.
fn marks(b: &[u8]) -> Vec<(usize, u8)> {
    let f = b.len() - FOOTER;
    let cols = u32::from_le_bytes(b[f + 16..f + 20].try_into().unwrap()) as usize;
    let dir = u64::from_le_bytes(b[f + 24..f + 32].try_into().unwrap()) as usize;
    (0..cols)
        .map(|c| dir + c * DIR_ENTRY)
        .filter(|e| b[e + 20] == 0) // (a double)
        .map(|e| (e + 21, b[e + 21]))
        .collect()
}

/// The segment file as it was written before the marks.
fn as_before(b: &mut [u8]) {
    for (at, mark) in marks(b) {
        assert_eq!(mark, 1);
        b[at] = 0;
    }
    let f = b.len() - FOOTER;
    let dir = u64::from_le_bytes(b[f + 24..f + 32].try_into().unwrap()) as usize;
    let sum = crc32fast::hash(&b[dir..f]);
    b[f + 20..f + 24].copy_from_slice(&sum.to_le_bytes());
    let sum = crc32fast::hash(&b[f..f + 32]);
    b[f + 32..f + 36].copy_from_slice(&sum.to_le_bytes());
}

fn segment_files(st: &dyn Storage, uuid: &str) -> Vec<String> {
    let mut out: Vec<String> = (st.list(uuid).unwrap().into_iter())
        .filter(|p| p.ends_with("seg"))
        .collect();
    out.sort();
    out
}

/// (No `fields` and `docvalue_fields`: those are read from the text of the document, where the zeros are as they came.)
fn requests() -> Vec<J> {
    let hits =
        |query: J| json!({"size": 500, "_source": false, "track_total_hits": true, "query": query, "sort": ["id"]});
    let mut out = Vec::new();
    for f in ["d", "f", "m", "h", "x"] {
        for (op, x) in [
            ("lt", "0"),
            ("lte", "0"),
            ("gt", "0"),
            ("gte", "0"),
            ("lt", "-0.0"),
            ("lte", "-0.0"),
            ("gt", "-0.0"),
            ("gte", "-0.0"),
        ] {
            let x: J = crate::jsonin::from_str(x).unwrap();
            out.push(hits(json!({"range": {f: {op: x}}})));
        }
        out.push(hits(json!({"range": {f: {"gte": -1, "lt": 0}}})));
        out.push(hits(json!({"term": {f: 0}})));
        out.push(hits(json!({"term": {f: -0.0}})));
        out.push(hits(json!({"terms": {f: [0, 1]}})));
        for order in ["asc", "desc"] {
            for size in [3, 500] {
                out.push(json!({"size": size, "_source": false, "sort": [{f: {"order": order}}, "id"]}));
            }
        }
        out.push(json!({"size": 5, "_source": false, "sort": [{f: "asc"}, "id"], "search_after": [0.0, 20]}));
        out.push(json!({"size": 0, "aggs": {
            "t": {"terms": {"field": f, "size": 50}}, "s": {"extended_stats": {"field": f}},
            "mn": {"min": {"field": f}}, "mx": {"max": {"field": f}}, "c": {"cardinality": {"field": f}},
            "h": {"histogram": {"field": f, "interval": 1}}, "p": {"percentiles": {"field": f}},
            "r": {"range": {"field": f, "ranges": [{"to": 0}, {"from": 0}]}},
            "v": {"value_count": {"field": f}}, "co": {"composite": {"sources": [{"x": {"terms": {"field": f}}}]}}}}));
        // (zeros alone: their bounds are the answer)
        out.push(json!({"size": 0, "query": {"range": {f: {"gte": -0.5, "lte": 0.5}}}, "aggs": {
            "mn": {"min": {"field": f}}, "mx": {"max": {"field": f}}, "s": {"sum": {"field": f}}, "t": {"terms": {"field": f}}}}));
    }
    out.push(
        json!({"size": 500, "_source": false, "sort": [{"n.d": {"order": "asc", "nested": {"path": "n"}}}, "id"]}),
    );
    out.push(hits(
        json!({"nested": {"path": "n", "query": {"range": {"n.d": {"lt": 0}}}}}),
    ));
    out.push(hits(json!({"nested": {"path": "n", "query": {"term": {"n.d": 0}}}})));
    out
}

/// The answers as text (where the zeros differ), without what names the index.
fn answers(s: &Server, index: &str) -> Vec<String> {
    (requests().iter())
        .map(|b| {
            let mut r = ok(s, "POST", &format!("/{index}/_search"), &b.to_string());
            r.as_object_mut().unwrap().remove("took");
            format!("{b}\n  {}", r.to_string().replace(&format!("\"{index}\""), "\"_\""))
        })
        .collect()
}

/// The documents; `zero` is what stands for the zero in question. The field `x` has nothing but zeros.
fn bulk(from: u32, zero: &str) -> String {
    let z = zero;
    let mut out = String::new();
    for i in from..from + 60 {
        let (d, m) = match i % 7 {
            0 => (z.to_string(), format!("[{z}, 1.5]")),
            1 => ("0.0".into(), format!("[-1.0, {z}]")),
            2 => ("-1.0".into(), format!("[{z}, 0.0]")),
            3 => ("1.0".into(), "[0.0, 1.0]".into()),
            4 => ("null".into(), format!("[-2.0, {z}, 2.0]")),
            5 => (z.to_string(), z.to_string()),
            _ => (format!("{}.25", i), "null".into()),
        };
        out += &format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n");
        out += &format!(
            "{{\"id\":{i},\"d\":{d},\"f\":{d},\"h\":{d},\"m\":{m},\"x\":{z},\"n\":[{{\"d\":{d}}},{{\"d\":{m}}}]}}\n"
        );
    }
    out
}

#[test]
fn zeros_of_older_segments_are_one_value() {
    let storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let s = server(storage.clone());
    for (index, zero) in [("old", "-0.0"), ("kept", "-0.0"), ("twin", "0.0")] {
        ok(
            &s,
            "PUT",
            &format!("/{index}"),
            r#"{"settings": {"number_of_shards": 1, "refresh_interval": "-1", "index.sort.field": ["d", "id"]},
                "mappings": {"properties": {"id": {"type": "integer"}, "d": {"type": "double"}, "f": {"type": "float"},
                "h": {"type": "half_float"}, "m": {"type": "double"}, "x": {"type": "double"},
                "n": {"type": "nested", "properties": {"d": {"type": "double"}}}}}}"#,
        );
        for from in [0, 60] {
            let r = ok(&s, "POST", &format!("/{index}/_bulk?refresh=true"), &bulk(from, zero));
            assert_eq!(r["errors"], false, "{r}");
        }
        ok(&s, "POST", &format!("/{index}/_flush"), "");
    }
    assert!(answers(&s, "kept") != answers(&s, "twin"), "two zeros are two values");
    let uuid = |s: &Server| {
        ok(s, "GET", "/old/_settings", "")["old"]["settings"]["index"]["uuid"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let uuid = uuid(&s);
    s.save_catalog().unwrap();
    let files = segment_files(&*storage, &uuid);
    assert!(files.len() >= 4, "two segments with nested tables: {files:?}");
    for p in &files {
        let mut b = storage.read_all(p).unwrap();
        as_before(&mut b);
        storage.delete(p).unwrap();
        let mut w = storage.create(p).unwrap();
        w.write_all(&b).unwrap();
        w.finish().unwrap();
    }
    let s2 = server(storage.clone());
    s2.load_catalog().unwrap();
    drop(s);
    let same = |what: &str| {
        for (a, b) in answers(&s2, "old").iter().zip(answers(&s2, "twin")) {
            let at = (a.bytes().zip(b.bytes()))
                .position(|(x, y)| x != y)
                .unwrap_or(0)
                .saturating_sub(150);
            let part = |t: &str| t.chars().skip(at).take(300).collect::<String>();
            let request = a.lines().next().unwrap();
            assert!(*a == b, "{what}: {request}\n{}\n{}", part(a), part(&b));
        }
    };
    same("as they were written");
    for index in ["old", "twin", "kept"] {
        ok(&s2, "POST", &format!("/{index}/_forcemerge?max_num_segments=1"), "");
    }
    same("merged");
    assert!(
        answers(&s2, "kept") != answers(&s2, "twin"),
        "a merge keeps the two zeros"
    );
    // the merged segment says that its zeros are kept
    for p in segment_files(&*storage, &uuid) {
        if !files.contains(&p) {
            let m = marks(&storage.read_all(&p).unwrap());
            assert!(!m.is_empty() && m.iter().all(|m| m.1 == 1), "{p}: {m:?}");
        }
    }
}
