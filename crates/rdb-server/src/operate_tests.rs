//! What an operator asks for: the disk a field takes, what searches read of it, where the copies are, and the commands that
//! move them. Recorded answers are those of Elasticsearch 9.5.7 with one node.

use crate::api::Server;
use crate::oracle::http;
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};

fn server() -> Arc<Server> {
    let s = Arc::new(crate::oracle::server());
    let _ = s.me.set(Arc::downgrade(&s));
    s
}

fn call(s: &Server, method: &str, path: &str, body: &J) -> (u16, J) {
    let text = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    http(s, method, path, text.as_bytes())
}

fn ok(s: &Server, method: &str, path: &str, body: &J) -> J {
    let (st, r) = call(s, method, path, body);
    assert!(st < 300, "{method} {path}: {st} {r}");
    r
}

const KINDS: [&str; 8] = [
    "inverted_index",
    "stored_fields",
    "doc_values",
    "points",
    "norms",
    "term_vectors",
    "knn_vectors",
    "bloom_filter",
];

fn bytes(part: &J, kind: &str) -> u64 {
    match kind {
        "inverted_index" => part[kind]["total_in_bytes"].as_u64(),
        _ => part[format!("{kind}_in_bytes")].as_u64(),
    }
    .unwrap_or_else(|| panic!("{kind} of {part}"))
}

/// The parts of an index are the files it has: nothing is counted twice, and nothing is left out.
#[test]
fn the_parts_of_an_index_are_its_size_on_disk() {
    let s = server();
    let mapping = json!({"settings": {"number_of_shards": 2}, "mappings": {"properties": {
        "t": {"type": "text", "fields": {"k": {"type": "keyword"}}}, "k": {"type": "keyword"}, "n": {"type": "long"},
        "d": {"type": "date"}, "b": {"type": "boolean"}, "ip": {"type": "ip"}, "g": {"type": "geo_point"},
        "area": {"type": "geo_shape"}, "v": {"type": "dense_vector", "dims": 8, "index": true, "similarity": "cosine"},
        "w": {"type": "dense_vector", "dims": 8, "index": false}, "s": {"type": "sparse_vector"},
        "f": {"type": "flattened"}, "ne": {"type": "nested", "properties": {"x": {"type": "text"}, "y": {"type": "long"}}},
        "r": {"type": "integer_range"}, "q": {"type": "percolator"}, "wild": {"type": "wildcard"}
    }}});
    ok(&s, "PUT", "/i", &mapping);
    for part in 0..3 {
        let docs: String = (0..200)
            .map(|i| {
                let i = part * 200 + i;
                let doc = json!({
                    "t": format!("some words of document {i}"), "k": format!("k{}", i % 13), "n": i, "d": i * 1000,
                    "b": i % 2 == 0, "ip": format!("10.0.0.{}", i % 250), "g": {"lat": i % 80, "lon": i % 170},
                    "area": {"type": "point", "coordinates": [i % 170, i % 80]},
                    "v": (0..8).map(|k| (i * 7 + k * 3) % 11 + 1).collect::<Vec<_>>(),
                    "w": (0..8).map(|k| (i + k) % 5 + 1).collect::<Vec<_>>(),
                    "s": {"a": 1.5, format!("x{}", i % 9): 0.5}, "f": {"a": format!("v{i}"), "b": {"c": "z"}},
                    "ne": [{"x": "one two", "y": i}, {"x": "three", "y": 1}], "r": {"gte": i, "lt": i + 5},
                    "wild": format!("abc{i}def"), "q": {"term": {"k": format!("k{i}")}}, "dyn": i as f64 / 3.0
                });
                format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{doc}\n")
            })
            .collect();
        let (st, r) = http(&s, "POST", "/i/_bulk?refresh=true", docs.as_bytes());
        assert!(st == 200 && r["errors"] == false, "{r}");
    }
    ok(&s, "DELETE", "/i/_doc/7?refresh=true", &J::Null);
    for merged in [false, true] {
        if merged {
            ok(&s, "POST", "/i/_forcemerge?max_num_segments=1", &J::Null);
        }
        let r = ok(&s, "POST", "/i/_disk_usage?run_expensive_tasks=true", &J::Null);
        assert_eq!(r["_shards"], json!({"total": 2, "successful": 2, "failed": 0}));
        let (all, fields) = (&r["i"]["all_fields"], r["i"]["fields"].as_object().unwrap());
        let total = all["total_in_bytes"].as_u64().unwrap();
        assert_eq!(r["i"]["store_size_in_bytes"], total);
        let stats = ok(&s, "GET", "/i/_stats/store", &J::Null);
        assert_eq!(stats["indices"]["i"]["total"]["store"]["size_in_bytes"], total);
        assert_eq!(KINDS.iter().map(|k| bytes(all, k)).sum::<u64>(), total);
        for k in KINDS {
            assert_eq!(fields.values().map(|f| bytes(f, k)).sum::<u64>(), bytes(all, k), "{k}");
        }
        for (name, f) in fields {
            let sum: u64 = KINDS.iter().map(|k| bytes(f, k)).sum();
            assert_eq!(f["total_in_bytes"], sum, "{name}");
        }
        let has = |field: &str, kind: &str| assert!(bytes(&fields[field], kind) > 0, "{field} {kind}: {fields:#?}");
        for (field, kind) in [
            ("t", "inverted_index"),
            ("t.k", "doc_values"),
            ("k", "inverted_index"),
            ("n", "doc_values"),
            ("g", "doc_values"),
            ("v", "knn_vectors"),
            ("w", "knn_vectors"),
            ("s", "inverted_index"),
            ("ne.x", "inverted_index"),
            ("ne.y", "doc_values"),
            ("_source", "stored_fields"),
            ("_id", "stored_fields"),
        ] {
            has(field, kind);
        }
        // (what stands in no field is small: the heads of the files and what fills them up)
        let other = fields
            .iter()
            .filter(|(k, _)| k.starts_with('_'))
            .map(|(_, f)| f["total_in_bytes"].as_u64().unwrap());
        assert!(other.sum::<u64>() < total, "{fields:#?}");
    }
    // (something has to be there, unless the request says otherwise)
    let of = |target: &str| {
        let path = format!("/{target}run_expensive_tasks=true");
        call(&s, "POST", &path, &J::Null).0
    };
    assert_eq!(of("no*/_disk_usage?"), 404);
    assert_eq!(of("no/_disk_usage?ignore_unavailable=true&"), 404);
    assert_eq!(of("no*/_disk_usage?allow_no_indices=true&"), 200);
    // (an index without documents has nothing but what describes it)
    ok(&s, "PUT", "/none", &J::Null);
    let r = ok(&s, "POST", "/none/_disk_usage?run_expensive_tasks=true", &J::Null);
    assert_eq!(
        r["none"]["store_size_in_bytes"],
        r["none"]["all_fields"]["total_in_bytes"]
    );
}

/// The counters of each field of an index, added up over its copies.
fn reads(s: &Server, index: &str) -> crate::btree::BTreeMap<(String, String), i64> {
    let r = ok(s, "GET", &format!("/{index}/_field_usage_stats"), &J::Null);
    let mut out = crate::btree::BTreeMap::new();
    for shard in r[index]["shards"].as_array().unwrap() {
        for (field, of) in shard["stats"]["fields"].as_object().unwrap() {
            for (kind, n) in of.as_object().unwrap() {
                let parts: Vec<(String, &J)> = match n {
                    J::Object(o) => o.iter().map(|(k, n)| (k.clone(), n)).collect(),
                    n => vec![(kind.clone(), n)],
                };
                for (kind, n) in parts {
                    *out.entry((field.clone(), kind)).or_insert(0) += n.as_i64().unwrap();
                }
            }
        }
    }
    out
}

/// What each request reads of which field. A case has what Elasticsearch counts (without `_nested_path`, which there is not
/// here) and, where this storage is read in another way, what is counted here: the values of a column have their
/// dictionary beside them, sums need no index of points, and frequencies are read for scores only.
#[test]
fn what_is_read_is_counted_as_elasticsearch_does() {
    let s = server();
    let mut wrong = Vec::new();
    let mut cases = 0;
    for line in include_str!("testdata/es_recorded_field_usage.jsonl").lines() {
        let c: J = crate::jsonin::from_str(line).unwrap();
        let (method, path) = (c[0].as_str().unwrap(), c[1].as_str().unwrap());
        if c.as_array().unwrap().len() == 3 {
            // (the index and its documents)
            ok(&s, method, path, &c[2]);
            continue;
        }
        cases += 1;
        let before = reads(&s, "u");
        ok(&s, method, path, &c[2]);
        let mut got = Map::new();
        for ((field, kind), n) in reads(&s, "u") {
            let more = n - before.get(&(field.clone(), kind.clone())).copied().unwrap_or(0);
            if more != 0 {
                let of = got.entry(field).or_insert_with(|| json!({}));
                of[kind] = more.into();
            }
        }
        let want = c.get(4).unwrap_or(&c[3]);
        if J::Object(got.clone()) != *want {
            wrong.push(format!(
                "{method} {path} {}\n   is {}\n want {want}",
                c[2],
                J::Object(got)
            ));
        }
    }
    assert!(
        cases > 30 && wrong.is_empty(),
        "{} of {cases}:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Every command, every error of a body, and what the other two paths say: as Elasticsearch answers them.
#[test]
fn commands_are_answered_as_elasticsearch_does() {
    let s = server();
    for (index, replicas) in [("fg_a", 0), ("fg_r", 1)] {
        let shards = 2 - replicas;
        let body = json!({"settings": {"number_of_shards": shards, "number_of_replicas": replicas}});
        ok(&s, "PUT", &format!("/{index}"), &body);
    }
    let node = crate::obs::node_id();
    let told = |text: String| -> J {
        // (the long description of a node, and what differs from one run to the next)
        let text = text.replace(node, "NODE");
        let desc = regex::Regex::new(r#"(from |to |node )(\{[^{}" ]*\})+"#).unwrap();
        let text = desc.replace_all(&text, "$1{NODEDESC}");
        let id = regex::Regex::new(r"a\[id=[^\]]*\]").unwrap();
        let text = id.replace_all(&text, "a[id=ID]");
        let uuid = regex::Regex::new(r#"("index_uuid":")[^"]*"#).unwrap();
        let text = uuid.replace_all(&text, "${1}U");
        let why = regex::Regex::new(r#"(reason: )\[YES[^"]*"#).unwrap();
        let mut v: J = crate::jsonin::from_str(&why.replace_all(&text, "${1}...")).unwrap();
        // (what is said of the versions of nodes has the numbers of this server)
        for e in v
            .get_mut("explanations")
            .and_then(J::as_array_mut)
            .into_iter()
            .flatten()
        {
            let decisions = e["decisions"].as_array_mut().unwrap();
            decisions.retain(|d| d["decider"] != "node_version");
        }
        v
    };
    // (the place of an error comes after the id of a node, which is shorter here)
    let place = regex::Regex::new(r"\[1:[0-9]+\]").unwrap();
    let (mut wrong, mut cases) = (Vec::new(), 0);
    for line in include_str!("testdata/es_recorded_reroute.jsonl").lines() {
        let c: J = crate::jsonin::from_str(line).unwrap();
        cases += 1;
        let (method, path) = (c[0].as_str().unwrap(), c[1].as_str().unwrap());
        let body = c[2].as_str().unwrap_or("").replace("NODE", node);
        let (st, text) = crate::oracle::http_text(&s, method, path, &body);
        let unplaced = |v: J| match c[2].as_str().is_some_and(|b| b.contains("NODE")) {
            true => crate::jsonin::from_str(&place.replace_all(&v.to_string(), "[1:N]")).unwrap(),
            false => v,
        };
        // (the body of an answer to `HEAD` is left out where it is sent)
        let got = match text.is_empty() || method == "HEAD" {
            true => J::Null,
            false => unplaced(told(text)),
        };
        if (json!(st), &got) != (c[3].clone(), &unplaced(c[4].clone())) {
            wrong.push(format!(
                "{method} {path} {body}\n   is {st} {got}\n want {} {}",
                c[3], c[4]
            ));
        }
    }
    assert!(
        cases > 100 && wrong.is_empty(),
        "{} of {cases}:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Nodes that are excluded before they are there are remembered; the only master cannot go without.
#[test]
fn exclusions_are_kept_on_a_single_node() {
    let s = server();
    const PATH: &str = "/_cluster/voting_config_exclusions";
    let kept = || {
        let r = ok(&s, "GET", "/_cluster/state/metadata", &J::Null);
        r["metadata"]["cluster_coordination"]["voting_config_exclusions"].clone()
    };
    ok(&s, "POST", &format!("{PATH}?node_names=x,y"), &J::Null);
    ok(&s, "POST", &format!("{PATH}?node_ids=z"), &J::Null);
    ok(&s, "POST", &format!("{PATH}?node_names=x"), &J::Null);
    let all = json!([
        {"node_id": "_absent_", "node_name": "x"}, {"node_id": "_absent_", "node_name": "y"},
        {"node_id": "z", "node_name": "_absent_"}
    ]);
    assert_eq!(kept(), all);
    let (st, r) = call(&s, "POST", &format!("{PATH}?node_names=a,b,c,d,e,f,g,h"), &J::Null);
    assert_eq!(
        (st, r["error"]["reason"].as_str().unwrap()),
        (
            400,
            "add voting config exclusions request for nodes named [a, b, c, d, e, f, g, h] would add [8] exclusions to the existing [3] which would exceed the maximum of [10] set by [cluster.max_voting_config_exclusions]"
        )
    );
    ok(&s, "DELETE", PATH, &J::Null);
    assert_eq!(kept(), json!([]));
    let (st, r) = call(&s, "POST", &format!("{PATH}?node_names=n"), &J::Null);
    assert_eq!((st, &r["error"]["type"]), (503, &json!("timeout_exception")), "{r}");
    let (st, _) = call(&s, "DELETE", PATH, &J::Null);
    assert_eq!(st, 503, "the node is there");
    ok(&s, "DELETE", &format!("{PATH}?wait_for_removal=false"), &J::Null);
    assert_eq!(kept(), json!([]));
}

/// `_info` counts what there was: connections, scripts, and the documents that pipelines have seen, not simulated ones.
#[test]
fn pipelines_are_counted() {
    let s = server();
    let p =
        json!({"processors": [{"set": {"field": "a", "value": 1}}, {"fail": {"message": "no", "if": "ctx.b == 1"}}]});
    ok(&s, "PUT", "/_ingest/pipeline/counted_p", &p);
    ok(
        &s,
        "PUT",
        "/_ingest/pipeline/counted_q",
        &json!({"processors": [{"pipeline": {"name": "counted_p"}}]}),
    );
    let count = |name: &str| {
        let r = ok(&s, "GET", "/_info/ingest", &J::Null);
        let p = &r["ingest"]["pipelines"][name];
        (p["count"].clone(), p["failed"].clone(), p["current"].clone())
    };
    assert_eq!(count("counted_p"), (json!(0), json!(0), json!(0)));
    ok(&s, "POST", "/i/_doc?pipeline=counted_p", &json!({"b": 2}));
    ok(&s, "POST", "/i/_doc?pipeline=counted_q", &json!({"b": 2}));
    assert!(call(&s, "POST", "/i/_doc?pipeline=counted_p", &json!({"b": 1})).0 >= 400);
    ok(
        &s,
        "POST",
        "/_ingest/pipeline/counted_p/_simulate",
        &json!({"docs": [{"_source": {"b": 2}}]}),
    );
    assert_eq!(count("counted_p"), (json!(3), json!(1), json!(0)));
    assert_eq!(count("counted_q"), (json!(1), json!(0), json!(0)));
    ok(&s, "DELETE", "/_ingest/pipeline/counted_q", &J::Null);
    let r = ok(&s, "GET", "/_info/_all", &J::Null);
    assert!(r["ingest"]["pipelines"].get("counted_q").is_none());
    let names: Vec<&String> = r.as_object().unwrap().keys().collect();
    assert_eq!(names, ["cluster_name", "http", "ingest", "thread_pool", "script"]);
}
