//! `_source` and `_routing` of a mapping (the answers here were compared with those of Elasticsearch 9.5.7).
use crate::oracle::{server, server_on};
use crate::regress::{call, good};
use serde_json::{json, Value as J};

const FIELDS: &str = r#""k":{"type":"keyword"},"t":{"type":"text"},"ts":{"type":"text","store":true},"n":{"type":"long"},"ns":{"type":"nested","properties":{"a":{"type":"keyword"},"z":{"type":"keyword"}}}"#;
const DOC: &str = r#"{"k":"kk","t":"quick fox","ts":"stored words","n":5,"ns":[{"a":"A","z":"Z"}]}"#;

#[track_caller]
fn fails(s: &crate::api::Server, of: &str, body: &str, kind: &str, why: &str) {
    let (status, v) = call(s, of, body);
    let e = &v["error"]["root_cause"].get(0).unwrap_or(&v["error"]).clone();
    assert!(
        status >= 400 && e["type"] == json!(kind) && e["reason"].as_str().is_some_and(|r| r.contains(why)),
        "{of}: {status} {v}"
    );
}

fn made(s: &crate::api::Server, name: &str, source: &str) {
    let m = format!(
        r#"{{"settings":{{"number_of_shards":1}},"mappings":{{"_source":{source},"properties":{{{FIELDS}}}}}}}"#
    );
    good(s, &format!("PUT /{name}"), &m);
    good(s, &format!("PUT /{name}/_doc/1?refresh=true"), DOC);
}

#[test]
fn a_source_that_is_off_is_not_shown_and_everything_else_is_found() {
    let s = server();
    made(&s, "sd", r#"{"enabled":false}"#);
    good(
        &s,
        "PUT /set",
        r#"{"settings":{"index.mapping.source.mode":"disabled"}}"#,
    );
    good(&s, "PUT /set/_doc/1?refresh=true", DOC);
    for i in ["sd", "set"] {
        assert!(good(&s, &format!("GET /{i}/_doc/1"), "").get("_source").is_none());
        let hit =
            good(&s, &format!("POST /{i}/_search"), r#"{"query":{"match":{"t":"fox"}}}"#)["hits"]["hits"][0].clone();
        assert!(hit["_id"] == "1" && hit.get("_source").is_none(), "{hit}");
        fails(
            &s,
            &format!("GET /{i}/_source/1"),
            "",
            "resource_not_found_exception",
            "Source not found",
        );
        fails(
            &s,
            &format!("POST /{i}/_update/1"),
            r#"{"doc":{"n":6}}"#,
            "document_source_missing_exception",
            "[1]",
        );
        fails(
            &s,
            &format!("POST /{i}/_search"),
            r#"{"_source":["k"]}"#,
            "illegal_argument_exception",
            "_source is disabled",
        );
        fails(
            &s,
            &format!("POST /{i}/_update_by_query"),
            "",
            "illegal_argument_exception",
            "didn't store _source",
        );
    }
    let body = r#"{"fields":["k","t"],"docvalue_fields":["n"],"stored_fields":["ts","_source"]}"#;
    let hit = good(&s, "POST /sd/_search", body)["hits"]["hits"][0].clone();
    assert_eq!(hit["fields"], json!({"n": [5], "ts": ["stored words"]}), "{hit}");
    let v = good(&s, "POST /_query", r#"{"query":"FROM sd | KEEP k, n, t, ts"}"#);
    assert_eq!(v["values"], json!([["kk", 5, null, "stored words"]]));
    // the texts are read again by a merge
    good(&s, "PUT /sd/_doc/2?refresh=true", DOC);
    good(&s, "POST /sd/_forcemerge?max_num_segments=1", "");
    let r = good(&s, "POST /sd/_search", r#"{"query":{"match":{"t":"fox"}}}"#);
    assert_eq!(r["hits"]["total"]["value"], json!(2));
    fails(
        &s,
        "PUT /sd/_mapping",
        r#"{"_source":{"enabled":true}}"#,
        "illegal_argument_exception",
        "[enabled] from [false] to [true]",
    );
}

#[test]
fn a_source_is_shown_without_what_the_mapping_leaves_out() {
    let s = server();
    made(&s, "se", r#"{"excludes":["t","ns.a"]}"#);
    made(&s, "si", r#"{"includes":["k","ns.z"]}"#);
    let se = json!({"k": "kk", "ts": "stored words", "n": 5, "ns": [{"z": "Z"}]});
    for (i, want) in [("se", se), ("si", json!({"k": "kk", "ns": [{"z": "Z"}]}))] {
        let whole = r#"{"query":{"nested":{"path":"ns","query":{"term":{"ns.a":"A"}},"inner_hits":{}}},"aggs":{"h":{"top_hits":{}}}}"#;
        let r = good(&s, &format!("POST /{i}/_search"), whole);
        let hit = &r["hits"]["hits"][0];
        for got in [
            &good(&s, &format!("GET /{i}/_doc/1"), "")["_source"],
            &good(&s, &format!("GET /{i}/_source/1"), ""),
            &hit["_source"],
            &r["aggregations"]["h"]["hits"]["hits"][0]["_source"],
        ] {
            assert_eq!(got, &want, "{i}");
        }
        assert_eq!(
            hit["inner_hits"]["ns"]["hits"]["hits"][0]["_source"],
            json!({"z": "Z"}),
            "{r}"
        );
        let r = good(
            &s,
            &format!("POST /{i}/_search"),
            r#"{"query":{"match":{"t":"fox"}},"highlight":{"fields":{"t":{}}},"fields":["t"]}"#,
        );
        let hit = &r["hits"]["hits"][0];
        assert!(
            hit["_id"] == "1" && hit.get("highlight").is_none() && hit.get("fields").is_none(),
            "{r}"
        );
        fails(
            &s,
            &format!("PUT /{i}/_mapping"),
            r#"{"_source":{"includes":["x"]}}"#,
            "illegal_argument_exception",
            "Cannot update parameter [includes]",
        );
    }
    // an update begins with what is seen: the rest is gone
    good(&s, "POST /se/_update/1?refresh=true", r#"{"doc":{"n":6}}"#);
    let r = good(&s, "POST /se/_search", r#"{"query":{"match":{"t":"fox"}}}"#);
    assert_eq!(r["hits"]["total"]["value"], json!(0));
    fails(
        &s,
        "PUT /sc",
        r#"{"mappings":{"_source":{"excludes":["c"]},"properties":{"c":{"type":"completion"}}}}"#,
        "illegal_argument_exception",
        "not supported",
    );
}

#[test]
fn the_rules_are_there_after_a_start() {
    let files: rdb_common::sync::Arc<dyn rdb_format::storage::Storage> =
        rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::default());
    let started = || {
        let s = server_on(files.clone());
        s.journaled.store(true, std::sync::atomic::Ordering::SeqCst);
        s.load_catalog().unwrap();
        s
    };
    let s = started();
    made(&s, "se", r#"{"excludes":["t"]}"#);
    good(
        &s,
        "PUT /set",
        r#"{"settings":{"index.mapping.source.mode":"disabled"},"mappings":{"_routing":{"required":true}}}"#,
    );
    good(&s, "PUT /set/_doc/1?routing=x", DOC);
    s.close_data();
    drop(s);
    let s = started();
    assert!(good(&s, "GET /se/_doc/1", "")["_source"].get("t").is_none());
    assert!(good(&s, "GET /set/_doc/1?routing=x", "").get("_source").is_none());
    fails(&s, "GET /set/_doc/1", "", "routing_missing_exception", "[set]/[1]");
}

#[test]
fn a_routing_that_is_required_is_asked_for() {
    let s = server();
    good(
        &s,
        "PUT /rr",
        r#"{"mappings":{"_routing":{"required":true}},"aliases":{"ra":{"routing":"x"}}}"#,
    );
    let why = "routing is required for [rr]/";
    for (of, body) in [
        ("PUT /rr/_doc/1", "{}"),
        ("PUT /rr/_doc/1?routing=", "{}"),
        ("POST /rr/_doc", "{}"),
        ("PUT /rr/_create/1", "{}"),
        ("GET /rr/_doc/1", ""),
        ("GET /rr/_source/1", ""),
        ("DELETE /rr/_doc/1", ""),
        ("POST /rr/_update/1", r#"{"doc":{}}"#),
        ("POST /rr/_explain/1", r#"{"query":{"match_all":{}}}"#),
    ] {
        fails(&s, of, body, "routing_missing_exception", why);
    }
    good(&s, "PUT /ra/_doc/1", r#"{"a":1}"#);
    assert_eq!(good(&s, "GET /ra/_doc/1", "")["_source"], json!({"a": 1}));
    let lines = "{\"index\":{\"_id\":\"5\"}}\n{}\n{\"index\":{}}\n{}\n{\"create\":{\"_id\":\"6\",\"routing\":\"q\"}}\n{}\n{\"delete\":{\"_id\":\"5\"}}\n{\"update\":{\"_id\":\"5\"}}\n{\"doc\":{}}\n";
    let r = good(&s, "POST /rr/_bulk", lines);
    let of = |i: usize| -> J {
        r["items"][i]
            .as_object()
            .and_then(|o| o.values().next())
            .cloned()
            .unwrap_or_default()
    };
    let all: Vec<J> = (0..5).map(|i| of(i)["status"].clone()).collect();
    assert_eq!(all, [400, 400, 201, 400, 400], "{r}");
    let id = of(1)["_id"].as_str().unwrap_or("").to_string();
    assert!(
        !id.is_empty() && of(1)["error"]["reason"] == json!(format!("{why}[{id}]")),
        "{r}"
    );
    fails(
        &s,
        "PUT /rr/_mapping",
        r#"{"_routing":{"required":false}}"#,
        "illegal_argument_exception",
        "[required] from [true] to [false]",
    );
}

/// How the sources of the segments of an index are kept, and all of them as text.
fn kept_of(s: &crate::api::Server, name: &str) -> (Vec<crate::index::Kept>, String) {
    let index = s.cat().indices[name].clone();
    let (mut how, mut all) = (Vec::new(), String::new());
    for (seg, _) in index.shard_segments(0) {
        for t in std::iter::once(&*seg).chain(seg.nested.iter().map(|t| &*t.seg)) {
            how.push(t.src.kept);
            for r in 0..t.rows {
                all.push_str(std::str::from_utf8(&t.source(r).unwrap()).unwrap());
            }
        }
    }
    (how, all)
}

const MORE: &str = r#""t":{"type":"text","fields":{"raw":{"type":"keyword","ignore_above":12},"en":{"type":"text","analyzer":"english"}},"copy_to":"all"},"all":{"type":"text"},"ts":{"type":"text","store":true},"k":{"type":"keyword"},"n":{"type":"long"},"p":{"type":"geo_point"},"f":{"type":"flattened"},"v":{"type":"dense_vector","dims":2},"o":{"properties":{"t":{"type":"text"},"d":{"type":"date"}}},"ns":{"type":"nested","properties":{"t":{"type":"text"},"z":{"type":"keyword"}}}"#;

fn filled(s: &crate::api::Server, name: &str, source: &str, settings: &str) {
    let m = format!(
        r#"{{"settings":{{"number_of_shards":1{settings}}},"mappings":{{"dynamic":false,"_source":{source},"properties":{{{MORE}}}}}}}"#
    );
    good(s, &format!("PUT /{name}"), &m);
    for i in 0..4 {
        let d = json!({"t": ["short", format!("lengthytext number{i} running")], "ts": format!("storedtext {i}"), "k": format!("k{i}"),
            "n": i, "p": [1.5, 2.5], "f": {"a": "flat"}, "v": [1.0, i], "o": {"t": "innertext", "d": "2026-01-02"},
            "ns": [{"t": "nestedtext", "z": "Z"}, {"t": "other"}], "un": {"mapped": "nobodyreads"}, "a.b": "dottedname"});
        good(s, &format!("PUT /{name}/_doc/{i}"), &d.to_string());
        if i % 2 == 1 {
            good(s, &format!("POST /{name}/_refresh"), "");
        }
    }
}

fn answers(s: &crate::api::Server, name: &str) -> Vec<J> {
    let more = r#""sort":["n"],"fields":["*"],"docvalue_fields":["t.raw","k","n","p","f","f.a","o.d"],"stored_fields":["ts","_source"],"_source":{"exclude_vectors":false}"#;
    let mut out = Vec::new();
    for q in [
        r#"{"match_all":{}}"#,
        r#"{"match_phrase":{"t":"lengthytext number1"}}"#,
        r#"{"match":{"t.en":"run"}}"#,
        r#"{"match":{"all":"number2"}}"#,
        r#"{"match":{"ts":"3"}}"#,
        r#"{"term":{"t.raw":"short"}}"#,
        r#"{"match":{"o.t":"innertext"}}"#,
        r#"{"exists":{"field":"t"}}"#,
        r#"{"nested":{"path":"ns","query":{"match":{"ns.t":"nestedtext"}},"inner_hits":{"fields":["ns.z"]}}}"#,
    ] {
        for more in [more, r#""sort":["n"]"#] {
            if name.starts_with("off") && more.contains("_source\":{") {
                let more = more.replace(r#","_source":{"exclude_vectors":false}"#, "");
                out.push(
                    good(
                        s,
                        &format!("POST /{name}/_search"),
                        &format!(r#"{{"query":{q},{more}}}"#),
                    )["hits"]
                        .clone(),
                );
                continue;
            }
            out.push(
                good(
                    s,
                    &format!("POST /{name}/_search"),
                    &format!(r#"{{"query":{q},{more}}}"#),
                )["hits"]
                    .clone(),
            );
        }
    }
    out.push(good(s, &format!("GET /{name}/_doc/2"), "").clone());
    // (whatever reads the texts of documents otherwise)
    for (of, body) in [
        ("GET /{}/_termvectors/2?fields=t,ts,o.t", ""),
        (
            "POST /{}/_search",
            r#"{"size":0,"query":{"match":{"t":"number2"}},"aggs":{"s":{"significant_text":{"field":"t","min_doc_count":1}},"h":{"top_hits":{"docvalue_fields":["t.raw","p"],"highlight":{"fields":{"*":{}}}}}}}"#,
        ),
        (
            "POST /{}/_search",
            r#"{"query":{"more_like_this":{"fields":["t"],"like":[{"_id":"2"}],"min_term_freq":1,"min_doc_freq":1}}}"#,
        ),
        (
            "POST /{}/_search",
            r#"{"query":{"match":{"t":"running"}},"sort":["n"],"highlight":{"require_field_match":false,"fields":{"t":{"type":"plain"},"ts":{},"o.t":{"type":"unified"}}}}"#,
        ),
        (
            "POST /{}/_search",
            r#"{"runtime_mappings":{"r":{"type":"keyword"}},"sort":["n"],"fields":["r"],"script_fields":{"x":{"script":"params._source.size()"}}}"#,
        ),
        (
            "POST /{}/_search",
            r#"{"sort":["n"],"query":{"intervals":{"t":{"match":{"query":"number3 running","ordered":true}}}},"suggest":{"g":{"text":"runing","term":{"field":"t"}}}}"#,
        ),
        ("POST /{}/_explain/2", r#"{"query":{"match":{"t":"running"}}}"#),
    ] {
        let mut r = call(s, &of.replace("{}", name), body);
        r.1.as_object_mut().map(|o| o.remove("took"));
        // (the number of a document in its segment changes)
        if let Some(e) = r.1.get_mut("explanation") {
            *e = e["value"].clone();
        }
        out.push(json!([r.0, r.1]));
    }
    let esql = format!(r#"{{"query":"FROM {name} | KEEP k, n, t, t.raw, ts, o.d | SORT n"}}"#);
    out.push(good(s, "POST /_query", &esql)["values"].clone());
    out
}

/// A merge leaves out of the sources what is not seen and nobody reads: all answers stay, over a second merge and a start.
#[test]
fn a_merge_leaves_out_of_the_sources_what_nobody_reads() {
    use crate::index::Kept;
    let files: rdb_common::sync::Arc<dyn rdb_format::storage::Storage> =
        rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::default());
    let started = || {
        let s = server_on(files.clone());
        s.journaled.store(true, std::sync::atomic::Ordering::SeqCst);
        s.load_catalog().unwrap();
        s
    };
    let s = started();
    let forms = [
        ("off", r#"{"enabled":false}"#),
        ("less", r#"{"excludes":["t","ns.t","un","o.*"]}"#),
        ("only", r#"{"includes":["k","ns.z","a.b"]}"#),
        ("all", "{}"),
    ];
    let mut was = Vec::new();
    for (name, source) in forms {
        filled(&s, name, source, "");
        was.push(answers(&s, name));
        good(&s, &format!("POST /{name}/_forcemerge?max_num_segments=1"), "");
        let (how, text) = kept_of(&s, name);
        let want = if name == "all" { Kept::Whole } else { Kept::Bare };
        assert_eq!(how, [want; 2], "{name}");
        let there = |w: &str| text.contains(w);
        assert!(
            there("storedtext") && there("short") && there("dottedname"),
            "{name} {text}"
        );
        for gone in ["lengthytext", "nestedtext", "nobodyreads", "innertext"] {
            assert_eq!(there(gone), name == "all", "{name} {gone} {text}");
        }
    }
    let same = |s: &crate::api::Server, when: &str| {
        for ((name, _), was) in forms.iter().zip(&was) {
            for (i, (a, b)) in answers(s, name).iter().zip(was).enumerate() {
                assert_eq!(a, b, "{when}: {name} {i}");
            }
        }
    };
    same(&s, "merged");
    // a segment that is whole beside one that is not, a field that came later, rows that went
    for (name, _) in forms {
        good(
            &s,
            &format!("PUT /{name}/_mapping"),
            r#"{"properties":{"later":{"type":"text"},"t":{"type":"text","fields":{"raw":{"type":"keyword","ignore_above":12},"en":{"type":"text","analyzer":"english"},"two":{"type":"text"}},"copy_to":"all"}}}"#,
        );
        good(
            &s,
            &format!("PUT /{name}/_doc/9?refresh=true"),
            r#"{"later":"cameafter","t":"longertextagain","n":9}"#,
        );
        good(&s, &format!("DELETE /{name}/_doc/9?refresh=true"), "");
        good(
            &s,
            &format!("PUT /{name}/_doc/8?refresh=true"),
            r#"{"later":"cameafter","t":"longertextagain","n":-1}"#,
        );
        good(&s, &format!("POST /{name}/_forcemerge?max_num_segments=1"), "");
        for (q, n) in [
            (r#"{"match":{"later":"cameafter"}}"#, 1),
            (r#"{"match":{"t.two":"longertextagain"}}"#, 1),
            (r#"{"match":{"t":"running"}}"#, 4),
        ] {
            let r = good(&s, &format!("POST /{name}/_search"), &format!(r#"{{"query":{q}}}"#));
            assert_eq!(r["hits"]["total"]["value"], json!(n), "{name} {q}");
        }
        good(&s, &format!("DELETE /{name}/_doc/8?refresh=true"), "");
        good(&s, &format!("POST /{name}/_forcemerge?max_num_segments=1"), "");
        assert!(!kept_of(&s, name).1.contains("longertextagain"));
    }
    s.close_data();
    drop(s);
    let s = started();
    for (name, _) in forms {
        let q = r#"{"query":{"match_phrase":{"t":"lengthytext number1"}}}"#;
        assert_eq!(
            good(&s, &format!("POST /{name}/_search"), q)["hits"]["hits"][0]["_id"],
            json!("1"),
            "{name}"
        );
        let how = kept_of(&s, name).0;
        assert_eq!(how[0], if name == "all" { Kept::Whole } else { Kept::Bare });
    }
}

/// An index of texts that are gone is not made anew without them: a search says that it is missing.
#[test]
fn a_text_index_that_is_missing_is_told() {
    let s = server();
    filled(&s, "gone", r#"{"enabled":false}"#, "");
    good(&s, "POST /gone/_forcemerge?max_num_segments=1", "");
    let index = s.cat().indices["gone"].clone();
    let col = index.mapping().get("t").unwrap().col;
    for (seg, _) in index.shard_segments(0) {
        let path = seg.text_path(col);
        assert!(seg.storage().exists(&path).unwrap());
        seg.storage().delete(&path).unwrap();
    }
    let (_, r) = call(&s, "POST /gone/_search", r#"{"query":{"match":{"t":"running"}}}"#);
    assert!(r.to_string().contains("corrupt_index_exception"), "{r}");
    let r = good(&s, "POST /gone/_search", r#"{"query":{"match":{"all":"running"}}}"#);
    assert_eq!(r["hits"]["total"]["value"], json!(4));
}

/// What a copy may have to take apart again stays whole, and so do the sources of an index that is sorted.
#[test]
fn sources_stay_whole_while_they_are_needed() {
    use crate::index::Kept;
    let s = server();
    filled(&s, "copied", r#"{"enabled":false}"#, "");
    filled(&s, "sorted", r#"{"enabled":false}"#, r#","index.sort.field":"n""#);
    let index = s.cat().indices["copied"].clone();
    index.storing(0);
    index.stored(0, 1);
    for name in ["copied", "sorted"] {
        good(&s, &format!("POST /{name}/_forcemerge?max_num_segments=1"), "");
        assert_eq!(kept_of(&s, name).0, [Kept::Whole; 2], "{name}");
        assert!(kept_of(&s, name).1.contains("lengthytext"));
    }
    index.stored(0, 100);
    good(&s, "PUT /copied/_doc/7?refresh=true", r#"{"t":"onemorelongtext"}"#);
    good(&s, "POST /copied/_forcemerge?max_num_segments=1", "");
    assert_eq!(kept_of(&s, "copied").0, [Kept::Bare; 2]);
    // one that has to stay beside one that is without them
    index.stored(0, 0);
    good(&s, "PUT /copied/_doc/6?refresh=true", r#"{"t":"yetanothertext"}"#);
    good(&s, "POST /copied/_forcemerge?max_num_segments=1", "");
    let (how, text) = kept_of(&s, "copied");
    assert!(how[0] == Kept::Part && text.contains("yetanothertext") && !text.contains("onemorelongtext"));
    for t in ["onemorelongtext", "yetanothertext", "number3"] {
        let r = good(
            &s,
            "POST /copied/_search",
            &format!(r#"{{"query":{{"match":{{"t":"{t}"}}}}}}"#),
        );
        assert_eq!(r["hits"]["total"]["value"], json!(1), "{t}");
    }
}
