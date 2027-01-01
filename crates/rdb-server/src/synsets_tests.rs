//! `_synonyms` and the filters that take their rules from it, as Elasticsearch 9.5.7 answers.
use crate::api::Server;
use crate::medium_tests::{call, good, refused};
use serde_json::{json, Value as J};

fn rules(s: &Server, set: &str, rules: &[(&str, &str)]) -> J {
    let of = |(id, r): &(&str, &str)| json!({"id": id, "synonyms": r});
    let body = json!({"synonyms_set": rules.iter().map(of).collect::<Vec<_>>()});
    good(s, &format!("PUT /_synonyms/{set}"), &body.to_string())
}

/// An index whose searches use the sets `of`, with the document 1: "hi there".
fn index(s: &Server, name: &str, of: J) {
    let syn = json!({"type": "synonym_graph", "synonyms_set": of, "updateable": true});
    let analysis =
        json!({"filter": {"s": syn}, "analyzer": {"a": {"tokenizer": "standard", "filter": ["lowercase", "s"]}}});
    let text = json!({"type": "text", "analyzer": "standard", "search_analyzer": "a"});
    let body = json!({"settings": {"analysis": analysis}, "mappings": {"properties": {"t": text}}});
    good(s, &format!("PUT /{name}"), &body.to_string());
    good(s, &format!("PUT /{name}/_doc/1?refresh=true"), r#"{"t":"hi there"}"#);
}

fn found(s: &Server, index: &str, word: &str) -> J {
    let body = json!({"query": {"match": {"t": word}}});
    good(s, &format!("POST /{index}/_count"), &body.to_string())["count"].clone()
}

#[test]
fn sets_and_rules_are_kept() {
    let s = crate::oracle::server();
    assert_eq!(good(&s, "GET /_synonyms", ""), json!({"count": 0, "results": []}));
    let r = rules(&s, "b", &[("r2", "x => y"), ("r1", "hello, hi")]);
    assert_eq!(r["result"], "created");
    assert_eq!(call(&s, "PUT /_synonyms/a", r#"{"synonyms_set":[]}"#).0, 201);
    assert_eq!(rules(&s, "a", &[("q", "m, n")])["result"], "updated");
    let all = json!({"count": 2, "results": [{"synonyms_set": "a", "count": 1}, {"synonyms_set": "b", "count": 2}]});
    assert_eq!(good(&s, "GET /_synonyms", ""), all);
    let r = good(&s, "GET /_synonyms?from=1&size=1", "");
    assert_eq!(r, json!({"count": 2, "results": [{"synonyms_set": "b", "count": 2}]}));
    let r = good(&s, "GET /_synonyms/b", "");
    let both = json!([{"id": "r1", "synonyms": "hello, hi"}, {"id": "r2", "synonyms": "x => y"}]);
    assert_eq!(r, json!({"count": 2, "synonyms_set": both}));
    good(&s, "PUT /_synonyms/b/r3", r#"{"synonyms":"u, v"}"#);
    assert_eq!(
        good(&s, "GET /_synonyms/b/r3", ""),
        json!({"id": "r3", "synonyms": "u, v"})
    );
    good(&s, "DELETE /_synonyms/b/r3", "");
    refused(&s, "GET /_synonyms/b/r3", "", 404, "synonym rule [r3] not found");
    refused(
        &s,
        "DELETE /_synonyms/b/r3",
        "",
        404,
        "synonym rule [r3] not found on synonyms set [b]",
    );
    refused(&s, "GET /_synonyms/z", "", 404, "synonyms set [z] not found");
    refused(&s, "DELETE /_synonyms/z", "", 404, "synonyms set [z] not found");
    assert_eq!(good(&s, "DELETE /_synonyms/b", ""), json!({"acknowledged": true}));
}

#[test]
fn a_change_reaches_the_searches_of_every_index() {
    let s = crate::oracle::server();
    rules(&s, "a", &[("r1", "hello, hi")]);
    rules(&s, "b", &[("r1", "salut, hi")]);
    index(&s, "one", json!("a"));
    index(&s, "two", json!(["a", "b"]));
    for (i, word, n) in [
        ("one", "hello", 1),
        ("one", "salut", 0),
        ("two", "hello", 1),
        ("two", "salut", 1),
    ] {
        assert_eq!(found(&s, i, word), n, "{i} {word}");
    }
    let r = good(&s, "PUT /_synonyms/a/r1", r#"{"synonyms":"hey, hi"}"#);
    let details = r["reload_analyzers_details"]["reload_details"].as_array().unwrap();
    assert_eq!(details.len(), 2, "{r}");
    assert_eq!(details[0]["reloaded_analyzers"], json!(["a"]));
    for i in ["one", "two"] {
        assert_eq!((found(&s, i, "hello"), found(&s, i, "hey")), (json!(0), json!(1)));
    }
    // (without a reload the searches have the rules they had, until they are told)
    let r = good(&s, "PUT /_synonyms/a/r1?refresh=false", r#"{"synonyms":"hello, hi"}"#);
    assert!(r.get("reload_analyzers_details").is_none(), "{r}");
    assert_eq!(found(&s, "one", "hello"), 0);
    good(&s, "POST /one/_reload_search_analyzers", "");
    assert_eq!(
        (found(&s, "one", "hello"), found(&s, "two", "hello")),
        (json!(1), json!(0))
    );
}

#[test]
fn a_set_in_use_stays() {
    let s = crate::oracle::server();
    rules(&s, "a", &[("r1", "hello, hi")]);
    index(&s, "two", json!("a"));
    index(&s, "one", json!(["a", "none"]));
    let why = "synonyms set [a] cannot be deleted as it is used in the following indices: one, two";
    refused(&s, "DELETE /_synonyms/a", "", 400, why);
    good(&s, "DELETE /one,two", "");
    good(&s, "DELETE /_synonyms/a", "");
}

#[test]
fn a_filter_of_a_set_is_for_searches() {
    let s = crate::oracle::server();
    let body = |more: J| {
        let mut f = json!({"type": "synonym", "synonyms_set": "a"});
        f.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let analyzer = json!({"a": {"tokenizer": "standard", "filter": ["s"]}});
        json!({"settings": {"analysis": {"filter": {"s": f}, "analyzer": analyzer}},
               "mappings": {"properties": {"t": {"type": "text", "analyzer": "a"}}}})
        .to_string()
    };
    let (status, r) = call(&s, "PUT /i", &body(json!({})));
    assert_eq!(status, 400, "{r}");
    let (status, r) = call(&s, "PUT /i", &body(json!({"updateable": true})));
    assert_eq!(status, 400, "{r}");
}

#[test]
fn sets_survive_a_restart() {
    let dir = std::env::temp_dir().join(format!("ryntar-synsets-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let s = crate::snaptests::server(&dir);
        rules(&s, "a", &[("r1", "hello, hi")]);
        index(&s, "i", json!("a"));
        good(&s, "PUT /_synonyms/a/r1", r#"{"synonyms":"hey, hi"}"#);
    }
    let s = crate::snaptests::server(&dir);
    assert_eq!(good(&s, "GET /_synonyms/a/r1", "")["synonyms"], "hey, hi");
    assert_eq!((found(&s, "i", "hello"), found(&s, "i", "hey")), (json!(0), json!(1)));
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_set_has_so_many_rules() {
    let s = crate::oracle::server();
    let all = |n: usize| {
        let rules: Vec<J> = (0..n)
            .map(|i| json!({"id": format!("r{i}"), "synonyms": "a, b"}))
            .collect();
        json!({ "synonyms_set": rules }).to_string()
    };
    let why = "The number of synonym rules in a synonym set cannot exceed 100000";
    refused(&s, "PUT /_synonyms/a", &all(100_001), 400, why);
    good(&s, "PUT /_synonyms/a", &all(100_000));
    refused(&s, "PUT /_synonyms/a/new", r#"{"synonyms":"a, b"}"#, 400, why);
    good(&s, "PUT /_synonyms/a/r5", r#"{"synonyms":"a, c"}"#);
}
