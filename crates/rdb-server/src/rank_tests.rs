//! Retrievers over others and sparse `semantic_text`, against what Elasticsearch 9.5.7 answered (`testdata/es_recorded_ranks.jsonl`:
//! where, the request, the answer in short) with a model of the same kind as that of [`crate::semantic_tests`].
use crate::api::Server;
use crate::semantic_tests::{call, service};
use serde_json::{json, Value as J};

fn ready() -> Server {
    let (url, _) = service();
    let s = crate::oracle::server();
    let endpoint = json!({"service": "hugging_face", "service_settings": {"api_key": "k", "url": url}});
    for what in ["rerank/zr-r", "sparse_embedding/zr-s"] {
        let r = call(&s, &format!("PUT /_inference/{what}"), endpoint.clone());
        assert!(r["inference_id"].is_string(), "{r}");
    }
    let fields = json!({"t": {"type": "text"}, "u": {"type": "text"}, "n": {"type": "long"},
        "s": {"type": "semantic_text", "inference_id": "zr-s"}});
    let plain = json!({"t": {"type": "text"}, "n": {"type": "text"}, "s": {"type": "text"}});
    for (i, p) in [("zr", fields), ("zr2", plain)] {
        let def = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": p}});
        call(&s, &format!("PUT /{i}"), def);
    }
    for (at, doc) in [
        (
            "zr/_doc/0",
            json!({"t": "a cat and a dog", "u": "sea sea", "n": 0, "s": "the sun"}),
        ),
        (
            "zr/_doc/1",
            json!({"t": "cat cat", "u": "dog", "n": 1, "s": "a cat near the sea"}),
        ),
        (
            "zr/_doc/2",
            json!({"t": "the dog", "u": "cat", "n": 2, "s": "dog dog dog"}),
        ),
        ("zr/_doc/3", json!({"t": "nothing", "u": "sun", "n": 3, "s": "a cat"})),
        ("zr/_doc/4", json!({"u": "cat and sun", "n": 4, "s": "sun sea cat"})),
        ("zr2/_doc/a", json!({"t": "one cat", "n": "cat", "s": "cat"})),
        ("zr2/_doc/b", json!({"t": "one dog", "n": "dog", "s": "sea"})),
    ] {
        let r = call(&s, &format!("PUT /{at}"), doc);
        assert_eq!(r["result"], "created", "{r}");
    }
    call(&s, "POST /zr,zr2/_refresh", J::Null);
    s
}

/// An error without the place in the request that it names.
fn placeless(t: &str) -> String {
    let mut out = String::new();
    for part in t.split('[') {
        match part.split_once("] ") {
            Some((at, rest)) if at.contains(':') && at.chars().all(|c| c.is_ascii_digit() || c == ':') => {
                out.push_str(rest)
            }
            _ => {
                out.push('[');
                out.push_str(part);
            }
        }
    }
    out
}

fn short(r: &J) -> String {
    if let Some(hits) = r["hits"]["hits"].as_array() {
        let hit = |h: &J| format!(" {}={:.5}", h["_id"].as_str().unwrap(), h["_score"].as_f64().unwrap());
        return format!(
            "{}:{}",
            r["hits"]["total"]["value"],
            hits.iter().map(hit).collect::<String>()
        );
    }
    let first = &r["error"];
    let mut last = first;
    loop {
        let all = [
            &last["caused_by"],
            &last["suppressed"][0],
            &last["failed_shards"][0]["reason"],
        ];
        match all.into_iter().find(|n| n.is_object()) {
            Some(n) => last = n,
            None => break,
        }
    }
    let of = |e: &J| e["reason"].as_str().unwrap_or("").to_string();
    match std::ptr::eq(first, last) {
        true => format!("{} {}", r["status"], of(first)),
        false => format!("{} {} | {}", r["status"], of(first), of(last)),
    }
}

#[test]
fn ranks_are_those_of_elasticsearch() {
    let s = ready();
    let mut wrong = Vec::new();
    for line in include_str!("testdata/es_recorded_ranks.jsonl").lines() {
        let case: J = crate::jsonin::from_str(line).unwrap();
        let (at, want) = (case[0].as_str().unwrap(), case[2].as_str().unwrap());
        let got = short(&crate::regress::call(&s, &format!("POST /{at}/_search"), &case[1].to_string()).1);
        if placeless(&got) != placeless(want) {
            wrong.push(format!("{}\n  want {want}\n  got  {got}", case[1]));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn what_the_url_says_goes_before_the_body() {
    let s = ready();
    let ids = |url: &str, body: J| -> Vec<String> {
        let r = call(&s, &format!("POST /zr/_search?{url}"), body);
        let hits = r["hits"]["hits"].as_array().unwrap_or_else(|| panic!("{r}"));
        hits.iter().map(|h| h["_id"].as_str().unwrap().to_string()).collect()
    };
    assert_eq!(ids("size=1", json!({"size": 3, "sort": ["n"]})), ["0"]);
    assert_eq!(ids("from=3", json!({"from": 1, "sort": ["n"]})), ["3", "4"]);
    // (a sort comes after those of the body)
    assert_eq!(ids("sort=n:desc&size=2", json!({"sort": ["n"]})), ["0", "1"]);
    let r = call(
        &s,
        "POST /zr/_search?version=true&explain=false",
        json!({"version": false, "explain": true}),
    );
    let hit = &r["hits"]["hits"][0];
    assert!(hit["_version"] == 1 && hit["_explanation"].is_null(), "{hit}");
}

#[test]
fn sparse_vectors_stay_with_their_documents() {
    let s = ready();
    let asked = json!({"_source": false, "query": {"semantic": {"field": "s", "query": "cat"}}});
    let found = |want: &str| {
        let got = short(&call(&s, "POST /zr/_search", asked.clone()));
        assert_eq!(got, want);
    };
    found("3: 1=1.00000 3=1.00000 4=1.00000");
    // another field is written, then the text itself; the segments become one
    call(&s, "POST /zr/_update/3", json!({"doc": {"n": 30}}));
    call(&s, "POST /zr/_update/4", json!({"doc": {"s": "cat cat"}}));
    call(&s, "POST /zr/_refresh", J::Null);
    found("3: 4=2.00000 1=1.00000 3=1.00000");
    call(&s, "POST /zr/_forcemerge?max_num_segments=1", J::Null);
    found("3: 4=2.00000 1=1.00000 3=1.00000");
    // copied with and without its vectors, and by hand
    call(
        &s,
        "POST /_reindex?refresh=true",
        json!({"source": {"index": "zr"}, "dest": {"index": "plain"}}),
    );
    let fields = json!({"s": {"type": "semantic_text", "inference_id": "zr-s"}});
    call(&s, "PUT /copy", json!({"mappings": {"properties": fields}}));
    call(
        &s,
        "POST /_reindex?refresh=true",
        json!({"source": {"index": "zr"}, "dest": {"index": "copy"}}),
    );
    let got = short(&call(&s, "POST /copy/_search", asked.clone()));
    assert_eq!(got, "3: 4=2.00000 1=1.00000 3=1.00000");
    let doc = call(&s, "GET /zr/_doc/4", J::Null);
    assert_eq!(doc["_source"]["s"], "cat cat");
    // words named by number
    call(&s, "PUT /zr/_doc/9?refresh=true", json!({"s": "a numbered text"}));
    let r = call(
        &s,
        "POST /zr/_search",
        json!({"_source": false,
        "query": {"sparse_vector": {"field": "s", "query_vector": {"7": 2}}}}),
    );
    assert_eq!(short(&r), "1: 9=3.00000");
}

#[test]
fn a_long_text_is_ranked_by_its_best_part() {
    let s = ready();
    let long = format!("{} cat", "word ".repeat(600));
    call(&s, "PUT /zr/_doc/5?refresh=true", json!({"t": long}));
    let ask = |more: J| {
        let mut r = json!({"retriever": {"standard": {"query": {"ids": {"values": ["5"]}}}}, "field": "t",
            "inference_id": "zr-r", "inference_text": "cat"});
        r.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        short(&call(
            &s,
            "POST /zr/_search",
            json!({"_source": false, "retriever": {"text_similarity_reranker": r}}),
        ))
    };
    // one in 602 words, and one in the last piece: 300 words each, 20 of them shared (41 are left)
    assert_eq!(ask(json!({})), "1: 5=1.00166");
    assert_eq!(ask(json!({"chunk_rescorer": {}})), "1: 5=1.02381");
}
