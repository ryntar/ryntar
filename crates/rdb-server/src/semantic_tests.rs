//! `semantic_text` with an inference service of this process, whose vectors say which of four words a text has.
use crate::api::Server;
use rdb_common::sync::{Arc, Mutex};
use serde_json::{json, Value as J};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

pub(crate) type Asked = Arc<Mutex<Vec<String>>>;

/// A service on a port of its own: the texts it was asked for are written down; it refuses those with "bad" in them, and
/// takes 0.3 s for each with "slow". Asked as Hugging Face is, it ranks `texts` and gives the words of `inputs`.
pub(crate) fn service() -> (String, Asked) {
    crate::inference::configure(&["127.0.0.1:*".to_string()], 100).unwrap();
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1/embeddings", l.local_addr().unwrap());
    let asked = Asked::default();
    let log = asked.clone();
    rdb_common::thread::spawn(move || {
        for s in l.incoming() {
            let log = log.clone();
            rdb_common::thread::spawn(move || serve(s.unwrap(), &log));
        }
    });
    (url, asked)
}

fn serve(mut to: TcpStream, log: &Asked) -> Option<()> {
    let mut from = BufReader::new(to.try_clone().ok()?);
    loop {
        let mut len = 0;
        loop {
            let mut h = String::new();
            if from.read_line(&mut h).ok()? == 0 {
                return None;
            }
            if h.trim().is_empty() {
                break;
            }
            if let Some(n) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                len = n.trim().parse().ok()?;
            }
        }
        let mut body = vec![0; len];
        from.read_exact(&mut body).ok()?;
        let body: J = crate::jsonin::from_slice(&body).ok()?;
        let hugging = ["texts", "inputs"].into_iter().find(|k| body[*k].is_array());
        let texts: Vec<String> = match &body[hugging.unwrap_or("input")] {
            J::Array(a) => a.iter().filter_map(|t| t.as_str().map(String::from)).collect(),
            t => vec![t.as_str()?.to_string()],
        };
        const WORDS: [&str; 4] = ["cat", "dog", "sun", "sea"];
        let count = |t: &str| WORDS.map(|w| t.split_whitespace().filter(|x| *x == w).count() as f64);
        let asked = count(body["query"].as_str().unwrap_or(""));
        let rank = |(i, t): (usize, &String)| {
            let fits: f64 = count(t).iter().zip(&asked).map(|(a, b)| a * b).sum();
            json!({"index": i, "score": fits / (1 + t.split_whitespace().count()) as f64})
        };
        let words = |t: &String| match WORDS.iter().zip(count(t)).filter(|(_, n)| *n > 0.0) {
            mut some if some.clone().next().is_some() => {
                some.by_ref().map(|(w, n)| (w.to_string(), json!(n))).collect()
            }
            _ => json!({"none": 0.5}),
        };
        let vector = |t: &String| {
            let has = count(t);
            match has.iter().map(|x| x * x).sum::<f64>().sqrt() {
                0.0 => vec![0.5; 4],
                n => has.iter().map(|x| x / n).collect(),
            }
        };
        let slow = texts.iter().filter(|t| t.contains("slow")).count();
        std::thread::sleep(std::time::Duration::from_millis(300) * slow as u32);
        let (status, answer) = match texts.iter().any(|t| t.contains("bad")) {
            true => (400, json!({"error": {"message": "a bad text"}})),
            false if hugging == Some("texts") => (200, texts.iter().enumerate().map(rank).collect()),
            // (as Text Embeddings Inference names words: by number)
            false if texts.iter().any(|t| t.contains("numbered")) => {
                (200, texts.iter().map(|_| json!([{"index": 7, "value": 1.5}])).collect())
            }
            false if hugging == Some("inputs") => (200, texts.iter().map(words).collect()),
            false => {
                let data: Vec<J> = (texts.iter().enumerate())
                    .map(|(i, t)| json!({"object": "embedding", "index": i, "embedding": vector(t)}))
                    .collect();
                let used = json!({"prompt_tokens": 1, "total_tokens": 1});
                (
                    200,
                    json!({"object": "list", "model": "m", "data": data, "usage": used}),
                )
            }
        };
        log.lock().unwrap().extend(texts);
        let answer = answer.to_string();
        let head = format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
            answer.len()
        );
        to.write_all((head + &answer).as_bytes()).ok()?;
    }
}

pub(crate) fn call(s: &Server, what: &str, body: J) -> J {
    let body = match &body {
        J::Null => String::new(),
        J::String(t) => t.clone(),
        b => b.to_string(),
    };
    let (status, r) = crate::regress::call(s, what, &body);
    assert!(status < 300, "{what} {body}: {status} {r}");
    r
}

fn refused(s: &Server, what: &str, body: J) -> (u16, String) {
    let (status, r) = crate::regress::call(s, what, &body.to_string());
    (status, r.to_string())
}

/// A server with the endpoint `e` and the index `docs` with the semantic field `s`.
fn ready() -> (Server, Asked) {
    let (url, asked) = service();
    let s = crate::oracle::server();
    let e = json!({"service": "openai", "service_settings": {"api_key": "k", "model_id": "m", "url": url}});
    call(&s, "PUT /_inference/text_embedding/e", e);
    let fields = json!({"s": {"type": "semantic_text", "inference_id": "e"}, "t": {"type": "text", "copy_to": "s"},
                        "k": {"type": "keyword"}});
    call(&s, "PUT /docs", json!({"mappings": {"properties": fields}}));
    asked.lock().unwrap().clear();
    (s, asked)
}

/// The documents a query on `s` finds, with scores of two digits.
fn found(s: &Server, index: &str, query: J) -> Vec<(String, f64)> {
    let r = call(s, &format!("POST /{index}/_search"), json!({"query": query}));
    let hits = r["hits"]["hits"].as_array().unwrap().iter();
    hits.map(|h| {
        (
            h["_id"].as_str().unwrap().into(),
            (h["_score"].as_f64().unwrap() * 100.0).round() / 100.0,
        )
    })
    .collect()
}

fn of(l: &[(&str, f64)]) -> Vec<(String, f64)> {
    l.iter().map(|(i, s)| (i.to_string(), *s)).collect()
}

#[test]
fn documents_are_found_by_what_they_mean() {
    let (s, _) = ready();
    call(&s, "PUT /docs/_doc/1", json!({"s": "a cat"}));
    let lines = "{\"index\":{\"_id\":\"2\"}}\n{\"s\":[\"a dog\",\"the sun\"]}\n{\"index\":{\"_id\":\"3\"}}\n{\"t\":\"cat dog\"}\n\
                 {\"index\":{\"_id\":\"4\"}}\n{\"k\":\"x\"}\n";
    let r = call(&s, "POST /docs/_bulk?refresh=true", json!(lines));
    assert_eq!(r["errors"], false, "{r}");
    // (what the service refuses is not written, and what has no text is)
    let lines = "{\"index\":{\"_id\":\"5\"}}\n{\"s\":\"a bad one\"}\n{\"index\":{\"_id\":\"6\"}}\n{\"k\":\"y\"}\n";
    let r = call(&s, "POST /docs/_bulk?refresh=true", json!(lines));
    let state = |i: usize| r["items"][i]["index"]["status"].as_u64().unwrap();
    assert_eq!((state(0), state(1)), (400, 201), "{r}");
    let want = of(&[("1", 1.0), ("3", 0.85), ("2", 0.5)]);
    assert_eq!(
        found(&s, "docs", json!({"semantic": {"field": "s", "query": "cat"}})),
        want
    );
    assert_eq!(found(&s, "docs", json!({"match": {"s": "cat"}})), want);
    assert_eq!(
        found(&s, "docs", json!({"knn": {"field": "s", "query_vector": [1, 0, 0, 0]}})),
        want
    );
    let built = json!({"text_embedding": {"model_text": "cat"}});
    assert_eq!(
        found(
            &s,
            "docs",
            json!({"knn": {"field": "s", "query_vector_builder": built}})
        ),
        want
    );
    // (however few hits are asked for, the documents are counted)
    let r = call(
        &s,
        "POST /docs/_search",
        json!({"query": {"match": {"s": "cat"}}, "size": 0}),
    );
    assert_eq!(r["hits"]["total"]["value"], 3);
    assert_eq!(
        call(&s, "POST /docs/_count", json!({"query": {"match": {"s": "cat"}}}))["count"],
        3
    );
    let filter = json!({"bool": {"must": [{"match": {"s": "dog"}}], "must_not": [{"match": {"t": "dog"}}]}});
    assert_eq!(found(&s, "docs", filter), of(&[("2", 1.0), ("1", 0.5)]));

    // the vectors are shown to who asks for them, and the best piece is highlighted
    let r = call(&s, "GET /docs/_doc/2", J::Null);
    assert_eq!(r["_source"], json!({"s": ["a dog", "the sun"]}));
    let body = json!({"query": {"match": {"s": "sun"}}, "size": 1, "_source": {"exclude_vectors": false},
                      "highlight": {"fields": {"s": {"number_of_fragments": 1}}}});
    let r = &call(&s, "POST /docs/_search", body)["hits"]["hits"][0];
    assert_eq!(r["highlight"], json!({"s": ["the sun"]}));
    let chunks = &r["_source"]["_inference_fields"]["s"]["inference"]["chunks"]["s"];
    assert_eq!(
        chunks[1],
        json!({"start_offset": 6, "end_offset": 13, "embeddings": [0.0, 0.0, 1.0, 0.0]})
    );

    // an index where the field is a text, beside
    call(&s, "PUT /plain/_doc/9?refresh=true", json!({"s": "cat"}));
    let l = found(&s, "docs,plain", json!({"match": {"s": "cat"}}));
    assert_eq!(l.len(), 4, "{l:?}");
}

#[test]
fn a_text_is_sent_to_the_service_once() {
    let (s, asked) = ready();
    let sent = || std::mem::take(&mut *asked.lock().unwrap());
    call(&s, "PUT /docs/_doc/1?refresh=true", json!({"s": "a cat", "k": "x"}));
    assert_eq!(sent(), ["a cat"]);
    // a change of another field keeps the vectors
    call(&s, "POST /docs/_update/1?refresh=true", json!({"doc": {"k": "y"}}));
    call(
        &s,
        "POST /docs/_update/1?refresh=true",
        json!({"script": {"source": "ctx._source.k = 'z'"}}),
    );
    assert_eq!(sent(), Vec::<String>::new());
    let cat = json!({"semantic": {"field": "s", "query": "cat"}});
    assert_eq!(found(&s, "docs", cat.clone()), of(&[("1", 1.0)]));
    sent();
    call(&s, "POST /docs/_update/1?refresh=true", json!({"doc": {"s": "a dog"}}));
    assert_eq!(sent(), ["a dog"]);
    call(
        &s,
        "POST /docs/_update/1?refresh=true",
        json!({"script": {"source": "ctx._source.s = 'the sea'"}}),
    );
    assert_eq!(sent(), ["the sea"]);
    assert_eq!(found(&s, "docs", json!({"match": {"s": "sea"}})), of(&[("1", 1.0)]));
    assert_eq!(found(&s, "docs", cat.clone()), of(&[("1", 0.5)]));
    // a refused text leaves the document as it was
    let (status, _) = refused(&s, "POST /docs/_update/1", json!({"doc": {"s": "bad"}}));
    assert!(status >= 400);
    assert_eq!(
        call(&s, "GET /docs/_doc/1", J::Null)["_source"],
        json!({"s": "the sea", "k": "z"})
    );
    call(&s, "POST /docs/_update/1?refresh=true", json!({"doc": {"s": null}}));
    assert_eq!(found(&s, "docs", cat), of(&[]));
}

#[test]
fn documents_written_again_have_vectors_of_their_text() {
    let (s, _) = ready();
    call(&s, "PUT /docs/_doc/1?refresh=true", json!({"s": "a cat"}));
    let script = json!({"script": {"source": "ctx._source.s = 'a dog'"}});
    call(&s, "POST /docs/_update_by_query?refresh=true", script);
    let dog = json!({"semantic": {"field": "s", "query": "dog"}});
    assert_eq!(found(&s, "docs", dog.clone()), of(&[("1", 1.0)]));
    let fields = json!({"s": {"type": "semantic_text", "inference_id": "e"}});
    call(&s, "PUT /copy", json!({"mappings": {"properties": fields}}));
    let to = json!({"source": {"index": "docs"}, "dest": {"index": "copy"}});
    call(&s, "POST /_reindex?refresh=true", to);
    assert_eq!(found(&s, "copy", dog), of(&[("1", 1.0)]));
    // (an index without such a field gets the text alone)
    call(
        &s,
        "POST /_reindex?refresh=true",
        json!({"source": {"index": "docs"}, "dest": {"index": "plain"}}),
    );
    assert_eq!(call(&s, "GET /plain/_doc/1", J::Null)["_source"], json!({"s": "a dog"}));
}

#[test]
fn a_semantic_field_says_what_it_cannot_do() {
    let (s, _) = ready();
    call(&s, "PUT /docs/_doc/1?refresh=true", json!({"s": "a cat"}));
    let caps = call(&s, "GET /docs/_field_caps?fields=*", J::Null);
    let text =
        json!({"type": "text", "metadata_field": false, "searchable": true, "aggregatable": false, "inference": true});
    assert_eq!(caps["fields"]["s"], json!({"text": text}));
    let hidden = |f: &&String| f.starts_with("s.");
    assert_eq!(caps["fields"].as_object().unwrap().keys().filter(hidden).count(), 0);
    for (body, why) in [
        (
            json!({"query": {"term": {"s": "a"}}}),
            "semantic_text fields do not support term query",
        ),
        (
            json!({"query": {"match_phrase": {"s": "a"}}}),
            "does not support match_phrase queries",
        ),
        (
            json!({"query": {"semantic": {"field": "k", "query": "a"}}}),
            "does not support semantic queries",
        ),
        (
            json!({"query": {"semantic": {"field": "s", "query": "bad"}}}),
            "a bad text",
        ),
        (
            json!({"sort": ["s"]}),
            "do not support sorting, scripting or aggregating",
        ),
        (
            json!({"aggs": {"a": {"terms": {"field": "s"}}}}),
            "do not support sorting, scripting or aggregating",
        ),
        (
            json!({"docvalue_fields": ["s"]}),
            "do not support sorting, scripting or aggregating",
        ),
    ] {
        let (status, r) = refused(&s, "POST /docs/_search", body.clone());
        assert!((400..500).contains(&status) && r.contains(why), "{body}: {status} {r}");
    }
    // all fields together are those of text
    let r = call(
        &s,
        "POST /docs/_search",
        json!({"query": {"query_string": {"query": "cat"}}}),
    );
    assert_eq!(r["hits"]["total"]["value"], 0);
    let (status, r) = refused(&s, "DELETE /_inference/e", J::Null);
    assert!(status == 409 && r.contains("docs"), "{status} {r}");
}

#[test]
fn a_field_is_cut_and_asked_as_its_mapping_says() {
    let (s, asked) = ready();
    let (url, searched) = service();
    let e = json!({"service": "openai", "service_settings": {"api_key": "k", "model_id": "n", "url": url}});
    call(&s, "PUT /_inference/text_embedding/other", e);
    let cut = json!({"strategy": "word", "max_chunk_size": 10, "overlap": 2});
    let def = json!({"type": "semantic_text", "inference_id": "e", "search_inference_id": "other",
                     "chunking_settings": cut, "copy_to": "y", "fields": {"k": {"type": "keyword"}}});
    call(&s, "PUT /cut", json!({"mappings": {"properties": {"s": def}}}));
    asked.lock().unwrap().clear();
    searched.lock().unwrap().clear();
    call(
        &s,
        "PUT /cut/_doc/1?refresh=true",
        json!({"s": "a b c d e f g h i j k cat"}),
    );
    assert_eq!(*asked.lock().unwrap(), ["a b c d e f g h i j", " i j k cat"]);
    assert_eq!(found(&s, "cut", json!({"match": {"s": "cat"}})), of(&[("1", 1.0)]));
    assert_eq!(*searched.lock().unwrap(), ["cat"]);
    // (its text is that of the fields beside it, too)
    for q in [
        json!({"match_phrase": {"y": "k cat"}}),
        json!({"prefix": {"s.k": "a b c"}}),
    ] {
        assert_eq!(call(&s, "POST /cut/_count", json!({ "query": q }))["count"], 1, "{q}");
    }
}

#[test]
fn a_slow_service_gets_fewer_texts_at_a_time() {
    let (s, _) = ready();
    // (all of them in a request would take longer than a service is waited for)
    let docs: String = (0..16)
        .map(|n| format!("{{\"index\": {{\"_id\": \"{n}\"}}}}\n{{\"s\": \"slow dog {n}\"}}\n"))
        .collect();
    let r = call(&s, "POST /docs/_bulk?refresh=true", J::String(docs));
    assert_eq!(r["errors"], false, "{r}");
    let found = call(&s, "POST /docs/_count", json!({"query": {"exists": {"field": "s"}}}));
    assert_eq!(found["count"], 16, "{found}");
}

#[test]
fn a_text_without_words_finds_nothing() {
    let (s, asked) = ready();
    call(&s, "PUT /docs/_doc/1?refresh=true", json!({"s": "cat"}));
    asked.lock().unwrap().clear();
    for q in [
        json!({"semantic": {"field": "s", "query": " "}}),
        json!({"match": {"s": ""}}),
    ] {
        assert_eq!(found(&s, "docs", q), of(&[]));
    }
    assert!(asked.lock().unwrap().is_empty());
}

/// The text that the service refuses fails its own document, and not those it was asked for with.
#[test]
fn a_refused_text_fails_only_its_document() {
    let (s, _) = ready();
    let lines: String = ["cat", "bad", "dog"]
        .iter()
        .enumerate()
        .map(|(i, t)| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"s\":\"{t}\"}}\n"))
        .collect();
    let r = call(&s, "POST /docs/_bulk?refresh=true", J::from(lines));
    let status: Vec<_> = r["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["index"]["status"].clone())
        .collect();
    assert_eq!(status, [201, 400, 201], "{r}");
    assert_eq!(
        found(&s, "docs", json!({"semantic": {"field": "s", "query": "dog"}}))[0].0,
        "2"
    );
}

/// The limit of nested objects is for the pieces too, and it is looked at before the service is asked.
#[test]
fn a_document_of_too_many_pieces_is_refused_before_it_is_asked_for() {
    let (s, asked) = ready();
    call(
        &s,
        "PUT /docs/_settings",
        json!({"index.mapping.nested_objects.limit": 2}),
    );
    let (status, why) = refused(&s, "PUT /docs/_doc/1", json!({"s": ["cat", "dog", "sun"]}));
    assert!(
        status == 400 && why.contains("exceeded the allowed limit of [2]"),
        "{why}"
    );
    assert!(asked.lock().unwrap().is_empty());
    call(&s, "PUT /docs/_doc/1", json!({"s": ["cat", "dog"]}));
}

/// The graphs of a field that has vectors stay as they were made.
#[test]
fn the_index_options_of_a_semantic_field_with_vectors_stay() {
    let (s, _) = ready();
    call(&s, "PUT /docs/_doc/1?refresh=true", json!({"s": "cat"}));
    let with = |o: J| json!({"properties": {"s": {"type": "semantic_text", "inference_id": "e", "index_options": o}}});
    let other = with(json!({"dense_vector": {"type": "hnsw", "m": 32}}));
    let (status, why) = refused(&s, "PUT /docs/_mapping", other);
    assert!(status == 400 && why.contains("index_options"), "{why}");
    assert_eq!(
        found(&s, "docs", json!({"semantic": {"field": "s", "query": "cat"}})).len(),
        1
    );
}
