//! What the options of a mapping leave of the scores and of the phrases of a field (the numbers are those of
//! Elasticsearch 9.5.7 on the same documents).
use crate::oracle::server;
use crate::regress::{call, good};
use serde_json::{json, Value as J};

type Server = crate::api::Server;

/// The nine texts of the comparison under the field `x` with the mapping `def`.
#[track_caller]
fn texts(def: J) -> Server {
    let fox = "fox ".repeat(30);
    let docs = json!([
        "quick brown fox",
        "brown brown dog in the long grass here",
        "fox",
        ["one two", "three"],
        "the quick fox the brown the fox",
        ["a b", "b a"],
        "a b a b a b",
        fox,
        "brown fox brown fox",
        ""
    ]);
    filled(def, docs)
}

#[track_caller]
fn filled(def: J, docs: J) -> Server {
    let s = server();
    good(
        &s,
        "PUT /p",
        &json!({"mappings": {"properties": {"x": def}}}).to_string(),
    );
    for (i, d) in docs.as_array().unwrap().iter().enumerate() {
        good(&s, &format!("PUT /p/_doc/{i}"), &json!({ "x": d }).to_string());
    }
    good(&s, "POST /p/_refresh", "");
    s
}

/// The documents a query finds, with their scores.
#[track_caller]
fn scores(s: &Server, query: J) -> Vec<(String, f64)> {
    let v = good(s, "POST /p/_search", &json!({"size": 50, "query": query}).to_string());
    let hits = v["hits"]["hits"].as_array().unwrap();
    let of = |h: &J| (h["_id"].as_str().unwrap().to_string(), h["_score"].as_f64().unwrap());
    hits.iter().map(of).collect()
}

#[track_caller]
fn scored(s: &Server, query: J, want: &[(&str, f64)]) {
    let got = scores(s, query.clone());
    let near = |a: f64, b: f64| (a - b).abs() < 2e-5;
    let same = got.len() == want.len() && got.iter().zip(want).all(|(g, w)| g.0 == w.0 && near(g.1, w.1));
    assert!(same, "{query}: {got:?} instead of {want:?}");
}

#[track_caller]
fn refused(s: &Server, query: J, why: &str) {
    let (status, v) = call(s, "POST /p/_search", &json!({ "query": query }).to_string());
    assert!(status == 400 && v.to_string().contains(why), "{query}: {status} {v}");
}

const NO_PLACES: &str = "field:[x] was indexed without position data; cannot run PhraseQuery";

#[test]
fn without_norms_every_document_is_as_long() {
    let s = texts(json!({"type": "text", "norms": false}));
    let fox = [
        ("7", 1.29697),
        ("4", 1.08575),
        ("8", 1.08575),
        ("0", 0.92445),
        ("2", 0.92445),
    ];
    scored(&s, json!({"match": {"x": "fox"}}), &fox);
    scored(
        &s,
        json!({"match_phrase": {"x": "brown fox"}}),
        &[("8", 2.53595), ("0", 2.1592)],
    );
}

#[test]
fn without_frequencies_a_term_counts_once() {
    let s = texts(json!({"type": "text", "index_options": "docs"}));
    let fox = [
        ("2", 0.80988),
        ("7", 0.80988),
        ("8", 0.67518),
        ("0", 0.57889),
        ("4", 0.50664),
    ];
    scored(&s, json!({"match": {"x": "fox"}}), &fox);
    // (a phrase of a single word is a word)
    scored(&s, json!({"match_phrase": {"x": "fox"}}), &fox);
    let brwn = [("8", 0.67635), ("0", 0.5799), ("4", 0.50753), ("1", 0.36927)];
    scored(&s, json!({"match": {"x": {"query": "brwn", "fuzziness": 1}}}), &brwn);
}

#[test]
fn a_text_without_places_has_no_phrases() {
    for options in ["docs", "freqs"] {
        let s = texts(json!({"type": "text", "index_options": options}));
        refused(&s, json!({"match_phrase": {"x": "brown fox"}}), NO_PLACES);
        refused(&s, json!({"match_phrase_prefix": {"x": "brown fo"}}), NO_PLACES);
        refused(
            &s,
            json!({"multi_match": {"query": "brown fox", "type": "phrase", "fields": ["x"]}}),
            NO_PLACES,
        );
        refused(
            &s,
            json!({"query_string": {"query": "\"brown fox\"", "default_field": "x"}}),
            NO_PLACES,
        );
        refused(&s, json!({"span_term": {"x": "fox"}}), "requires position data");
        refused(
            &s,
            json!({"intervals": {"x": {"match": {"query": "brown fox"}}}}),
            "with no positions indexed",
        );
    }
}

#[test]
fn the_boolean_similarity_scores_by_the_boost() {
    let s = texts(json!({"type": "text", "similarity": "boolean"}));
    let both = [("0", 2.0), ("4", 2.0), ("8", 2.0), ("1", 1.0), ("2", 1.0), ("7", 1.0)];
    scored(&s, json!({"match": {"x": "brown fox"}}), &both);
    scored(
        &s,
        json!({"match_phrase": {"x": {"query": "b a", "boost": 3}}}),
        &[("5", 3.0), ("6", 3.0)],
    );
    refused(
        &s,
        json!({"combined_fields": {"query": "brown fox", "fields": ["x"]}}),
        "per-field similarities",
    );
}

#[test]
fn the_pairs_of_words_are_a_field_of_their_own() {
    let s = texts(json!({"type": "text", "index_phrases": true, "norms": false}));
    let phrase = |q: &str, slop: u32| json!({"match_phrase": {"x": {"query": q, "slop": slop}}});
    scored(&s, phrase("a b", 0), &[("6", 2.46412), ("5", 1.96942)]);
    scored(&s, phrase("a b a", 0), &[("6", 4.63704)]);
    // (with a slop the words themselves are looked for)
    scored(
        &s,
        phrase("brown fox", 2),
        &[("8", 2.53595), ("0", 2.1592), ("4", 1.66461)],
    );

    let s = texts(json!({"type": "search_as_you_type"}));
    scored(&s, phrase("a b", 0), &[("6", 2.13783), ("5", 1.80434)]);
    scored(&s, phrase("a b a", 0), &[("6", 2.4473)]);
    scored(
        &s,
        json!({"match_phrase_prefix": {"x": "brown fo"}}),
        &[("8", 2.63734), ("0", 2.32313)],
    );
    scored(
        &s,
        json!({"match": {"x._2gram": "brown fox"}}),
        &[("8", 2.09309), ("0", 1.80434)],
    );
}

#[test]
fn pairs_of_words_need_places() {
    let s = server();
    for (more, why) in [
        (json!({"index_options": "docs"}), "if positions are not enabled"),
        (json!({"index": false}), "on unindexed field [x]"),
    ] {
        let mut def = json!({"type": "text", "index_phrases": true});
        def.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let body = json!({"mappings": {"properties": {"x": def}}}).to_string();
        let (status, v) = call(&s, "PUT /p", &body);
        assert!(status == 400 && v.to_string().contains(why), "{v}");
    }
}

#[test]
fn a_keyword_is_split_where_asked() {
    let docs = json!([
        "b",
        ["a", "b", "b"],
        "New York",
        null,
        "York",
        "b c",
        ["c", "c", "c"],
        "B"
    ]);
    let s = filled(
        json!({"type": "keyword", "split_queries_on_whitespace": true}),
        docs.clone(),
    );
    let ids = |s: &Server, q: J| scores(s, q).into_iter().map(|h| h.0).collect::<Vec<_>>();
    assert_eq!(ids(&s, json!({"match": {"x": "b York"}})), ["4", "0", "1"]);
    let and = json!({"match": {"x": {"query": "b York", "operator": "and"}}});
    assert!(ids(&s, and).is_empty());
    assert_eq!(ids(&s, json!({"match_bool_prefix": {"x": "b Yo"}})), ["0", "1", "4"]);
    assert_eq!(ids(&s, json!({"term": {"x": "New York"}})), ["2"]);

    let s = filled(json!({"type": "keyword"}), docs.clone());
    assert!(ids(&s, json!({"match": {"x": "b York"}})).is_empty());
    scored(&s, json!({"fuzzy": {"x": "New Yorc"}}), &[("2", 1.54367)]);

    // (the terms went through the normalizer, and so do the statistics of the term asked for)
    let s = filled(json!({"type": "keyword", "normalizer": "lowercase"}), docs);
    scored(&s, json!({"match": {"x": "New York"}}), &[("2", 1.76419)]);
}

#[test]
fn a_key_of_a_flattened_object_scores_as_the_object() {
    let docs = json!([
        {"a": "p", "b": {"c": "v"}}, {"a": ["p", "q", "q"]}, {"b": {"c": ["v", "w"]}},
        {"a": "New York", "n": null}, {"z": ["1", "2", "3"]}, null, {"a": "York"}
    ]);
    for def in [
        json!({"type": "flattened"}),
        json!({"type": "flattened", "similarity": "boolean"}),
    ] {
        let s = filled(def, docs.clone());
        scored(&s, json!({"term": {"x.a": "p"}}), &[("0", 1.26481), ("1", 1.26481)]);
        scored(&s, json!({"term": {"x.z": "1"}}), &[("4", 1.89232)]);
    }
}

#[test]
fn the_analyzers_of_a_search_are_kept_apart() {
    let s = texts(json!({"type": "text", "analyzer": "standard", "search_quote_analyzer": "stop"}));
    let n = |q: J| scores(&s, q).len();
    // (without its stop words the phrase has a gap; words are analyzed as the text was)
    assert_eq!(n(json!({"match_phrase": {"x": "the brown fox"}})), 2);
    assert_eq!(n(json!({"match": {"x": "the"}})), 2);
    let v = good(&s, "GET /p/_mapping", "");
    assert_eq!(
        v["p"]["mappings"]["properties"]["x"],
        json!({"type": "text", "analyzer": "standard", "search_analyzer": "standard", "search_quote_analyzer": "stop"})
    );
    let body = json!({"mappings": {"properties": {"x": {"type": "text", "search_quote_analyzer": "nope"}}}});
    let (status, v) = call(&s, "PUT /q", &body.to_string());
    assert!(
        status == 400 && v.to_string().contains("analyzer [nope] has not been configured"),
        "{v}"
    );
}

/// The best few are those of all: what blocks of postings tell of their scores is that of a field with every option.
#[test]
fn the_best_documents_are_found_whatever_the_options() {
    let rows: Vec<J> = (0..4000u32)
        .map(|i| {
            let n = i.wrapping_mul(2_654_435_761) >> 7;
            let words = ["fox ", "brown ", "dog ", "grass ", "tree "];
            let text: String = (0..1 + n % 23).map(|k| words[((n >> (k % 13)) % 5) as usize]).collect();
            json!(text)
        })
        .collect();
    for more in [
        json!({"norms": false}),
        json!({"index_options": "docs"}),
        json!({"similarity": "boolean"}),
        json!({"norms": false, "index_options": "docs"}),
    ] {
        let mut def = json!({"type": "text"});
        def.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let s = server();
        good(
            &s,
            "PUT /p",
            &json!({"mappings": {"properties": {"x": def}}}).to_string(),
        );
        let bulk: String = rows
            .iter()
            .enumerate()
            .map(|(i, x)| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{}\n", json!({ "x": x })))
            .collect();
        good(&s, "POST /p/_bulk?refresh=true", &bulk);
        for q in [
            json!({"match": {"x": "fox"}}),
            json!({"match": {"x": "fox brown grass"}}),
            json!({"match_phrase": {"x": "fox"}}),
        ] {
            let best = |size: u32| -> Vec<J> {
                let ask = json!({"size": size, "query": q, "track_total_hits": size == 4000});
                let v = good(&s, "POST /p/_search", &ask.to_string());
                let hits = v["hits"]["hits"].as_array().unwrap().iter().take(10);
                hits.map(|h| json!([h["_id"], h["_score"]])).collect()
            };
            assert_eq!(best(10), best(4000), "{more} {q}");
        }
    }
}

/// The first segment of an index has no such objects: the score of the others is told of nevertheless.
#[test]
fn nested_objects_have_their_score_beside_segments_without_any() {
    let s = server();
    let of = json!({"mappings": {"properties": {"a": {"type": "nested"}, "t": {"type": "text"}}}});
    good(&s, "PUT /p", &of.to_string());
    for (i, d) in [json!({"t": "x"}), json!({"a": [{"n": 1}]}), json!({"a": {"n": 2}})]
        .iter()
        .enumerate()
    {
        good(&s, &format!("PUT /p/_doc/{i}?refresh=true"), &d.to_string());
    }
    let nested = |q: J| json!({"nested": {"path": "a", "query": q}});
    let every = nested(json!({"match_all": {}}));
    scored(&s, every.clone(), &[("1", 1.0), ("2", 1.0)]);
    scored(
        &s,
        nested(json!({"range": {"a.n": {"gt": 1, "boost": 3}}})),
        &[("2", 3.0)],
    );
    let both = json!({"bool": {"must": [every, {"match_all": {}}]}});
    scored(&s, both, &[("1", 2.0), ("2", 2.0)]);
}
