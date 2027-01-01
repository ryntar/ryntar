//! Small requests that ask for very much: each ends soon, with a refusal or an answer. The inputs are those of the
//! audits. (That such requests take little memory, and what the server does when it has none left, is tested by
//! `tests/memory.rs`, on a server that gets no more than a fixed amount.)

use crate::api::Server;
use crate::oracle::{http, server};
use serde_json::{json, Value as J};
use std::time::{Duration, Instant};

/// The status and the answer; it must come soon.
fn ask(s: &Server, line: &str, body: &J) -> (u16, J) {
    let (method, path) = line.split_once(' ').unwrap_or(("POST", line));
    let t = Instant::now();
    let r = http(s, method, path, body.to_string().as_bytes());
    // (a debug build beside other tests)
    assert!(t.elapsed() < Duration::from_secs(60), "{line} took {:?}", t.elapsed());
    r
}

fn refused(s: &Server, line: &str, body: &J) -> String {
    let (st, r) = ask(s, line, body);
    let text: String = r.to_string().chars().take(600).collect();
    assert!((400..500).contains(&st), "{line}: {st} {text}");
    text
}

#[test]
fn analyze_stops_before_it_makes_too_much() {
    let s = server();
    let stopped = |b: J| {
        let r = refused(&s, "POST /_analyze", &b);
        assert!(r.contains("The analysis was stopped"), "{r}");
    };
    let words = |n: usize| "a ".repeat(n);
    let sep = "x".repeat(1 << 20);
    stopped(
        json!({"tokenizer": "whitespace", "text": words(10_000), "filter": [{"type": "shingle",
        "min_shingle_size": 10_000, "max_shingle_size": 10_000, "output_unigrams": false, "token_separator": sep}]}),
    );
    stopped(json!({"analyzer": "icu_analyzer", "text": "\u{fdfa}".repeat(3_000_000)}));
    for t in ["kuromoji_tokenizer", "nori_tokenizer"] {
        stopped(json!({"tokenizer": t, "text": "の".repeat(3_000_000)}));
    }
    for f in ["word_delimiter_graph", "word_delimiter"] {
        let f = json!({"type": f, "catenate_all": true});
        stopped(json!({"tokenizer": "keyword", "filter": [f], "text": "a-".repeat(5_000_000)}));
    }
    stopped(
        json!({"tokenizer": "keyword", "text": "a".repeat(5_000_000), "filter": [
        {"type": "dictionary_decompounder", "word_list": ["a"], "min_subword_size": 1, "max_subword_size": 1}]}),
    );
    stopped(json!({"tokenizer": "standard", "filter": ["cjk_bigram"], "text": "東".repeat(3_000_000)}));
    // (texts without end are shared by the tokens, and copied by the filter that asks for them)
    let rule = format!("東,東,{},名詞", "ア".repeat(300_000));
    let t = json!({"type": "kuromoji_tokenizer", "user_dictionary_rules": [rule]});
    stopped(json!({"tokenizer": t, "filter": ["kuromoji_readingform"], "text": "東".repeat(10_000)}));
    let rule = format!("{} => b", words(30_000));
    let syn = json!({"type": "synonym", "synonyms": [rule]});
    let (st, r) = ask(
        &s,
        "POST /_analyze",
        &json!({"tokenizer": "whitespace", "filter": [syn], "text": words(29_999)}),
    );
    assert!(st == 400 && r.to_string().contains("max_token_count"), "{st}");
    // one spelling is left where all of them would be long
    let long = format!("{}{}", "シ".repeat(12), "ヮ".repeat(350_000));
    let (st, _) = ask(
        &s,
        "POST /_analyze",
        &json!({"tokenizer": "keyword", "filter": [{"type": "kuromoji_completion"}], "text": long}),
    );
    assert_eq!(st, 200);
}

/// Every tokenizer and filter reads a word of 1 MB and a text of 1 MB: through `_analyze`, in a document, in a query.
#[test]
fn no_step_of_an_analyzer_is_slow_with_long_words() {
    let s = server();
    const TOKENIZERS: &[&str] = &[
        "standard",
        "keyword",
        "whitespace",
        "letter",
        "edge_ngram",
        "thai",
        "icu_tokenizer",
        "smartcn_tokenizer",
        "kuromoji_tokenizer",
        "nori_tokenizer",
    ];
    const FILTERS: &[&str] = &[
        "lowercase",
        "asciifolding",
        "icu_folding",
        "icu_normalizer",
        "porter_stem",
        "kstem",
        "snowball",
        "stop",
        "edge_ngram",
        "shingle",
        "word_delimiter",
        "word_delimiter_graph",
        "elision",
        "decimal_digit",
        "cjk_width",
        "cjk_bigram",
        "flatten_graph",
        "kuromoji_baseform",
        "kuromoji_part_of_speech",
        "kuromoji_readingform",
        "kuromoji_stemmer",
        "kuromoji_number",
        "kuromoji_completion",
        "ja_stop",
        "hiragana_uppercase",
        "katakana_uppercase",
        "nori_part_of_speech",
        "nori_readingform",
        "nori_number",
        "smartcn_stop",
        "stemmer_override",
        "keep",
        "keyword_marker",
        "dictionary_decompounder",
        "synonym",
        "synonym_graph",
    ];
    const LANGUAGES: &[&str] = &[
        "english",
        "light_english",
        "porter2",
        "possessive_english",
        "arabic",
        "german2",
        "armenian",
        "basque",
        "bengali",
        "brazilian",
        "bulgarian",
        "catalan",
        "czech",
        "danish",
        "dutch",
        "estonian",
        "finnish",
        "french",
        "light_french",
        "galician",
        "german",
        "light_german",
        "greek",
        "hindi",
        "hungarian",
        "indonesian",
        "irish",
        "italian",
        "light_italian",
        "latvian",
        "lithuanian",
        "norwegian",
        "persian",
        "portuguese",
        "light_portuguese",
        "romanian",
        "russian",
        "serbian",
        "sorani",
        "spanish",
        "light_spanish",
        "swedish",
        "turkish",
    ];
    let given = |kind: &str| match kind {
        "elision" => json!({"type": kind, "articles": ["l"]}),
        "stemmer_override" => json!({"type": kind, "rules": ["abc => a"]}),
        "keep" => json!({"type": kind, "keep_words": ["abc"]}),
        "keyword_marker" => json!({"type": kind, "keywords": ["abc"]}),
        "dictionary_decompounder" => json!({"type": kind, "word_list": ["abc", "a", "gh"]}),
        "synonym" | "synonym_graph" => json!({"type": kind, "synonyms": ["a, abc de, x"]}),
        _ => json!({"type": kind}),
    };
    let steps = (TOKENIZERS.iter().map(|t| (given(t), None)))
        .chain(FILTERS.iter().map(|f| (json!("keyword"), Some(given(f)))))
        .chain((LANGUAGES.iter()).map(|l| (json!("keyword"), Some(json!({"type": "stemmer", "language": l})))));
    const LONG: usize = 1 << 20;
    let texts = [
        "abcdefgh".repeat(LONG / 8),
        "a".repeat(LONG),
        "abc de ".repeat(LONG / 7),
    ];
    for (i, (tokenizer, filter)) in steps.enumerate() {
        let t = Instant::now();
        let filter: Vec<J> = filter.into_iter().collect();
        let mut analysis = json!({"analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "filter": []}}});
        if tokenizer.is_object() {
            analysis["tokenizer"] = json!({"t": tokenizer});
            analysis["analyzer"]["z"]["tokenizer"] = json!("t");
        }
        if let Some(f) = filter.first() {
            analysis["filter"] = json!({"f": f});
            analysis["analyzer"]["z"]["filter"] = json!(["f"]);
        }
        let index = json!({"settings": {"analysis": analysis},
            "mappings": {"properties": {"t": {"type": "text", "analyzer": "z"}}}});
        let (st, r) = ask(&s, &format!("PUT /z{i}"), &index);
        assert_eq!(st, 200, "{tokenizer} {filter:?}: {r}");
        for text in &texts {
            // (refused, as a term may have 32766 bytes and an answer 10000 tokens, or done)
            for (line, body) in [
                ("POST /z/_analyze", json!({"analyzer": "z", "text": text})),
                ("PUT /z/_doc/1", json!({"t": text})),
                ("POST /z/_search", json!({"query": {"match": {"t": text}}})),
            ] {
                let (st, r) = ask(&s, &line.replace("/z/", &format!("/z{i}/")), &body);
                let r = r.to_string();
                assert!(
                    st < 300 || st == 400 && r.contains("\"reason\"") || st == 500 && r.contains("max_token_count"),
                    "{tokenizer} {filter:?} {line}: {st} {}",
                    &r[..r.floor_char_boundary(500)]
                );
            }
        }
        ask(&s, &format!("DELETE /z{i}"), &J::Null);
        // (nine requests of a debug build beside other tests: a step that is not linear takes minutes)
        assert!(
            t.elapsed() < Duration::from_secs(60),
            "{tokenizer} {filter:?} took {:?}",
            t.elapsed()
        );
    }
}

#[test]
fn a_usual_text_is_analyzed_whole() {
    let s = server();
    let text = "The quick brown fox jumps over the lazy dog. ".repeat(200);
    for f in [
        json!("lowercase"),
        json!({"type": "shingle", "min_shingle_size": 2, "max_shingle_size": 4}),
        json!("word_delimiter_graph"),
        json!({"type": "synonym_graph", "synonyms": ["quick brown fox => qbf", "lazy dog, sleepy hound"]}),
    ] {
        let (st, r) = ask(
            &s,
            "POST /_analyze",
            &json!({"tokenizer": "standard", "filter": [f], "text": text}),
        );
        assert_eq!(st, 200, "{f}: {r}");
        assert!(r["tokens"].as_array().unwrap().len() > 1000, "{f}");
    }
}

fn few(s: &Server) {
    let m = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {"t": {"type": "text"}, "n": {"type": "long"}}}});
    assert_eq!(ask(s, "PUT /few", &m).0, 200);
    for i in 0..3 {
        let d = json!({"t": "a b c", "n": i});
        assert!(ask(s, &format!("PUT /few/_doc/{i}?refresh=true"), &d).0 < 300);
    }
}

#[test]
fn the_pairs_of_an_adjacency_matrix_get_names_when_they_have_documents() {
    let s = server();
    few(&s);
    let filters =
        |n: usize, q: J| -> serde_json::Map<String, J> { (0..n).map(|i| (format!("f{i:03}"), q.clone())).collect() };
    let am = |sep: usize, f: serde_json::Map<String, J>| json!({"size": 0, "aggs": {"m": {"adjacency_matrix": {"separator": "x".repeat(sep), "filters": f}}}});
    // (names of 5 GB that no bucket needs)
    let mut f = filters(700, json!({"term": {"n": 99}}));
    f.insert("one".into(), json!({"term": {"n": 1}}));
    f.insert("two".into(), json!({"range": {"n": {"gte": 1}}}));
    let (st, r) = ask(&s, "POST /few/_search", &am(20_000, f));
    assert_eq!(st, 200);
    let keys: Vec<usize> = r["aggregations"]["m"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["key"].as_str().unwrap().len())
        .collect();
    assert_eq!(keys, [3, 20_006, 3]);
    let r = refused(
        &s,
        "POST /few/_search",
        &am(20_000, filters(300, json!({"match_all": {}}))),
    );
    assert!(r.contains("adjacency_matrix"), "{r}");
}

#[test]
fn rules_and_clauses_do_not_multiply() {
    let s = server();
    few(&s);
    let any = |i: usize| json!({"any_of": {"intervals": [{"match": {"query": format!("a b{i}")}}, {"match": {"query": format!("a c{i}")}}]}});
    let mut rules: Vec<J> = (0..12).map(any).collect();
    rules.push(json!({"match": {"query": "a b ".repeat(50_000), "ordered": true}}));
    let q = json!({"query": {"intervals": {"t": {"all_of": {"ordered": true, "max_gaps": 5, "intervals": rules}}}}});
    let r = refused(&s, "POST /few/_search", &q);
    assert!(r.contains("disjunctions"), "{r}");

    let words = |k: &str, i: usize| (0..2000).map(|w| format!("{k}{i}x{w}")).collect::<Vec<_>>().join(" ");
    let all = |k: &str| -> Vec<J> {
        (0..10)
            .map(|i| json!({"match": {"t": {"query": words(k, i), "operator": "and"}}}))
            .collect()
    };
    let or = |k: &str| -> Vec<J> { (0..10).map(|i| json!({"match": {"t": words(k, i)}})).collect() };
    let r = refused(
        &s,
        "POST /few/_search",
        &json!({"query": {"bool": {"filter": all("f"), "should": or("s")}}}),
    );
    assert!(r.contains("maxClauseCount"), "{r}");
    // (clauses that differ in one number only)
    let near = |from: usize| -> Vec<J> {
        (from..from + 1000)
            .map(|i| json!({"constant_score": {"filter": {"match_phrase_prefix": {"t": {"query": "a b", "max_expansions": i}}}}}))
            .collect()
    };
    let (st, r) = ask(
        &s,
        "POST /few/_search",
        &json!({"query": {"bool": {"filter": near(1), "should": near(5000)}}}),
    );
    assert_eq!((st, &r["hits"]["total"]["value"]), (200, &json!(3)), "{r}");
}

/// An optional clause that is a filter too counts as a required one, with many filters as with few.
#[test]
fn many_filters_are_known_as_few_are() {
    let s = server();
    few(&s);
    let score = |n: usize| {
        let mut f: Vec<J> = (0..n)
            .map(|i| json!({"range": {"n": {"gte": -1 - i as i64}}}))
            .collect();
        f.push(json!({"term": {"t": "a"}}));
        let q = json!({"query": {"bool": {"filter": f, "should": [{"term": {"t": "a"}}, {"term": {"t": "b"}}]}}});
        let (st, r) = ask(&s, "POST /few/_search", &q);
        assert_eq!(st, 200, "{r}");
        r["hits"]["hits"].clone()
    };
    assert_eq!(score(2), score(30));
}

#[test]
fn values_of_scripts_are_counted_before_they_are_made() {
    let s = server();
    few(&s);
    let combine =
        "def l=[0]; for (int i=0;i<19;i++) { l.addAll(l) } def o=[]; for (int i=0;i<180;i++) { o.add(l) } return o";
    let metric = json!({"size": 0, "aggs": {"m": {"scripted_metric": {"init_script": "state.a = 1", "map_script": "state.a = 1",
        "combine_script": combine, "reduce_script": "return 1"}}}});
    refused(&s, "POST /few/_search", &metric);
    let run = |s: String| {
        json!({"size": 0, "aggs": {"m": {"scripted_metric": {"init_script": "state.a = 1", "map_script": "state.a = 1",
            "combine_script": s, "reduce_script": "return states"}}}})
    };
    let list = |doublings: usize, n: usize| {
        format!("def s='xxxxxxxxxxxxxxxx'; for(int i=0;i<{doublings};i++){{s+=s}} def l=[]; for(int i=0;i<{n};i++){{l.add(s)}} ")
    };
    for end in [
        "return l.join('')",
        "return String.join('', l)",
        "return '' + l",
        "return l.toString()",
    ] {
        // (the script itself is a good one)
        let (st, r) = ask(&s, "POST /few/_search", &run(format!("{}{end}", list(1, 2))));
        assert_eq!(st, 200, "{end}: {r}");
        let r = refused(&s, "POST /few/_search", &run(format!("{}{end}", list(18, 5000))));
        assert!(!r.contains("compile error"), "{end}: {r}");
    }
}

#[test]
fn templates_are_counted_before_they_are_printed() {
    let s = server();
    let render = |t: String, p: J| refused(&s, "POST /_render/template", &json!({"source": t, "params": p}));
    let sep = "x".repeat(100_000);
    render(
        format!("{{{{#join delimiter='{sep}'}}}}b{{{{/join delimiter='{sep}'}}}}"),
        json!({"b": vec![""; 100_000]}),
    );
    let urls = format!(
        "{}{}{}",
        "{{#url}}".repeat(60),
        "{{s}}".repeat(15),
        "{{/url}}".repeat(60)
    );
    render(urls, json!({"s": "\u{1}".repeat(170_000)}));
    render(
        format!("{}{}", "{{#a}}".repeat(20), "{{/a}}".repeat(20)),
        json!({"a": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]}),
    );
}

#[test]
fn a_stream_whose_index_is_taken_fails_once_for_a_whole_bulk() {
    let s = server();
    let t = json!({"index_patterns": ["logs-*"], "data_stream": {}});
    assert_eq!(ask(&s, "PUT /_index_template/t", &t).0, 200);
    let days = crate::util::now_ms() / 86_400_000;
    // (the name has the day)
    let (st, r) = ask(&s, "POST /logs-other/_doc", &json!({"@timestamp": "2026-12-22"}));
    assert_eq!(st, 201, "{r}");
    let taken = r["_index"].as_str().unwrap().replace("logs-other", "logs-x");
    let (st, r) = ask(&s, &format!("POST /{taken}/_doc?refresh=true"), &json!({"a": 1}));
    assert_eq!(st, 201, "{r}");
    let mut b = String::new();
    for i in 0..500 {
        let d = if i == 3 {
            "{\"a\":1}"
        } else {
            "{\"@timestamp\":\"2026-12-22\"}"
        };
        b += &format!("{{\"create\":{{}}}}\n{d}\n");
    }
    let at = Instant::now();
    let (st, r) = http(&s, "POST", "/logs-x/_bulk", b.as_bytes());
    assert_eq!(st, 200, "{r}");
    if days == crate::util::now_ms() / 86_400_000 {
        assert!(at.elapsed() < Duration::from_secs(5), "{:?}", at.elapsed());
        let items = r["items"].as_array().unwrap();
        let why = |i: usize| {
            items[i]["create"]["error"]["type"]
                .as_str()
                .unwrap_or("none")
                .to_string()
        };
        assert_eq!(why(3), "document_parsing_exception");
        assert_eq!((why(0), why(499)), (why(4), why(4)));
        assert_ne!(why(0), "none");
    }
}

#[test]
fn an_alias_has_the_name_of_no_index() {
    let s = server();
    for i in ["a", "b"] {
        assert_eq!(ask(&s, &format!("PUT /{i}"), &json!({})).0, 200);
    }
    let bad = |line: &str, b: J| {
        let r = refused(&s, line, &b);
        assert!(r.contains("invalid_alias_name_exception"), "{r}");
    };
    bad("PUT /a/_alias/b", json!({}));
    bad("PUT /c", json!({"aliases": {"b": {}}}));
    bad(
        "POST /_aliases",
        json!({"actions": [{"add": {"index": "a", "alias": "b"}}]}),
    );
    assert_eq!(ask(&s, "GET /c", &J::Null).0, 404);
    let two = json!({"actions": [{"add": {"index": "b", "alias": "a"}, "remove_index": {"index": "a"}}]});
    assert!(refused(&s, "POST /_aliases", &two).contains("Too many operations"));
    let t = json!({"index_patterns": ["logs-*"], "data_stream": {}});
    assert_eq!(ask(&s, "PUT /_index_template/t", &t).0, 200);
    assert_eq!(ask(&s, "PUT /_data_stream/logs-x", &J::Null).0, 200);
    bad("PUT /a/_alias/logs-x", json!({}));
    assert_eq!(ask(&s, "PUT /a/_alias/other", &json!({})).0, 200);
}

/// A script makes a document that no client could send: it is refused where it would be written, whatever writes it, and
/// what is there can be read by all that read it.
#[test]
fn a_script_nests_a_document_no_deeper_than_a_client() {
    let s = server();
    for i in ["d", "to"] {
        assert_eq!(
            ask(&s, &format!("PUT /{i}"), &json!({"mappings": {"dynamic": false}})).0,
            200
        );
    }
    let put = |id: &str, n: usize| {
        let deep = format!("{}1{}", "[".repeat(n - 1), "]".repeat(n - 1));
        let req = format!("PUT /d/_doc/{id}?refresh=true");
        crate::medium_tests::call(&s, &req, &format!("{{\"a\":{deep}}}"))
    };
    assert_eq!(put("most", 127).0, 201);
    assert_eq!(put("more", 128).0, 400);
    assert_eq!(put("1", 1).0, 201);
    // (`n` levels, the document itself is one)
    let make = |n: usize, to: &str| json!({"source": format!("def x = 1; for (int i = 1; i < {n}; i++) {{ x = [x] }} {to} = x")});
    let of = json!({"ids": {"values": ["1"]}});
    let writes = |n: usize| {
        let script = make(n, "ctx._source.a");
        let bulk = format!(
            "{}\n{}\n",
            json!({"update": {"_index": "d", "_id": "1"}}),
            json!({"script": script})
        );
        assert_eq!(
            ask(
                &s,
                &format!("PUT /_ingest/pipeline/p{n}"),
                &json!({"processors": [{"script": make(n, "ctx.a")}]})
            )
            .0,
            200
        );
        [
            ask(&s, "POST /d/_update/1?refresh=true", &json!({"script": script})),
            ask(
                &s,
                "POST /d/_update/new?refresh=true",
                &json!({"script": script, "scripted_upsert": true, "upsert": {}}),
            ),
            crate::medium_tests::call(&s, "POST /_bulk?refresh=true", &bulk),
            ask(
                &s,
                "POST /d/_update_by_query?refresh=true",
                &json!({"query": of, "script": script}),
            ),
            ask(
                &s,
                "POST /_reindex?refresh=true",
                &json!({"source": {"index": "d", "query": of}, "dest": {"index": "to"}, "script": script}),
            ),
            ask(
                &s,
                &format!("PUT /d/_doc/1?refresh=true&pipeline=p{n}"),
                &json!({"v": 1}),
            ),
        ]
    };
    for (k, (status, r)) in writes(127).into_iter().enumerate() {
        assert!(
            status < 300 && !r.to_string().contains("\"error\""),
            "{k}: {status} {r}"
        );
        assert!(r["failures"].as_array().is_none_or(|f| f.is_empty()), "{k}: {r}");
    }
    for n in [128, 129, 400, 990] {
        for (k, (_, r)) in writes(n).into_iter().enumerate() {
            let r = r.to_string();
            let why = format!("Document nesting depth ({n}) exceeds the maximum allowed (127)");
            assert!(
                r.contains("document_parsing_exception") && r.contains(&why),
                "{k} {n}: {r:.600}"
            );
        }
    }
    // all of them are there and are read again
    let all = |i: &str| {
        ask(&s, &format!("POST /{i}/_count"), &json!({})).1["count"]
            .as_u64()
            .unwrap()
    };
    assert_eq!((all("d"), all("to")), (3, 1));
    let (status, r) = ask(&s, "POST /d/_search", &json!({"_source": ["a"]}));
    assert_eq!(
        (status, r["hits"]["hits"].as_array().map(Vec::len)),
        (200, Some(3)),
        "{r:.300}"
    );
    let (status, r) = ask(&s, "POST /d/_search?filter_path=hits.hits._source", &json!({}));
    assert_eq!(
        (status, r["hits"]["hits"].as_array().map(Vec::len)),
        (200, Some(3)),
        "{r:.300}"
    );
    let (status, r) = ask(
        &s,
        "POST /d/_update_by_query",
        &json!({"script": {"source": "ctx._source.b = 1"}}),
    );
    assert_eq!((status, &r["updated"]), (200, &json!(3)), "{r}");
    let (status, r) = ask(
        &s,
        "POST /_reindex",
        &json!({"source": {"index": "d"}, "dest": {"index": "to"}}),
    );
    assert_eq!((status, &r["total"]), (200, &json!(3)), "{r}");
}
