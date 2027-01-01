//! Names of indices, pipelines, inference endpoints and nodes: what differed from Elasticsearch 9.5.7 in small ways, and
//! what went wrong at the edges.
use crate::low_agg_tests::recorded;
use crate::medium_tests::{call, good, refused};
use serde_json::{json, Value as J};

#[test]
fn vectors_and_patterns_answer_as_elasticsearch_did() {
    let known = [
        // the words, or the place in the request, differ
        r#""m":-5"#,
        r#""m":0"#,
        r#""m":1}"#,
        r#""m":513"#,
        "ef_construction",
        "confidence_interval",
        r#""query_vector":"zz""#,
        r#"{"v":"!!!!"#,
        r#"["la_q-?"]"#,
        // a shape of which it takes a part, and the key of an `unsigned_long` as it is stored
        r#""values":["4","5","6","7"]"#,
        r#""rare_terms":{"field":"u"}"#,
        // the parts of a profile are those of this server
        r#""profile":true"#,
    ];
    recorded(include_str!("testdata/es_recorded_low_vectors.jsonl"), &known);
}

#[test]
fn nodes_and_pipelines_answer_as_elasticsearch_did() {
    recorded(
        include_str!("testdata/es_recorded_low_small.jsonl"),
        &[r#"~"locale":"fr""#],
    );
}

/// The ids a search finds.
fn ids(s: &crate::api::Server, of: &str) -> Vec<String> {
    let r = good(s, &format!("GET /{of}/_search?size=100"), r#"{"sort":["_doc"]}"#);
    let hits = r["hits"]["hits"].as_array().unwrap().iter();
    let mut all: Vec<String> = hits.map(|h| h["_id"].as_str().unwrap().to_string()).collect();
    all.sort();
    all
}

#[test]
fn an_index_that_was_taken_out_comes_back_through_its_alias_with_the_filter() {
    let s = crate::oracle::server();
    for i in ["logs-1", "logs-2"] {
        good(
            &s,
            &format!("PUT /{i}"),
            r#"{"mappings":{"properties":{"k":{"type":"keyword"}}}}"#,
        );
        for k in ["a", "b"] {
            good(
                &s,
                &format!("PUT /{i}/_doc/{i}{k}?refresh=true"),
                &json!({"k": k}).to_string(),
            );
        }
    }
    let filter = r#"{"filter":{"term":{"k":"a"}}}"#;
    good(&s, "PUT /logs-1/_alias/mine", filter);
    assert_eq!(ids(&s, "logs-*,-logs-1,mine"), ["logs-1a", "logs-2a", "logs-2b"]);
    assert_eq!(ids(&s, "logs-*,mine").len(), 4);
    assert_eq!(ids(&s, "mine,-mine,logs-2"), ["logs-2a", "logs-2b"]);
    // (an alias that is named again and again has its filter once)
    let many = vec!["mine"; 5000].join(",");
    let begun = std::time::Instant::now();
    let body = format!("{}\n{{}}\n", json!({"index": many}));
    let r = good(&s, "POST /_msearch", &body);
    assert_eq!(r["responses"][0]["hits"]["total"]["value"], 1, "{r}");
    assert!(begun.elapsed().as_secs() < 5, "{:?}", begun.elapsed());
}

#[test]
fn a_wildcard_that_finds_aliases_only_has_found_nothing_of_its_own() {
    let s = crate::oracle::server();
    good(&s, "PUT /i", "");
    good(&s, "PUT /i/_alias/now", "");
    let cat = s.cat();
    let own = |names: &str| {
        cat.resolve_own(names, true)
            .map(|l| l.len())
            .map_err(|e| (e.status, e.typ))
    };
    assert_eq!(own("now*"), Ok(0));
    let strict = crate::ixopts::IndicesOptions {
        allow_no_indices: false,
        ..crate::ixopts::IndicesOptions::OWN
    };
    let _within = crate::ixopts::enter(strict);
    assert_eq!(own("i*"), Ok(1));
    assert!(matches!(own("now*"), Err((404, _))), "{:?}", own("now*"));
    assert!(matches!(own("i,now*"), Err((404, _))));
}

/// What a processor makes of a document.
fn run(s: &crate::api::Server, processor: J, doc: J) -> J {
    let body = json!({"pipeline": {"processors": [processor]}, "docs": [{"_source": doc}]});
    let r = good(s, "POST /_ingest/pipeline/_simulate", &body.to_string());
    match r["docs"][0].get("doc") {
        Some(d) => d["_source"].clone(),
        None => r["docs"][0]["error"].clone(),
    }
}

/// (the answers are those of Elasticsearch 9.5.7)
#[test]
fn processors_read_what_they_are_given() {
    let s = crate::oracle::server();
    let grok = json!({"grok": {"field": "m", "patterns": ["%{SYSLOGPROG}"], "ecs_compatibility": "v1"}});
    assert_eq!(
        run(&s, grok, json!({"m": "sshd[123]"})),
        json!({"m": "sshd[123]", "process": {"name": "sshd", "pid": 123}})
    );
    let old = json!({"grok": {"field": "m", "patterns": ["%{SYSLOGPROG}"]}});
    assert_eq!(run(&s, old, json!({"m": "sshd[123]"}))["pid"], "123");
    let keep = json!({"remove": {"keep": ["{{k}}"]}});
    assert_eq!(run(&s, keep, json!({"k": "a", "a": 1, "b": 2})), json!({"a": 1}));
    // (this server has the names of months in English only: it says so instead of writing those)
    let date = json!({"processors": [{"date": {"field": "m", "formats": ["ISO8601"], "locale": "fr",
        "output_format": "dd_MMMM_yyyy"}}]});
    refused(&s, "PUT /_ingest/pipeline/p", &date.to_string(), 400, "locale");
}

/// (the answers are those of Elasticsearch 9.5.7)
#[test]
fn what_scripts_patterns_and_limits_there_are() {
    let s = crate::oracle::server();
    let all = good(&s, "GET /_ingest/processor/grok", "");
    assert_eq!(all["patterns"].as_object().map(|p| p.len()), Some(320));
    assert_eq!(all["patterns"]["COMBINEDAPACHELOG"], "%{HTTPD_COMBINEDLOG}");
    let ecs = good(&s, "GET /_ingest/processor/grok?ecs_compatibility=v1&s=true", "");
    let names: Vec<&String> = ecs["patterns"].as_object().unwrap().keys().collect();
    assert!(names.len() == 363 && names.is_sorted());
    refused(
        &s,
        "GET /_ingest/processor/grok?ecs_compatibility=x",
        "",
        400,
        "unsupported ECS compatibility mode [x]",
    );
    let contexts = good(&s, "GET /_script_context", "");
    let contexts = contexts["contexts"].as_array().unwrap();
    for c in contexts.iter().filter_map(|c| c["name"].as_str()) {
        assert!(
            c.ends_with("template") || crate::painless::context::named(c).is_some(),
            "{c}"
        );
    }
    let of = good(&s, "GET /_script_language", "");
    let of = |i: usize| of["language_contexts"][i]["contexts"].as_array().map_or(0, Vec::len);
    assert_eq!((of(1), of(1) + of(2)), (2, contexts.len()));
    assert_eq!(good(&s, "GET /_ssl/certificates", ""), json!([]));
    let rows = good(&s, "GET /_cat/circuit_breaker/par*,x?format=json", "");
    assert_eq!(rows[0]["breaker"], "parent");
    assert!(rows[0].get("overhead").is_none() && rows[0]["tripped"].is_string());
    let none = good(&s, "GET /_cat/circuit_breaker/request?format=json&h=nn,o", "");
    assert_eq!(none, json!([]));
}

#[test]
fn a_children_aggregation_says_what_is_wrong_with_it() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /j",
        r#"{"mappings":{"properties":{"j":{"type":"join","relations":{"q":"a"}}}}}"#,
    );
    for (def, why) in [
        (
            json!({"children": {"type": "a", "foo": "x"}}),
            "Unknown key for a VALUE_STRING in [c]: [foo].",
        ),
        (
            json!({"children": {"type": 5}}),
            "Unexpected token VALUE_NUMBER in [c].",
        ),
        (
            json!({"children": {"type": "a"}, "terms": {"field": "k"}}),
            "Found two aggregation type definitions in [c]: [children] and [terms]",
        ),
        (
            json!({"children": {}}),
            "Missing [child_type] field for children aggregation [c]",
        ),
        (
            json!({"parent": {"type": "a"}, "aggs": {}, "aggregations": {}}),
            "Found two sub aggregation definitions under [c]",
        ),
    ] {
        refused(
            &s,
            "POST /j/_search",
            &json!({"aggs": {"c": def}}).to_string(),
            400,
            why,
        );
    }
    good(
        &s,
        "POST /j/_search",
        r#"{"aggs":{"c":{"children":{"type":"a"},"meta":{"x":1}}}}"#,
    );
}

#[test]
fn a_time_that_is_none_is_refused() {
    let s = crate::oracle::server();
    let why = "failed to parse setting [timeout] with value [abc] as a time value: unit is missing or unrecognized";
    refused(&s, "GET /_cluster/health?timeout=abc", "", 400, why);
    refused(
        &s,
        "POST /_inference/text_embedding/x?timeout=abc",
        r#"{"input":"a"}"#,
        400,
        why,
    );
}

#[test]
fn an_unassigned_copy_says_since_when() {
    let s = crate::oracle::server();
    good(&s, "PUT /r", r#"{"settings":{"number_of_replicas":1}}"#);
    let (status, r) = call(&s, "GET /_cluster/allocation/explain", "");
    assert_eq!(status, 200, "{r}");
    let at = r["unassigned_info"]["at"].as_str().unwrap();
    assert!(at.len() == 24 && at.ends_with('Z') && at > "2026", "{r}");
}

/// (as Elasticsearch does: whoever reads the answer says how the names are)
#[test]
fn a_kept_answer_has_typed_names_for_who_wants_them() {
    let s = std::sync::Arc::new(crate::oracle::server());
    let _ = s.me.set(std::sync::Arc::downgrade(&s));
    good(&s, "PUT /i/_doc/1?refresh=true", r#"{"n":1,"k":"a"}"#);
    let body = r#"{"size":0,"aggs":{"a":{"terms":{"field":"k.keyword"},"aggs":{"b":{"terms":{"field":"n"}}}}}}"#;
    for at_first in ["", "&typed_keys=true"] {
        let path = format!("POST /i/_async_search?keep_on_completion=true&wait_for_completion_timeout=10s{at_first}");
        let r = good(&s, &path, body);
        assert_eq!(
            r["response"]["aggregations"].get("sterms#a").is_some(),
            !at_first.is_empty(),
            "{r}"
        );
        let id = r["id"].as_str().unwrap();
        let typed = good(&s, &format!("GET /_async_search/{id}?typed_keys=true"), "");
        let b = &typed["response"]["aggregations"]["sterms#a"]["buckets"][0]["lterms#b"]["buckets"][0];
        assert_eq!(b["key"], 1, "{typed}");
        let plain = good(&s, &format!("GET /_async_search/{id}"), "");
        let b = &plain["response"]["aggregations"]["a"]["buckets"][0]["b"]["buckets"][0];
        assert_eq!(b["key"], 1, "{plain}");
    }
}

/// The place of an error is in each copy of its words.
#[test]
fn a_place_is_filled_in_for_the_cause_too() {
    let s = crate::oracle::server();
    good(&s, "PUT /i", "");
    let body = r#"{"source":{"index":"i","query":{"nosuch":{}}},"dest":{"index":"o"},"pivot":{"group_by":{"k":{"terms":{"field":"k"}}},"aggs":{"n":{"value_count":{"field":"k"}}}}}"#;
    let (status, r) = call(&s, "PUT /_transform/t", body);
    assert_eq!(status, 400, "{r}");
    assert!(!r.to_string().contains("{pos}"), "{r}");
    let (status, r) = call(&s, "POST /i/_search", r#"{"query":{"nosuch":{}}}"#);
    assert_eq!(status, 400, "{r}");
    assert!(!r.to_string().contains("{pos}"), "{r}");
}

#[test]
fn a_policy_with_a_percent_sign_in_its_name_runs() {
    let s = crate::oracle::server();
    good(&s, "PUT /src/_doc/1?refresh=true", r#"{"k":"a","v":1}"#);
    let policy = r#"{"match":{"indices":"src","match_field":"k","enrich_fields":["v"]}}"#;
    // (a name as it is after the address was read)
    good(&s, "PUT /_enrich/policy/a%25b", policy);
    let r = good(&s, "POST /_enrich/policy/a%25b/_execute", "");
    assert_eq!(r, json!({"status": {"phase": "COMPLETE"}}));
}

#[test]
fn a_hidden_object_with_a_zero_in_its_name_is_hidden() {
    let s = crate::oracle::server();
    for name in ["log0", "log1"] {
        let body = json!({"mappings": {"_source": {"excludes": [format!("{name}.*")]},
            "properties": {name: {"properties": {"c": {"type": "completion"}}}}}});
        refused(&s, &format!("PUT /{name}"), &body.to_string(), 400, "not supported");
    }
}

/// A service that gives a byte of its answer now and then is not waited for longer than the request says, and one that
/// gives vectors of another size does not take the place of another.
#[test]
fn a_service_has_the_time_and_the_size_it_was_given() {
    use std::io::{Read, Write};
    crate::inference::configure(&["127.0.0.1:*".to_string()], 100).unwrap();
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let drip = format!("http://{}/v1/embeddings", l.local_addr().unwrap());
    rdb_common::thread::spawn(move || {
        for to in l.incoming() {
            let mut to = to.unwrap();
            rdb_common::thread::spawn(move || {
                let _ = to.read(&mut [0; 4096]);
                let _ =
                    to.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 400\r\n\r\n");
                for _ in 0..400 {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    if to.write_all(b" ").is_err() {
                        return;
                    }
                }
            });
        }
    });
    let s = crate::oracle::server();
    let (url, _) = crate::semantic_tests::service();
    let settings = |url: &str, dims: u32| json!({"service": "openai", "service_settings": {"api_key": "k", "model_id": "m", "url": url, "dimensions": dims}});
    good(&s, "PUT /_inference/text_embedding/e", &settings(&url, 4).to_string());
    good(&s, "POST /_inference/text_embedding/e", r#"{"input":"cat"}"#);
    let other = json!({"service_settings": {"api_key": "k", "dimensions": 5}});
    let (status, r) = call(&s, "PUT /_inference/text_embedding/e/_update", &other.to_string());
    assert_eq!(status, 400, "{r}");
    let begun = std::time::Instant::now();
    let path = "PUT /_inference/text_embedding/slow?timeout=500ms";
    let (status, r) = call(&s, path, &settings(&drip, 4).to_string());
    assert!(status >= 400, "{r}");
    assert!(begun.elapsed().as_secs() < 5, "{:?} {r}", begun.elapsed());
}

/// What is nearest to a clause within a filter is looked for once in a shard, and not by each segment.
#[test]
fn the_nearest_are_looked_for_once_in_a_shard() {
    let s = crate::oracle::server();
    let v = json!({"type": "dense_vector", "dims": 2, "similarity": "l2_norm"});
    let m = json!({"settings": {"index.merge.policy.segments_per_tier": 20}, "mappings": {"properties": {"once": v}}});
    good(&s, "PUT /i", &m.to_string());
    for i in 0..6 {
        good(
            &s,
            &format!("PUT /i/_doc/{i}?refresh=true"),
            &json!({"once": [i, 1]}).to_string(),
        );
    }
    let knn = |at: i32| json!({"field": "once", "query_vector": [at, 1], "k": 3, "num_candidates": 6});
    let mut outer = knn(0);
    outer["filter"] = json!({"bool": {"must": [{"knn": knn(5)}]}});
    let body = json!({"query": {"knn": outer}}).to_string();
    let searched = || {
        let all = crate::vectors::SEARCHED.lock().unwrap();
        all.iter().filter(|f| *f == "once").count()
    };
    let r = good(&s, "POST /i/_search", &body);
    let found: Vec<&str> = r["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap())
        .collect();
    assert_eq!(found, ["3", "4", "5"], "{r}");
    assert_eq!(searched(), 2);
}

/// Sparse vectors in lists of lists are all of the document.
#[test]
fn sparse_vectors_are_found_in_lists_of_lists() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /i",
        r#"{"mappings":{"properties":{"v":{"type":"sparse_vector"}}}}"#,
    );
    let doc = r#"{"v":[[{"a":1}],[[{"b":2}]]]}"#;
    good(&s, "PUT /i/_doc/1?refresh=true", doc);
    for word in ["a", "b"] {
        let q = json!({"query": {"sparse_vector": {"field": "v", "query_vector": {word: 1}}}});
        let r = good(&s, "POST /i/_search", &q.to_string());
        assert_eq!(r["hits"]["total"]["value"], 1, "{word}: {r}");
    }
}
