//! What a client as Kibana asks of a server beyond searches: the options of index expressions, updates that answer with
//! the document, searches that go on without their client, templates and data streams, runtime fields with scripts of
//! several statements. The answers are those of Elasticsearch 9.5.7 to the same requests.
use crate::api::Server;
use crate::oracle::http;
use rdb_common::sync::Arc;
use serde_json::{json, Value as J};

fn server() -> Arc<Server> {
    let s = Arc::new(crate::oracle::server());
    let _ = s.me.set(Arc::downgrade(&s));
    s
}

fn call(s: &Server, method: &str, path: &str, body: J) -> (u16, J) {
    let body = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    http(s, method, path, body.as_bytes())
}

fn ok(s: &Server, method: &str, path: &str, body: J) -> J {
    let (st, r) = call(s, method, path, body);
    assert!(st < 300, "{method} {path}: {st} {r}");
    r
}

/// Waits for what is done beside the requests.
fn until<T>(mut f: impl FnMut() -> Option<T>) -> T {
    for _ in 0..2000 {
        if let Some(v) = f() {
            return v;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    panic!("it never came")
}

#[test]
fn index_expressions_take_their_options() {
    let s = server();
    ok(&s, "PUT", "/a1", json!({"aliases": {"al": {}}}));
    ok(&s, "PUT", "/a2", J::Null);
    ok(&s, "PUT", "/hid", json!({"settings": {"index.hidden": true}}));
    let names = |path: &str| -> (u16, Vec<String>) {
        let (st, r) = call(&s, "GET", path, J::Null);
        let keys = r.as_object().into_iter().flat_map(|o| o.keys().cloned());
        (st, keys.collect())
    };
    let list = |l: &[&str]| l.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    assert_eq!(names("/nope,.nope_1?ignore_unavailable=true"), (200, vec![]));
    assert_eq!(names("/nope").0, 404);
    assert_eq!(names("/a1,nope?ignore_unavailable=true"), (200, list(&["a1"])));
    assert_eq!(names("/no*"), (200, vec![]));
    assert_eq!(names("/no*?allow_no_indices=false").0, 404);
    assert_eq!(names("/*"), (200, list(&["a1", "a2"])));
    assert_eq!(names("/*?expand_wildcards=all"), (200, list(&["a1", "a2", "hid"])));
    assert_eq!(names("/*?expand_wildcards=hidden").0, 404);
    assert_eq!(
        names("/*?expand_wildcards=open,hidden"),
        (200, list(&["a1", "a2", "hid"]))
    );
    let (st, r) = call(&s, "GET", "/*?expand_wildcards=bad", J::Null);
    assert_eq!(st, 400);
    assert_eq!(r["error"]["reason"], json!("No valid expand wildcard value [bad]"));
    for path in [
        "_mapping",
        "_settings",
        "_alias",
        "_count",
        "_search",
        "_field_caps?fields=k",
        "_stats",
    ] {
        let sign = if path.contains('?') { '&' } else { '?' };
        let (st, r) = call(
            &s,
            "GET",
            &format!("/nope/{path}{sign}ignore_unavailable=true"),
            J::Null,
        );
        assert_eq!(st, 200, "{path}: {r}");
        assert_eq!(call(&s, "GET", &format!("/nope/{path}"), J::Null).0, 404, "{path}");
    }
    let (st, r) = call(&s, "GET", "/nope/_validate/query?ignore_unavailable=true", J::Null);
    assert_eq!((st, &r["valid"]), (200, &json!(true)));
    assert_eq!(call(&s, "GET", "/a1/_mapping/field/none", J::Null).0, 200);
    assert_eq!(call(&s, "GET", "/no*/_mapping/field/k", J::Null), (404, json!({})));
    // a refresh counts the copies there are to be
    ok(&s, "PUT", "/r0", json!({"settings": {"number_of_replicas": 0}}));
    let r = ok(&s, "POST", "/r0/_refresh", J::Null);
    assert_eq!(r["_shards"], json!({"total": 1, "successful": 1, "failed": 0}));
    // (a name that is not there keeps the others from being deleted, unless it may be missing)
    let delete = |path: &str| call(&s, "DELETE", path, J::Null).0;
    assert_eq!((delete("/a1,nope"), names("/a1").0), (404, 200));
    assert_eq!(delete("/a1,nope?ignore_unavailable=true"), 200);
    assert_eq!(
        (names("/a1").0, delete("/nope?ignore_unavailable=true"), delete("/nope")),
        (404, 200, 404)
    );
    // (where there are data streams, what belongs to one is looked at first)
    let t = json!({"index_patterns": ["st*"], "data_stream": {}});
    ok(&s, "PUT", "/_index_template/st", t);
    ok(&s, "PUT", "/_data_stream/st1", J::Null);
    assert_eq!((delete("/nope?ignore_unavailable=true"), delete("/nope")), (200, 404));
}

#[test]
fn a_missing_alias_is_told_beside_what_was_found() {
    let s = server();
    ok(&s, "PUT", "/a1", json!({"aliases": {"al": {}, "bl": {}}}));
    let (st, r) = call(&s, "GET", "/_alias/nope", J::Null);
    assert_eq!((st, r), (404, json!({"error": "alias [nope] missing", "status": 404})));
    let (st, r) = call(&s, "GET", "/_alias/al,b,a", J::Null);
    assert_eq!(st, 404);
    assert_eq!(
        r,
        json!({"error": "aliases [a,b] missing", "status": 404, "a1": {"aliases": {"al": {}}}})
    );
    assert_eq!(
        ok(&s, "GET", "/_alias/*,-al", J::Null),
        json!({"a1": {"aliases": {"bl": {}}}})
    );
    assert_eq!(ok(&s, "GET", "/_alias/x*", J::Null), json!({}));
}

#[test]
fn health_waits_for_an_index_and_says_that_it_did() {
    let s = server();
    let (st, r) = call(&s, "GET", "/_cluster/health/nope?timeout=20ms", J::Null);
    assert_eq!((st, &r["timed_out"], &r["status"]), (408, &json!(true), &json!("red")));
    ok(&s, "PUT", "/r0", json!({"settings": {"number_of_replicas": 0}}));
    let r = ok(
        &s,
        "GET",
        "/_cluster/health/r0?wait_for_status=green&level=indices",
        J::Null,
    );
    assert_eq!(
        (&r["status"], &r["indices"]["r0"]["status"]),
        (&json!("green"), &json!("green"))
    );
    ok(&s, "PUT", "/r1", json!({"settings": {"number_of_replicas": 1}}));
    let (st, r) = call(
        &s,
        "GET",
        "/_cluster/health/r1?wait_for_status=green&timeout=20ms",
        J::Null,
    );
    assert_eq!(
        (st, &r["timed_out"], &r["status"]),
        (408, &json!(true), &json!("yellow"))
    );
}

#[test]
fn replicas_follow_the_nodes() {
    let s = server();
    ok(
        &s,
        "PUT",
        "/e",
        json!({"settings": {"index.auto_expand_replicas": "0-1", "number_of_replicas": 1}}),
    );
    let settings = ok(&s, "GET", "/e/_settings", J::Null);
    let index = &settings["e"]["settings"]["index"];
    assert_eq!(
        (&index["auto_expand_replicas"], &index["number_of_replicas"]),
        (&json!("0-1"), &json!("0"))
    );
    let (st, _) = call(
        &s,
        "PUT",
        "/bad",
        json!({"settings": {"index.auto_expand_replicas": "x"}}),
    );
    assert_eq!(st, 400);
}

#[test]
fn an_update_answers_with_the_document() {
    let s = server();
    ok(&s, "PUT", "/u/_doc/1", json!({"a": 1, "b": {"c": 2, "d": 3}}));
    let r = ok(&s, "POST", "/u/_update/1?_source=true", json!({"doc": {"a": 5}}));
    assert_eq!(
        r["get"],
        json!({"_seq_no": 1, "_primary_term": 1, "found": true, "_source": {"a": 5, "b": {"c": 2, "d": 3}}})
    );
    let r = ok(&s, "POST", "/u/_update/1?_source=b.c", json!({"doc": {"a": 6}}));
    assert_eq!(r["get"]["_source"], json!({"b": {"c": 2}}));
    // (one that changes nothing answers as well)
    let r = ok(&s, "POST", "/u/_update/1", json!({"doc": {"a": 6}, "_source": ["a"]}));
    assert_eq!((&r["result"], &r["get"]["_source"]), (&json!("noop"), &json!({"a": 6})));
    let r = ok(&s, "POST", "/u/_update/1", json!({"doc": {"a": 7}}));
    assert_eq!(r.get("get"), None);
    let lines = "{\"update\":{\"_id\":\"1\"}}\n{\"doc\":{\"a\":8},\"_source\":true}\n";
    let (_, r) = http(&s, "POST", "/u/_bulk", lines.as_bytes());
    assert_eq!(r["items"][0]["update"]["get"]["_source"]["a"], json!(8));
}

#[test]
fn a_search_goes_on_without_its_client() {
    let s = server();
    ok(&s, "PUT", "/a/_doc/1?refresh=true", json!({"k": 1}));
    // (one that is over in time is not kept, unless that is asked)
    let r = ok(&s, "POST", "/a/_async_search?wait_for_completion_timeout=10s", J::Null);
    assert_eq!(
        (r.get("id"), &r["is_running"], &r["is_partial"]),
        (None, &json!(false), &json!(false))
    );
    assert_eq!(r["response"]["hits"]["total"]["value"], json!(1));
    let r = ok(
        &s,
        "POST",
        "/a/_async_search?wait_for_completion_timeout=0ms&keep_on_completion=true",
        json!({"aggs": {"m": {"max": {"field": "k"}}}}),
    );
    let id = r["id"].as_str().unwrap().to_string();
    let got = until(|| {
        let r = ok(&s, "GET", &format!("/_async_search/{id}"), J::Null);
        (r["is_running"] == json!(false)).then_some(r)
    });
    assert_eq!(got["response"]["aggregations"]["m"]["value"], json!(1.0));
    let status = ok(&s, "GET", &format!("/_async_search/status/{id}"), J::Null);
    assert_eq!(status["completion_status"], json!(200));
    assert_eq!(
        ok(&s, "DELETE", &format!("/_async_search/{id}"), J::Null),
        json!({"acknowledged": true})
    );
    let (st, r) = call(&s, "GET", &format!("/_async_search/{id}"), J::Null);
    assert_eq!((st, &r["error"]["type"]), (404, &json!("resource_not_found_exception")));
    assert_eq!(call(&s, "POST", "/nope/_async_search", J::Null).0, 404);
}

#[test]
fn by_query_requests_are_tasks() {
    let s = server();
    for i in 0..3 {
        ok(&s, "PUT", &format!("/a/_doc/{i}?refresh=true"), json!({"k": i}));
    }
    let done = |task: J| {
        let id = task["task"].as_str().unwrap().to_string();
        ok(
            &s,
            "GET",
            &format!("/_tasks/{id}?wait_for_completion=true&timeout=10s"),
            J::Null,
        )
    };
    let r = done(ok(
        &s,
        "POST",
        "/_reindex?wait_for_completion=false&refresh=true",
        json!({"source": {"index": "a"}, "dest": {"index": "b"}}),
    ));
    assert_eq!((&r["completed"], &r["response"]["created"]), (&json!(true), &json!(3)));
    let script = json!({"script": {"source": "ctx._source.k += params.n", "params": {"n": 10}}});
    let r = done(ok(
        &s,
        "POST",
        "/b/_update_by_query?wait_for_completion=false&refresh=true",
        script,
    ));
    assert_eq!(r["response"]["updated"], json!(3));
    let gone = json!({"query": {"range": {"k": {"gte": 11}}}});
    let r = done(ok(
        &s,
        "POST",
        "/b/_delete_by_query?wait_for_completion=false&refresh=true",
        gone,
    ));
    assert_eq!(r["response"]["deleted"], json!(2));
    assert_eq!(ok(&s, "GET", "/b/_count", J::Null)["count"], json!(1));
}

#[test]
fn templates_show_what_they_would_make() {
    let s = server();
    ok(
        &s,
        "PUT",
        "/_component_template/c",
        json!({"template": {"mappings": {"properties": {"k": {"type": "keyword"}}}}}),
    );
    let t = json!({
        "index_patterns": ["t-*"], "composed_of": ["c"], "priority": 5, "data_stream": {"hidden": true},
        "template": {"settings": {"index.number_of_replicas": 0}, "lifecycle": {"data_retention": "7d"}}
    });
    ok(&s, "PUT", "/_index_template/t", t.clone());
    for path in ["/_index_template/_simulate/t", "/_index_template/_simulate_index/t-1"] {
        let r = ok(&s, "POST", path, J::Null);
        assert_eq!(
            r["template"]["mappings"]["properties"]["k"]["type"],
            json!("keyword"),
            "{path}: {r}"
        );
        assert_eq!(
            r["template"]["settings"]["index"]["number_of_replicas"],
            json!("0"),
            "{path}: {r}"
        );
    }
    assert_eq!(
        ok(&s, "POST", "/_index_template/_simulate_index/none", J::Null),
        json!({})
    );
    ok(&s, "PUT", "/_data_stream/t-1", J::Null);
    let r = ok(&s, "GET", "/_data_stream/t-1", J::Null);
    let d = &r["data_streams"][0];
    assert_eq!((&d["hidden"], &d["template"]), (&json!(true), &json!("t")));
    assert_eq!(d["lifecycle"]["data_retention"], json!("7d"));
    // (a hidden stream is found by its name and where hidden ones are asked for)
    assert_eq!(ok(&s, "GET", "/_data_stream/t-*", J::Null)["data_streams"], json!([]));
    let all = ok(&s, "GET", "/_data_stream/t-*?expand_wildcards=all", J::Null);
    assert_eq!(all["data_streams"].as_array().map(Vec::len), Some(1));
    ok(
        &s,
        "PUT",
        "/_data_stream/t-1/_lifecycle",
        json!({"data_retention": "3d"}),
    );
    let r = ok(&s, "GET", "/_data_stream/t-1/_lifecycle", J::Null);
    assert_eq!(r["data_streams"][0]["lifecycle"]["data_retention"], json!("3d"));
    let backing = d["indices"][0]["index_name"].as_str().unwrap();
    let r = ok(&s, "GET", &format!("/{backing}/_lifecycle/explain"), J::Null);
    assert_eq!(r["indices"][backing]["managed_by_lifecycle"], json!(true));
}

#[test]
fn a_total_may_be_a_number() {
    let s = server();
    ok(&s, "PUT", "/a/_doc/1?refresh=true", json!({"k": 1}));
    let r = ok(&s, "GET", "/a/_search?rest_total_hits_as_int=true", J::Null);
    assert_eq!(r["hits"]["total"], json!(1));
    let r = ok(
        &s,
        "GET",
        "/nope/_search?ignore_unavailable=true&rest_total_hits_as_int=true",
        J::Null,
    );
    assert_eq!((&r["hits"]["total"], &r["hits"]["max_score"]), (&json!(0), &json!(0.0)));
    let r = ok(
        &s,
        "GET",
        "/a/_search?rest_total_hits_as_int=true&track_total_hits=false",
        J::Null,
    );
    assert_eq!(r["hits"]["total"], json!(-1));
    assert_eq!(
        call(
            &s,
            "GET",
            "/a/_search?rest_total_hits_as_int=true&track_total_hits=5",
            J::Null
        )
        .0,
        400
    );
}

#[test]
fn features_that_are_not_there_are_told_to_be_absent() {
    let s = server();
    assert_eq!(ok(&s, "GET", "/_enrich/policy", J::Null), json!({"policies": []}));
    assert_eq!(ok(&s, "GET", "/_remote/info", J::Null), json!({}));
    assert_eq!(
        ok(&s, "GET", "/_transform?size=1000", J::Null),
        json!({"count": 0, "transforms": []})
    );
    assert_eq!(call(&s, "GET", "/_transform/x", J::Null).0, 404);
    assert_eq!(
        ok(&s, "GET", "/_all/_ccr/info", J::Null),
        json!({"follower_indices": []})
    );
    assert_eq!(call(&s, "GET", "/nope/_ccr/info", J::Null).0, 404);
    let r = ok(
        &s,
        "POST",
        "/_monitoring/bulk?system_id=kibana&system_api_version=7&interval=10s",
        J::Null,
    );
    assert_eq!(r, json!({"took": 0, "ignored": true, "errors": false}));
    let x = ok(&s, "GET", "/_xpack", J::Null);
    assert_eq!(x["features"]["ml"], json!({"available": false, "enabled": false}));
    assert_eq!(x["features"]["ilm"], json!({"available": true, "enabled": true}));
}

fn with_docs() -> Arc<Server> {
    let s = server();
    let props = json!({
        "at": {"type": "date"}, "kind": {"type": "keyword"}, "n": {"type": "long"}, "on": {"type": "boolean"},
        "o": {"type": "object", "enabled": false}
    });
    ok(
        &s,
        "PUT",
        "/d",
        json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": props}}),
    );
    let docs = [
        json!({"at": "2026-01-02T03:04:05Z", "kind": "a", "n": 3, "on": true, "o": {"tags": ["x", "y"], "when": "2026-01-01T00:00:00Z"}}),
        json!({"at": "2026-01-02T23:00:00Z", "kind": "b", "n": 1, "o": {"tags": []}}),
        json!({"kind": "c"}),
    ];
    for (i, d) in docs.into_iter().enumerate() {
        ok(&s, "PUT", &format!("/d/_doc/{i}?refresh=true"), d);
    }
    s
}

#[test]
fn runtime_fields_see_the_values_of_their_types() {
    let s = with_docs();
    let body = json!({
        "runtime_mappings": {
            "hour": {"type": "long", "script": "if (doc['at'].size() > 0) emit(doc['at'].value.getHour());"},
            "tags": {"type": "long", "script": "def o = params._source['o']; if (o != null) { emit((long) o.tags.size()); }"},
            "when": {"type": "date", "script": "def o = params._source.o; if (o != null && o.when != null) emit(Instant.parse(o.when).toEpochMilli())"},
            "off": {"type": "boolean", "script": "emit(doc['on'].size() == 0)"}
        },
        "sort": [{"hour": "desc"}], "_source": ["kind"], "fields": ["hour", "when", "off"],
        "aggs": {
            "hours": {"sum": {"field": "hour"}}, "tags": {"stats": {"field": "tags"}},
            "off": {"terms": {"field": "off"}},
            "days": {"date_histogram": {"field": "when", "calendar_interval": "day"}}
        }
    });
    let r = ok(&s, "POST", "/d/_search", body);
    let hits = r["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits[0]["_source"], json!({"kind": "b"}));
    assert_eq!(hits[0]["fields"], json!({"hour": [23], "off": [true]}));
    assert_eq!(
        hits[1]["fields"],
        json!({"hour": [3], "when": ["2026-01-01T00:00:00.000Z"], "off": [false]})
    );
    assert_eq!(hits[2]["fields"], json!({"off": [true]}));
    let a = &r["aggregations"];
    assert_eq!(
        (&a["hours"]["value"], &a["tags"]["count"], &a["tags"]["max"]),
        (&json!(26.0), &json!(2), &json!(2.0))
    );
    assert_eq!(
        a["off"]["buckets"][0],
        json!({"key": 1, "key_as_string": "true", "doc_count": 2})
    );
    assert_eq!(
        a["days"]["buckets"][0]["key_as_string"],
        json!("2026-01-01T00:00:00.000Z")
    );
    let q = |q: J, script: &str, typ: &str| {
        let b = json!({"query": q, "runtime_mappings": {"r": {"type": typ, "script": script}}});
        ok(&s, "POST", "/d/_search", b)["hits"]["total"]["value"].clone()
    };
    let when = "def o = params._source.o; if (o != null && o.when != null) emit(Instant.parse(o.when).toEpochMilli())";
    assert_eq!(
        q(
            json!({"range": {"r": {"lt": "now", "gte": "2026-01-01"}}}),
            when,
            "date"
        ),
        json!(1)
    );
    assert_eq!(
        q(json!({"range": {"r": {"gt": "2026-01-01||/d"}}}), when, "date"),
        json!(0)
    );
    // (a word of the query that is the name of a runtime field is not a use of the field)
    assert_eq!(q(json!({"term": {"kind": "r"}}), "emit(1)", "long"), json!(0));
}

#[test]
fn a_script_of_a_runtime_field_runs_on_what_was_found() {
    let s = with_docs();
    // the document `c` has no `at`: its script fails, and only where the search finds it
    let body = |q: J| {
        json!({"size": 0, "query": q, "aggs": {"m": {"max": {"field": "y"}}},
            "runtime_mappings": {"y": {"type": "long", "script": "emit(doc['at'].value.year)"}}})
    };
    let r = ok(&s, "POST", "/d/_search", body(json!({"exists": {"field": "at"}})));
    assert_eq!(r["aggregations"]["m"]["value"], json!(2026.0));
    assert_eq!(call(&s, "POST", "/d/_search", body(json!({"match_all": {}}))).0, 400);
    // one that reads itself, through another
    let round = json!({"runtime_mappings": {
        "p": {"type": "long", "script": "emit(doc['q'].value)"}, "q": {"type": "long", "script": "emit(doc['p'].value)"}},
        "aggs": {"m": {"max": {"field": "p"}}, "n": {"max": {"field": "q"}}}});
    let (st, r) = call(&s, "POST", "/d/_search", round);
    assert_eq!(st, 400);
    assert!(r.to_string().contains("Cyclic dependency detected"), "{r}");
}

#[test]
fn sorts_and_script_fields_take_whole_scripts() {
    let s = with_docs();
    let script = json!({
        "source": "String k = doc['kind'].value; if (params.first.containsKey(k)) { return params.first[k]; } else { return 50; }",
        "params": {"first": {"c": 1, "a": 2}}
    });
    let r = ok(
        &s,
        "POST",
        "/d/_search",
        json!({
            "sort": [{"_script": {"type": "number", "order": "asc", "script": script}}],
            "script_fields": {
                "l": {"script": "if (doc['n'].size() == 0) { return []; } return [doc['n'].value, 'x'];"},
                "e": {"script": "doc['kind'].value + '!'"}
            }
        }),
    );
    let hits = r["hits"]["hits"].as_array().unwrap();
    let order: Vec<_> = hits.iter().map(|h| (h["_id"].clone(), h["sort"][0].clone())).collect();
    assert_eq!(
        order,
        [
            (json!("2"), json!(1.0)),
            (json!("0"), json!(2.0)),
            (json!("1"), json!(50.0))
        ]
    );
    assert_eq!(hits[1]["fields"], json!({"l": [3, "x"], "e": ["a!"]}));
    // an error in it is one of the search
    let bad = json!({"sort": [{"_script": {"type": "number", "script": "def x = doc['n'].value; return x;"}}]});
    assert_eq!(call(&s, "POST", "/d/_search", bad).0, 400);
}

#[test]
fn scripts_know_the_clock_and_patterns() {
    let s = with_docs();
    let one = |script: &str| {
        let b = json!({"query": {"term": {"kind": "a"}}, "script_fields": {"v": {"script": {"source": script}}}});
        let (st, r) = call(&s, "POST", "/d/_search", b);
        match st {
            200 => r["hits"]["hits"][0]["fields"]["v"][0].clone(),
            _ => json!(format!("{} {}", st, r["error"]["root_cause"][0]["reason"])),
        }
    };
    assert_eq!(
        one("def d = new Date(); return System.currentTimeMillis() - d.getTime() < 60000;"),
        json!(true)
    );
    assert_eq!(one("def k = '.gen-ai'; return k =~ /.gen-ai/;"), json!(true));
    assert_eq!(
        one("def k = 'x12y'; return [k =~ /\\d+/, k ==~ /\\d+/, k ==~ /X\\w+/i, 6 / 3];"),
        json!(true)
    );
    assert_eq!(
        one("def k = '123'; return k.chars().allMatch(Character::isDigit);"),
        json!(true)
    );
    assert_eq!(
        one("def k = '12a'; return k.chars().allMatch(Character::isDigit);"),
        json!(false)
    );
    assert_eq!(
        one("def l = new ArrayList(['a', 'b']); l.removeAll(Collections.singleton('a')); return l.size();"),
        json!(1)
    );
    assert!(one("def k = 'a'; return k =~ /(/;")
        .as_str()
        .is_some_and(|e| e.starts_with("400")));
}

#[test]
fn a_bucket_path_may_end_after_a_point() {
    let s = with_docs();
    let aggs = json!({"ids": {"terms": {"field": "kind"}}, "most": {"max_bucket": {"buckets_path": "ids._count"}}});
    let r = ok(&s, "POST", "/d/_search", json!({"size": 0, "aggs": aggs}));
    assert_eq!(
        r["aggregations"]["most"],
        json!({"value": 1.0, "keys": ["a", "b", "c"]})
    );
}

#[test]
fn a_range_over_dates_takes_dates() {
    let s = with_docs();
    let buckets = |field: &str, ranges: J| {
        let q = json!({"size": 0, "aggs": {"r": {"range": {"field": field, "ranges": ranges}}}});
        call(&s, "POST", "/d/_search", q)
    };
    let (st, r) = buckets(
        "at",
        json!([{"from": "2000-01-01", "to": "now+100y/d"}, {"from": "now+100y"}]),
    );
    assert_eq!(st, 200, "{r}");
    let b = &r["aggregations"]["r"]["buckets"];
    assert_eq!((&b[0]["doc_count"], &b[1]["doc_count"]), (&json!(2), &json!(0)), "{r}");
    assert_eq!(b[0]["from_as_string"], "2000-01-01T00:00:00.000Z");
    let of_year = json!({"field": "at", "format": "yyyy", "ranges": [{"from": "2026", "to": "2027"}]});
    let r = ok(
        &s,
        "POST",
        "/d/_search",
        json!({"size": 0, "aggs": {"r": {"range": of_year}}}),
    );
    let b = &r["aggregations"]["r"]["buckets"][0];
    assert_eq!((&b["key"], &b["doc_count"]), (&json!("2026-2027"), &json!(2)), "{r}");
    for field in ["n", "nothing"] {
        let (st, r) = buckets(field, json!([{"from": "now"}]));
        assert_eq!(st, 400, "{r}");
        assert_eq!(r["error"]["root_cause"][0]["type"], "number_format_exception", "{r}");
        assert_eq!(r["error"]["root_cause"][0]["reason"], "For input string: \"now\"");
    }
    assert_eq!(buckets("at", json!([{"from": "x"}])).0, 400);
}

#[test]
fn a_stream_rolls_over_with_its_next_write() {
    let s = server();
    ok(
        &s,
        "PUT",
        "/_index_template/lz",
        json!({"index_patterns": ["lz1*"], "data_stream": {}}),
    );
    ok(&s, "PUT", "/_data_stream/lz1", J::Null);
    let now = || {
        let r = ok(&s, "GET", "/_data_stream/lz1", J::Null);
        let d = &r["data_streams"][0];
        (d["generation"].as_u64().unwrap(), d["rollover_on_write"] == true)
    };
    let r = ok(&s, "POST", "/lz1/_rollover?lazy=true&dry_run=true", J::Null);
    assert_eq!((&r["acknowledged"], now()), (&json!(false), (1, false)), "{r}");
    for _ in 0..2 {
        let r = ok(&s, "POST", "/lz1/_rollover?lazy=true", J::Null);
        assert_eq!(
            (&r["acknowledged"], &r["shards_acknowledged"]),
            (&json!(true), &json!(false))
        );
        assert_eq!((&r["rolled_over"], &r["lazy"]), (&json!(false), &json!(true)));
        assert!(r["new_index"].as_str().unwrap().ends_with("-000002"), "{r}");
        assert_eq!(now(), (1, true));
    }
    let doc = json!({"@timestamp": "2026-12-25T00:00:00Z"});
    let r = ok(&s, "POST", "/lz1/_doc", doc.clone());
    assert!(r["_index"].as_str().unwrap().ends_with("-000002"), "{r}");
    assert_eq!(now(), (2, false));
    ok(&s, "POST", "/lz1/_rollover?lazy", J::Null);
    ok(&s, "POST", "/lz1/_rollover", J::Null);
    ok(&s, "POST", "/lz1/_doc", doc);
    assert_eq!(now(), (3, false));
    let (st, r) = call(
        &s,
        "POST",
        "/lz1/_rollover?lazy=true",
        json!({"conditions": {"max_docs": 1}}),
    );
    assert_eq!(st, 400, "{r}");
    ok(&s, "PUT", "/i-000001", json!({"aliases": {"ia": {}}}));
    let (st, r) = call(&s, "POST", "/ia/_rollover?lazy=true", J::Null);
    assert_eq!(
        (st, r["error"]["reason"].as_str().unwrap()),
        (
            400,
            "Lazy rollover can be applied only on a data stream. Please remove the query parameter 'lazy'."
        )
    );
}

#[test]
fn small_answers_as_elasticsearch_gives_them() {
    let s = server();
    // templates with what was not said of them
    let t = json!({"index_patterns": ["tt*"], "data_stream": {}, "template": {"settings": {"hidden": true}}});
    ok(&s, "PUT", "/_index_template/tt", t);
    let r = ok(&s, "GET", "/_index_template/tt", J::Null);
    let t = &r["index_templates"][0]["index_template"];
    assert_eq!(t["template"]["settings"], json!({"index": {"hidden": "true"}}));
    assert_eq!(
        t["data_stream"],
        json!({"hidden": false, "allow_custom_routing": false})
    );
    assert_eq!(t["composed_of"], json!([]));
    // statistics of nothing
    let r = ok(&s, "GET", "/none*/_stats", J::Null);
    assert_eq!(r["_all"], json!({"primaries": {}, "total": {}}));
    // empty lists of types and filters choose nothing out
    ok(
        &s,
        "PUT",
        "/fc",
        json!({"mappings": {"properties": {"k": {"type": "keyword"}}}}),
    );
    let r = ok(&s, "GET", "/fc/_field_caps?fields=*&types=&filters=", J::Null);
    assert!(r["fields"]["k"]["keyword"].is_object(), "{r}");
    let (st, r) = call(&s, "GET", "/fc/_nope", J::Null);
    assert_eq!(
        (st, r),
        (
            400,
            json!({"error": "no handler found for uri [/fc/_nope] and method [GET]"})
        )
    );
}

#[test]
fn a_query_language_request_of_a_client() {
    let s = with_docs();
    let envelope = json!({"query": "FROM d | KEEP at, n, on | SORT n | LIMIT 1",
        "time_zone": "Asia/Bishkek", "locale": "en", "include_execution_metadata": true,
        "settings": {"column_metadata": true}});
    let r = ok(&s, "POST", "/_query?drop_null_columns=true", envelope);
    let columns = r["columns"].as_array().unwrap();
    assert_eq!(r["all_columns"].as_array().unwrap().len(), 3, "{r}");
    assert_eq!(columns.len(), 2, "{r}");
    assert_eq!(r["values"][0].as_array().unwrap().len(), 2);
    assert!(r["values"][0][0].as_str().unwrap().ends_with("+06:00"), "{r}");
    assert_eq!(r["_clusters"]["details"]["(local)"]["indices"], "d", "{r}");
    // a field of a type that is not read, but has no values
    let r = json!({"mappings": {"properties": {"r": {"type": "date_range"}, "n": {"type": "long"}}}});
    ok(&s, "PUT", "/rg", r);
    ok(&s, "PUT", "/rg/_doc/1?refresh=true", json!({"n": 1}));
    let q = json!({"query": "FROM rg | LIMIT 5"});
    let r = ok(&s, "POST", "/_query?drop_null_columns=true", q.clone());
    assert_eq!(r["all_columns"][1], json!({"name": "r", "type": "date_range"}), "{r}");
    assert_eq!((&r["columns"][0]["name"], &r["values"]), (&json!("n"), &json!([[1]])));
    ok(
        &s,
        "PUT",
        "/rg/_doc/2?refresh=true",
        json!({"r": {"gte": "2026-01-01"}}),
    );
    assert_eq!(call(&s, "POST", "/_query", q).0, 400);
    let q = json!({"query": "FROM d | WHERE at < \"2026-01-01\"", "time_zone": "Asia/Bishkek"});
    assert_eq!(call(&s, "POST", "/_query", q).0, 200);
    let q = json!({"query": "FROM d | WHERE at < \"2026-01-01\"", "time_zone": "UTC"});
    assert_eq!(call(&s, "POST", "/_query", q).0, 200);
    for wrong in [json!({"time_zone": "Nope/X"}), json!({"settings": {"nope": 1}})] {
        let mut q = json!({"query": "FROM d"});
        q.as_object_mut().unwrap().extend(wrong.as_object().unwrap().clone());
        assert_eq!(call(&s, "POST", "/_query", q).0, 400);
    }
}

#[test]
fn field_capabilities_without_empty_fields() {
    let s = server();
    let props = json!({
        "k": {"type": "keyword"}, "t": {"type": "text", "fields": {"kw": {"type": "keyword"}}},
        "o": {"properties": {"x": {"type": "long"}, "y": {"type": "long"}}},
        "ne": {"type": "nested", "properties": {"z": {"type": "long"}}},
        "em": {"type": "object"}, "al": {"type": "alias", "path": "k"}, "al2": {"type": "alias", "path": "o.y"},
        "c": {"type": "constant_keyword", "value": "v"}, "g": {"type": "geo_point"}
    });
    for i in ["ie1", "ie2"] {
        ok(&s, "PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
    }
    let d = json!({"k": "a", "t": "some", "o": {"x": 1}, "ne": [{"z": 1}], "g": [1, 2]});
    ok(&s, "PUT", "/ie1/_doc/1?refresh=true", d);
    ok(&s, "PUT", "/ie2/_doc/1?refresh=true", json!({"o": {"y": 2}}));
    let caps = |path: &str| {
        let r = ok(&s, "GET", &format!("{path}&include_empty_fields=false"), J::Null);
        r["fields"].clone()
    };
    let names = |f: &J| f.as_object().unwrap().keys().cloned().collect::<Vec<_>>().join(" ");
    assert_eq!(
        names(&caps("/ie1/_field_caps?fields=*&filters=-metadata")),
        "al c g k ne ne.z o o.x t t.kw"
    );
    assert_eq!(
        names(&caps("/ie1/_field_caps?fields=*&filters=+metadata")),
        "_id _index _index_mode _nested_path _seq_no _source _tier _version"
    );
    assert_eq!(names(&caps("/ie2/_field_caps?fields=k,o,o.x,ne,em")), "");
    let f = caps("/ie1,ie2/_field_caps?fields=k,o.*&include_unmapped=true");
    assert_eq!(names(&f), "k o o.x o.y");
    assert_eq!(f["k"]["unmapped"]["indices"], json!(["ie2"]), "{f}");
    assert_eq!(f["o.y"]["long"]["indices"], json!(["ie2"]), "{f}");
}

/// Events are found in the order of a timestamp that is a number, but a sequence needs a date (Elasticsearch 9.5.7 fails
/// there, too).
#[test]
fn events_by_a_timestamp_that_is_a_number() {
    let s = crate::oracle::server();
    for i in 1..=3 {
        let doc = json!({"@timestamp": 4 - i, "s": i}).to_string();
        let r = s.handle(&crate::oracle::request("PUT", &format!("/e/_doc/{i}"), &doc));
        assert_eq!(r.status, 201);
    }
    s.handle(&crate::oracle::request("POST", "/e/_refresh", ""));
    let ask = |q: &str| {
        let r = s.handle(&crate::oracle::request(
            "POST",
            "/e/_eql/search",
            &json!({"query": q}).to_string(),
        ));
        (r.status, crate::jsonin::from_slice::<J>(&r.body).unwrap())
    };
    let (status, r) = ask("any where true");
    let ids: Vec<&str> = (r["hits"]["events"].as_array().unwrap().iter())
        .filter_map(|e| e["_id"].as_str())
        .collect();
    assert_eq!((status, ids), (200, vec!["3", "2", "1"]));
    let (status, r) = ask("sequence [any where s == 3] [any where s == 1]");
    let why = r["error"]["reason"].as_str().unwrap_or("");
    assert!(
        status == 400 && why.contains("a timestamp that is a date"),
        "{status} {r}"
    );
}

#[test]
fn a_sort_has_its_format() {
    let s = with_docs();
    let run = |body: J| call(&s, "POST", "/d/_search", body);
    let keys = |r: &J| -> Vec<J> {
        let hits = r["hits"]["hits"].as_array().unwrap();
        hits.iter().map(|h| h["sort"][0].clone()).collect()
    };
    let by = |format: &str| json!([{"at": {"format": format}}]);
    let (_, r) = run(json!({"sort": by("strict_date_optional_time")}));
    assert_eq!(
        keys(&r),
        [
            json!("2026-01-02T03:04:05.000Z"),
            json!("2026-01-02T23:00:00.000Z"),
            J::Null
        ]
    );
    // the texts are read back
    let (_, r) = run(json!({"sort": by("strict_date_optional_time"), "search_after": ["2026-01-02T03:04:05.000Z"]}));
    assert_eq!(keys(&r), [json!("2026-01-02T23:00:00.000Z"), J::Null]);
    let (_, r) = run(json!({"sort": by("yyyy-MM"), "search_after": ["2026-02"]}));
    assert_eq!(keys(&r), [J::Null]);
    let (st, r) = run(json!({"sort": by("yyyy-MM"), "search_after": ["2026-01-02"]}));
    assert_eq!(st, 400, "{r}");
    let (_, r) = run(json!({"sort": ["at"], "search_after": [null]}));
    assert_eq!(
        r["error"]["root_cause"][0]["reason"],
        json!("[search_after] value at position 0 cannot be null for sort field [at] of type [LONG].")
    );
    let top = json!({"t": {"top_hits": {"size": 1, "sort": by("yyyy")}}});
    let (_, r) = run(json!({"size": 0, "aggs": top}));
    // (not in `top_hits`, as in Elasticsearch)
    let sort = &r["aggregations"]["t"]["hits"]["hits"][0]["sort"];
    assert_eq!(sort, &json!([1767323045000i64]), "{r}");
    for (field, why) in [
        ("n", "require a date_time formatter; got [decimal]"),
        ("kind", "Field [kind] of type [keyword] does not support custom formats"),
    ] {
        let (st, r) = run(json!({"sort": [{field: {"format": "yyyy"}}]}));
        assert_eq!(
            (st, r["error"]["root_cause"][0]["reason"].as_str().unwrap()),
            (400, why)
        );
    }
    // no aggregations asked, none told
    let (_, r) = run(json!({"size": 0, "aggs": {}}));
    assert!(r.get("aggregations").is_none(), "{r}");
}

#[test]
fn a_grid_leaves_out_cells_its_box_only_touches() {
    let s = server();
    ok(
        &s,
        "PUT",
        "/g",
        json!({"mappings": {"properties": {"p": {"type": "geo_point"}}}}),
    );
    for (i, p) in [[45.0, 10.0], [44.0, 10.0], [44.0, 0.0], [10.0, 10.0]]
        .into_iter()
        .enumerate()
    {
        ok(&s, "PUT", &format!("/g/_doc/{i}?refresh=true"), json!({ "p": p }));
    }
    let keys = |kind: &str, precision: u32| {
        let bounds = json!({"top_left": [0, 45], "bottom_right": [45, 0]});
        let g = json!({kind: {"field": "p", "precision": precision, "bounds": bounds}});
        let r = ok(&s, "POST", "/g/_search", json!({"size": 0, "aggs": {"g": g}}));
        let b = r["aggregations"]["g"]["buckets"].as_array().unwrap();
        let mut k: Vec<String> = b.iter().map(|b| b["key"].as_str().unwrap().to_string()).collect();
        k.sort();
        k
    };
    assert_eq!(keys("geotile_grid", 5), ["5/16/15", "5/19/15"]);
    assert_eq!(keys("geohash_grid", 1), ["s"]);
}

#[test]
fn what_is_there_but_is_not_that() {
    let s = with_docs();
    ok(&s, "PUT", "/d/_alias/al", J::Null);
    // an index is no data stream, and none is missing
    assert_eq!(ok(&s, "GET", "/_data_stream/d", J::Null), json!({"data_streams": []}));
    // (an alias is refused)
    assert_eq!(call(&s, "GET", "/_data_stream/d,al", J::Null).0, 400);
    assert_eq!(call(&s, "GET", "/_data_stream/nope", J::Null).0, 404);
    for (path, status) in [
        ("/d/_alias/al", 200),
        ("/d/_alias", 200),
        ("/d/_alias/nope", 404),
        ("/nope/_alias/al", 404),
    ] {
        assert_eq!(call(&s, "HEAD", path, J::Null).0, status, "{path}");
    }
}
