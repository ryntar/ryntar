//! The API around documents and indices: what differed from Elasticsearch 9.5.7 in small ways (each answer here is
//! compared with its own).
use crate::medium_tests::{call, good, refused};
use serde_json::{json, Value as J};

#[test]
fn settings_of_the_cluster_are_checked_whole() {
    let s = crate::oracle::server();
    let put = "PUT /_cluster/settings";
    for (body, why) in [
        (
            r#"{"persistent":{"search.max_buckets":3000000000}}"#,
            "must be <= 2147483647",
        ),
        (
            r#"{"persistent":{"indices.lifecycle.poll_interval":"0ms"}}"#,
            "must be >= [1s]",
        ),
        (
            r#"{"persistent":{"data_streams.lifecycle.poll_interval":"5nanos"}}"#,
            "must be >= [1s]",
        ),
        (r#"{}"#, "no settings to update"),
        (r#"{"persistent":{}}"#, "no settings to update"),
        (r#"{"persistent":{"search.max_buckets":{}}}"#, "no settings to update"),
        (r#"{"persistent":5}"#, "persistent"),
        (
            r#"{"persistent":{"cluster.routing.allocation.foo":"a"}}"#,
            "not recognized",
        ),
        (
            r#"{"persistent":{"cluster.routing.allocation.enable":"bar"}}"#,
            "Allocation.BAR",
        ),
    ] {
        refused(&s, put, body, 400, why);
    }
    // (the second section is wrong: nothing of the first is kept)
    let two = r#"{"persistent":{"search.max_buckets":5},"transient":{"search.max_buckets":-5}}"#;
    refused(&s, put, two, 400, "must be >= 0");
    assert_eq!(
        good(&s, "GET /_cluster/settings", ""),
        json!({"persistent": {}, "transient": {}})
    );
    good(
        &s,
        put,
        r#"{"persistent":{"search.max_buckets":5},"transient":{"cluster.routing.allocation.enable":"none"}}"#,
    );
    let kept = good(&s, "GET /_cluster/settings?flat_settings=true", "");
    assert_eq!(kept["persistent"]["search.max_buckets"], "5");
    assert_eq!(kept["transient"]["cluster.routing.allocation.enable"], "none");
}

#[test]
fn tables_and_numbers_of_the_cluster_are_counted() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"number_of_shards":2}}"#);
    good(&s, "PUT /b", r#"{"settings":{"number_of_shards":1}}"#);
    good(&s, "PUT /_ingest/pipeline/p", r#"{"processors":[]}"#);
    let all = good(&s, "GET /_cluster/stats", "");
    let primaries = &all["indices"]["shards"]["index"]["primaries"];
    assert_eq!(*primaries, json!({"min": 1, "max": 2, "avg": 1.5}));
    assert_eq!(all["nodes"]["ingest"]["number_of_pipelines"], 1);

    let pools = |of: &str| good(&s, &format!("GET /_cat/thread_pool{of}?format=json&h=name"), "");
    assert_eq!(pools("/write"), json!([{"name": "write"}]));
    assert_eq!(pools("/w*,search"), json!([{"name": "search"}, {"name": "write"}]));
    assert_eq!(pools("/nope"), json!([]));

    let part = r#"{"template":{},"_meta":{"x":1,"y":2}}"#;
    good(&s, "PUT /_component_template/c1", part);
    good(
        &s,
        "PUT /_index_template/t1",
        r#"{"index_patterns":["zz*"],"composed_of":["c1"]}"#,
    );
    let rows = good(&s, "GET /_cat/component_templates?format=json", "");
    assert_eq!(
        (&rows[0]["metadata_count"], &rows[0]["included_in"]),
        (&json!("2"), &json!("[t1]"))
    );
}

#[test]
fn a_parameter_that_cannot_be_read_fails_the_request() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"number_of_shards":1}}"#);
    good(&s, "PUT /a/_doc/1", "{}");
    for (line, body, why) in [
        ("PUT /a/_doc/2?refresh=zz", "{}", "Unknown value for refresh: [zz]."),
        (
            "POST /_bulk?refresh=zz",
            "{\"index\":{\"_index\":\"a\"}}\n{}\n",
            "Unknown value for refresh: [zz].",
        ),
        (
            "POST /a/_delete_by_query?refresh=wait_for",
            r#"{"query":{"match_all":{}}}"#,
            "only [true] or [false]",
        ),
        ("GET /a/_doc/1?realtime=zz", "", "only [true] or [false]"),
        ("GET /a/_search?explain=zz", "", "only [true] or [false]"),
        ("GET /_cat/indices?v=zz", "", "only [true] or [false]"),
        ("GET /_cluster/health?timeout=5sec", "", "unit is missing"),
        ("PUT /b?master_timeout=5", "", "unit is missing"),
        (
            "PUT /a/_doc/2?wait_for_active_shards=zzz",
            "{}",
            "cannot parse ActiveShardCount[zzz]",
        ),
        (
            "PUT /a/_doc/2?wait_for_active_shards=-1",
            "{}",
            "shard count cannot be a negative value",
        ),
    ] {
        refused(&s, line, body, 400, why);
    }
    // (nothing of them was done)
    assert_eq!(good(&s, "POST /a/_refresh", "")["_shards"]["failed"], 0);
    assert_eq!(good(&s, "GET /a/_count", "")["count"], 1);
    assert_eq!(call(&s, "HEAD /b", "").0, 404);
    for line in [
        "PUT /a/_doc/1?refresh&version=7&version_type=external",
        "GET /_cluster/health?timeout=1S",
    ] {
        let _: J = good(&s, line, if line.starts_with("PUT") { "{}" } else { "" });
    }
}

#[test]
fn a_method_that_a_path_does_not_have_is_told_what_it_has() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", "");
    for (line, allow) in [
        ("DELETE /_search", "GET, POST"),
        ("PUT /a/_count", "GET, POST"),
        ("HEAD /_cluster/health", "GET"),
        ("GET /a/_open", "POST"),
    ] {
        let (method, path) = line.split_once(' ').unwrap();
        let r = s.handle(&crate::http::Request {
            method: method.into(),
            path: path.into(),
            query: vec![],
            headers: vec![],
            body: vec![],
        });
        assert_eq!(r.status, 405, "{line}");
        let told = r.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("allow"));
        let mut told: Vec<&str> = told.unwrap().1.split(',').map(str::trim).collect();
        told.sort_unstable();
        assert_eq!(told.join(", "), allow, "{line}");
    }
}

#[test]
fn the_lines_of_a_bulk_are_checked_as_they_are_numbered() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"number_of_shards":1}}"#);
    for (body, what) in [
        ("\n{\"nope\":{}}\n{}\n", "line [2]"),
        ("{\"index\":{\"_index\":\"a\",\"_routing\":\"1\"}}\n{}\n", "_routing"),
        ("{\"index\":{\"_index\":\"a\",\"x\":1}}\n{}\n", "[x]"),
        ("{\"index\":[]}\n{}\n", "START_OBJECT"),
    ] {
        refused(&s, "POST /_bulk", body, 400, what);
    }
    assert_eq!(good(&s, "GET /a/_count", "")["count"], 0);
    // (operations of one document go in their order, whatever stands between them)
    let body = concat!(
        "{\"index\":{\"_id\":\"1\"}}\n{\"v\":1}\n",
        "{\"update\":{\"_id\":\"1\"}}\n{\"doc\":{\"w\":2}}\n",
        "{\"delete\":{\"_id\":\"1\"}}\n",
        "{\"create\":{\"_id\":\"1\"}}\n{\"v\":3}\n",
        "{\"index\":{\"_id\":\"2\"}}\n{\"v\":4}\n",
    );
    let r = good(&s, "POST /a/_bulk", body);
    let each = r["items"].as_array().unwrap().iter();
    let each: Vec<J> = each
        .map(|i| i.as_object().unwrap().values().next().unwrap()["status"].clone())
        .collect();
    assert_eq!(each, [201, 200, 200, 201, 201], "{r}");
    assert_eq!(good(&s, "GET /a/_source/1", ""), json!({"v": 3}));
    let cas = "{\"create\":{\"_index\":\"a\",\"_id\":\"9\",\"if_seq_no\":1,\"if_primary_term\":1}}\n{}\n";
    refused(
        &s,
        "POST /_bulk",
        cas,
        400,
        "create operations do not support compare and set",
    );
}

#[test]
fn a_write_waits_for_the_copies_it_asks_for() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /a",
        r#"{"settings":{"number_of_shards":1,"number_of_replicas":1}}"#,
    );
    for line in [
        "PUT /a/_doc/1?wait_for_active_shards=2&timeout=10ms",
        "POST /a/_update/1?wait_for_active_shards=all&timeout=10ms",
        "DELETE /a/_doc/1?wait_for_active_shards=2&timeout=10ms",
    ] {
        let body = if line.contains("_update") {
            r#"{"doc":{},"doc_as_upsert":true}"#
        } else {
            "{}"
        };
        refused(&s, line, body, 503, "Not enough active copies to meet shard count of [");
    }
    refused(
        &s,
        "PUT /a/_doc/1?wait_for_active_shards=x",
        "{}",
        400,
        "cannot parse ActiveShardCount[x]",
    );
    good(&s, "PUT /a/_doc/1?wait_for_active_shards=1", "{}");
    refused(&s, "PUT /b?wait_for_active_shards=7", "", 400, "wait_for_active_shards");
    let made = good(
        &s,
        "PUT /c?wait_for_active_shards=2&timeout=10ms",
        r#"{"settings":{"number_of_replicas":1}}"#,
    );
    assert_eq!(made["shards_acknowledged"], false);
}

#[test]
fn updates_that_make_a_document_go_through_the_pipelines() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /_ingest/pipeline/p",
        r#"{"processors":[{"set":{"field":"by","value":"p"}}]}"#,
    );
    good(&s, "PUT /a", r#"{"settings":{"index.default_pipeline":"p"}}"#);
    good(&s, "POST /a/_update/1", r#"{"doc":{"v":1},"doc_as_upsert":true}"#);
    good(
        &s,
        "POST /a/_update/2",
        r#"{"script":{"source":"ctx._source.v=2"},"upsert":{"v":1}}"#,
    );
    let bulk = "{\"update\":{\"_id\":\"3\"}}\n{\"doc\":{\"v\":1},\"doc_as_upsert\":true}\n";
    assert_eq!(good(&s, "POST /a/_bulk", bulk)["errors"], false);
    for id in 1..4 {
        let doc = good(&s, &format!("GET /a/_source/{id}"), "");
        assert_eq!(doc, json!({"v": 1, "by": "p"}), "{id}");
    }
}

#[test]
fn a_request_for_one_document_has_one_index() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"aliases":{"x":{}}}"#);
    good(&s, "PUT /b", r#"{"aliases":{"x":{}}}"#);
    good(&s, "PUT /b/_doc/1", "{}");
    for (line, body) in [
        ("GET /x/_doc/1", ""),
        ("GET /x/_source/1", ""),
        ("GET /x/_explain/1", r#"{"query":{"match_all":{}}}"#),
    ] {
        refused(
            &s,
            line,
            body,
            400,
            "alias [x] has more than one index associated with it [a, b], can't execute a single index op",
        );
    }
    let r = good(&s, "POST /_mget", r#"{"docs":[{"_index":"x","_id":"1"}]}"#);
    assert!(
        r["docs"][0]["error"]["reason"]
            .as_str()
            .unwrap()
            .contains("more than one index"),
        "{r}"
    );
}

#[test]
fn the_actions_on_aliases_tell_what_each_did() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"aliases":{"x":{}}}"#);
    let two = r#"{"actions":[{"remove":{"index":"a","alias":"nope"}},{"add":{"index":"a","alias":"y"}}]}"#;
    let r = good(&s, "POST /_aliases", two);
    assert_eq!(r["errors"], true, "{r}");
    assert_eq!(
        (&r["action_results"][0]["status"], &r["action_results"][1]["status"]),
        (&json!(404), &json!(200))
    );
    good(&s, "GET /_alias/y", "");
    let must = two
        .replace("\"nope\"", "\"nope\",\"must_exist\":true")
        .replace("\"y\"", "\"z\"");
    refused(&s, "POST /_aliases", &must, 404, "[nope] missing");
    assert_eq!(call(&s, "HEAD /_alias/z", "").0, 404);
    // (who may not change the index does not change its aliases)
    good(&s, "PUT /a/_settings", r#"{"index.blocks.metadata":true}"#);
    let blocked = "FORBIDDEN/9/index metadata (api)";
    refused(
        &s,
        "POST /_aliases",
        r#"{"actions":[{"add":{"index":"a","alias":"z"}}]}"#,
        403,
        blocked,
    );
    refused(&s, "PUT /a/_alias/z", "", 403, blocked);
    refused(&s, "DELETE /a/_alias/x", "", 403, blocked);
}

#[test]
fn settings_are_shown_by_their_names() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"number_of_shards":2}}"#);
    let one = good(&s, "GET /a/_settings/index.number_of_s*", "");
    assert_eq!(one, json!({"a": {"settings": {"index": {"number_of_shards": "2"}}}}));
    let flat = good(
        &s,
        "GET /_settings/index.number_of_shards,index.uuid?flat_settings=true",
        "",
    );
    assert_eq!(flat["a"]["settings"].as_object().unwrap().len(), 2, "{flat}");
    assert_eq!(good(&s, "GET /a/_settings/nope", ""), json!({}));
    good(&s, "PUT /_settings", r#"{"index.number_of_replicas":0}"#);
    let now = good(&s, "GET /a/_settings/index.number_of_replicas", "");
    assert_eq!(now["a"]["settings"]["index"]["number_of_replicas"], "0");
}

#[test]
fn a_scroll_counts_once_and_tells_it_on_every_page() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"number_of_shards":2}}"#);
    let docs: String = (0..25)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"v\":{i}}}\n"))
        .collect();
    good(&s, "POST /a/_bulk?refresh=true", &docs);
    for (body, url, why) in [
        (r#"{"track_total_hits":false}"#, "", "1: disabling [track_total_hits] is not allowed in a scroll context;"),
        (
            r#"{"size":0,"search_after":[1],"sort":["v"],"from":3}"#,
            "",
            "1: using [from] is not allowed in a scroll context;2: [size] cannot be [0] in a scroll context;3: [search_after] cannot be used in a scroll context;4: [from] parameter must be set to 0 when [search_after] is used;",
        ),
        (r#"{"collapse":{"field":"v"}}"#, "", "1: cannot use `collapse` in a scroll context;"),
        ("{}", "&request_cache=true", "1: [request_cache] cannot be used in a scroll context;"),
    ] {
        refused(&s, &format!("POST /a/_search?scroll=1m{url}"), body, 400, why);
    }
    let mut page = good(&s, "POST /a/_search?scroll=1m&size=10", "");
    let mut seen = 0;
    for n in [10, 10, 5, 0] {
        assert_eq!(page["hits"]["total"], json!({"value": 25, "relation": "eq"}));
        assert_eq!(page["hits"]["hits"].as_array().unwrap().len(), n);
        seen += n;
        let next = json!({"scroll": "1m", "scroll_id": page["_scroll_id"]}).to_string();
        page = good(&s, "POST /_search/scroll", &next);
    }
    assert_eq!(seen, 25);
}

#[test]
fn a_count_ends_early_and_leaves_out_low_scores() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"number_of_shards":1}}"#);
    let docs: String = (0..5)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"t\":\"{}\"}}\n", "x ".repeat(1 + i * 9)))
        .collect();
    good(&s, "POST /a/_bulk?refresh=true", &docs);
    let count = |q: &str| good(&s, &format!("GET /a/_count?q=t:x{q}"), "");
    assert_eq!(count("")["count"], 5);
    assert_eq!(count("").get("terminated_early"), None);
    assert_eq!(count("&min_score=100")["count"], 0);
    let scores = good(&s, "GET /a/_search?q=t:x", "");
    let third = scores["hits"]["hits"][2]["_score"].as_f64().unwrap() - 1e-6;
    assert_eq!(count(&format!("&min_score={third}"))["count"], 3);
    let early = count("&terminate_after=2");
    assert_eq!(early.as_object().unwrap().keys().next().unwrap(), "terminated_early");
    assert_eq!((&early["terminated_early"], &early["count"]), (&json!(true), &json!(2)));
    refused(
        &s,
        "GET /a/_count?terminate_after=-1",
        "",
        400,
        "terminateAfter must be > 0",
    );
    refused(
        &s,
        "GET /a/_count?min_score=x",
        "",
        400,
        "Failed to parse float parameter [min_score] with value [x]",
    );
}

#[test]
fn the_lines_of_an_msearch_go_in_pairs() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", "");
    let n = |body: &str| {
        good(&s, "POST /a/_msearch", body)["responses"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!(n("\n{}\n{}\n{}\n"), 2);
    assert_eq!(n("{}\n{}\n\n"), 1);
    for (url, body, why) in [
        ("", "", "request body or source parameter is required"),
        ("", "{}\n", "Validation Failed: 1: no requests added;"),
        ("", "{}\n\n{}\n{}\n", "Expected [START_OBJECT] but found [null]"),
        (
            "?max_concurrent_searches=0",
            "{}\n{}\n",
            "maxConcurrentSearchRequests must be positive",
        ),
    ] {
        refused(&s, &format!("POST /a/_msearch{url}"), body, 400, why);
    }
}

#[test]
fn a_preference_names_shards() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"number_of_shards":2}}"#);
    for i in 0..8 {
        good(&s, &format!("PUT /a/_doc/{i}?refresh=true"), "{}");
    }
    let n = |p: &str| {
        good(&s, &format!("GET /a/_count?preference={p}"), "")["count"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(n("_shards:0") + n("_shards:1"), 8);
    assert!(n("_shards:0") > 0 && n("_shards:0") < 8);
    assert_eq!((n("_shards:0,1"), n("_shards:"), n("_shards:77")), (8, 0, 0));
    refused(
        &s,
        "GET /a/_search?preference=_shards:x",
        "",
        400,
        "For input string: \\\"x\\\"",
    );
    refused(
        &s,
        "GET /a/_search?preference=_nope",
        "",
        400,
        "no Preference for [_nope]",
    );
}

#[test]
fn health_reads_what_it_waits_for() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"number_of_replicas":0}}"#);
    assert_eq!(
        good(&s, "GET /_cluster/health?wait_for_status=GREEN", "")["status"],
        "green"
    );
    refused(&s, "GET /_cluster/health?wait_for_status=gren", "", 400, "GREN");
    refused(&s, "GET /_cluster/health?level=zz", "", 400, "zz");
}

#[test]
fn the_shards_of_an_index_that_does_not_open_are_not_active() {
    use rdb_format::storage::Storage;
    let disk: rdb_common::sync::Arc<dyn Storage> = rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::new());
    let s = crate::oracle::server_on(disk.clone());
    good(
        &s,
        "PUT /a",
        r#"{"settings":{"number_of_shards":2,"number_of_replicas":1}}"#,
    );
    good(
        &s,
        "PUT /b",
        r#"{"settings":{"number_of_shards":1,"number_of_replicas":0}}"#,
    );
    good(&s, "PUT /a/_doc/1?refresh=true", "{}");
    good(&s, "POST /a/_flush", "");
    s.save_catalog().unwrap();
    let uuid = s.cat().indices["a"].uuid.clone();
    s.close_data();
    for f in disk
        .list(&uuid)
        .unwrap()
        .iter()
        .filter(|f| f.ends_with("manifest.json"))
    {
        disk.put_atomic(f, b"{broken").unwrap();
    }
    let s = crate::oracle::server_on(disk);
    s.load_catalog().unwrap();
    let h = good(&s, "GET /_cluster/health?level=indices", "");
    assert_eq!(h["status"], "red", "{h}");
    for (at, active, lost, unassigned) in [
        (&h, 1, 2, 4),
        (&h["indices"]["a"], 0, 2, 4),
        (&h["indices"]["b"], 1, 0, 0),
    ] {
        assert_eq!(at["active_primary_shards"], active, "{h}");
        assert_eq!(at["active_shards"], active, "{h}");
        assert_eq!(at["unassigned_primary_shards"], lost, "{h}");
        assert_eq!(at["unassigned_shards"], unassigned, "{h}");
    }
}

#[test]
fn what_an_older_server_does_not_know_stays_in_the_catalog() {
    let disk = rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::new());
    let s = crate::oracle::server_on(disk.clone());
    good(&s, "PUT /a", "");
    s.save_catalog().unwrap();
    use rdb_format::storage::Storage;
    let mut v: J = crate::jsonin::from_slice(&disk.read_all("catalog.json").unwrap()).unwrap();
    v["templates"]["later"] = json!({"t": {"x": 1}});
    v["extra"] = json!({"y": 2});
    disk.put_atomic("catalog.json", v.to_string().as_bytes()).unwrap();
    for _ in 0..2 {
        let s = crate::oracle::server_on(disk.clone());
        s.load_catalog().unwrap();
        good(&s, &format!("PUT /n{}", s.cat().indices.len()), "");
        s.save_catalog().unwrap();
        let unread =
            crate::jsonin::from_slice::<J>(&disk.read_all("catalog.json").unwrap()).unwrap()["unread"].to_string();
        assert!(
            unread.contains(r#"{"x":1}"#) && unread.contains(r#"{"y":2}"#),
            "{unread}"
        );
    }
}

#[test]
fn the_files_of_a_deleted_index_do_not_outlive_the_process() {
    use rdb_format::storage::Storage;
    let disk = rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::new());
    let s = crate::oracle::server_on(disk.clone());
    for i in ["a", "b"] {
        good(&s, &format!("PUT /{i}/_doc/1?refresh=true"), "{}");
        good(&s, &format!("POST /{i}/_flush"), "");
    }
    let uuid = |i: &str| s.cat().indices[i].uuid.clone();
    let (a, b) = (uuid("a"), uuid("b"));
    good(&s, "POST /a/_search?scroll=1m", "");
    good(&s, "DELETE /a,b", "");
    // (`b` has no user: nothing is left of it, and no note)
    assert!(disk.list(&b).unwrap().is_empty());
    assert!(!disk.list("restoring").unwrap().iter().any(|n| n.ends_with(&b)));
    assert!(!disk.list(&a).unwrap().is_empty(), "the scroll has them");
    // (the process is killed here)
    std::mem::forget(s);
    let s = crate::oracle::server_on(disk.clone());
    s.load_catalog().unwrap();
    crate::snaprestore::sweep_local(&s).unwrap();
    assert!(disk.list(&a).unwrap().is_empty());
    assert!(disk.list("restoring").unwrap().is_empty());
}

#[test]
fn a_document_that_is_gone_is_not_deleted_twice() {
    let s = crate::oracle::server();
    for round in 0..20 {
        good(&s, "PUT /_scripts/x", r#"{"script":{"lang":"painless","source":"1"}}"#);
        let gate = std::sync::Barrier::new(2);
        let one = || {
            gate.wait();
            call(&s, "DELETE /_scripts/x", "").0
        };
        let both = rdb_common::thread::scope(|sc| {
            let other = sc.spawn(one);
            [one(), other.join().unwrap()]
        });
        assert_eq!(both.iter().filter(|s| **s == 200).count(), 1, "{round}: {both:?}");
        assert!(both.contains(&404), "{both:?}");
    }
}

#[test]
fn texts_of_a_normalizer_count_as_tokens() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"settings":{"index.analyze.max_token_count":3}}"#);
    let of = |n: usize| json!({"normalizer": "lowercase", "text": vec!["A"; n]}).to_string();
    good(&s, "POST /a/_analyze", &of(3));
    refused(
        &s,
        "POST /a/_analyze",
        &of(4),
        400,
        "has exceeded the allowed maximum of [3]",
    );
}

#[test]
fn a_template_is_kept_while_a_data_stream_made_meanwhile_needs_it() {
    // (many times a stream is made while its template goes: either both are there or the stream was refused)
    let s = crate::oracle::server();
    for round in 0..15 {
        let name = format!("t{round}");
        let body = json!({"index_patterns": [format!("{name}-*")], "data_stream": {}}).to_string();
        good(&s, &format!("PUT /_index_template/{name}"), &body);
        let gate = std::sync::Barrier::new(2);
        let (made, gone) = rdb_common::thread::scope(|sc| {
            let gone = sc.spawn(|| {
                gate.wait();
                call(&s, &format!("DELETE /_index_template/{name}"), "").0
            });
            gate.wait();
            (
                call(&s, &format!("PUT /_data_stream/{name}-x"), "").0,
                gone.join().unwrap(),
            )
        });
        assert!(
            !(made == 200 && gone == 200),
            "round {round}: a stream without its template"
        );
    }
}

#[test]
fn what_is_left_alone_does_not_count_for_max_docs() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /h",
        r#"{"settings":{"index.hidden":true,"refresh_interval":"-1"},"aliases":{"x":{"is_hidden":true}}}"#,
    );
    for i in 0..6 {
        good(&s, &format!("PUT /h/_doc/{i}"), &json!({"n": i}).to_string());
    }
    good(&s, "POST /h/_refresh", "");
    let skip = r#"{"query":{"match_all":{}},"script":{"source":"if (ctx._source.n < 3) { ctx.op = 'noop' } else { ctx._source.n += 100 }"}}"#;
    let r = good(
        &s,
        "POST /x/_update_by_query?max_docs=2&refresh=true&scroll_size=1",
        skip,
    );
    assert_eq!((&r["updated"], &r["total"]), (&json!(2), &json!(2)), "{r}");
    // (the index that was written is refreshed, hidden and behind an alias)
    assert_eq!(good(&s, "GET /h/_count?q=n:>=100", "")["count"], 2);
    let r = good(
        &s,
        "POST /h/_delete_by_query?max_docs=4&refresh=true",
        r#"{"query":{"match_all":{}}}"#,
    );
    assert_eq!((&r["deleted"], &r["total"]), (&json!(4), &json!(4)), "{r}");
    assert_eq!(good(&s, "GET /h/_count", "")["count"], 2);
}

#[test]
fn an_async_answer_has_the_shape_it_was_asked_for_with() {
    let s = std::sync::Arc::new(crate::oracle::server());
    let _ = s.me.set(std::sync::Arc::downgrade(&s));
    good(&s, "PUT /a/_doc/1?refresh=true", r#"{"n":1}"#);
    let aggs = r#"{"size":0,"aggs":{"m":{"max":{"field":"n"}}}}"#;
    let keep = "keep_on_completion=true&wait_for_completion_timeout=10s";
    let id = |q: &str| {
        let r = good(&s, &format!("POST /a/_async_search?{keep}{q}"), aggs);
        r["id"].as_str().unwrap().to_string()
    };
    let (plain, as_int) = (id(""), id("&rest_total_hits_as_int=true"));
    refused(
        &s,
        &format!("GET /_async_search/{plain}?rest_total_hits_as_int=true"),
        "",
        400,
        "[rest_total_hits_as_int]",
    );
    for q in ["?rest_total_hits_as_int=true", "?keep_alive=0", "?keep_alive=-1"] {
        let r = good(&s, &format!("GET /_async_search/{as_int}{q}"), "");
        assert_eq!(r["response"]["hits"]["total"], 1, "{q}: {r}");
    }
    good(&s, &format!("GET /_async_search/{plain}"), "");
}

fn stream(s: &crate::api::Server, name: &str, template: J) {
    let t = json!({"index_patterns": [format!("{name}*")], "data_stream": {}, "priority": 500, "template": template});
    good(s, &format!("PUT /_index_template/{name}"), &t.to_string());
}

#[test]
fn names_of_data_streams_are_judged_by_their_own_rules() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /_index_template/all",
        r#"{"index_patterns":["*"],"data_stream":{},"priority":500}"#,
    );
    for (name, why) in [
        ("_a", "must not start with '_', '-', or '+'"),
        ("-a", "must not start with '_', '-', or '+'"),
        (".ds-a", "must not start with '.ds-'"),
        ("a:b", "must not contain ':'"),
        ("a#b", "must not contain"),
        ("aB", "must be lowercase"),
    ] {
        refused(&s, &format!("PUT /_data_stream/{name}"), "", 400, why);
    }
    let long = "a".repeat(291);
    refused(
        &s,
        &format!("PUT /_data_stream/{long}"),
        "",
        400,
        "index name is too long, (291 > 255)",
    );
}

#[test]
fn a_rollover_reads_limits_of_nothing_and_of_no_end() {
    let s = crate::oracle::server();
    stream(&s, "d", json!({}));
    good(&s, "PUT /_data_stream/d", "");
    good(&s, "POST /d/_doc?refresh=true", r#"{"@timestamp":"2027-01-01"}"#);
    for (cond, shown) in [
        (r#"{"max_age":"-1"}"#, "[max_age: -1]"),
        (r#"{"max_age":"0"}"#, "[max_age: 0s]"),
        (r#"{"max_size":"-1"}"#, "[max_size: -1b]"),
        (r#"{"max_size":"0"}"#, "[max_size: 0b]"),
    ] {
        let r = good(
            &s,
            "POST /d/_rollover?dry_run=true",
            &format!(r#"{{"conditions":{cond}}}"#),
        );
        assert_eq!(r["conditions"][shown], true, "{r}");
    }
    refused(
        &s,
        "POST /d/_rollover",
        r#"{"conditions":{"max_age":"5"}}"#,
        400,
        "max_age",
    );
}

/// The index after a rollover would have the alias twice: from the rollover, and from its template.
#[test]
fn a_template_must_not_give_the_alias_of_a_rollover() {
    let s = crate::oracle::server();
    good(&s, "PUT /r-000001", r#"{"aliases":{"r":{}}}"#);
    // (in the body of the rollover it may be)
    good(&s, "POST /r/_rollover", r#"{"aliases":{"r":{},"q":{}}}"#);
    assert_eq!(
        good(&s, "GET /_alias/r,q", "")
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["r-000002"]
    );
    good(
        &s,
        "PUT /_index_template/t",
        r#"{"index_patterns":["r-*"],"template":{"aliases":{"r":{}}}}"#,
    );
    refused(
        &s,
        "POST /r/_rollover",
        "",
        400,
        "found duplicated alias [[r]] in index template [t]",
    );
    assert_eq!(call(&s, "HEAD /r-000003", "").0, 404);
}

/// An index that a rollover makes is never there without the alias, also not after a fault of the disk.
#[test]
fn an_index_comes_with_its_alias() {
    let storage = std::sync::Arc::new(rdb_format::storage::MemStorage::default());
    let s = crate::oracle::server_on(storage);
    good(&s, "PUT /r-000001", r#"{"aliases":{"r":{"is_write_index":true}}}"#);
    let before = s.cat().changes;
    good(&s, "POST /r/_rollover", "");
    // (the index with its alias, and when the rollover was)
    assert_eq!(s.cat().changes - before, 1);
    let r = good(&s, "GET /_alias/r", "");
    assert_eq!(r["r-000001"]["aliases"]["r"]["is_write_index"], false);
    assert_eq!(r["r-000002"]["aliases"]["r"]["is_write_index"], true);
}

#[test]
fn rollovers_of_a_stream_side_by_side_are_all_done() {
    let s = crate::oracle::server();
    stream(&s, "d", json!({}));
    good(&s, "PUT /_data_stream/d", "");
    let done = rdb_common::thread::side_by_side((0..6).collect::<Vec<u32>>(), |_| {
        good(&s, "POST /d/_rollover", "")["rolled_over"] == json!(true)
    });
    assert_eq!(done.into_iter().filter(|d| matches!(d, Ok(true))).count(), 6);
    let of = || {
        good(&s, "GET /_data_stream/d", "")["data_streams"][0]["indices"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!(of(), 7);
    // (and nothing is left of a stream that is deleted while it rolls over)
    rdb_common::thread::side_by_side((0..4).collect::<Vec<u32>>(), |i| match i {
        3 => drop(good(&s, "DELETE /_data_stream/d", "")),
        _ => drop(call(&s, "POST /d/_rollover", "")),
    });
    assert_eq!(call(&s, "GET /_data_stream/d", "").0, 404);
    assert_eq!(
        good(&s, "GET /_cat/indices?format=json&expand_wildcards=all", ""),
        json!([])
    );
}

#[test]
fn the_time_of_a_stream_has_to_be_a_date_of_every_document() {
    let s = crate::oracle::server();
    for (def, why) in [
        (
            json!({"type": "keyword"}),
            "is of type [keyword], but [date,date_nanos] is expected",
        ),
        (
            json!({"type": "date", "index": false}),
            "indexing can't be explicitly disabled",
        ),
        (json!({"type": "date", "doc_values": false}), "doesn't have doc values"),
        (
            json!({"type": "date", "ignore_malformed": true}),
            "disallowed [ignore_malformed] attribute",
        ),
        (
            json!({"type": "date", "null_value": "2020-01-01"}),
            "disallowed [null_value] attribute",
        ),
        (
            json!({"type": "date", "store": true}),
            "has disallowed attributes: [store]",
        ),
        (json!({"properties": {"a": {"type": "date"}}}), "does not exist"),
    ] {
        let t = json!({"index_patterns": ["d*"], "data_stream": {}, "priority": 500,
            "template": {"mappings": {"properties": {"@timestamp": def}}}});
        refused(&s, "PUT /_index_template/d", &t.to_string(), 400, why);
    }
    stream(
        &s,
        "d",
        json!({"mappings": {"properties": {"@timestamp": {"type": "date", "format": "epoch_millis",
        "meta": {"a": "b"}, "ignore_malformed": false}}}}),
    );
}

#[test]
fn terms_are_listed_of_the_indices_that_have_them() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", r#"{"mappings":{"properties":{"k":{"type":"keyword"}}}}"#);
    good(&s, "PUT /b", r#"{"mappings":{"properties":{"k":{"type":"long"}}}}"#);
    good(&s, "PUT /a/_doc/1", r#"{"k":"one","n":1}"#);
    good(&s, "PUT /a/_doc/2?refresh=true", r#"{"k":"two","n":2}"#);
    good(&s, "PUT /b/_doc/1?refresh=true", r#"{"k":7,"n":3}"#);
    let of = |more: &str| good(&s, "POST /a,b/_terms_enum", &format!(r#"{{"field":"k"{more}}}"#))["terms"].clone();
    assert_eq!(of(""), json!(["one", "two"]));
    // (a filter leaves out indices, not documents)
    assert_eq!(of(r#","index_filter":{"term":{"n":1}}"#), json!(["one", "two"]));
    assert_eq!(of(r#","index_filter":{"term":{"n":3}}"#), json!([]));
    assert_eq!(of(r#","string":"ON","case_insensitive":"true""#), json!(["one"]));
    for (body, why) in [
        (
            r#"{"field":"k","string":5}"#,
            "[terms_enum_request] string doesn't support values of type: VALUE_NUMBER",
        ),
        (r#"{"field":5}"#, "field doesn't support values of type: VALUE_NUMBER"),
        (
            r#"{"field":"k","case_insensitive":"yes"}"#,
            "Failed to parse value [yes] as only [true] or [false] are allowed.",
        ),
        (r#"{"field":"k","timeout":"xs"}"#, "failed to parse field [timeout]"),
        (r#"{"field":"k","timeout":"2m"}"#, "Timeout cannot be > 1 minute"),
    ] {
        refused(&s, "POST /a/_terms_enum", body, 400, why);
    }
}

#[test]
fn the_indices_that_cannot_search_a_field_are_named() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /a",
        r#"{"mappings":{"properties":{"k":{"type":"keyword"},"m":{"type":"keyword"}}}}"#,
    );
    good(
        &s,
        "PUT /b",
        r#"{"mappings":{"properties":{"k":{"type":"keyword","index":false,"doc_values":false},"m":{"type":"keyword"}}}}"#,
    );
    let f = good(&s, "GET /a,b/_field_caps?fields=*", "")["fields"].clone();
    let k = &f["k"]["keyword"];
    assert_eq!(
        (&k["searchable"], &k["aggregatable"]),
        (&json!(false), &json!(false)),
        "{k}"
    );
    assert_eq!(
        (&k["non_searchable_indices"], &k["non_aggregatable_indices"]),
        (&json!(["b"]), &json!(["b"])),
        "{k}"
    );
    assert!(f["m"]["keyword"].get("non_searchable_indices").is_none());
}

#[test]
fn a_policy_is_read_as_elasticsearch_reads_it() {
    let s = crate::oracle::server();
    let put = "PUT /_ilm/policy/p";
    let body = |p: &str| format!(r#"{{"policy":{p}}}"#);
    good(&s, put, &body(r#"{"phases":{"hot":{"actions":{}}}}"#));
    for (p, why) in [
        ("{}", "Required [phases]"),
        (
            r#"{"phases":5}"#,
            "[1:21] [lifecycle_policy] phases doesn't support values of type: VALUE_NUMBER",
        ),
        (
            r#"{"phases":{},"_meta":5}"#,
            "[lifecycle_policy] _meta doesn't support values of type: VALUE_NUMBER",
        ),
        (
            r#"{"phases":{"hot":5}}"#,
            "[1:28] [phase] Expected START_OBJECT but was: VALUE_NUMBER",
        ),
        (
            r#"{"phases":{"hot":{"actions":5}}}"#,
            "[1:39] [phase] actions doesn't support values of type: VALUE_NUMBER",
        ),
        (
            r#"{"phases":{"hot":{"min_age":"x","actions":{}}}}"#,
            "[1:39] [phase] failed to parse field [min_age]",
        ),
        (
            r#"{"phases":{"hot":{"foo":"x","actions":{}}}}"#,
            "[1:29] [phase] unknown field [foo]",
        ),
        // (the place is that of the second of the two, and of the action in the phase of the same name)
        (
            r#"{"phases":{"hot":{"actions":{"rollover":{"max_docs":1},"forcemerge":{"max_num_segments":1}}},"warm":{"actions":{"forcemerge":{"max_num_segments":0}}}}}"#,
            "[1:157] [put_lifecycle_request]",
        ),
        (
            r#"{"phases":{"delete":{"actions":{"delete":5}}}}"#,
            "[1:52] [put_lifecycle_request]",
        ),
    ] {
        refused(&s, put, &body(p), 400, why);
    }
    let kept = good(&s, "GET /_ilm/policy/p", "");
    assert!(
        kept["p"]["policy"]["phases"]["hot"].is_object() && kept["p"]["version"] == 1,
        "{kept}"
    );
    let fine = body(r#"{"phases":{}}"#);
    for (name, why) in [
        ("a,b", "must not contain ','"),
        ("_a", "must not start with '_'"),
        ("a%20b", "must not contain spaces"),
        (&"a".repeat(277), "name is too long, (277 > 255)"),
    ] {
        refused(
            &s,
            &format!("PUT /_ilm/policy/{}", name.replace("%20", " ")),
            &fine,
            400,
            why,
        );
    }
    // (the same again is no change, and each change is one)
    good(&s, put, &body(r#"{"phases":{"hot":{"actions":{}}}}"#));
    assert_eq!(good(&s, "GET /_ilm/policy/p", "")["p"]["version"], 1);
    rdb_common::thread::side_by_side((0..8).collect::<Vec<u32>>(), |i| {
        good(&s, put, &body(&format!(r#"{{"phases":{{}},"_meta":{{"n":{i}}}}}"#)));
    });
    assert_eq!(good(&s, "GET /_ilm/policy/p", "")["p"]["version"], 9);
}

fn managed(s: &crate::api::Server, policy: &str) -> std::sync::Arc<crate::index::Index> {
    crate::ilmrun::RUNNER.store(true, std::sync::atomic::Ordering::Relaxed);
    good(
        s,
        "PUT /_ilm/policy/p",
        &format!(r#"{{"policy":{{"phases":{policy}}}}}"#),
    );
    let i = json!({"settings": {"index.lifecycle.name": "p", "index.lifecycle.rollover_alias": "a"},
        "aliases": {"a": {"is_write_index": true}}});
    good(s, "PUT /i-000001", &i.to_string());
    let i = s.cat().indices["i-000001"].clone();
    crate::ilmrun::advance(s, &i).unwrap();
    i
}

#[test]
fn an_index_goes_on_with_the_new_version_of_its_phase() {
    let s = crate::oracle::server();
    let i = managed(&s, r#"{"hot":{"actions":{"rollover":{"max_docs":1000}}}}"#);
    good(&s, "POST /i-000001/_doc?refresh=true", "{}");
    let now = || good(&s, "GET /i-000001/_ilm/explain", "")["indices"]["i-000001"].clone();
    crate::ilmrun::advance(&s, &i).unwrap();
    // (an index that waits is not written again and again)
    let changes = s.cat().changes;
    crate::ilmrun::advance(&s, &i).unwrap();
    assert_eq!(s.cat().changes, changes);
    let put = |hot: &str| {
        good(
            &s,
            "PUT /_ilm/policy/p",
            &format!(r#"{{"policy":{{"phases":{{"hot":{hot}}}}}}}"#),
        )
    };
    // (other actions: the phase ends as it began)
    put(r#"{"actions":{"rollover":{"max_docs":1},"set_priority":{"priority":5}}}"#);
    assert_eq!(now()["phase_execution"]["version"], 1);
    put(r#"{"actions":{"rollover":{"max_docs":-1}}}"#);
    let e = now();
    assert_eq!(e["phase_execution"]["version"], 3, "{e}");
    assert_eq!(e["step"], "check-rollover-ready");
    crate::ilmrun::advance(&s, &i).unwrap();
    assert!(s.cat().indices.contains_key("i-000002"));
    assert_eq!(now()["step"], "complete", "{}", now());
}

/// A rollover that a client has done since the conditions were looked at is the one the policy wanted.
#[test]
fn a_policy_does_not_roll_over_twice() {
    let s = crate::oracle::server();
    good(&s, "PUT /i-000001", r#"{"aliases":{"a":{"is_write_index":true}}}"#);
    stream(&s, "d", json!({}));
    good(&s, "PUT /_data_stream/d", "");
    let first = good(&s, "GET /_data_stream/d", "")["data_streams"][0]["indices"][0]["index_name"].clone();
    let first = first.as_str().unwrap();
    good(&s, "POST /a/_rollover", "");
    good(&s, "POST /d/_rollover", "");
    assert!(!crate::datastream::rollover_alias_from(&s, "a", "i-000001").unwrap());
    assert!(!crate::datastream::rollover_from(&s, "d", first).unwrap());
    assert!(crate::datastream::rollover_alias_from(&s, "a", "i-000002").unwrap());
    assert!(!s.cat().indices.contains_key("i-000004"));
    assert_eq!(good(&s, "GET /_data_stream/d", "")["data_streams"][0]["generation"], 2);
}

#[test]
fn an_index_is_moved_only_to_a_step_there_is() {
    let s = crate::oracle::server();
    managed(
        &s,
        r#"{"hot":{"actions":{"rollover":{"max_docs":1000}}},"warm":{"min_age":"10d","actions":{"forcemerge":{"max_num_segments":1}}}}"#,
    );
    let line = "POST /_ilm/move/i-000001";
    let from = r#"{"phase":"hot","action":"rollover","name":"check-rollover-ready"}"#;
    for (cur, next, why) in [
        (
            from,
            r#"{"phase":"hot","action":"rollover","name":"ERROR"}"#,
            "does not exist",
        ),
        (
            from,
            r#"{"phase":"warm","action":"forcemerge","name":"complete"}"#,
            "does not exist",
        ),
        (
            from,
            r#"{"phase":"hot","action":"rollover","name":5}"#,
            "[step_specification] name doesn't support values",
        ),
        (from, r#"{"phase":"hot","name":"a"}"#, "without a corresponding action"),
        (from, r#"{"phase":"cold"}"#, "unable to determine concrete step key"),
        (from, r#"{"action":"x"}"#, "Required [phase]"),
        (
            r#"{"phase":"hot","action":"rollover"}"#,
            r#"{"phase":"warm"}"#,
            "Required [name]",
        ),
        (
            r#"{"phase":"hot","name":"check-rollover-ready"}"#,
            r#"{"phase":"warm"}"#,
            "Required [action]",
        ),
        (
            "5",
            r#"{"phase":"warm"}"#,
            "current_step doesn't support values of type: VALUE_NUMBER",
        ),
    ] {
        refused(
            &s,
            line,
            &format!(r#"{{"current_step":{cur},"next_step":{next}}}"#),
            400,
            why,
        );
    }
    let to = r#"{"phase":"warm","action":"complete","name":"complete"}"#;
    good(&s, line, &format!(r#"{{"current_step":{from},"next_step":{to}}}"#));
}

#[test]
fn a_setting_of_one_value_takes_no_list() {
    let s = crate::oracle::server();
    good(&s, "PUT /a", "");
    for (body, why) in [
        (
            r#"{"index.blocks.write":[true]}"#,
            "Failed to parse value [[true]] as only [true] or [false] are allowed.",
        ),
        (
            r#"{"index.refresh_interval":["5s"]}"#,
            "with value [[5s]] as a time value",
        ),
        (
            r#"{"index.number_of_replicas":[]}"#,
            "Failed to parse value [[]] for setting [index.number_of_replicas]",
        ),
        (r#"{"index.priority":["1","2"]}"#, "Failed to parse value [[1, 2]]"),
        (
            r#"{"index.translog.durability":"request,async"}"#,
            "index.translog.durability",
        ),
    ] {
        refused(&s, "PUT /a/_settings", body, 400, why);
    }
    good(&s, "PUT /a/_settings", r#"{"index.query.default_field":["t"]}"#);
    refused(
        &s,
        "PUT /b",
        r#"{"settings":{"codec":"default,best_compression"}}"#,
        400,
        "index.codec",
    );
    let sorted = r#"{"settings":{"sort.field":["a","b"],"sort.order":"asc,desc"},"mappings":{"properties":{"a":{"type":"long"},"b":{"type":"long"}}}}"#;
    good(&s, "PUT /b", sorted);
    // (many names of an index that is open)
    let many: serde_json::Map<String, J> = (0..50_000)
        .map(|n| (format!("index.similarity.a{n}.type"), json!("BM25")))
        .collect();
    let begun = std::time::Instant::now();
    refused(&s, "PUT /a/_settings", &J::Object(many).to_string(), 400, "non dynamic");
    assert!(begun.elapsed().as_secs() < 15, "{:?}", begun.elapsed());
}
