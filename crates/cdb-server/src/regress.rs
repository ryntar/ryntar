//! Requests that once lost data or went past the permissions: each has a test here.
use crate::api::Server;
use crate::auth::{required_role, Credential, Role};
use crate::http::Request;
use serde_json::{json, Value as J};

fn call(s: &Server, line: &str, body: &str) -> (u16, J) {
    let (method, url) = line.split_once(' ').unwrap();
    let (path, q) = url.split_once('?').unwrap_or((url, ""));
    let query = q.split('&').filter(|x| !x.is_empty());
    let r = s.handle(&Request {
        method: method.into(),
        path: path.into(),
        query: query
            .map(|kv| kv.split_once('=').unwrap_or((kv, "")))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        headers: vec![],
        body: body.as_bytes().to_vec(),
    });
    (r.status, serde_json::from_slice(&r.body).unwrap_or(J::Null))
}

fn good(s: &Server, line: &str, body: &str) -> J {
    let (status, v) = call(s, line, body);
    assert!(status < 300, "{line}: {status} {v}");
    v
}

fn count(s: &Server, index: &str) -> J {
    good(s, &format!("GET /{index}/_count"), "")["count"].clone()
}

/// `PUT _security/user/_has_privileges` made a user of that name, a superuser if the body said so.
#[test]
fn only_reading_the_own_privileges_is_open() {
    let of = |m: &str, p: &str| required_role(m, &["_security", "user", p]);
    assert_eq!(of("GET", "_has_privileges"), Role::None);
    assert_eq!(of("POST", "_has_privileges"), Role::None);
    for m in ["PUT", "DELETE", "HEAD", "PATCH"] {
        assert_eq!(of(m, "_has_privileges"), Role::Admin, "{m}");
    }
    assert_eq!(required_role("PUT", &["_security", "_authenticate"]), Role::Admin);
}

/// A name with an encoded slash became a path of its own in the requests the server makes to itself.
#[test]
fn an_encoded_slash_in_a_name_stays_in_the_name() {
    let s = crate::oracle::server();
    let reader: &'static Credential = Box::leak(Box::new(Credential::new("r", "x", Role::Read)));
    let entered = crate::scope::enter(Some(reader));
    for line in [
        "POST /x%2F_doc%2F1%3F/_terms_enum",
        "POST /x%2F_doc%2F1/_terms_enum",
        "POST /x%2F_doc/_terms_enum",
        "POST /x%2F_doc/_search/template",
        "POST /x%2F_doc/_eql/search",
        "POST /x%2F_doc/_validate/query",
        "GET /x%2F_doc/_termvectors/1",
        "GET /x%2F_doc/_explain/1",
    ] {
        call(
            &s,
            line,
            r#"{"field":"k","string":"T","query":"any where true","source":{}}"#,
        );
    }
    drop(entered);
    assert_eq!(call(&s, "GET /x", "").0, 404, "a read wrote a document");
}

/// `_delete_by_query?routing=` deleted the documents of every routing.
#[test]
fn by_query_takes_the_documents_its_parameters_name() {
    let s = crate::oracle::server();
    good(&s, "PUT /i", r#"{"settings":{"number_of_shards":3}}"#);
    let mut lines = String::new();
    for n in 0..30 {
        let (r, id) = (["u1", "u2", "u3"][n % 3], n);
        lines += &format!("{{\"index\":{{\"_id\":\"{id}\",\"routing\":\"{r}\"}}}}\n{{\"n\":{n}}}\n");
    }
    good(&s, "POST /i/_bulk?refresh=true", &lines);
    let all = r#"{"query":{"match_all":{}}}"#;
    let seen = good(&s, "POST /i/_search?routing=u1", all)["hits"]["total"]["value"]
        .as_u64()
        .unwrap();
    assert!(seen < 30, "all routings are on one shard");
    let updated = good(&s, "POST /i/_update_by_query?routing=u1&refresh=true", all);
    assert_eq!(updated["updated"], json!(seen));
    let deleted = good(&s, "POST /i/_delete_by_query?routing=u1&refresh=true", all);
    assert_eq!(deleted["deleted"], json!(seen));
    assert_eq!(count(&s, "i"), json!(30 - seen));
    // an index that is not there is left out when the request says so
    let gone = "POST /i,none/_delete_by_query?refresh=true";
    assert_eq!(call(&s, gone, all).0, 404);
    good(&s, &format!("{gone}&ignore_unavailable=true"), all);
    assert_eq!(count(&s, "i"), json!(0));
}

/// `ignore_unavailable=true` with one missing name found nothing in the others.
#[test]
fn a_missing_index_does_not_hide_the_others() {
    let s = crate::oracle::server();
    good(&s, "PUT /i/_doc/1?refresh=true", r#"{"n":1}"#);
    for (e, n) in [("i,none", 1), ("none,i*", 1), ("none", 0), ("none,-i", 0)] {
        let r = good(&s, &format!("GET /{e}/_search?ignore_unavailable=true"), "");
        assert_eq!(r["hits"]["total"]["value"], json!(n), "{e}");
    }
    assert_eq!(call(&s, "GET /i,none/_search", "").0, 404);
}

/// `DELETE /alias` deleted the indices behind the alias.
#[test]
fn an_alias_does_not_delete_its_index() {
    let s = crate::oracle::server();
    for i in ["logs-1", "logs-2", "other"] {
        good(&s, &format!("PUT /{i}"), "");
    }
    good(
        &s,
        "POST /_aliases",
        r#"{"actions":[{"add":{"index":"logs-1","alias":"now"}},{"add":{"index":"other","alias":"logs-x"}}]}"#,
    );
    for line in ["DELETE /now", "DELETE /logs-2,now"] {
        let (status, e) = call(&s, line, "");
        assert_eq!(status, 400, "{line}: {e}");
        assert_eq!(
            e["error"]["reason"],
            json!(
                "The provided expression [now] matches an alias, specify the corresponding concrete indices instead."
            )
        );
    }
    let remove = r#"{"actions":[{"remove_index":{"index":"now"}}]}"#;
    assert_eq!(call(&s, "POST /_aliases", remove).0, 400);
    for i in ["logs-1", "logs-2", "other"] {
        good(&s, &format!("GET /{i}"), "");
    }
    // a wildcard means indices by their names: `logs-x` is an alias
    // (`DELETE` takes a wildcard only where the server is started so)
    let names = |e: &str| -> Vec<String> {
        let l = s.cat().resolve_own(e, true).unwrap();
        l.iter().map(|i| i.name.clone()).collect()
    };
    assert_eq!(names("logs-*"), ["logs-1", "logs-2"]);
    assert_eq!(names("_all"), ["logs-1", "logs-2", "other"]);
    assert_eq!(names("*,-logs-1"), ["logs-2", "other"]);
    assert!(names("no*").is_empty(), "`now` is an alias");
    good(&s, "DELETE /logs-1", "");
    assert_eq!(call(&s, "GET /logs-1", "").0, 404);
    good(&s, "GET /other", "");
    good(&s, "DELETE /other", "");
}

/// An alias put over a field with values hid them for good.
#[test]
fn an_alias_does_not_take_the_place_of_a_field() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /m",
        r#"{"mappings":{"properties":{"price":{"type":"long"},"o":{"properties":{"x":{"type":"long"}}},"cost":{"type":"alias","path":"price"}}}}"#,
    );
    good(&s, "PUT /m/_doc/1?refresh=true", r#"{"price":7,"o":{"x":1}}"#);
    let put = |p: &str| {
        let body = format!(r#"{{"properties":{{"{p}":{{"type":"alias","path":"o.x"}}}}}}"#);
        call(&s, "PUT /m/_mapping", &body)
    };
    let (status, e) = put("price");
    assert_eq!(status, 400, "{e}");
    assert_eq!(
        e["error"]["reason"],
        json!("mapper [price] cannot be changed from type [long] to [alias]")
    );
    assert_eq!(put("o").0, 400);
    good(
        &s,
        "PUT /m/_mapping",
        r#"{"properties":{"cost":{"type":"alias","path":"price"}}}"#,
    );
    let q = r#"{"query":{"term":{"cost":7}}}"#;
    assert_eq!(good(&s, "POST /m/_search", q)["hits"]["total"]["value"], json!(1));
}

/// A script that touched one field rounded the big numbers of all others.
#[test]
fn a_script_keeps_unsigned_longs() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /u",
        r#"{"mappings":{"properties":{"id":{"type":"object","enabled":false},"list":{"type":"object","enabled":false}}}}"#,
    );
    good(
        &s,
        "PUT /u/_doc/1",
        r#"{"id":18446744073709551615,"list":[9223372036854775809],"n":1}"#,
    );
    let script = r#"{"script":"ctx._source.n += 1; ctx._source.same = ctx._source.id == ctx._source.list[0]; ctx._source.text = '' + ctx._source.id"}"#;
    good(&s, "POST /u/_update/1", script);
    let d = good(&s, "GET /u/_doc/1", "")["_source"].clone();
    assert_eq!(
        d,
        json!({"id": u64::MAX, "list": [9223372036854775809u64], "n": 2, "same": false, "text": "18446744073709551615"})
    );
}

/// The answer grew with names times privileges, for every signed-in caller.
#[test]
fn privileges_to_check_are_counted() {
    let list = |n: usize| (0..n).map(|i| format!("a{i}")).collect::<Vec<_>>();
    let body = json!({"application": [{"application": "x", "privileges": list(400), "resources": list(400)}]});
    let s = crate::oracle::server();
    let r = call(&s, "POST /_security/user/_has_privileges", &body.to_string());
    assert!(r.0 >= 400, "{}", r.0);
}

/// The files of a server that was killed: what was written, without the last save of the catalog.
fn restarted(storage: &cdb_common::sync::Arc<dyn cdb_format::storage::Storage>) -> Server {
    let s = crate::oracle::server_on(storage.clone());
    s.load_catalog().unwrap();
    s
}

/// A crash between the first segment with a new field and the next save of the catalog left its column without a
/// name, and the next new field got the column of the old one.
#[test]
fn a_crash_keeps_the_columns_of_new_fields() {
    let storage: cdb_common::sync::Arc<dyn cdb_format::storage::Storage> =
        cdb_common::sync::Arc::new(cdb_format::storage::MemStorage::default());
    let s = crate::oracle::server_on(storage.clone());
    good(&s, "PUT /a/_doc/1?refresh=true", r#"{"first":1}"#);
    good(&s, "PUT /a/_doc/2?refresh=true", r#"{"second":"x","third":[1.5,2.5]}"#);
    good(&s, "PUT /gone", "");
    good(&s, "DELETE /gone", "");
    good(
        &s,
        "PUT /made",
        r#"{"mappings":{"properties":{"k":{"type":"keyword"}}}}"#,
    );
    s.close_data();
    drop(s);
    let s = restarted(&storage);
    assert_eq!(call(&s, "GET /gone", "").0, 404);
    good(&s, "GET /made", "");
    good(&s, "PUT /a/_doc/3?refresh=true", r#"{"fourth":"y"}"#);
    let hits = |q: &str| good(&s, &format!("GET /a/_count?q={q}"), "")["count"].clone();
    for q in ["first:1", "second:x", "third:1.5", "fourth:y", "third:>2"] {
        assert_eq!(hits(q), json!(1), "{q}");
    }
    assert_eq!(hits("fourth:x"), json!(0));
}

/// What nests deeper than the stack goes is refused where it comes in.
#[test]
fn deep_names_scripts_and_bodies_are_refused() {
    let srv = crate::oracle::server();
    let call = |m: &str, p: &str, b: &str| call(&srv, &format!("{m} {p}"), b);
    let dots = vec!["a"; 100_000].join(".");
    let (status, _) = call("PUT", "/d/_doc/1", &format!(r#"{{"{dots}":1}}"#));
    assert_eq!(status, 400);
    let (status, _) = call(
        "PUT",
        "/m",
        &format!(r#"{{"mappings":{{"properties":{{"{dots}":{{"type":"long"}}}}}}}}"#),
    );
    assert_eq!(status, 400);
    // (as Elasticsearch counts them: the root, 19 objects, the field)
    let name = |n: usize| vec!["b"; n].join(".");
    let (status, r) = call("PUT", "/d/_doc/2", &format!(r#"{{"{}":1}}"#, name(20)));
    assert_eq!(status, 201, "{r}");
    let (status, r) = call("PUT", "/d/_doc/3", &format!(r#"{{"c.{}":1}}"#, name(20)));
    assert_eq!(status, 400, "{r}");
    let (status, _) = call("GET", "/d/_mapping", "");
    assert_eq!(status, 200);
    let (status, _) = call(
        "PUT",
        "/_cluster/settings",
        &format!(r#"{{"persistent":{{"logger.{dots}":"x"}}}}"#),
    );
    assert!(status == 200 || status == 400);
    assert_eq!(call("GET", "/_cluster/settings", "").0, 200);
    let sim = format!(
        r#"{{"pipeline":{{"processors":[{{"set":{{"field":"{dots}","value":1}}}}]}},"docs":[{{"_source":{{}}}}]}}"#
    );
    let (_, r) = call("POST", "/_ingest/pipeline/_simulate", &sim);
    assert!(r["docs"][0]["error"].is_object());
    let meta = format!("{}1{}", r#"{"a":"#.repeat(110), "}".repeat(110));
    let (status, _) = call(
        "PUT",
        "/_component_template/x",
        &format!(r#"{{"template":{{}},"_meta":{meta}}}"#),
    );
    assert_eq!(status, 400);
    for (path, q) in [
        ("/_query", format!("ROW x = 1{}", "+1".repeat(100_000))),
        (
            "/_query",
            format!("ROW x = {}1{}", "(".repeat(300), "+1+1+1+1)".repeat(300)),
        ),
        (
            "/_sql",
            format!("SELECT a FROM d WHERE a = 1{}", " OR a = 1".repeat(100_000)),
        ),
        ("/_query", format!("FROM d | EVAL a0 = _x{} | LIMIT 1", "")),
    ] {
        let (status, r) = call("POST", path, &json!({ "query": q }).to_string());
        assert_eq!(status, 400, "{}", &r.to_string()[..r.to_string().len().min(300)]);
    }
    // (columns that use one another: not written out one in another)
    let q = (1..60).fold("FROM d | EVAL x0 = 1".to_string(), |q, i| {
        format!("{q} | EVAL x{i} = x{0} + x{0}", i - 1)
    });
    let (status, r) = call(
        "POST",
        "/_query",
        &json!({"query": format!("{q} | WHERE x59 > 0 | KEEP x59 | LIMIT 1")}).to_string(),
    );
    assert_eq!(status, 200, "{r}");
}

#[test]
fn scripts_free_what_they_nest() {
    let run = |s: &str| crate::painless::compile(s).and_then(|p| p.run(vec![]));
    assert!(run("def l=[]; while(true){l=[[[[l]]]]}").is_err());
    assert!(run("def l=[]; def t=l; while(true){def n=[]; l.add(n); l=n}").is_err());
    let e = run("def m=[:]; for(int i=0;i<100000;i++){def n=[:]; n.put('a',m); m=n} return 1").unwrap_err();
    assert!(e.reason.contains("nested deeper"), "{}", e.reason);
    let e = run("def l=[]; l.add([l]); return 1").unwrap_err();
    assert!(e.reason.contains("self-referencing"), "{}", e.reason);
    assert!(run("def l=[1]; l.addAll(l); return l.size()").is_ok());
    let chain = format!("def n=null; return {}1", "n?:".repeat(20_000));
    assert!(crate::painless::compile(&chain).is_err());
    // (what a list literal takes counts)
    let zeros = vec!["0"; 30_000].join(",");
    let e = run(&format!("def l=[]; while(true){{l.add([{zeros}])}}")).unwrap_err();
    assert!(e.reason.contains("bytes of values"), "{}", e.reason);
}

/// Requests of some bytes that asked for gigabytes or never ended (fourth audit): each has a limit of its own, also
/// where the memory of the process is not measured, as here.
#[test]
fn small_requests_do_not_grow_without_end() {
    let srv = crate::oracle::server();
    let call = |m: &str, p: &str, b: &str| call(&srv, &format!("{m} {p}"), b);
    let refused = |m: &str, p: &str, b: &str, what: &str| {
        let (status, r) = call(m, p, b);
        let text = r.to_string();
        assert!(
            (400..500).contains(&status) && text.contains(what),
            "{p} {}: {status} {}",
            &b[..b.len().min(200)],
            &text[..text.len().min(600)]
        );
    };
    let synonyms: serde_json::Map<String, J> = (0..12)
        .map(|i| {
            (
                format!("s{i}"),
                json!({"type": "synonym", "synonyms": ["a => a a a a a a a a a a"]}),
            )
        })
        .collect();
    let names: Vec<&String> = synonyms.keys().collect();
    let index = json!({
        "settings": {"analysis": {
            "filter": synonyms,
            "analyzer": {
                "bomb": {"tokenizer": "standard", "filter": names},
                "few": {"tokenizer": "standard", "filter": ["s0"]},
                "tr": {"tokenizer": "keyword", "filter": [{"type": "snowball", "language": "Turkish"}]}
            }}},
        "mappings": {"properties": {
            "r": {"type": "long_range"}, "d": {"type": "date"}, "n": {"type": "long"}, "k": {"type": "keyword"},
            "t": {"type": "text"}, "u": {"type": "text"},
            "b": {"type": "text", "analyzer": "bomb"}, "f": {"type": "text", "analyzer": "few"}
        }}
    });
    let mut index = index;
    index["settings"]["analysis"]["filter"]["tr"] = json!({"type": "snowball", "language": "Turkish"});
    index["settings"]["analysis"]["analyzer"]["tr"]["filter"] = json!(["tr"]);
    let (status, r) = call("PUT", "/m", &index.to_string());
    assert_eq!(status, 200, "{r}");
    let doc = json!({"r": {"gte": 100000000000000000i64, "lte": 100000000000000000i64}, "d": "2024-01-01", "n": 1,
        "k": "x", "t": "a ".repeat(3000), "f": "a b"});
    assert_eq!(call("PUT", "/m/_doc/1?refresh=true", &doc.to_string()).0, 201);
    assert_eq!(call("PUT", "/m/_doc/2?refresh=true", r#"{"n":2,"k":"x"}"#).0, 201);

    // analysis: on the write path before the document is acknowledged, and of the text of a query
    refused("PUT", "/m/_doc/3", r#"{"b":"a"}"#, "too much of the text");
    refused(
        "POST",
        "/m/_search",
        r#"{"query":{"match":{"b":"a"}}}"#,
        "too much of the text",
    );
    let long = format!("ev{}", "lerdeki".repeat(300_000));
    let (status, _) = call(
        "POST",
        "/m/_analyze",
        &json!({"analyzer": "tr", "text": long}).to_string(),
    );
    assert!(status == 200 || status == 400);

    let agg = |a: J| json!({"size": 0, "aggs": {"a": a}}).to_string();
    // a step of one above 2^53
    let (status, r) = call(
        "POST",
        "/m/_search",
        &agg(json!({"histogram": {"field": "r", "interval": 1}})),
    );
    assert_eq!(status, 200, "{r}");
    assert_eq!(r["aggregations"]["a"]["buckets"][0]["doc_count"], json!(1));
    // the whole of a long as a span
    let (status, _) = call(
        "POST",
        "/m/_search",
        &agg(json!({"auto_date_histogram": {"field": "d", "buckets": 10, "missing": "-292275055-05-17"}})),
    );
    assert!(status < 500);
    refused(
        "POST",
        "/m/_search",
        &agg(json!({"percentiles": {"field": "n", "percents": vec![1.0; 70_000]}})),
        "the most is",
    );
    refused(
        "POST",
        "/m/_search",
        &agg(json!({"range": {"field": "n", "ranges": vec![json!({}); 70_000]}})),
        "too many buckets",
    );
    for a in [
        json!({"date_histogram": {"field": "d", "fixed_interval": "1d", "format": format!("yyyy{}", "-".repeat(10_000))}}),
        json!({"histogram": {"field": "n", "interval": 1, "format": format!("0{}", "x".repeat(10_000))}}),
    ] {
        refused("POST", "/m/_search", &agg(a), "longer than the limit");
    }
    let q = json!({"query": {"match_all": {}}, "docvalue_fields": [{"field": "d", "format": "-".repeat(10_000)}]});
    refused("POST", "/m/_search", &q.to_string(), "longer than the limit");

    // hits of a group
    let q = json!({"query": {"match": {"t": "a"}},
        "collapse": {"field": "k", "inner_hits": {"name": "x", "size": 1_000_000_000_000u64}}});
    refused("POST", "/m/_search", &q.to_string(), "window is too large");
    let q = json!({"query": {"match_all": {}},
        "collapse": {"field": "k", "inner_hits": {"name": "x", "size": 10_000}}});
    let (status, r) = call("POST", "/m/_search", &q.to_string());
    assert_eq!(status, 200, "{r}");
    assert_eq!(
        r["hits"]["hits"][0]["inner_hits"]["x"]["hits"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    // one field any number of times
    let many = vec!["t"; 100_000];
    let once = call(
        "POST",
        "/m/_search",
        r#"{"query":{"multi_match":{"query":"a","type":"most_fields","fields":["t"]}}}"#,
    )
    .1;
    for typ in ["most_fields", "best_fields", "combined_fields", "cross_fields"] {
        let q = json!({"query": {"multi_match": {"query": "a a a", "type": typ, "fields": many}}});
        let (status, r) = call("POST", "/m/_search", &q.to_string());
        assert_eq!(status, 200, "{typ} {r}");
        assert_eq!(r["hits"]["total"]["value"], json!(1), "{typ}");
    }
    let q = json!({"query": {"multi_match": {"query": "a", "type": "most_fields", "fields": many}}});
    let r = call("POST", "/m/_search", &q.to_string()).1;
    assert_eq!(r["hits"]["max_score"], once["hits"]["max_score"]);
    let q =
        json!({"query": {"more_like_this": {"like": "a a", "min_term_freq": 1, "min_doc_freq": 1, "fields": many}}});
    assert_eq!(call("POST", "/m/_search", &q.to_string()).0, 200);

    // a phrase of more words than the text has, and one that is in it at every place
    for n in [200_000, 2_500, 1_000] {
        let q = json!({"query": {"bool": {"must": {"match_all": {}}, "should": {"match_phrase": {"t": "a ".repeat(n)}}}},
            "highlight": {"fields": {"t": {"number_of_fragments": 0}}}});
        let (status, r) = call("POST", "/m/_search", &q.to_string());
        assert_eq!(status, 200, "{}", &r.to_string()[..300]);
        let marked = r.to_string().contains("<em>");
        assert_eq!(marked, n < 3_000);
    }
    let q =
        json!({"suggest": {"text": "a ".repeat(200_000), "s": {"phrase": {"field": "t", "token_limit": 1_000_000}}}});
    refused("POST", "/m/_search", &q.to_string(), "the most is");

    // strings that multiply
    refused(
        "POST",
        "/_sql",
        r#"{"query":"SELECT COUNT(*), REPLACE(REPEAT('x',1000000),'x',REPEAT('y',1000000)) FROM m"}"#,
        "is not supported",
    );
    let sum = vec!["params.s"; 100].join("+");
    let q = json!({"query": {"script": {"script": {"source": format!("({sum}) == ''"), "params": {"s": "x".repeat(1 << 20)}}}}});
    refused("POST", "/m/_search", &q.to_string(), "larger than the limit");
    let set = json!({"set": {"field": "a", "value": "{{a}}{{a}}"}});
    let sim = json!({"pipeline": {"processors": vec![set; 60]}, "docs": [{"_source": {"a": "xxxxxxxx"}}]});
    let (_, r) = call("POST", "/_ingest/pipeline/_simulate", &sim.to_string());
    assert!(r["docs"][0]["error"]["reason"]
        .as_str()
        .unwrap()
        .contains("more than the limit"));
    let q = json!({"runtime_mappings": {"e": {"type": "long", "script": "for (int i = 0; i < 200; i++) { emit(i) }"}},
        "query": {"match_all": {}}, "sort": ["e"]});
    refused(
        "POST",
        "/m/_search",
        &q.to_string(),
        "maximum number of values allowed is [100]",
    );
    let q = json!({"query": format!("sequence {}", "[any where true]".repeat(300)), "timestamp_field": "d"});
    refused("POST", "/m/_eql/search", &q.to_string(), "the most is");

    // long keys
    let key = "k".repeat(100_000);
    refused(
        "PUT",
        "/m/_doc/9",
        &format!(r#"{{"{key}":[{{}},{{}}]}}"#),
        "longer than the limit",
    );
    // two objects under one key, as before
    assert_eq!(
        call(
            "PUT",
            "/m/_doc/10?refresh=true",
            r#"{"o":[{"p":{"x":1}},{"p":{"x":2}}]}"#
        )
        .0,
        201
    );
    let r = call("POST", "/m/_search", &agg(json!({"sum": {"field": "o.p.x"}}))).1;
    assert_eq!(r["aggregations"]["a"]["value"], json!(3.0));
}

/// The fourth audit: what one value, one mapping or one row may cost.
#[test]
fn values_rows_and_ties_have_limits() {
    let srv = crate::oracle::server();
    let call = |m: &str, p: &str, b: &str| call(&srv, &format!("{m} {p}"), b);
    let index = json!({"mappings": {
        "dynamic_templates": [{"all": {"match": "auto_*", "mapping": {"store": false}}}],
        "properties": {"k": {"type": "keyword"}, "short": {"type": "keyword", "ignore_above": 10},
            "off": {"type": "keyword", "index": false}, "n": {"type": "long"},
            "bare": {"type": "keyword", "index": false, "doc_values": false}}}});
    assert_eq!(call("PUT", "/v", &index.to_string()).0, 200);

    // a term has at most 32,766 bytes
    let long = "x".repeat(32_767);
    let (status, r) = call("PUT", "/v/_doc/1", &json!({"k": long}).to_string());
    assert_eq!(status, 400, "{r}");
    let why = r["error"]["caused_by"]["reason"].as_str().unwrap();
    assert!(
        why.starts_with("Document contains at least one immense term in field=\"k\""),
        "{why}"
    );
    // (nor has a doc value: `off` has these)
    assert_eq!(call("PUT", "/v/_doc/1", &json!({"off": long}).to_string()).0, 400);
    for d in [
        json!({"short": long}),
        json!({"bare": long}),
        json!({"off": &long[1..]}),
        json!({"k": &long[1..]}),
    ] {
        assert_eq!(
            call("PUT", "/v/_doc/1?refresh=true", &d.to_string()).0,
            201 - (d != json!({"short": long})) as u16
        );
    }

    // a dynamic template that names no type: the type of the value
    let d = json!({"auto_s": "a b", "auto_n": 5, "auto_f": 1.5, "auto_b": true});
    assert_eq!(call("PUT", "/v/_doc/2?refresh=true", &d.to_string()).0, 201);
    let r = call("GET", "/v/_mapping", "").1;
    let p = &r["v"]["mappings"]["properties"];
    let types: Vec<&J> = ["auto_s", "auto_n", "auto_f", "auto_b"]
        .iter()
        .map(|f| &p[*f]["type"])
        .collect();
    assert_eq!(json!(types), json!(["text", "long", "float", "boolean"]));

    // every document has a field of its own, and ties of the first sort key are more than are held at once
    let mut bulk = String::new();
    for i in 0..400 {
        bulk += &format!("{{\"index\":{{\"_id\":\"b{i}\"}}}}\n");
        bulk += &format!("{{\"k\":\"t{}\",\"n\":{},\"f{i}\":{i}}}\n", i % 2, (i * 7919) % 400);
    }
    let (status, r) = call("POST", "/v/_bulk?refresh=true", &bulk);
    assert!(status == 200 && r["errors"] == json!(false));
    for i in [0, 199, 399] {
        let q = json!({"query": {"term": {format!("f{i}"): i}}, "docvalue_fields": [format!("f{i}")]});
        let r = call("POST", "/v/_search", &q.to_string()).1;
        assert_eq!(r["hits"]["hits"][0]["_id"], json!(format!("b{i}")));
        assert_eq!(r["hits"]["hits"][0]["fields"][format!("f{i}")], json!([i]));
    }
    for size in [1, 5, 50, 150] {
        let q = json!({"size": size, "query": {"prefix": {"k": "t"}}, "sort": [{"k": "desc"}, {"n": "asc"}]});
        let r = call("POST", "/v/_search", &q.to_string()).1;
        let got: Vec<i64> = (r["hits"]["hits"].as_array().unwrap().iter())
            .map(|h| h["sort"][1].as_i64().unwrap())
            .collect();
        let want: Vec<i64> = (0..400).filter(|n| n % 2 == 1).take(size).collect();
        assert_eq!(got, want, "{size}");
    }

    // time ends within a segment
    let slow = "long x = 0; for (int i = 0; i < 20000; i++) { x += i } emit(x)";
    let q = json!({"timeout": "50ms", "runtime_mappings": {"slow": {"type": "long", "script": slow}},
        "query": {"range": {"slow": {"gte": 0}}}});
    let started = std::time::Instant::now();
    let (status, r) = call("POST", "/v/_search", &q.to_string());
    assert_eq!((status, &r["timed_out"]), (200, &json!(true)), "{r}");
    assert!(started.elapsed().as_secs() < 30);

    // exclusions one after another
    for i in ["w1", "w2"] {
        assert_eq!(call("PUT", &format!("/{i}/_doc/1?refresh=true"), "{}").0, 201);
    }
    let r = call("GET", "/w*,-w1,-w2,v/_count", "").1;
    assert_eq!(r["count"], json!(402));
}

/// A script over all rows of a segment is computed in parallel parts: as one document at a time gives it.
#[test]
fn scripts_over_whole_segments_score_as_row_by_row() {
    let srv = crate::oracle::server();
    let call = |m: &str, p: &str, b: &str| call(&srv, &format!("{m} {p}"), b);
    let index =
        r#"{"settings":{"refresh_interval":-1},"mappings":{"properties":{"n":{"type":"long"},"m":{"type":"long"}}}}"#;
    assert_eq!(call("PUT", "/s", index).0, 200);
    let mut bulk = String::new();
    for i in 0..20_000u64 {
        // (`m`: not in every document)
        let m = if i % 1000 == 7 {
            String::new()
        } else {
            format!(",\"m\":{}", i % 13)
        };
        bulk += &format!(
            "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{}{m}}}\n",
            (i * 7919) % 20_011
        );
    }
    let r = call("POST", "/s/_bulk?refresh=true", &bulk).1;
    assert_eq!(r["errors"], json!(false));
    assert_eq!(call("POST", "/s/_forcemerge?max_num_segments=1", "").0, 200);
    for (lang, src) in [
        ("painless", "Math.log(doc['n'].value + 1) / _score"),
        ("expression", "ln(doc['n'] + 1) * _score + doc['m']"),
    ] {
        for (mode, boost) in [("sum", "multiply"), ("avg", "sum"), ("max", "replace")] {
            // a second function without effect, or a filter for all, takes the general way
            let q = |filter: Option<J>| {
                let mut f = json!({"script_score": {"script": {"source": src, "lang": lang}}, "weight": 1.7});
                if let Some(q) = filter {
                    f["filter"] = q;
                }
                json!({"size": 200, "query": {"function_score": {"query": {"match_all": {}}, "functions": [f],
                    "score_mode": mode, "boost_mode": boost, "max_boost": 12, "boost": 1.3}}})
            };
            let (a, x) = call("POST", "/s/_search", &q(None).to_string());
            let (b, y) = call("POST", "/s/_search", &q(Some(json!({"match_all": {}}))).to_string());
            assert_eq!((a, b), (200, 200), "{x}");
            assert_eq!(x["hits"], y["hits"], "{lang} {mode}");
        }
    }
    for modifier in ["none", "log2p", "sqrt", "reciprocal"] {
        let q = |filter: Option<J>| {
            let mut f =
                json!({"field_value_factor": {"field": "m", "factor": 1.2, "modifier": modifier, "missing": 3}});
            if let Some(q) = filter {
                f["filter"] = q;
            }
            json!({"size": 200, "query": {"function_score": {"query": {"match_all": {}}, "functions": [f],
                "max_boost": 12}}})
        };
        let x = call("POST", "/s/_search", &q(None).to_string());
        let y = call("POST", "/s/_search", &q(Some(json!({"match_all": {}}))).to_string());
        assert_eq!((x.0, y.0), (200, 200), "{}", x.1);
        assert_eq!(x.1["hits"], y.1["hits"], "{modifier}");
    }
    let q = json!({"query": {"function_score": {"query": {"match_all": {}}, "field_value_factor": {"field": "m"}}}});
    let (status, r) = call("POST", "/s/_search", &q.to_string());
    assert!(
        status == 400 && r.to_string().contains("Missing value for field [m]"),
        "{r}"
    );
    // a document without the value: the error of the script, as before
    let q = json!({"query": {"function_score": {"query": {"match_all": {}},
        "script_score": {"script": "doc['m'].value"}}}});
    assert_eq!(call("POST", "/s/_search", &q.to_string()).0, 400);
}

/// A list of no `knn` sections stood in for the query, and the filter of the alias went nowhere.
#[test]
fn an_empty_knn_section_keeps_the_filter_of_an_alias() {
    let s = crate::oracle::server();
    good(&s, "PUT /i", r#"{"mappings":{"properties":{"n":{"type":"long"}}}}"#);
    for n in 0..3 {
        good(
            &s,
            &format!("PUT /i/_doc/{n}?refresh=true"),
            &json!({ "n": n }).to_string(),
        );
    }
    let alias = r#"{"actions":[{"add":{"index":"i","alias":"a","filter":{"term":{"n":1}}}}]}"#;
    good(&s, "POST /_aliases", alias);
    for body in [
        r#"{}"#,
        r#"{"knn":[]}"#,
        r#"{"knn":null}"#,
        r#"{"knn":[],"query":{"match_all":{}}}"#,
        r#"{"knn":[null]}"#,
        r#"{"knn":{}}"#,
        r#"{"knn":"x"}"#,
        r#"{"retriever":{}}"#,
        r#"{"retriever":null}"#,
        r#"{"retriever":[]}"#,
    ] {
        let (status, v) = call(&s, "POST /a/_search", body);
        let hits = v["hits"]["hits"].as_array().cloned().unwrap_or_default();
        assert!(status >= 400 || hits.iter().all(|h| h["_id"] == "1"), "{body}: {v}");
        assert!(status >= 400 || v["hits"]["total"]["value"] == 1, "{body}: {v}");
    }
}

/// `gsub`, `split` and `join` count what they make as they make it, with the results they had.
#[test]
fn processors_give_what_they_gave_piece_by_piece() {
    let s = crate::oracle::server();
    let run = |p: J, doc: J| {
        let body = json!({"pipeline": {"processors": [p]}, "docs": [{"_source": doc}]});
        good(&s, "POST /_ingest/pipeline/_simulate", &body.to_string())["docs"][0]["doc"]["_source"].clone()
    };
    let gsub = |p: &str, r: &str, s: &str| {
        run(
            json!({"gsub": {"field": "a", "pattern": p, "replacement": r}}),
            json!({ "a": s }),
        )["a"]
            .clone()
    };
    assert_eq!(gsub("x", "yy", "axbxc"), "ayybyyc");
    assert_eq!(gsub("x*", "-", "axb"), "-a-b-");
    assert_eq!(gsub("(b)(c)?", "[$1$2]", "abcb"), "a[bc][b]");
    assert_eq!(gsub("q", "$1", "abc"), "abc");
    assert_eq!(gsub("é", "e", "éaé"), "eae");
    let split = |k: bool| {
        let p = json!({"split": {"field": "a", "separator": ",", "preserve_trailing": k}});
        run(p, json!({"a": "1,,2,,"}))["a"].clone()
    };
    assert_eq!(split(true), json!(["1", "", "2", "", ""]));
    assert_eq!(split(false), json!(["1", "", "2"]));
    let join = run(
        json!({"join": {"field": "a", "separator": "-"}}),
        json!({"a": [1, "b", true]}),
    );
    assert_eq!(join["a"], "1-b-true");
}

/// The fifth audit: what one document brings to the mapping, and how long its routing and its text may be.
#[test]
fn documents_that_are_large_in_one_place() {
    let srv = crate::oracle::server();
    let call = |m: &str, p: &str, b: &str| call(&srv, &format!("{m} {p}"), b);

    // a field that a dynamic template makes `binary` is no column, and is in the mapping all the same
    let index = json!({"mappings": {"dynamic_templates": [{"b": {"match": "b_*", "mapping": {"type": "binary"}}}]}});
    assert_eq!(call("PUT", "/d", &index.to_string()).0, 200);
    assert_eq!(call("PUT", "/d/_doc/1?refresh=true", r#"{"b_x": "aGVsbG8="}"#).0, 201);
    let r = call("GET", "/d/_mapping", "").1;
    assert_eq!(r["d"]["mappings"]["properties"]["b_x"]["type"], "binary", "{r}");

    // a routing is a term
    let long = "r".repeat(32_767);
    let (status, r) = call("PUT", &format!("/d/_doc/2?routing={long}"), "{}");
    assert_eq!(status, 400, "{r}");
    let why = r["error"]["reason"].as_str().unwrap_or_default();
    assert!(
        why.starts_with("Document contains at least one immense term in field=\"_routing\""),
        "{r}"
    );
    assert_eq!(call("PUT", &format!("/d/_doc/2?routing={}", &long[1..]), "{}").0, 201);
    assert_eq!(call("POST", "/d/_forcemerge", "").0, 200);
    assert_eq!(call("GET", &format!("/d/_doc/2?routing={}", &long[1..]), "").0, 200);

    // some megabytes of words are indexed whole by a filter that could make a character longer
    let index = json!({"settings": {"analysis": {"analyzer": {
            "a": {"tokenizer": "standard", "filter": ["lowercase", "asciifolding"]}}}},
        "mappings": {"properties": {"t": {"type": "text", "analyzer": "a"}}}});
    assert_eq!(call("PUT", "/a", &index.to_string()).0, 200);
    let text = format!("{}last", "caf\u{e9} noir ".repeat(500_000));
    let (status, r) = call("PUT", "/a/_doc/1?refresh=true", &json!({ "t": text }).to_string());
    assert_eq!(status, 201, "{r}");
    let r = call("GET", "/a/_count?q=t:last", "").1;
    assert_eq!(r["count"], 1, "{r}");
}

/// A field may be called as a query is (as Elasticsearch 9.5.7 answers these).
#[test]
fn fields_named_like_queries() {
    let srv = crate::oracle::server();
    let call = |m: &str, p: &str, b: &str| call(&srv, &format!("{m} {p}"), b);
    let names = ["parent_id", "has_child", "has_parent", "percolate", "rule", "terms"];
    let props: serde_json::Map<String, J> = names
        .iter()
        .map(|n| (n.to_string(), json!({"type": "keyword"})))
        .collect();
    let index = json!({"mappings": {"properties": props}});
    assert_eq!(call("PUT", "/q", &index.to_string()).0, 200);
    let doc: serde_json::Map<String, J> = names.iter().map(|n| (n.to_string(), json!("a"))).collect();
    assert_eq!(
        call("PUT", "/q/_doc/1?refresh=true", &J::Object(doc).to_string()).0,
        201
    );
    for f in names {
        for q in [
            json!({"term": {f: "a"}}),
            json!({"term": {f: {"value": "a"}}}),
            json!({"match": {f: "a"}}),
            json!({"terms": {f: ["a"]}}),
            json!({"prefix": {f: "a"}}),
            json!({"range": {f: {"gte": "a"}}}),
            json!({"bool": {"filter": {"term": {f: "a"}}}}),
            json!({"constant_score": {"filter": {"bool": {"must": [{"wildcard": {f: "a*"}}]}}}}),
        ] {
            let (status, r) = call("POST", "/q/_search", &json!({ "query": q }).to_string());
            assert_eq!((status, &r["hits"]["total"]["value"]), (200, &json!(1)), "{q}: {r}");
        }
    }
}

/// Work that nothing bounded: it ends at the `timeout`, or with an error.
#[test]
fn work_without_an_end_ends() {
    let srv = crate::oracle::server();
    let call = |m: &str, p: &str, b: &J| call(&srv, &format!("{m} {p}"), &b.to_string());
    let quick = |t: std::time::Instant| assert!(t.elapsed().as_secs() < 40, "{:?}", t.elapsed());
    let now = std::time::Instant::now;

    // the runtime fields of the hits
    for i in 0..200 {
        assert_eq!(
            call("PUT", &format!("/w/_doc/{i}"), &json!({"n": [1, 2, 3], "i": i})).0,
            201
        );
    }
    assert_eq!(call("POST", "/w/_refresh", &json!({})).0, 200);
    let slow = json!({"size": 200, "_source": false, "fields": ["r"], "runtime_mappings": {"r": {"type": "long",
        "script": "long s = 0; for (int i = 0; i < 300000; ++i) { s += i } emit(s)"}}});
    let t = now();
    let (status, r) = call("POST", "/w/_search?timeout=1s", &slow);
    assert_eq!((status, &r["timed_out"]), (200, &json!(true)));
    assert!(t.elapsed().as_secs() < 10, "{:?}", t.elapsed());
    let hits = r["hits"]["hits"].as_array().unwrap();
    assert!(
        hits.len() == 200 && hits.iter().all(|h| h.get("_source").is_none()),
        "{}",
        hits[199]
    );
    let t = now();
    let (status, r) = call("POST", "/w/_search", &slow);
    assert_eq!(status, 400, "{r}");
    quick(t);
    let few = json!({"size": 2, "fields": ["r"], "runtime_mappings": {"r": {"type": "long", "script": "emit(7)"}}});
    let r = call("POST", "/w/_search", &few).1;
    assert_eq!(r["hits"]["hits"][1]["fields"]["r"], json!([7]), "{r}");
    // a list of emitted values in itself
    let cycle = json!({"runtime_mappings": {"r": {"type": "long", "script": "emit(__emitted)"}}, "fields": ["r"]});
    assert_eq!(call("POST", "/w/_search", &cycle).0, 400);

    // the combinations of a composite
    let many: Vec<u32> = (0..1000).collect();
    assert_eq!(call("PUT", "/c/_doc/1?refresh=true", &json!({ "n": many })).0, 201);
    let composite = |sources: usize| {
        let s: Vec<J> = (0..sources)
            .map(|i| json!({format!("s{i}"): {"terms": {"field": "n"}}}))
            .collect();
        json!({"size": 0, "aggs": {"c": {"composite": {"size": 3, "sources": s}}}})
    };
    let t = now();
    let (status, r) = call("POST", "/c/_search", &composite(6));
    assert_eq!(status, 400, "{r}");
    quick(t);
    let (status, r) = call("POST", "/c/_search", &composite(2));
    let page = r["aggregations"]["c"]["buckets"].as_array().map(Vec::len);
    assert_eq!((status, page), (200, Some(3)), "{r}");

    // a pipeline
    let inner = json!({"foreach": {"field": "b", "processor": {"gsub": {"field": "t", "pattern": "[xy]z", "replacement": ""}}}});
    let p = json!({"processors": [{"foreach": {"field": "a", "ignore_failure": true, "processor": inner}}]});
    let doc = json!({"a": vec![1; 1000], "b": vec![1; 1000], "t": "x".repeat(1 << 20)});
    let t = now();
    let body = json!({"pipeline": p, "docs": [{ "_source": doc }]});
    let (status, r) = call("POST", "/_ingest/pipeline/_simulate", &body);
    assert_eq!(status, 200);
    assert_eq!(
        r["docs"][0]["error"]["type"], "timeout_exception",
        "{}",
        r["docs"][0]["error"]
    );
    quick(t);
    assert_eq!(call("PUT", "/_ingest/pipeline/p", &p).0, 200);
    let t = now();
    assert!(call("PUT", "/w/_doc/x?pipeline=p", &doc).0 >= 400);
    quick(t);
}
