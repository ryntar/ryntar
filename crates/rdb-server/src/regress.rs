//! Requests that once lost data or went past the permissions: each has a test here.
use crate::api::Server;
use crate::auth::{required_role, Credential, Role};
use crate::http::Request;
use serde_json::{json, Value as J};

pub(crate) fn call(s: &Server, line: &str, body: &str) -> (u16, J) {
    let (method, url) = line.split_once(' ').unwrap();
    let (path, query) = crate::http::parse_target(url);
    let r = s.handle(&Request {
        method: method.into(),
        path,
        query,
        headers: vec![],
        body: body.as_bytes().to_vec(),
    });
    (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
}

pub(crate) fn good(s: &Server, line: &str, body: &str) -> J {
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
    let reader = std::sync::Arc::new(crate::auth::Caller::user(Credential::new("r", "x", Role::Read)));
    let entered = crate::scope::enter(Some(reader));
    for (line, body) in [
        ("POST /x%2F_doc%2F1%3F/_terms_enum", r#"{"field":"k","string":"T"}"#),
        ("POST /x%2F_doc%2F1/_terms_enum", r#"{"field":"k","string":"T"}"#),
        ("POST /x%2F_doc/_terms_enum", r#"{"field":"k","string":"T"}"#),
        ("POST /x%2F_doc/_search/template", r#"{"source":{}}"#),
        ("POST /x%2F_doc/_eql/search", r#"{"query":"any where true"}"#),
        ("POST /x%2F_doc/_validate/query", "{}"),
        ("GET /x%2F_doc/_termvectors/1", ""),
        ("GET /x%2F_doc/_explain/1", r#"{"query":{"match_all":{}}}"#),
        ("POST /x%2F_doc%2F1%3F/_search", "{}"),
    ] {
        let (status, r) = call(&s, line, body);
        let index = crate::http::parse_target(&line.split_once(' ').unwrap().1.replace("%2F", "/")).0;
        let index = &index[1..index.rfind("/_").unwrap()];
        let why = format!("no such index [{index}]");
        assert_eq!((status, &r["error"]["reason"]), (404, &json!(why)), "{line}: {r}");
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

/// The files of a server that was killed: what was written, without the last save of the catalog.
fn restarted(storage: &rdb_common::sync::Arc<dyn rdb_format::storage::Storage>) -> Server {
    let s = crate::oracle::server_on(storage.clone());
    s.load_catalog().unwrap();
    s
}

/// A crash between the first segment with a new field and the next save of the catalog left its column without a
/// name, and the next new field got the column of the old one.
#[test]
fn a_crash_keeps_the_columns_of_new_fields() {
    let storage: rdb_common::sync::Arc<dyn rdb_format::storage::Storage> =
        rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::default());
    let s = crate::oracle::server_on(storage.clone());
    good(&s, "PUT /a", "");
    good(&s, "PUT /gone", "");
    good(&s, "DELETE /gone", "");
    good(
        &s,
        "PUT /made",
        r#"{"mappings":{"properties":{"k":{"type":"keyword"}}}}"#,
    );
    // (last, as all that makes or changes an index saves the catalog)
    good(&s, "PUT /a/_doc/1?refresh=true", r#"{"first":1}"#);
    good(&s, "PUT /a/_doc/2?refresh=true", r#"{"second":"x","third":[1.5,2.5]}"#);
    let saved = String::from_utf8(storage.read_all("catalog.json").unwrap()).unwrap();
    assert!(saved.contains("made") && !saved.contains("third"), "{saved}");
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
        (
            "/_query",
            format!("FROM d | EVAL a0 = 1{} | LIMIT 1", "+a".repeat(100_000)),
        ),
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
    let run = |s: &str| crate::painless::tried(s).and_then(|p| p.run(vec![]));
    assert!(run("def l=[]; while(l != null){l=[[[[l]]]]}").is_err());
    assert!(run("def l=[]; def t=l; while(l != null){def n=[]; l.add(n); l=n}").is_err());
    // (as in Elasticsearch such values may be made; they are refused where one leaves the script)
    let deep = "def m=[:]; for(int i=0;i<100000;i++){def n=[:]; n.put('a',m); m=n} return ";
    assert_eq!(run(&format!("{deep} 1")).unwrap().to_json(), json!(1));
    let v = run(&format!("{deep} m")).and_then(|v| v.checked_json());
    assert!(v.unwrap_err().reason.contains("nested deeper"));
    let e = run("def l=[]; l.add([l]); return l")
        .and_then(|v| v.checked_json())
        .unwrap_err();
    assert!(
        crate::painless::said(&e).contains("self-referencing"),
        "{}",
        crate::painless::said(&e)
    );
    assert!(run("def l=[1]; l.addAll(l); return l.size()").is_ok());
    let chain = format!("def n=null; return {}1", "n?:".repeat(20_000));
    assert!(crate::painless::tried(&chain).is_err());
    // (what a list literal takes counts)
    let zeros = vec!["0"; 5_000].join(",");
    let e = run(&format!("def l=[]; while(l != null){{l.add([{zeros}])}}")).unwrap_err();
    let e = crate::painless::said(&e);
    assert!(e.contains("bytes of values"), "{e}");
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
        let q = match typ {
            "combined_fields" => json!({"query": {typ: {"query": "a a a", "fields": many}}}),
            _ => json!({"query": {"multi_match": {"query": "a a a", "type": typ, "fields": many}}}),
        };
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
    assert!(r["docs"][0]["error"]["reason"].as_str().unwrap().contains("too long"));
    let q = json!({"runtime_mappings": {"e": {"type": "long", "script": "for (int i = 0; i < 200; i++) { emit(i) }"}},
        "query": {"match_all": {}}, "sort": ["e"]});
    refused(
        "POST",
        "/m/_search",
        &q.to_string(),
        "maximum number of values allowed is [100]",
    );
    let q = json!({"query": format!("sequence {}", "[any where true]".repeat(300)), "timestamp_field": "d"});
    refused("POST", "/m/_eql/search", &q.to_string(), "more than [256]");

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

/// The segments of a shard are searched by several threads: the time of a request ends in all of them, and in no other
/// request that shares them.
#[test]
fn the_time_of_a_search_is_its_own_in_every_thread() {
    let s = crate::oracle::server();
    let settings = r#"{"settings":{"refresh_interval":-1,"number_of_replicas":0}}"#;
    good(&s, "PUT /p", settings);
    const SEGMENTS: usize = 9;
    for n in 0..SEGMENTS {
        let lines: String = (0..100)
            .map(|i| format!("{{\"index\":{{}}}}\n{{\"n\":{}}}\n", n * 100 + i))
            .collect();
        good(&s, "POST /p/_bulk?refresh=true", &lines);
    }
    let segments = good(&s, "GET /p/_stats", "")["_all"]["primaries"]["segments"]["count"].clone();
    assert!(
        segments.as_u64() > Some(3),
        "{segments}: nothing is left for the other threads"
    );
    let slow = "long x = 0; for (int i = 0; i < 5000; i++) { x += i } emit(x)";
    let q = |timeout: Option<&str>| {
        let mut q = json!({"runtime_mappings": {"slow": {"type": "long", "script": slow}},
            "query": {"range": {"slow": {"gte": 0}}}, "track_total_hits": true});
        if let Some(t) = timeout {
            q["timeout"] = json!(t);
        }
        q.to_string()
    };
    let done = rdb_common::thread::side_by_side((0..6).collect(), |i| {
        let q = q((i % 2 == 0).then_some("10ms"));
        for _ in 0..2 {
            let r = good(&s, "POST /p/_search", &q);
            assert_eq!(r["timed_out"], json!(i % 2 == 0), "{r}");
            if i % 2 == 1 {
                assert_eq!(r["hits"]["total"]["value"], json!(100 * SEGMENTS), "{r}");
            }
        }
    });
    assert!(done.iter().all(|d| d.is_ok()));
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
    for (fine, body) in [
        (true, r#"{}"#),
        (true, r#"{"knn":[]}"#),
        (false, r#"{"knn":null}"#),
        (true, r#"{"knn":[],"query":{"match_all":{}}}"#),
        (false, r#"{"knn":[null]}"#),
        (false, r#"{"knn":{}}"#),
        (false, r#"{"knn":"x"}"#),
        (false, r#"{"retriever":{}}"#),
        (false, r#"{"retriever":null}"#),
        (false, r#"{"retriever":[]}"#),
    ] {
        let (status, v) = call(&s, "POST /a/_search", body);
        let hits = v["hits"]["hits"].as_array().cloned().unwrap_or_default();
        assert_eq!(status, if fine { 200 } else { 400 }, "{body}: {v}");
        if fine {
            assert!(hits.len() == 1 && hits[0]["_id"] == "1", "{body}: {v}");
            assert_eq!(v["hits"]["total"]["value"], 1, "{body}: {v}");
        }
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
    assert_eq!(gsub("x*", "-", "axb"), "-a--b-");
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

/// Runs processors over one document: its source afterwards, or the error.
fn ingested(s: &Server, processors: J, doc: J) -> J {
    let body = json!({"pipeline": {"processors": processors}, "docs": [{"_source": doc}]});
    let r = good(s, "POST /_ingest/pipeline/_simulate", &body.to_string())["docs"][0].take();
    match r.get("error") {
        Some(e) => e["reason"].clone(),
        None => r["doc"]["_source"].clone(),
    }
}

/// What Elasticsearch 9.5.7 gives for the same requests.
#[test]
fn processors_follow_elasticsearch() {
    let s = crate::oracle::server();
    let run = |p: J, doc: J| ingested(&s, json!([p]), doc);
    // (processor, document, what is there afterwards or the reason of the failure)
    let cases = [
        // templates: escaped for JSON unless they say otherwise, keys too, `null` in a list is printed
        (
            json!({"set": {"field": "x", "value": "{{q}}|{{{q}}}"}}),
            json!({"q": "a\"b"}),
            json!({"q": "a\"b", "x": "a\\\"b|a\"b"}),
        ),
        (
            json!({"set": {"field": "x", "value": "{{q}}", "media_type": "text/plain"}}),
            json!({"q": "a\"b"}),
            json!({"q": "a\"b", "x": "a\"b"}),
        ),
        (
            json!({"set": {"field": "x", "value": {"{{q}}": "{{q}}"}}}),
            json!({"q": "k"}),
            json!({"q": "k", "x": {"k": "k"}}),
        ),
        (
            json!({"set": {"field": "x", "value": "{{l}}"}}),
            json!({"l": ["x", null, 2]}),
            json!({"l": ["x", null, 2], "x": "{0=x, 1=null, 2=2}"}),
        ),
        // paths
        (
            json!({"set": {"field": "", "value": 1}}),
            json!({}),
            json!("path cannot be null nor empty"),
        ),
        (
            json!({"set": {"field": "a..b", "value": 1}}),
            json!({}),
            json!("path [a..b] is not valid"),
        ),
        (json!({"set": {"field": "a.", "value": 1}}), json!({}), json!({"a": 1})),
        (
            json!({"set": {"field": "ctx.a", "value": 1}}),
            json!({}),
            json!({"ctx": {"a": 1}}),
        ),
        (
            json!({"remove": {"field": "a.1"}}),
            json!({"a": [1, 2, 3]}),
            json!({"a": [1, 3]}),
        ),
        (
            json!({"remove": {"keep": ["a.b"]}}),
            json!({"a": {"b": 1, "c": 2}, "d": 3}),
            json!({"a": {"b": 1}}),
        ),
        // what cannot be moved is not lost
        (
            json!({"rename": {"field": "a", "target_field": "b.c", "ignore_failure": true}}),
            json!({"a": 1, "b": 2}),
            json!({"b": 2, "a": 1}),
        ),
        (
            json!({"dot_expander": {"field": "a.b"}}),
            json!({"a.b": 1, "a": {"b": 2}}),
            json!({"a": {"b": [2, 1]}}),
        ),
        (
            json!({"dot_expander": {"field": "*"}}),
            json!({"a.b": 1, "c": {"d.e": 2}}),
            json!({"c": {"d.e": 2}, "a": {"b": 1}}),
        ),
        (
            json!({"dot_expander": {"field": "a.b", "override": true}}),
            json!({"a.b": 1, "a": {"b": 2}}),
            json!({"a": {"b": 1}}),
        ),
        // kv
        (
            json!({"kv": {"field": "m", "field_split": " ", "value_split": "="}}),
            json!({"m": "a=1 b=2 a=3"}),
            json!({"m": "a=1 b=2 a=3", "a": ["1", "3"], "b": "2"}),
        ),
        (
            json!({"kv": {"field": "m", "field_split": "&", "value_split": "=", "strip_brackets": true, "trim_key": " "}}),
            json!({"m": " a =(x)&b=\"y=z\""}),
            json!({"m": " a =(x)&b=\"y=z\"", "a": "x", "b": "y=z"}),
        ),
        (
            json!({"kv": {"field": "m", "field_split": " ", "value_split": "="}}),
            json!({"m": "a"}),
            json!("field [m] does not contain value_split [=]"),
        ),
        // json
        (
            json!({"json": {"field": "f"}}),
            json!({"f": "{} x"}),
            json!("The input {} x is not valid JSON and the strict_json_parsing parameter is true"),
        ),
        (
            json!({"json": {"field": "f", "strict_json_parsing": false}}),
            json!({"f": "1 x"}),
            json!({"f": 1}),
        ),
        (
            json!({"json": {"field": "f", "allow_duplicate_keys": true}}),
            json!({"f": "{\"a\":1,\"a\":2}"}),
            json!({"f": {"a": 2}}),
        ),
        (json!({"json": {"field": "f"}}), json!({"f": ""}), json!({"f": null})),
        (
            json!({"json": {"field": "f", "add_to_root": true, "add_to_root_conflict_strategy": "merge"}}),
            json!({"f": "{\"o\":{\"b\":2}}", "o": {"a": 1}}),
            json!({"f": "{\"o\":{\"b\":2}}", "o": {"a": 1, "b": 2}}),
        ),
        // the rest
        (
            json!({"append": {"field": "a", "copy_from": "b", "ignore_empty_values": true}}),
            json!({"a": [1], "b": [2, null, ""]}),
            json!({"a": [1, 2], "b": [2, null, ""]}),
        ),
        (
            json!({"convert": {"field": "a", "type": "string"}}),
            json!({"a": {"k": 1.5}}),
            json!({"a": "{k=1.5}"}),
        ),
        (
            json!({"gsub": {"field": "a", "pattern": "(b)", "replacement": "$10"}}),
            json!({"a": "abc"}),
            json!({"a": "ab0c"}),
        ),
        (
            json!({"gsub": {"field": "a", "pattern": "b", "replacement": "$1"}}),
            json!({"a": "abc"}),
            json!("No group 1"),
        ),
        (
            json!({"urldecode": {"field": "a"}}),
            json!({"a": "x%4"}),
            json!("URLDecoder: Incomplete trailing escape (%) pattern"),
        ),
        (json!({"bytes": {"field": "a"}}), json!({"a": "-1"}), json!({"a": -1})),
        (
            json!({"csv": {"field": "a", "target_fields": ["x", "y"]}}),
            json!({"a": "1,b\"c"}),
            json!("Illegal character inside unquoted field at 3"),
        ),
        (
            json!({"csv": {"field": "a", "target_fields": ["x", "y"]}}),
            json!({"a": "\"1"}),
            json!("Unmatched quote"),
        ),
        (
            json!({"split": {"field": "a", "separator": ""}}),
            json!({"a": "abc"}),
            json!({"a": ["a", "b", "c"]}),
        ),
        (
            json!({"html_strip": {"field": "a"}}),
            json!({"a": "<p>x &amp; <b>y</b></p>"}),
            json!({"a": "\nx & y\n"}),
        ),
        (
            json!({"foreach": {"field": "o", "processor": {"set": {"field": "_ingest._value", "value": "{{_ingest._key}}{{_ingest._value}}"}}}}),
            json!({"o": {"a": 1, "b": 2}}),
            json!({"o": {"a": "a1", "b": "b2"}}),
        ),
    ];
    for (p, doc, want) in cases {
        assert_eq!(run(p.clone(), doc.clone()), want, "{p} {doc}");
    }
    // dates
    let date = |format: &str, text: &str, zone: &str| {
        run(
            json!({"date": {"field": "t", "formats": [format], "timezone": zone}}),
            json!({ "t": text }),
        )["@timestamp"]
            .clone()
    };
    for (format, text, zone, want) in [
        (
            "d MMM yyyy h:mm a",
            "1 Jul 2024 1:05 PM",
            "UTC",
            "2024-07-01T13:05:00.000Z",
        ),
        (
            "EEE MMM dd HH:mm:ss zzz yyyy",
            "Mon Jul 01 10:00:00 CET 2024",
            "UTC",
            "2024-07-01T08:00:00.000Z",
        ),
        (
            "dd/MMM/yyyy:HH:mm:ss Z",
            "01/Jul/2024:10:00:00 +0200",
            "UTC",
            "2024-07-01T08:00:00.000Z",
        ),
        ("yyyy-DDD", "2024-060", "UTC", "2024-02-29T00:00:00.000Z"),
        (
            "yyyy-MM-dd[ HH:mm]",
            "2024-07-01",
            "Europe/Berlin",
            "2024-07-01T00:00:00.000+02:00",
        ),
        ("yy.M.d", "24.7.1", "UTC", "2024-07-01T00:00:00.000Z"),
        ("TAI64N", "@4000000050d506482dbdf024", "UTC", "2012-12-22T01:00:46.767Z"),
    ] {
        assert_eq!(date(format, text, zone), want, "{format} {text}");
    }
    let year = date("MMM d HH:mm", "Jul 1 10:00", "UTC");
    assert!(!year.as_str().unwrap().starts_with("1970"), "{year}");
}

/// A pipeline that cannot do what it says is refused when it is stored.
#[test]
fn a_pipeline_is_checked_when_it_is_stored() {
    let s = crate::oracle::server();
    for p in [
        json!({"set": {"field": "a", "value": 1, "valeu": 2}}),
        json!({"set": {"field": "a", "value": 1, "override": "yes"}}),
        json!({"set": {"field": "a", "value": "{{#a}}"}}),
        json!({"set": {"field": "a", "value": 1, "if": 5}}),
        json!({"set": {"field": "a", "value": 1, "copy_from": "b"}}),
        json!({"set": {"field": "a", "value": 1, "on_failure": []}}),
        json!({"convert": {"field": "a", "type": "strin"}}),
        json!({"dissect": {"field": "a", "pattern": "abc"}}),
        json!({"foreach": {"field": "a", "processor": {}}}),
        json!({"csv": {"field": "a", "target_fields": ["x"], "separator": "ab"}}),
        json!({"date": {"field": "a", "formats": ["d MMMM"], "locale": "fr"}}),
    ] {
        let body = json!({ "processors": [p] }).to_string();
        let (status, r) = call(&s, "PUT /_ingest/pipeline/p", &body);
        assert_eq!(status, 400, "{body}: {r}");
    }
    let (status, _) = call(&s, "PUT /_ingest/pipeline/p", r#"{"processors":[],"on_failure":[]}"#);
    assert_eq!(status, 400);

    // a version is compared with the one that is there
    let put = |url: &str, v: J| {
        let mut body = json!({"processors": []});
        if !v.is_null() {
            body["version"] = v;
        }
        call(&s, &format!("PUT /_ingest/pipeline/v{url}"), &body.to_string())
    };
    let reason = |r: (u16, J)| (r.0, r.1["error"]["reason"].as_str().unwrap_or("").to_string());
    let (status, why) = reason(put("?if_version=1", J::Null));
    assert_eq!(status, 400);
    assert!(why.ends_with("but no pipeline was found"), "{why}");
    assert_eq!(put("", json!(5)).0, 200);
    assert_eq!(put("?if_version=4", J::Null).0, 400);
    assert_eq!(put("?if_version=5", json!(5)).0, 400);
    assert_eq!(put("?if_version=5", J::Null).0, 200);
    assert_eq!(good(&s, "GET /_ingest/pipeline/v", "")["v"]["version"], 6);
    assert_eq!(put("?if_version=x", J::Null).0, 400);
    assert_eq!(put("", json!("a")).0, 400);
}

/// Of two that change version 1 of a pipeline at the same time one is told that it was changed.
#[test]
fn one_of_two_changes_of_a_version_is_refused() {
    let s = crate::oracle::server();
    for round in 0..20 {
        let url = format!("PUT /_ingest/pipeline/p{round}");
        good(&s, &url, r#"{"version":1,"processors":[]}"#);
        let done: Vec<u16> = rdb_common::thread::scope(|t| {
            let each: Vec<_> = (0..4)
                .map(|i| {
                    let (s, url) = (&s, &url);
                    let body = json!({"description": i.to_string(), "processors": []}).to_string();
                    t.spawn(move || call(s, &format!("{url}?if_version=1"), &body).0)
                })
                .collect();
            each.into_iter().map(|t| t.join().unwrap()).collect()
        });
        assert_eq!(done.iter().filter(|c| **c == 200).count(), 1, "{done:?}");
    }
}

/// The handlers of a failure are told of it, and nothing after them.
#[test]
fn a_failure_is_told_to_its_handlers_only() {
    let s = crate::oracle::server();
    let told = "{{_ingest.on_failure_message}}|{{_ingest.on_failure_processor_type}}|{{_ingest.on_failure_processor_tag}}|{{_ingest.on_failure_pipeline}}";
    let note = json!({"set": {"field": "m", "value": told}});
    let after = json!({"set": {"field": "n", "value": "[{{_ingest.on_failure_message}}]"}});
    let fail = json!({"fail": {"message": "no", "tag": "T", "on_failure": [note]}});
    let r = ingested(&s, json!([fail, after]), json!({}));
    assert_eq!(r, json!({"m": "no|fail|T|_simulate_pipeline", "n": "[]"}));
    // a condition that fails is not handled by its processor
    let set = json!({"set": {"field": "x", "value": 1, "if": "ctx.a.b.c == 1", "ignore_failure": true}});
    let r = ingested(&s, json!([set]), json!({}));
    assert!(r.is_string(), "{r}");
    // and must not change the document; what one processor changed the next condition sees
    let set = json!({"set": {"field": "x", "value": 1, "if": "ctx.y = 1; return true"}});
    let body = json!({"pipeline": {"processors": [set]}, "docs": [{"_source": {}}]});
    let r = good(&s, "POST /_ingest/pipeline/_simulate", &body.to_string());
    assert!(r.to_string().contains("Mutating"), "{r}");
    let set = |f: &str, c: &str| json!({"set": {"field": f, "value": 1, "if": c}});
    let list = json!([
        set("a", "ctx.a == null"),
        set("b", "ctx.a == null"),
        set("c", "ctx.a == 1")
    ]);
    assert_eq!(ingested(&s, list, json!({})), json!({"a": 1, "c": 1}));
}

/// The index a pipeline sends a document to has pipelines of its own.
#[test]
fn a_document_goes_through_the_final_pipeline_of_its_new_index() {
    let s = crate::oracle::server();
    let set = |f: &str, v: &str| json!({"set": {"field": f, "value": v}});
    for (name, p) in [
        ("move", set("_index", "b")),
        ("reroute", json!({"reroute": {"destination": "b"}})),
        ("default", set("default", "ran")),
        ("final", set("final", "ran")),
    ] {
        let url = format!("PUT /_ingest/pipeline/{name}");
        good(&s, &url, &json!({ "processors": [p] }).to_string());
    }
    let b = r#"{"settings":{"index.default_pipeline":"default","index.final_pipeline":"final"}}"#;
    good(&s, "PUT /b", b);
    good(&s, "PUT /f", r#"{"settings":{"index.final_pipeline":"move"}}"#);
    let source = |id: &str| good(&s, &format!("GET /b/_doc/{id}"), "")["_source"].clone();
    good(&s, "PUT /a/_doc/1?pipeline=move", "{}");
    assert_eq!(source("1"), json!({"final": "ran"}));
    good(&s, "PUT /a/_doc/2?pipeline=reroute", "{}");
    assert_eq!(source("2"), json!({"default": "ran", "final": "ran"}));
    // a final pipeline sends nothing elsewhere
    let (status, r) = call(&s, "PUT /f/_doc/3", "{}");
    assert_eq!(
        (status, &r["error"]["type"]),
        (500, &json!("illegal_state_exception")),
        "{r}"
    );
}

/// The fifth audit: what a change of a mapping took and lost, or took and should not have.
#[test]
fn a_mapping_keeps_its_kinds_and_its_parameters() {
    let s = crate::oracle::server();
    let k = json!({"type": "keyword"});
    let object = json!({"properties": {"b": k}});
    let put = |of: &J, then: &J| {
        call(&s, "DELETE /m", "");
        good(
            &s,
            "PUT /m",
            &json!({"mappings": {"properties": {"k": k, "a": of}}}).to_string(),
        );
        let (status, r) = call(&s, "PUT /m/_mapping", &json!({"properties": {"a": then}}).to_string());
        (status, r["error"]["reason"].as_str().unwrap_or("").to_string())
    };
    let mixed = "can't merge a non object mapping [a] with an object mapping";
    let alias = json!({"type": "alias", "path": "k"});
    for (of, then, why) in [
        (&k, &object, mixed),
        (&object, &k, mixed),
        (&json!({"type": "object"}), &k, mixed),
        (&json!({"type": "binary"}), &object, mixed),
        (&object, &json!({"type": "binary"}), mixed),
        (
            &json!({"type": "binary"}),
            &k,
            "mapper [a] cannot be changed from type [binary] to [keyword]",
        ),
        (&json!({"type": "nested"}), &k, mixed),
        (&alias, &k, "Cannot merge a field alias mapping [a]"),
        (
            &k,
            &json!({"type": "keyword", "index": false}),
            "Cannot update parameter [index]",
        ),
        (
            &k,
            &json!({"type": "keyword", "normalizer": "lowercase"}),
            "Cannot update parameter [normalizer]",
        ),
        (
            &json!({"type": "date"}),
            &json!({"type": "date", "format": "yyyy"}),
            "Cannot update parameter [format]",
        ),
    ] {
        let (status, r) = put(of, then);
        assert!(status == 400 && r.contains(why), "{of} {then}: {status} {r}");
    }
    assert_eq!(put(&object, &object).0, 200);
    // (an object that only documents made)
    call(&s, "DELETE /m", "");
    good(&s, "PUT /m/_doc/1?refresh=true", r#"{"a":{"b":1}}"#);
    let (status, _) = call(&s, "PUT /m/_mapping", r#"{"properties":{"a":{"type":"keyword"}}}"#);
    assert_eq!(status, 400);
    good(&s, "PUT /m/_mapping", r#"{"properties":{"c":{"type":"keyword"}}}"#);
    let (status, _) = call(&s, "PUT /m/_mapping", r#"{"properties":{"c.d":{"type":"keyword"}}}"#);
    assert_eq!(status, 400);
    // what may change does, and what is not named any more is gone
    let long = json!({"type": "keyword", "ignore_above": 3, "copy_to": "k", "meta": {"x": "y"}});
    assert_eq!(put(&long, &json!({"type": "keyword", "ignore_above": 10})).0, 200);
    let m = good(&s, "GET /m/_mapping", "")["m"]["mappings"]["properties"]["a"].clone();
    assert_eq!(m, json!({"type": "keyword", "ignore_above": 10}));
    good(&s, "PUT /m/_doc/1?refresh=true", r#"{"a":"abcde"}"#);
    let hits = |q: J| good(&s, "POST /m/_search", &json!({ "query": q }).to_string())["hits"]["total"]["value"].clone();
    assert_eq!(hits(json!({"term": {"a": "abcde"}})), 1);
    assert_eq!(hits(json!({"term": {"k": "abcde"}})), 0);
}

/// An alias of a field has the definition its target has now.
#[test]
fn an_alias_follows_its_target() {
    let s = crate::oracle::server();
    let m = json!({"mappings": {"properties": {"t": {"type": "text"}, "at": {"type": "alias", "path": "t"},
        "v": {"type": "dense_vector"}, "av": {"type": "alias", "path": "v"}}}});
    good(&s, "PUT /m", &m.to_string());
    good(&s, "PUT /m/_doc/1?refresh=true", r#"{"t":"Foo bar","v":[1,2,3]}"#);
    for f in ["v", "av"] {
        let q = json!({"knn": {"field": f, "query_vector": [1, 2, 3], "k": 1, "num_candidates": 5}});
        let r = good(&s, "POST /m/_search", &q.to_string());
        assert_eq!(r["hits"]["hits"][0]["_id"], "1", "{f}: {r}");
    }
    let now = r#"{"properties":{"t":{"type":"text","search_analyzer":"keyword"}}}"#;
    good(&s, "PUT /m/_mapping", now);
    for f in ["t", "at"] {
        let r = good(
            &s,
            "POST /m/_search",
            &json!({"query": {"match": {f: "Foo bar"}}}).to_string(),
        );
        assert_eq!(r["hits"]["total"]["value"], 0, "{f}");
    }
}

/// `{name}` and `{dynamic_type}` stand anywhere in the definition of a dynamic template.
#[test]
fn placeholders_of_dynamic_templates() {
    let s = crate::oracle::server();
    let t = json!({"mappings": {"dynamic_templates": [
        {"all": {"match": "*_x", "mapping": {"type": "{dynamic_type}", "meta": {"{name}": "{dynamic_type}"}}}},
        {"copy": {"match": "c", "mapping": {"type": "keyword", "copy_to": "{name}_all"}}},
        {"lang": {"match": "english", "mapping": {"type": "text", "analyzer": "{name}", "fields": {"{name}_k": {"type": "keyword"}}}}}
    ]}});
    good(&s, "PUT /m", &t.to_string());
    good(
        &s,
        "PUT /m/_doc/1?refresh=true",
        r#"{"s_x":"a","n_x":1.5,"c":"v","english":"running"}"#,
    );
    let p = good(&s, "GET /m/_mapping", "")["m"]["mappings"]["properties"].clone();
    assert_eq!(p["s_x"], json!({"type": "text", "meta": {"s_x": "text"}}));
    assert_eq!(p["n_x"], json!({"type": "float", "meta": {"n_x": "float"}}));
    assert_eq!(p["c"]["copy_to"], json!(["c_all"]));
    assert_eq!(p["english"]["analyzer"], "english");
    assert_eq!(p["english"]["fields"], json!({"english_k": {"type": "keyword"}}));
}

/// Settings of an index: dotted analysis settings are used, normalizers are what they say, the rest is refused.
#[test]
fn settings_are_taken_or_refused() {
    let s = crate::oracle::server();
    let i = json!({"settings": {
            "index.analysis.analyzer.my.type": "custom", "index.analysis.analyzer.my.tokenizer": "whitespace",
            "analysis.normalizer": {"low": {"type": "custom", "filter": "lowercase"}}, "refresh_interval": -1},
        "mappings": {"properties": {"t": {"type": "text", "analyzer": "my"}, "k": {"type": "keyword", "normalizer": "low"}}}});
    good(&s, "PUT /i", &i.to_string());
    good(&s, "PUT /i/_doc/1?refresh=true", r#"{"t":"A-b C","k":"ABC"}"#);
    for q in [json!({"term": {"t": "A-b"}}), json!({"term": {"k": "abc"}})] {
        let r = good(&s, "POST /i/_search", &json!({ "query": q }).to_string());
        assert_eq!(r["hits"]["total"]["value"], 1, "{q}");
    }
    let refused = |line: &str, body: &str, why: &str| {
        let (status, r) = call(&s, line, body);
        assert!(
            status == 400 && r.to_string().contains(why),
            "{line} {body}: {status} {r}"
        );
    };
    refused(
        "PUT /j",
        r#"{"settings":{"refresh_intervall":"1s"}}"#,
        "did you mean [index.refresh_interval]",
    );
    refused(
        "PUT /j",
        r#"{"settings":{"refresh_interval":"soon"}}"#,
        "as a time value",
    );
    refused(
        "PUT /j",
        r#"{"settings":{"sort.field":"nope"}}"#,
        "unknown index sort field",
    );
    let n = r#"{"settings":{"analysis":{"normalizer":{"n":{"type":"custom","char_filter":["x"]}}}}}"#;
    refused("PUT /j", n, "char_filter");
    refused(
        "PUT /i/_settings",
        r#"{"index.codec":"best_compression"}"#,
        "non dynamic",
    );
    refused("PUT /i/_settings", r#"{"index.sort.field":"k"}"#, "cannot be modified");
    refused(
        "PUT /i/_settings",
        r#"{"index.number_of_shards":3}"#,
        "cannot be modified",
    );
    refused(
        "PUT /i/_settings",
        r#"{"index.analysis.analyzer.my.type":"simple"}"#,
        "non dynamic",
    );
    refused(
        "PUT /i/_settings",
        r#"{"foo":1,"refresh_interval":"1s"}"#,
        "unknown setting [index.foo]",
    );
    let t = r#"{"index_patterns":["z*"],"template":{"settings":{"foo":1}}}"#;
    refused("PUT /_index_template/t", t, "unknown setting [index.foo]");
    good(
        &s,
        "PUT /i/_settings",
        r#"{"refresh_interval":"30 s","index.max_terms_count":5}"#,
    );
    good(&s, "PUT /i/_settings", r#"{"index.max_t*":null}"#);
    let r = good(&s, "GET /i/_settings", "");
    let i = &r["i"]["settings"]["index"];
    assert_eq!(
        (&i["refresh_interval"], &i["max_terms_count"]),
        (&json!("30 s"), &J::Null)
    );
    // the analysis of two templates is one
    let c =
        |a: &str| json!({"template": {"settings": {"analysis": {"analyzer": {a: {"type": "simple"}}}}}}).to_string();
    good(&s, "PUT /_component_template/c1", &c("one"));
    good(&s, "PUT /_component_template/c2", &c("two"));
    let t = r#"{"index_patterns":["y*"],"composed_of":["c1","c2"]}"#;
    good(&s, "PUT /_index_template/y", t);
    good(&s, "PUT /y1", "");
    let r = good(&s, "GET /y1/_settings", "");
    let a = &r["y1"]["settings"]["index"]["analysis"]["analyzer"];
    assert!(a["one"].is_object() && a["two"].is_object(), "{r}");
}

fn search(s: &Server, line: &str, body: J) -> J {
    good(s, &format!("POST {line}"), &body.to_string())
}

fn marked(s: &Server, body: J) -> Vec<J> {
    let r = search(s, "/h/_search", body);
    let hits = r["hits"]["hits"].as_array().unwrap();
    hits.iter().map(|h| h["highlight"].clone()).collect()
}

/// Options of a highlighter were taken and left out: the text came unescaped, whole or not at all.
#[test]
fn a_highlighter_does_what_its_options_say() {
    let s = crate::oracle::server();
    let m = r#"{"mappings":{"properties":{"t":{"type":"text"},"u":{"type":"text"}}}}"#;
    good(&s, "PUT /h", m);
    let d = json!({"t": "The <b>quick</b> fox. It ran & hid. Then a lazy dog slept here, for a very long time and so on. A fox, a fox!", "u": "a fox too"});
    good(&s, "PUT /h/_doc/1?refresh=true", &d.to_string());
    let one = |hl: J| marked(&s, json!({"query": {"match": {"t": "fox"}}, "highlight": hl})).remove(0);
    let of = |o: J| one(json!({"fields": {"t": o}}))["t"].clone();
    assert_eq!(
        of(json!({"encoder": "html", "fragment_size": 20})),
        json!([
            "The &lt;b&gt;quick&lt;&#x2F;b&gt; <em>fox</em>.",
            "A <em>fox</em>, a <em>fox</em>!"
        ])
    );
    // short sentences are one fragment, as many as fit
    let short = "The <b>quick</b> <em>fox</em>. It ran & hid.";
    assert_eq!(of(json!({"fragment_size": 40}))[0], short);
    let best = json!({"fragment_size": 20, "order": "score"});
    assert_eq!(of(best)[0], "A <em>fox</em>, a <em>fox</em>!");
    assert_eq!(
        of(json!({"fragment_size": 20, "max_analyzed_offset": 30})),
        json!(["The <b>quick</b> <em>fox</em>."])
    );
    assert_eq!(of(json!({"boundary_scanner": "word"}))[0], "<em>fox</em>");
    assert_eq!(
        of(json!({"tags_schema": "styled", "boundary_scanner": "word"}))[0],
        "<em class=\"hlt1\">fox</em>"
    );
    // what other fields are searched for, and a query of its own
    assert_eq!(one(json!({"fields": {"u": {}}})), J::Null);
    assert_eq!(
        one(json!({"fields": {"u": {"require_field_match": false}}}))["u"][0],
        "a <em>fox</em> too"
    );
    assert_eq!(one(json!({"fields": {"u": {"no_match_size": 3}}}))["u"][0], "a fox");
    let q = json!({"match": {"t": "lazy"}});
    let r = of(json!({"highlight_query": q, "fragment_size": 10, "number_of_fragments": 1}));
    assert!(r[0].as_str().unwrap().contains("<em>lazy</em>"), "{r}");
    for (hl, why) in [
        (json!({"foo": 1}), "unknown field [foo]"),
        (json!({"max_analyzed_offset": 0}), "must be a positive integer, or -1"),
        (
            json!({"number_of_fragments": -1}),
            "[number_of_fragments] must be between",
        ),
        (json!({"boundary_scanner": "chars"}), "Invalid boundary scanner type"),
        (json!({"type": "x"}), "unknown highlighter type [x]"),
    ] {
        let body = json!({"highlight": {"fields": {"t": hl}}}).to_string();
        let (status, r) = call(&s, "POST /h/_search", &body);
        assert_eq!(status, 400, "{r}");
        assert!(r.to_string().contains(why), "{why}: {r}");
    }
    // a text longer than the index allows
    good(&s, "PUT /h/_settings", r#"{"index.highlight.max_analyzed_offset":20}"#);
    let body = r#"{"query":{"match":{"t":"fox"}},"highlight":{"fields":{"t":{}}}}"#;
    let (status, r) = call(&s, "POST /h/_search", body);
    assert_eq!(status, 400);
    assert!(
        r.to_string()
            .contains("exceeds the [index.highlight.max_analyzed_offset]"),
        "{r}"
    );
    // (as far as the index allows: to the first of three)
    let r = of(json!({"max_analyzed_offset": -1}));
    assert_eq!(r.to_string().matches("<em>").count(), 1, "{r}");
}

/// The words of span queries, `intervals` and ranges were not marked; a range over text found nothing.
#[test]
fn positions_and_ranges_are_marked_where_they_match() {
    let s = crate::oracle::server();
    good(&s, "PUT /h", r#"{"mappings":{"properties":{"t":{"type":"text"}}}}"#);
    let d = json!({"t": ["quick a fox", "quick fox b"]});
    good(&s, "PUT /h/_doc/1?refresh=true", &d.to_string());
    let of = |q: J| {
        let hl = json!({"fields": {"t": {"number_of_fragments": 0}}});
        marked(&s, json!({"query": q, "highlight": hl}))
            .pop()
            .map(|h| h["t"].clone())
    };
    let near = json!([{"span_term": {"t": "quick"}}, {"span_term": {"t": "fox"}}]);
    let near = json!({"span_near": {"clauses": near, "slop": 0, "in_order": true}});
    let both = Some(json!(["<em>quick</em> <em>fox</em> b"]));
    assert_eq!(of(near), both);
    let rule = json!({"match": {"query": "quick fox", "max_gaps": 0, "ordered": true}});
    assert_eq!(of(json!({"intervals": {"t": rule}})), both);
    let range = json!({"range": {"t": {"gte": "fo", "lt": "q"}}});
    let foxes = Some(json!(["quick a <em>fox</em>", "quick <em>fox</em> b"]));
    assert_eq!(of(range.clone()), foxes);
    assert_eq!(of(json!({"bool": {"filter": [range.clone()]}})), foxes);
    assert_eq!(of(json!({"query_string": {"query": "t:[FO TO Q}"}})), foxes);
    assert_eq!(of(json!({"bool": {"must_not": [range]}})), None);
    assert_eq!(of(json!({"range": {"t": {"gt": "quick"}}})), None);
}

/// A shard that refuses the request failed the whole search, or was left out without a word.
#[test]
fn a_search_that_fails_on_some_shards_says_so() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /p1",
        r#"{"settings":{"number_of_shards":2},"mappings":{"properties":{"k":{"type":"keyword"},"g":{"type":"geo_point"}}}}"#,
    );
    good(
        &s,
        "PUT /p2",
        r#"{"settings":{"number_of_shards":2},"mappings":{"properties":{"k":{"type":"text"}}}}"#,
    );
    good(&s, "PUT /p1/_doc/1?refresh=true", r#"{"k":"a","g":[1,2]}"#);
    good(&s, "PUT /p2/_doc/2?refresh=true", r#"{"k":"a"}"#);
    let geo = json!({"geo_distance": {"distance": "9km", "g": [1, 2]}});
    for body in [
        json!({"sort": ["k"]}),
        json!({"collapse": {"field": "k"}}),
        json!({"query": geo}),
    ] {
        let r = search(&s, "/p1,p2/_search", body.clone());
        assert_eq!(r["hits"]["hits"].as_array().unwrap().len(), 1, "{r}");
        // (both shards of the index, the one without documents too)
        let sh = &r["_shards"];
        assert_eq!(
            (&sh["total"], &sh["successful"], &sh["failed"]),
            (&json!(4), &json!(2), &json!(2))
        );
        assert_eq!(sh["failures"].as_array().unwrap().len(), 1);
        assert_eq!(sh["failures"][0]["index"], "p2");
        let b = body.to_string();
        let (status, r) = call(&s, "POST /p1,p2/_search?allow_partial_search_results=false", &b);
        assert_eq!(
            (status, &r["error"]["reason"]),
            (400, &json!("Partial shards failure")),
            "{r}"
        );
        let (status, r) = call(&s, "POST /p2/_search", &b);
        assert_eq!(
            (status, &r["error"]["reason"]),
            (400, &json!("all shards failed")),
            "{r}"
        );
    }
    let r = search(&s, "/p1,p2/_count", json!({"query": geo}));
    assert_eq!((&r["count"], &r["_shards"]["failed"]), (&json!(1), &json!(2)));
    let q = json!({"geo_distance": {"distance": "9km", "g": [1, 2], "ignore_unmapped": true}});
    assert_eq!(
        search(&s, "/p1,p2/_search", json!({"query": q}))["_shards"]["failed"],
        0
    );
}

/// The hits of a group were looked for without the rest of the request: its filter, its runtime fields.
#[test]
fn the_hits_of_a_group_are_those_of_the_request() {
    let s = crate::oracle::server();
    let m = r#"{"mappings":{"properties":{"b":{"type":"keyword"},"c":{"type":"keyword"},"x":{"type":"nested"}}}}"#;
    good(&s, "PUT /c", m);
    for i in 0..12 {
        let mut d = json!({"n": i, "c": (["r", "g"][i % 2]), "x": [{"y": i}]});
        if i % 3 > 0 {
            d["b"] = json!(["a", "b"][i % 3 - 1]);
        }
        good(&s, &format!("PUT /c/_doc/{i}"), &d.to_string());
    }
    good(&s, "POST /c/_refresh", "");
    let group = |more: J, line: &str| {
        let inner = json!({"name": "g", "size": 9, "sort": ["n"]});
        let mut body = json!({"collapse": {"field": "b", "inner_hits": inner}, "sort": ["n"]});
        body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let r = search(&s, line, body);
        let ids = |h: &J| {
            let h = h["hits"]["hits"].as_array().unwrap();
            h.iter()
                .map(|h| h["_id"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
                .join(" ")
        };
        let hits = r["hits"]["hits"].as_array().unwrap();
        hits.iter().map(|h| ids(&h["inner_hits"]["g"])).collect::<Vec<_>>()
    };
    let post = json!({"post_filter": {"term": {"c": "r"}}});
    assert_eq!(group(post, "/c/_search"), ["0 6", "2 8", "4 10"]);
    assert_eq!(group(json!({}), "/c/_search?q=n:>5"), ["6 9", "7 10", "8 11"]);
    let r = json!({"runtime_mappings": {"r": {"type": "long", "script": "emit(doc['n'].value * 2)"}}, "query": {"range": {"r": {"gte": 14}}}});
    assert_eq!(group(r, "/c/_search"), ["7 10", "8 11", "9"]);
    let nested = json!({"nested": {"path": "x", "query": {"range": {"x.y": {"gte": 9}}}, "inner_hits": {}}});
    let body = json!({"query": nested, "collapse": {"field": "b", "inner_hits": {"name": "g"}}});
    let r = search(&s, "/c/_search", body);
    let h = &r["hits"]["hits"][0]["inner_hits"];
    assert!(
        h["x"].is_object() && h["g"]["hits"]["hits"][0]["inner_hits"]["x"].is_object(),
        "{r}"
    );
    // a group of documents without the field, and what is refused
    let r = search(&s, "/c/_search", json!({"collapse": {"field": "b"}, "sort": ["n"]}));
    assert_eq!(r["hits"]["hits"][0].get("fields"), None, "{r}");
    for (inner, why) in [
        (json!({"size": 1}), "must have a [name]"),
        (json!({"name": "g", "foo": 1}), "[inner_hits] unknown field [foo]"),
        (
            json!({"name": "g", "collapse": {"field": "c", "inner_hits": {"name": "z"}}}),
            "Invalid token",
        ),
    ] {
        let body = json!({"collapse": {"field": "b", "inner_hits": inner}}).to_string();
        let (status, r) = call(&s, "POST /c/_search", &body);
        assert_eq!(status, 400);
        assert!(r.to_string().contains(why), "{r}");
    }
}

/// Objects in an array of arrays kept what `_source` leaves out.
#[test]
fn source_filters_reach_into_arrays_of_arrays() {
    let s = crate::oracle::server();
    let d = r#"{"a":[[{"x":1,"y":2}],[[{"x":3}],5]],"b":1}"#;
    good(&s, "PUT /c/_doc/1?refresh=true", d);
    let of = |src: J| search(&s, "/c/_search", json!({"_source": src}))["hits"]["hits"][0]["_source"].clone();
    assert_eq!(
        of(json!({"excludes": ["a.x"]})),
        json!({"a": [[{"y": 2}], [5]], "b": 1})
    );
    assert_eq!(of(json!(["a.x"])), json!({"a": [[{"x": 1}], [[{"x": 3}]]]}));
}

/// A runtime field with the name of the field the index is sorted by was not looked at.
#[test]
fn a_runtime_field_hides_the_field_the_index_is_sorted_by() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /c",
        r#"{"settings":{"index.sort.field":"n"},"mappings":{"properties":{"n":{"type":"long"}}}}"#,
    );
    for i in 0..5 {
        good(&s, &format!("PUT /c/_doc/{i}"), &json!({"n": i}).to_string());
    }
    good(&s, "POST /c/_refresh", "");
    let r = json!({"n": {"type": "long", "script": "emit(-params._source.n)"}});
    let r = search(
        &s,
        "/c/_search",
        json!({"runtime_mappings": r, "sort": ["n"], "size": 2}),
    );
    let ids: Vec<&J> = r["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| &h["_id"])
        .collect();
    assert_eq!(ids, ["4", "3"]);
}

/// Runs a statement and gives its types and rows, or the reason it is refused for.
fn sql(s: &crate::api::Server, query: &str) -> Result<(Vec<String>, J), String> {
    let (status, r) = call(s, "POST /_sql", &json!({"query": query}).to_string());
    if status != 200 {
        return Err(r["error"]["reason"].as_str().unwrap_or("").to_string());
    }
    let of = |c: &J| c["type"].as_str().unwrap().to_string();
    Ok((
        r["columns"].as_array().unwrap().iter().map(of).collect(),
        r["rows"].clone(),
    ))
}

/// SQL counted in f64 without types: integers lost digits, sums of nothing were 0, casts kept what does not fit.
#[test]
fn sql_counts_in_the_types_of_its_values() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /q",
        r#"{"mappings":{"properties":{"i":{"type":"integer"},"l":{"type":"long"},"e":{"type":"long"},
            "k":{"type":"keyword"},"t":{"type":"text","fields":{"raw":{"type":"keyword"}}}}}}"#,
    );
    for (id, d) in [
        json!({"i": 2147483647, "l": 9007199254740993_i64, "k": "a", "t": "one two"}),
        json!({"i": 1, "l": 1, "k": "b", "t": "two"}),
    ]
    .iter()
    .enumerate()
    {
        good(&s, &format!("PUT /q/_doc/{id}?refresh=true"), &d.to_string());
    }
    let one = |q: &str| {
        let (types, rows) = sql(&s, q).unwrap_or_else(|e| panic!("{q}: {e}"));
        (types[0].clone(), rows[0][0].clone())
    };
    assert_eq!(
        one("SELECT l FROM q WHERE l = 9007199254740993"),
        ("long".into(), json!(9007199254740993_i64))
    );
    assert_eq!(one("SELECT l + 1 FROM q WHERE i > 1").1, json!(9007199254740994_i64));
    assert_eq!(one("SELECT SUM(e) FROM q").1, J::Null);
    assert_eq!(one("SELECT CAST(2.5 AS INTEGER) FROM q").0, "integer");
    assert_eq!(one("SELECT COUNT(*) FROM q WHERE t.raw = 'two'").1, json!(1));
    for (q, why) in [
        ("SELECT i + 1 FROM q WHERE i > 1", "integer overflow"),
        ("SELECT CASE WHEN i > 1 THEN 1 ELSE 'x' END FROM q", ""),
        ("SELECT K FROM q", "K"),
    ] {
        let e = sql(&s, q).expect_err(q);
        assert!(e.contains(why), "{q}: {e}");
    }
}

/// A statement with a few hundred `OR`s ended the server: every one was a level of the stack.
#[test]
fn long_chains_of_sql_do_not_end_the_server() {
    let s = crate::oracle::server();
    good(&s, "PUT /q/_doc/1?refresh=true", r#"{"i":3}"#);
    let or = vec!["i = 3"; 900].join(" OR ");
    assert_eq!(sql(&s, &format!("SELECT i FROM q WHERE {or}")).unwrap().1, json!([[3]]));
    let sum = vec!["1"; 900].join(" + ");
    assert_eq!(sql(&s, &format!("SELECT i + {sum} FROM q")).unwrap().1, json!([[903]]));
}

/// `fields` gave what the document says, not what the field holds.
#[test]
fn fields_are_presented_as_the_field_has_them() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /p",
        r#"{"mappings":{"properties":{"d":{"type":"date","format":"dd/MM/yyyy"},
            "s":{"type":"scaled_float","scaling_factor":10},"c":{"type":"constant_keyword","value":"z"},
            "a":{"type":"keyword","copy_to":"all"},"all":{"type":"keyword"},"g":{"type":"geo_point"},
            "f":{"type":"float"},"fl":{"type":"flattened"}}}}"#,
    );
    let d = r#"{"d":"31/01/2024","s":1.26,"a":"x","g":"1,2","f":0.1,"fl":{"b":"2","a":"1"}}"#;
    good(&s, "PUT /p/_doc/1?refresh=true", d);
    let hit = |b: J| search(&s, "/p/_search", b)["hits"]["hits"][0]["fields"].clone();
    let f = hit(json!({"fields": ["d", "s", "c", "all", "fl", {"field": "g", "format": "wkt"}]}));
    assert_eq!(
        f,
        json!({"d": ["31/01/2024"], "s": [1.3], "c": ["z"], "all": ["x"], "g": ["POINT (2.0 1.0)"],
               "fl": [{"b": "2", "a": "1"}]})
    );
    let f = hit(json!({"docvalue_fields": ["f", "fl", {"field": "d", "format": "yyyy"}]}));
    assert_eq!(f, json!({"f": [0.10000000149011612], "fl": ["1", "2"], "d": ["2024"]}));
    let b = json!({"fields": [{"field": "a", "format": "x"}]}).to_string();
    assert_eq!(call(&s, "POST /p/_search", &b).0, 400);
}

/// `_mget`, `_explain` and `_termvectors` looked for a document on the shard of its id, whatever its routing.
#[test]
fn documents_are_found_by_their_routing() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /r",
        r#"{"settings":{"number_of_shards":5},"mappings":{"properties":{"t":{"type":"text"},"k":{"type":"keyword","store":true}}}}"#,
    );
    // (each of them on a shard that is not that of its id)
    let mut far = Vec::new();
    for i in 0..12 {
        good(
            &s,
            &format!("PUT /r/_doc/{i}?routing=u{i}"),
            r#"{"t":"red fox","k":"v"}"#,
        );
        if call(&s, &format!("GET /r/_doc/{i}?routing=zz{i}"), "").0 == 404 {
            far.push(i);
        }
    }
    good(&s, "POST /r/_refresh", "");
    assert!(!far.is_empty());
    for i in far {
        let one = |d: J| good(&s, "POST /_mget", &json!({"docs": [d]}).to_string())["docs"][0].clone();
        let d = json!({"_index": "r", "_id": i.to_string(), "routing": format!("u{i}"), "stored_fields": ["k"]});
        assert_eq!(one(d)["fields"], json!({"k": ["v"]}));
        let d = json!({"_index": "r", "_id": i.to_string(), "routing": format!("zz{i}")});
        assert_eq!(one(d)["found"], json!(false));
        let q = r#"{"query":{"match":{"t":"fox"}}}"#;
        let r = good(&s, &format!("GET /r/_explain/{i}?routing=u{i}&_source=true"), q);
        assert_eq!(r["matched"], json!(true), "{r}");
        assert_eq!(call(&s, &format!("GET /r/_explain/{i}?routing=zz{i}"), q).0, 404);
        let r = good(&s, &format!("GET /r/_termvectors/{i}?routing=zz{i}"), "");
        assert_eq!(r["found"], json!(false));
    }
    for (b, why) in [
        (json!({"docs": [{"_id": "1", "nope": 1}]}), "unknown field [nope]"),
        (
            json!({"docs": [{"_index": "r"}, {"_index": "r", "_id": "1"}]}),
            "1: id is missing for doc 0;",
        ),
        (json!({"ids": [["1"]]}), "should only contain ids"),
        (json!({"ids": "1"}), "expected [FIELD_NAME] or [START_ARRAY]"),
    ] {
        let (status, r) = call(&s, "POST /r/_mget", &b.to_string());
        assert_eq!(status, 400, "{r}");
        assert!(r.to_string().contains(why), "{r}");
    }
}

/// `_validate/query` said a query was good when the shards of one index refused it.
#[test]
fn validate_looks_at_every_index() {
    let s = crate::oracle::server();
    good(&s, "PUT /v1", r#"{"mappings":{"properties":{"n":{"type":"integer"}}}}"#);
    good(&s, "PUT /v2", r#"{"mappings":{"properties":{"n":{"type":"keyword"}}}}"#);
    let q = r#"{"query":{"term":{"n":"x"}}}"#;
    let r = good(&s, "GET /v1,v2/_validate/query?explain=true", q);
    assert_eq!(r["valid"], json!(false), "{r}");
    let of = |i: usize| r["explanations"][i]["valid"].clone();
    assert_eq!((of(0), of(1)), (json!(false), json!(true)), "{r}");
    let r = good(&s, "GET /v1/_validate/query", r#"{"query":{"match_all":{}},"size":1}"#);
    assert_eq!(r, json!({"valid": false}));
}

/// An alias with a filter told how often a term is in the documents it hides.
#[test]
fn term_vectors_of_a_filtered_alias_count_nothing() {
    let s = crate::oracle::server();
    good(&s, "PUT /tv/_doc/1?refresh=true", r#"{"t":"red fox","u":"a"}"#);
    good(
        &s,
        "POST /_aliases",
        r#"{"actions":[{"add":{"index":"tv","alias":"mine","filter":{"term":{"u":"b"}}}}]}"#,
    );
    let b = r#"{"doc":{"t":"red"},"fields":["t"],"term_statistics":true}"#;
    let of = |name: &str| good(&s, &format!("POST /{name}/_termvectors"), b)["term_vectors"]["t"].clone();
    assert_eq!(of("tv")["terms"]["red"]["doc_freq"], json!(1));
    let t = of("mine");
    assert_eq!(t.get("field_statistics"), None, "{t}");
    assert_eq!(t["terms"]["red"].get("doc_freq"), None, "{t}");
}

/// `explain` evaluated the whole query over the segment for every hit of the page.
#[test]
fn explain_gives_every_hit_its_own_score() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /x",
        r#"{"mappings":{"properties":{"t":{"type":"text"},"o":{"type":"nested","properties":{"t":{"type":"text"}}}}}}"#,
    );
    for i in 0..30 {
        let t = vec!["red"; i % 5 + 1].join(" ");
        let d = json!({"t": t, "o": [{"t": t}, {"t": "red blue"}]});
        good(&s, &format!("PUT /x/_doc/{i}"), &d.to_string());
        if i % 10 == 9 {
            good(&s, "POST /x/_refresh", "");
        }
    }
    let b = json!({"size": 30, "explain": true, "query": {"bool": {"should": [
        {"match": {"t": "red"}}, {"nested": {"path": "o", "query": {"match": {"o.t": "red"}}}}]}}});
    let r = search(&s, "/x/_search", b);
    let hits = r["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 30);
    for h in hits {
        let (score, value) = (
            h["_score"].as_f64().unwrap(),
            h["_explanation"]["value"].as_f64().unwrap(),
        );
        assert!((score - value).abs() < 1e-5, "{h}");
    }
}

/// The rows of an ES|QL query, or the reason it is refused for.
fn esql(s: &crate::api::Server, query: &str) -> Result<J, String> {
    let (status, r) = call(s, "POST /_query", &json!({"query": query}).to_string());
    match status {
        200 => Ok(r["values"].clone()),
        _ => Err(r["error"]["reason"].as_str().unwrap_or("").to_string()),
    }
}

/// ES|QL read `_source` by the name of the column: a multi-field was null, texts, dates and addresses too, and a value
/// was not the one the index has.
#[test]
fn esql_reads_fields_as_they_are_indexed() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /q",
        r#"{"settings":{"analysis":{"normalizer":{"lo":{"type":"custom","filter":["lowercase"]}}}},
            "mappings":{"properties":{"t":{"type":"text","fields":{"raw":{"type":"keyword"}}},"d":{"type":"date"},
            "ip":{"type":"ip"},"v":{"type":"version"},"f":{"type":"float"},"n":{"type":"keyword","normalizer":"lo"},
            "z":{"type":"keyword","null_value":"none"},"s":{"type":"keyword","ignore_above":2},"ul":{"type":"unsigned_long"},
            "fl":{"type":"flattened"},"r":{"type":"integer_range"},"o":{"properties":{"x":{"type":"keyword"}}}}}}"#,
    );
    let a = r#"{"t":"Red Fox","d":"2024-01-02","ip":"10.0.0.1","v":"1.10.0","f":0.1,"n":"ABC","z":null,"s":"long","ul":5,
                "fl":{"a":1},"r":{"gte":1},"o":[{"x":"in"}]}"#;
    let b = r#"{"t":"blue","d":"2023-01-02","ip":"9.0.0.1","v":"1.9.0"}"#;
    good(&s, "PUT /q/_doc/1", &a.replace('\n', ""));
    good(&s, "PUT /q/_doc/2?refresh=true", b);
    let rows = |q: &str| esql(&s, q).unwrap_or_else(|e| panic!("{q}: {e}"));
    for (q, want) in [
        (
            "FROM q | WHERE t.raw == \"Red Fox\" | KEEP t, t.raw, d, ip, v, f, n, z, s, ul, o.x, r",
            json!([[
                "Red Fox",
                "Red Fox",
                "2024-01-02T00:00:00.000Z",
                "10.0.0.1",
                "1.10.0",
                0.10000000149011612,
                "abc",
                "none",
                null,
                5,
                "in",
                null
            ]]),
        ),
        ("FROM q | SORT ip | KEEP ip", json!([["9.0.0.1"], ["10.0.0.1"]])),
        ("FROM q | SORT v DESC | KEEP v", json!([["1.10.0"], ["1.9.0"]])),
        ("FROM q | WHERE d > \"2023-06-01\" | STATS COUNT(*)", json!([[1]])),
        (
            "FROM q | WHERE ip == \"9.0.0.1\" | EVAL x = TO_STRING(ip) | KEEP x",
            json!([["9.0.0.1"]]),
        ),
        (
            "FROM q | STATS MAX(v), MIN(d), COUNT(t)",
            json!([["1.10.0", "2023-01-02T00:00:00.000Z", 2]]),
        ),
        (
            "FROM q | STATS COUNT(*) BY t.raw | SORT t.raw",
            json!([[1, "Red Fox"], [1, "blue"]]),
        ),
    ] {
        assert_eq!(rows(q), want, "{q}");
    }
    for (q, why) in [
        ("FROM q | SORT fl", "cannot sort on flattened"),
        ("FROM q | SORT r", "unsupported type [integer_range]"),
        ("FROM q | WHERE d > \"x\"", "Cannot convert string [x] to [DATETIME]"),
        ("FROM q | WHERE ip == t", "second argument must also be [ip]"),
    ] {
        let e = esql(&s, q).expect_err(q);
        assert!(e.contains(why), "{q}: {e}");
    }
}

/// A `LIMIT` was cut to 1000 rows, and a condition behind it chose the rows it counted.
#[test]
fn esql_limits_count_the_rows_before_them() {
    let s = crate::oracle::server();
    let lines: String = (0..3000)
        .map(|i| match i % 3 {
            0 => format!("{{\"index\":{{}}}}\n{{\"n\":{i},\"o\":{i}}}\n"),
            _ => format!("{{\"index\":{{}}}}\n{{\"n\":{i}}}\n"),
        })
        .collect();
    good(&s, "POST /q/_bulk?refresh=true", &lines);
    let count = |q: &str| esql(&s, q).unwrap().as_array().unwrap().len();
    assert_eq!(count("FROM q"), 1000);
    assert_eq!(count("FROM q | LIMIT 2500"), 2500);
    assert_eq!(count("FROM q | LIMIT 50000"), 3000);
    assert_eq!(
        esql(&s, "FROM q | LIMIT 50000 | STATS COUNT(*)").unwrap(),
        json!([[3000]])
    );
    let q = "FROM q | LIMIT 9 | WHERE o IS NOT NULL | STATS c = COUNT(*) | WHERE c < 9 | STATS COUNT(*)";
    assert_eq!(esql(&s, q).unwrap(), json!([[1]]));
}

/// Every value that did not convert left a warning with a copy of it.
#[test]
fn esql_keeps_the_warnings_it_gives() {
    let s = crate::oracle::server();
    let long = "x".repeat(5000);
    for i in 0..50 {
        good(
            &s,
            &format!("PUT /q/_doc/{i}"),
            &json!({"k": format!("{i}{long}")}).to_string(),
        );
    }
    good(&s, "POST /q/_refresh", "");
    let b = json!({"query": "FROM q | EVAL p = TO_GEOPOINT(k) | STATS COUNT(p)"}).to_string();
    let r = s.handle(&crate::http::Request {
        method: "POST".into(),
        path: "/_query".into(),
        query: vec![],
        headers: vec![],
        body: b.into_bytes(),
    });
    let warnings: Vec<_> = r.headers.iter().filter(|(k, _)| k == "Warning").collect();
    // (one tells of the limit, one of the failure, the rest why)
    assert_eq!(warnings.len(), 22);
    assert!(warnings.iter().all(|(_, w)| w.len() < 1200));
}

/// A condition on a column of `EVAL` that `KEEP` had moved was looked for at the place its fields had before.
#[test]
fn esql_conditions_follow_the_columns_that_move() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /q",
        r#"{"mappings":{"properties":{"a":{"type":"geo_point"},"b":{"type":"geo_point"},"n":{"type":"integer"}}}}"#,
    );
    good(&s, "PUT /q/_doc/1", r#"{"a":"0,0","b":"50,50","n":1}"#);
    good(&s, "PUT /q/_doc/2?refresh=true", r#"{"a":"50,50","b":"0,0","n":2}"#);
    let near = "ST_DISTANCE(b, TO_GEOPOINT(\"POINT(0 0)\"))";
    for (q, want) in [
        (
            format!("FROM q | EVAL x = {near} | KEEP n, x | WHERE x < 1000 | KEEP n"),
            json!([[2]]),
        ),
        (
            format!("FROM q | EVAL x = {near} | DROP a | WHERE x < 1000 | KEEP n"),
            json!([[2]]),
        ),
        (
            format!("FROM q | EVAL x = {near} | KEEP x, n | SORT x | KEEP n"),
            json!([[2], [1]]),
        ),
        (
            "FROM q | EVAL x = n | KEEP x | SORT x DESC".to_string(),
            json!([[2], [1]]),
        ),
        (
            "FROM q | EVAL n = n + 1, y = n * 2 | KEEP y | STATS SUM(y)".to_string(),
            json!([[10]]),
        ),
    ] {
        assert_eq!(esql(&s, &q).unwrap(), want, "{q}");
    }
}

/// What an EQL search finds: the `n` of the events, of every sequence a list of them.
fn eql(s: &crate::api::Server, index: &str, query: &str, size: usize) -> Result<J, String> {
    let body = json!({"query": query, "size": size}).to_string();
    let (status, r) = call(s, &format!("POST /{index}/_eql/search"), &body);
    if status != 200 {
        return Err(r["error"]["reason"].as_str().unwrap_or("").to_string());
    }
    let ns = |v: &J| {
        v.as_array()
            .unwrap()
            .iter()
            .map(|e| e["_source"]["n"].clone())
            .collect::<J>()
    };
    Ok(match r["hits"].get("sequences") {
        Some(v) => v.as_array().unwrap().iter().map(|s| ns(&s["events"])).collect(),
        None => ns(&r["hits"]["events"]),
    })
}

fn events(s: &crate::api::Server, index: &str, docs: &[(i64, &str, J)]) {
    let map = json!({"mappings": {"properties": {"@timestamp": {"type": "date"}, "n": {"type": "integer"},
        "event": {"properties": {"category": {"type": "keyword"}}}, "u": {"type": "keyword"}, "l": {"type": "long"},
        "t": {"type": "text", "fields": {"raw": {"type": "keyword"}}}, "tt": {"type": "text"}}}});
    good(s, &format!("PUT /{index}"), &map.to_string());
    for (i, (time, category, more)) in docs.iter().enumerate() {
        let mut d = json!({"@timestamp": time * 1000, "event": {"category": category}});
        let more = more.as_object().unwrap().clone();
        d.as_object_mut().unwrap().extend(more);
        good(s, &format!("PUT /{index}/_doc/{i}"), &d.to_string());
    }
    good(s, &format!("POST /{index}/_refresh"), "");
}

/// `head` took the first events of the index, not the earliest; only the last pipe counted, and the `size` cut what
/// the pipes had chosen.
#[test]
fn eql_pipes_apply_in_order() {
    let s = crate::oracle::server();
    let docs: Vec<_> = [5, 3, 1, 4, 2, 6, 8, 7]
        .iter()
        .map(|n| (*n, "p", json!({"n": n})))
        .collect();
    events(&s, "q", &docs);
    for (pipes, size, want) in [
        ("", 3, json!([6, 7, 8])),
        ("| head 3", 10, json!([1, 2, 3])),
        ("| tail 3", 10, json!([6, 7, 8])),
        ("| head 5", 2, json!([1, 2])),
        ("| head 5 | tail 2", 10, json!([4, 5])),
        ("| tail 5 | head 2", 10, json!([4, 5])),
        ("| tail 5 | head 2", 3, json!([6, 7])),
        ("| head 5 | head 3 | tail 2 | head 1", 10, json!([2])),
        ("| head 0", 10, json!([])),
    ] {
        assert_eq!(
            eql(&s, "q", &format!("any where n > 0 {pipes}"), size).unwrap(),
            want,
            "{pipes}"
        );
    }
    for (pipes, size, want) in [
        ("| head 4 | tail 2", 10, json!([[3, 4], [4, 5]])),
        ("| tail 4 | head 2", 10, json!([[4, 5], [5, 6]])),
        ("| head 4", 2, json!([[1, 2], [2, 3]])),
        ("", 1, json!([[7, 8]])),
    ] {
        let q = format!("sequence [any where n > 0] [any where n > 0] {pipes}");
        assert_eq!(eql(&s, "q", &q, size).unwrap(), want, "{pipes}");
    }
    assert!(eql(&s, "q", "any where true | head -1", 10)
        .unwrap_err()
        .contains("positive integer"));
}

/// The functions read `_source` by the name of the field, of candidates found by their `_id` alone, 10,000 at most.
#[test]
fn eql_functions_are_a_condition_of_the_search() {
    let s = crate::oracle::server();
    let a = [
        (
            1,
            "p",
            json!({"n": 1, "u": "abc", "t": "Cmd.exe", "l": 9007199254740993i64}),
        ),
        (
            2,
            "p",
            json!({"n": 2, "u": "Abd", "t": "cmd two", "l": 9007199254740992i64}),
        ),
        (3, "p", json!({"n": 3})),
        (4, "f", json!({"n": 4, "u": ["zz", "ab"]})),
        (5, "p", json!({"n": 5, "u": "a*c"})),
    ];
    events(&s, "a", &a);
    // the same `_id`s in another index, of another category
    events(
        &s,
        "b",
        &[
            (6, "f", json!({"n": 6, "u": "abc"})),
            (7, "f", json!({"n": 7, "u": "abc"})),
        ],
    );
    let found = |index: &str, q: &str| eql(&s, index, q, 10).unwrap_or_else(|e| panic!("{q}: {e}"));
    assert_eq!(found("a,b", "p where length(u) == 3"), json!([1, 2, 5]));
    for (q, want) in [
        // a field in parts of `_source` of another name
        (r#"any where startsWith(t.raw, "Cmd")"#, json!([1])),
        (r#"any where concat(t, "!") == "cmd two!""#, json!([2])),
        // no value: neither equal nor like, and `not` of that holds
        (r#"any where not startsWith(u, "a")"#, json!([2, 3])),
        (r#"any where length(u) != 3"#, json!([3, 4])),
        (r#"any where length(u) == null"#, json!([3])),
        (r#"any where startsWith(u, "a") == null"#, json!([3])),
        // `:` in either case, with wildcards
        (r#"any where concat(u, "x") : "ABCX""#, json!([1])),
        (r#"any where concat(u, "x") : ("A?DX", "z*")"#, json!([2, 4])),
        // any of the values of a field
        (r#"any where concat(u, u) == "abzz""#, json!([4])),
        (r#"any where endsWith(u, "z")"#, json!([4])),
        (r#"any where stringContains(u, "*")"#, json!([5])),
        (r#"any where between(u, "a", "c") == "b""#, json!([1])),
        (r#"any where 2 == length(u) or (n > 4) == true"#, json!([4, 5])),
        // whole numbers beyond the precision of a double
        ("any where l == 9007199254740993", json!([1])),
        ("any where l in (9007199254740992, 1)", json!([2])),
        (r#"any where concat(l) == "9007199254740993""#, json!([1])),
        ("any where l == 99999999999999999999", json!([])),
    ] {
        assert_eq!(found("a", q), want, "{q}");
    }
    for (q, why) in [
        (r#"any where startsWith(n, "5")"#, "must be [string]"),
        ("any where length(u)", "needs to be boolean"),
        (r#"any where startsWith(tt, "x")"#, "No keyword/multi-field"),
        ("any where u == t", "Comparisons against fields"),
        ("any where n : 5", "must be [string]"),
        (r#"any where startsWith(u, null)"#, "cannot be null"),
    ] {
        let e = eql(&s, "a", q, 10).expect_err(q);
        assert!(e.contains(why), "{q}: {e}");
    }
    // the keys of a sequence too
    assert_eq!(
        found("a,b", "sequence by u [any where true] [any where true]"),
        json!([[1, 6], [6, 7]])
    );
    assert_eq!(
        found("a", "sequence by t.raw [any where true] [any where true]"),
        json!([])
    );
    // an event may complete a sequence and end the others
    let q = "sequence by u [any where true] [any where true] until [f where n == 6]";
    assert_eq!(found("a,b", q), json!([[1, 6]]));

    // more events than were looked at, and more comparisons
    let lines: String = (0..12_000)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"@timestamp\":{i},\"n\":{i},\"u\":\"k{i}\"}}\n"))
        .collect();
    good(
        &s,
        "PUT /m",
        r#"{"mappings":{"properties":{"u":{"type":"keyword"},"@timestamp":{"type":"date"}}}}"#,
    );
    good(&s, "POST /m/_bulk?refresh=true", &lines);
    let any: Vec<_> = (0..1000).map(|i| format!("n == {}", 11 * i)).collect();
    let q = format!("any where length(u) == 6 and ({})", any.join(" or "));
    assert_eq!(eql(&s, "m", &q, 3).unwrap(), json!([10967, 10978, 10989]));
}

/// `prefix`, `wildcard`, `regexp` and `fuzzy` compared what they look for as it was written with the terms the
/// normalizer of the field had made; a highlight showed the value as it was before it.
#[test]
fn patterns_go_through_the_normalizer_of_the_field() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /n",
        r#"{"settings":{"analysis":{"normalizer":{"up":{"type":"custom","filter":["trim","uppercase"]}}}},
            "mappings":{"properties":{"k":{"type":"keyword","normalizer":"up"},"w":{"type":"keyword"}}}}"#,
    );
    for (i, v) in ["abc", "abd", "x*y", "a b", "zed"].iter().enumerate() {
        good(&s, &format!("PUT /n/_doc/{i}"), &json!({"k": v, "w": v}).to_string());
    }
    good(&s, "POST /n/_refresh", "");
    // (as a whole query and as a part of another: they are evaluated in different places)
    let found = |q: J| {
        let ids = |q: &J| {
            let r = good(&s, "POST /n/_search", &json!({"query": q, "sort": "w"}).to_string());
            let hits = r["hits"]["hits"].as_array().unwrap().clone();
            let mut ids: Vec<String> = hits.iter().map(|h| h["_id"].as_str().unwrap().to_string()).collect();
            ids.sort();
            ids.join(" ")
        };
        let one = ids(&q);
        assert_eq!(
            one,
            ids(&json!({"bool": {"must_not": {"bool": {"must_not": q}}}})),
            "{q}"
        );
        one
    };
    for (q, want) in [
        (json!({"prefix": {"k": "ab"}}), "0 1"),
        (
            json!({"prefix": {"k": {"value": "Ab", "case_insensitive": true}}}),
            "0 1",
        ),
        (json!({"wildcard": {"k": "a?C"}}), "0"),
        (json!({"wildcard": {"k": "x\\*y"}}), "2"),
        (json!({"wildcard": {"k": "*d"}}), "1 4"),
        (json!({"regexp": {"k": "ab(c|d)"}}), "0 1"),
        (json!({"fuzzy": {"k": "abc"}}), "0 1"),
        (json!({"query_string": {"query": "k:ab* k:zEd~"}}), "0 1 4"),
        (json!({"query_string": {"query": "k:/z.d/"}}), "4"),
        (
            json!({"simple_query_string": {"query": "ab* | zod~1", "fields": ["k"]}}),
            "0 1 4",
        ),
        (json!({"prefix": {"w": "AB"}}), ""),
    ] {
        assert_eq!(found(q.clone()), want, "{q}");
    }
    for q in [
        json!({"prefix": {"k": "aBc"}}),
        json!({"wildcard": {"k": "a*C"}}),
        json!({"fuzzy": {"k": {"value": "abc", "fuzziness": 0}}}),
    ] {
        let body = json!({"query": q, "highlight": {"fields": {"k": {}}}});
        let r = good(&s, "POST /n/_search", &body.to_string());
        assert_eq!(r["hits"]["hits"][0]["highlight"]["k"], json!(["<em>ABC</em>"]), "{q}");
    }
}

/// Parameters `query_string` does not have were taken in silence, and a pattern of fields hid those its value does
/// not fit.
#[test]
fn query_strings_read_fields_and_parameters_as_elasticsearch() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /q",
        r#"{"mappings":{"properties":{"t":{"type":"text"},"i":{"type":"integer"},"o":{"properties":{"x":{"type":"keyword"}}}}}}"#,
    );
    good(&s, "PUT /q/_doc/1", r#"{"t":"red fox","i":3}"#);
    good(&s, "PUT /q/_doc/2?refresh", r#"{"t":"red cat","o":{"x":"y"}}"#);
    let run = |kind: &str, body: J| {
        let (status, r) = call(&s, "POST /q/_search", &json!({"query": {kind: body}}).to_string());
        match status {
            200 => r["hits"]["total"]["value"].to_string(),
            _ => r["error"]["root_cause"][0]["reason"].as_str().unwrap_or("").to_string(),
        }
    };
    let q = |text: &str| run("query_string", json!({"query": text, "default_field": "t"}));
    assert_eq!(q("_id:1"), "1");
    assert_eq!(q("_id:*"), "2");
    assert_eq!(q("_index:q*"), "2");
    assert_eq!(q("_index:z"), "0");
    assert_eq!(q("_exists_:o"), "1");
    assert_eq!(q("_exists_:i*"), "0");
    assert_eq!(q("  "), "0");
    assert_eq!(q("*:a"), "failed to create query: For input string: \"a\"");
    assert!(q("i:3*").starts_with("Can only use prefix queries on keyword, text and wildcard fields"));
    let of = |fields: J, text: &str| run("query_string", json!({"query": text, "fields": fields}));
    assert_eq!(of(json!(["*"]), "red"), "2");
    assert!(of(json!(["i*"]), "red").contains("For input string"));
    let more = |key: &str, v: &str| run("query_string", json!({"query": "red", key: v}));
    assert_eq!(more("analyzer", "zz"), "[query_string] analyzer [zz] not found");
    assert_eq!(more("lokale", "en"), "[query_string] query does not support [lokale]");
    assert_eq!(
        run(
            "simple_query_string",
            json!({"query": "red", "fields": ["t"], "tie_breaker": 1})
        ),
        "[simple_query_string] unsupported field [tie_breaker]"
    );
}

/// A vector whose length does not fit into a float was kept as zeros, and its scores were no numbers; one of a document
/// that was refused gave its field its dimensions.
#[test]
fn vectors_of_infinite_length_are_refused() {
    let s = crate::oracle::server();
    let field = |sim: &str| json!({"type": "dense_vector", "dims": 2, "similarity": sim});
    let map = json!({"mappings": {"properties": {
        "c": field("cosine"), "l": field("l2_norm"), "m": field("max_inner_product"),
        "n": {"type": "dense_vector", "dims": 2, "index": false}, "u": {"type": "dense_vector"}, "i": {"type": "integer"}
    }}});
    good(&s, "PUT /v", &map.to_string());
    let long = "NaN or Infinite magnitude detected";
    for f in ["c", "l", "m", "n"] {
        let (status, r) = call(&s, "PUT /v/_doc/1", &json!({f: [1e20, 1e20]}).to_string());
        let shown = "Preview of invalid vector: [1.0E20, 1.0E20]";
        assert!(
            status == 400 && r.to_string().contains(long) && r.to_string().contains(shown),
            "{f}: {r}"
        );
        good(&s, "PUT /v/_doc/2?refresh=true", &json!({f: [1e19, 1e19]}).to_string());
    }
    let q = json!({"query": {"knn": {"field": "l", "query_vector": [3e38, 3e38]}}});
    let (status, r) = call(&s, "POST /v/_search", &q.to_string());
    assert!(status == 400 && r.to_string().contains(long), "{r}");
    let dims = || good(&s, "GET /v/_mapping", "")["v"]["mappings"]["properties"]["u"]["dims"].clone();
    for body in [
        r#"{"u":[0,0,0]}"#,
        r#"{"u":[1,2,3],"i":"x"}"#,
        r#"{"i":"x","u":[1,2,3]}"#,
    ] {
        assert_eq!((call(&s, "PUT /v/_doc/3", body).0, dims()), (400, J::Null), "{body}");
    }
    good(&s, "PUT /v/_doc/3", r#"{"u":[1,2,3,4]}"#);
    assert_eq!(dims(), 4);
}

/// The first pass of a `knn` section, which finds the nearest documents, lost the shards that failed in it and those
/// that had no time; the vectors were not looked at for the time at all, nor the filters for the limits of a query.
#[test]
fn a_knn_section_tells_of_the_shards_that_failed() {
    let storage: std::sync::Arc<dyn rdb_format::storage::Storage> =
        std::sync::Arc::new(rdb_format::storage::MemStorage::new());
    let s = crate::oracle::server_on(storage.clone());
    let map = r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"v":{"type":"dense_vector","dims":2,
        "similarity":"l2_norm","index_options":{"type":"flat"}},"k":{"type":"keyword"}}}}"#;
    for i in ["a", "b"] {
        good(&s, &format!("PUT /{i}"), map);
        let docs: String = (0..3000)
            .map(|n| format!("{{\"index\":{{\"_id\":\"{n}\"}}}}\n{{\"v\":[{n},1],\"k\":\"{i}\"}}\n"))
            .collect();
        good(&s, &format!("POST /{i}/_bulk?refresh=true"), &docs);
    }
    let section = json!({"field": "v", "query_vector": [7, 1], "k": 3, "num_candidates": 5});
    let bodies = [
        json!({"knn": section}),
        json!({"knn": section, "query": {"term": {"k": "a"}}}),
        json!({"retriever": {"rrf": {"retrievers": [{"knn": section}, {"standard": {"query": {"term": {"k": "a"}}}}]}}}),
    ];
    // the fast way: all are counted, a page is kept
    let q = json!({"query": {"knn": {"field": "v", "query_vector": [7, 1]}}, "size": 3, "track_total_hits": true});
    let r = good(&s, "POST /a/_search", &q.to_string());
    let ids: Vec<&str> = r["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap())
        .collect();
    assert_eq!((ids, &r["hits"]["total"]["value"]), (vec!["7", "6", "8"], &json!(3000)));
    for body in &bodies {
        let mut late = body.clone();
        late["timeout"] = json!("1nanos");
        let r = good(&s, "POST /a/_search", &late.to_string());
        assert_eq!(r["timed_out"], true, "{late}: {r}");
    }
    let uuid = good(&s, "GET /b/_settings", "")["b"]["settings"]["index"]["uuid"].clone();
    let files = storage.list("").unwrap();
    let of_b = |f: &&String| f.contains(uuid.as_str().unwrap()) && f.ends_with("vec");
    let gone: Vec<&String> = files.iter().filter(of_b).collect();
    assert!(!gone.is_empty(), "{files:?}");
    for f in gone {
        storage.delete(f).unwrap();
    }
    // (what was read before is still in the memory)
    good(&s, "POST /_cache/clear", "");
    for body in &bodies {
        let r = good(&s, "POST /a,b/_search", &body.to_string());
        assert_eq!(
            (&r["_shards"]["failed"], &r["_shards"]["successful"]),
            (&json!(1), &json!(1)),
            "{r}"
        );
        assert_eq!(r["_shards"]["failures"][0]["index"], "b", "{r}");
        assert_eq!(r["hits"]["hits"][0]["_index"], "a", "{r}");
    }
    let (status, r) = call(
        &s,
        "POST /a,b/_search?allow_partial_search_results=false",
        &bodies[0].to_string(),
    );
    assert_eq!(status, 503, "{r}");
    let many: Vec<J> = (0..5000).map(|n| json!({"term": {"k": n.to_string()}})).collect();
    let values: Vec<String> = (0..70000).map(|n| n.to_string()).collect();
    for (filter, why) in [
        (json!({"bool": {"should": many}}), "too many nested clauses"),
        (json!({"terms": {"k": values}}), "The number of terms [70000]"),
    ] {
        let mut body = bodies[0].clone();
        body["knn"]["filter"] = filter;
        let (status, r) = call(&s, "POST /a/_search", &body.to_string());
        assert!(status == 400 && r.to_string().contains(why), "{r}");
    }
}

/// `_analyze` reads `normalizer`, the normalizer of a keyword field, and refuses what it does not know.
#[test]
fn analyze_runs_normalizers() {
    let s = crate::oracle::server();
    let body = r#"{"settings":{"analysis":{"normalizer":{"f":{"type":"custom","filter":["asciifolding","lowercase"]}}}},
        "mappings":{"properties":{"k":{"type":"keyword","normalizer":"f"},"n":{"type":"long"}}}}"#;
    good(&s, "PUT /an", body);
    let ask = |path: &str, body: &str| call(&s, &format!("POST {path}"), body);
    for body in [
        r#"{"normalizer":"f","text":["Größe Й","B 😀"]}"#,
        r#"{"field":"k","text":["Größe Й","B 😀"]}"#,
    ] {
        let (_, r) = ask("/an/_analyze", body);
        assert_eq!(
            r["tokens"],
            json!([
                {"token": "grosse й", "start_offset": 0, "end_offset": 7, "type": "word", "position": 0},
                {"token": "b 😀", "start_offset": 8, "end_offset": 12, "type": "word", "position": 1},
            ]),
            "{body}"
        );
    }
    let (_, r) = ask("/an/_analyze", r#"{"field":"nope","text":"A b"}"#);
    assert_eq!(r["tokens"].as_array().unwrap().len(), 2);
    for (path, body) in [
        ("/an/_analyze", r#"{"normalizer":"zz","text":"a"}"#),
        ("/an/_analyze", r#"{"normalizer":"f","analyzer":"standard","text":"a"}"#),
        ("/an/_analyze", r#"{"field":"n","text":"1"}"#),
        ("/_analyze", r#"{"normalizer":"lowercase","text":"a"}"#),
        ("/_analyze", r#"{"text":"a","foo":1}"#),
        ("/_analyze", r#"{"text":"a","explain":true}"#),
        ("/_analyze", r#"{"text":[]}"#),
    ] {
        assert_eq!(ask(path, body).0, 400, "{body}");
    }
}

/// Documents join within their index, whatever the window of clients is, and as many as a list may have.
#[test]
fn joins_stay_within_an_index() {
    let s = crate::oracle::server();
    for i in ["ja", "jb", "jc"] {
        let (field, window) = if i == "jc" { ("other", 10_000) } else { ("j", 2) };
        let body = json!({"settings": {"index.max_result_window": window, "number_of_shards": 1}, "mappings": {"properties": {
            field: {"type": "join", "relations": {"q": "a"}}, "t": {"type": "text"}, "n": {"type": "integer"}}}});
        good(&s, &format!("PUT /{i}"), &body.to_string());
        for q in ["1", "2"] {
            good(
                &s,
                &format!("PUT /{i}/_doc/{q}"),
                &json!({field: "q", "t": "question"}).to_string(),
            );
        }
    }
    let child = |i: &str, field: &str, id: &str, parent: &str, n: usize| {
        let doc = json!({field: {"name": "a", "parent": parent}, "t": "answer", "n": n});
        good(&s, &format!("PUT /{i}/_doc/{id}?routing={parent}"), &doc.to_string());
    };
    (0..4).for_each(|n| child("ja", "j", &format!("a{n}"), "1", n));
    child("jb", "j", "b0", "2", 7);
    child("jc", "other", "c0", "2", 9);
    good(&s, "POST /_refresh", "");
    let ids = |r: &J| {
        let hits = r["hits"]["hits"].as_array().unwrap().iter();
        let mut l: Vec<String> = hits
            .map(|h| format!("{}/{}", h["_index"].as_str().unwrap(), h["_id"].as_str().unwrap()))
            .collect();
        l.sort();
        l
    };
    let search = |body: J| good(&s, "POST /ja,jb,jc/_search?size=2", &body.to_string());
    let ask = |q: J| {
        good(
            &s,
            "POST /ja,jb,jc/_search?size=2",
            &json!({"query": q, "sort": ["_index"]}).to_string(),
        )
    };
    let has = |mode: &str| {
        json!({"has_child": {"type": "a", "query": {"match": {"t": "answer"}}, "score_mode": mode,
        "inner_hits": {"size": 2, "sort": [{"n": "desc"}], "_source": ["n"]}}})
    };
    for mode in ["none", "sum"] {
        let r = ask(has(mode));
        assert_eq!(r["hits"]["total"]["value"], 3, "{mode}: {r}");
        assert_eq!(ids(&r), ["ja/1", "jb/2"]);
        let inner = &r["hits"]["hits"][0]["inner_hits"]["a"]["hits"];
        assert_eq!(inner["total"]["value"], 4);
        assert_eq!(inner["hits"][0]["_source"], json!({"n": 3}));
        assert_eq!(inner["hits"][0]["sort"], json!([3]));
        assert!(inner["hits"][0].get("fields").is_none() && inner["hits"].as_array().unwrap().len() == 2);
    }
    let r = ask(json!({"has_parent": {"parent_type": "q", "query": {"ids": {"values": ["2"]}}, "inner_hits": {}}}));
    assert_eq!(ids(&r), ["jb/b0", "jc/c0"]);
    assert_eq!(
        r["hits"]["hits"][1]["inner_hits"]["q"]["hits"]["hits"][0]["_id"], "2",
        "{r}"
    );
    assert_eq!(
        ids(&ask(json!({"parent_id": {"type": "a", "id": "2"}}))),
        ["jb/b0", "jc/c0"]
    );
    let r = search(
        json!({"size": 0, "aggs": {"i": {"filter": {"terms": {"_index": ["jb", "jc"]}}, "aggs": {
        "c": {"children": {"type": "a"}, "aggs": {"n": {"sum": {"field": "n"}}}}}}}}),
    );
    assert_eq!(
        r["aggregations"]["i"]["c"],
        json!({"doc_count": 2, "n": {"value": 16.0}}),
        "{r}"
    );
}

/// Each index reads the documents with its own mapping, templates do not touch the temporary one, and more queries
/// may match than a `bool` has clauses.
#[test]
fn percolate_reads_documents_as_each_index_does() {
    let s = crate::oracle::server();
    let index = |name: &str, analyzer: &str| {
        let body = json!({"mappings": {"properties": {"q": {"type": "percolator"}, "t": {"type": "text", "analyzer": analyzer}}}});
        good(&s, &format!("PUT /{name}"), &body.to_string());
    };
    index("pa", "standard");
    index("pb", "english");
    good(&s, "PUT /pc", r#"{"mappings":{"properties":{"t":{"type":"text"}}}}"#);
    let mut bulk = String::new();
    for i in 0..2_100 {
        bulk += &format!(
            "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"q\":{{\"match\":{{\"t\":{{\"query\":\"run\",\"boost\":{}}}}}}}}}\n",
            i + 1
        );
    }
    good(&s, "POST /pb/_bulk", &bulk);
    good(&s, "PUT /pa/_doc/a?refresh=true", r#"{"q":{"match":{"t":"run"}}}"#);
    good(&s, "POST /_refresh", "");
    let t = r#"{"index_patterns":["*"],"template":{"aliases":{"all":{}},"settings":{"index.default_pipeline":"none-such"},
        "mappings":{"properties":{"t":{"type":"keyword"}}}}}"#;
    good(&s, "PUT /_index_template/t", t);
    let ask = |target: &str, name: J| {
        let mut p = json!({"field": "q", "documents": [{"t": "running"}, {"t": "x"}, {"t": "runs"}], "boost": 3});
        p["name"] = name;
        good(
            &s,
            &format!("POST /{target}/_search"),
            &json!({"size": 2, "query": {"percolate": p}}).to_string(),
        )
    };
    let r = ask("pa,pb,pc", json!("n"));
    assert_eq!(r["hits"]["total"]["value"], 2_100, "{r}");
    assert_eq!(r["hits"]["hits"][0]["_id"], "2099");
    assert_eq!(
        r["hits"]["hits"][0]["fields"],
        json!({"_percolator_document_slot": [0, 2]})
    );
    assert_eq!(ask("pa", J::Null)["hits"]["total"]["value"], 0);
    let q = r#"{"query":{"percolate":{"field":"q","document":{"t":"a"}}}}"#;
    assert_eq!(call(&s, "POST /pc/_search", q).0, 400);
    assert_eq!(call(&s, "GET /_alias/all", "").0, 404);
}

/// `scripted_metric`: fields named while the script runs, a field that is not there, parameters shared by the buckets.
#[test]
fn a_map_script_names_its_fields_as_it_runs() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /m",
        r#"{"mappings":{"properties":{"n":{"type":"long"},"k":{"type":"keyword"},"t":{"type":"text"}}}}"#,
    );
    for i in 0..3 {
        good(
            &s,
            &format!("PUT /m/_doc/{i}?refresh=true"),
            &format!(r#"{{"n":{i},"k":"k{i}","t":"x"}}"#),
        );
    }
    let ask = |map: &str| {
        let a = json!({"scripted_metric": {"params": {"f": "n", "all": ["n", "k"], "no": "none"}, "init_script": "state.l = []",
            "map_script": map, "combine_script": "return state.l", "reduce_script": "return states"}});
        let body = json!({"size": 0, "aggs": {"a": a, "k": {"terms": {"field": "k"}, "aggs": {"a": a}}}});
        call(&s, "POST /m/_search", &body.to_string())
    };
    for (map, want) in [
        ("state.l.add(doc[params.f].value)", json!([0, 1, 2])),
        ("def f = 'k'; state.l.add(doc[f].value)", json!(["k0", "k1", "k2"])),
        ("def d = doc; state.l.add(d.get('n').size())", json!([1, 1, 1])),
        (
            "for (def f : params.all) { state.l.add(doc[f].size()) }",
            json!([1, 1, 1, 1, 1, 1]),
        ),
        ("state.l.add(doc.containsKey(params.no))", json!([false, false, false])),
        (
            "def f = 't'; state.l.add(doc.containsKey(f))",
            json!([true, true, true]),
        ),
    ] {
        let (st, r) = ask(map);
        assert_eq!(
            (st, &r["aggregations"]["a"]["value"]),
            (200, &json!([want])),
            "{map}: {r}"
        );
    }
    for (map, why) in [
        ("state.l.add(doc['none'].value)", "No field found for [none] in mapping"),
        ("state.l.add(doc['' + 'n'].value)", ""),
        ("state.l.add(doc['n' + 'n'].value)", "neither in the script"),
        ("state.me = state", "self-referencing"),
    ] {
        let (st, r) = ask(map);
        let ok = why.is_empty();
        assert_eq!(st, if ok { 200 } else { 400 }, "{map}: {r}");
        assert!(ok || r.to_string().contains(why), "{map}: {r}");
    }
    // what one bucket does to the parameters, the next does not see
    let r = ask("params.all.add('q'); state.l.add(params.all.size())").1;
    for b in r["aggregations"]["k"]["buckets"].as_array().unwrap() {
        assert_eq!(b["a"]["value"], json!([[3]]), "{r}");
    }
}

/// A map script that adds to a list looks at what it adds, not at the whole list each time.
#[test]
fn a_map_script_does_not_walk_its_state_for_every_row() {
    let p = crate::painless::tried("state.l.add(1)").unwrap();
    let state = crate::painless::V::from_json(&json!({"l": vec![0; 300_000]}));
    let t = std::time::Instant::now();
    for _ in 0..20_000 {
        p.run_on(vec![("state", state.clone())]).unwrap();
    }
    assert!(t.elapsed().as_secs() < 20, "{:?}", t.elapsed());
}

/// `geo_shape` on borders, answers taken from Elasticsearch 9.5.7.
#[test]
fn shapes_meet_and_lie_within_as_in_lucene() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /g",
        r#"{"mappings":{"properties":{"s":{"type":"geo_shape"}}}}"#,
    );
    for (id, wkt) in [
        ("square", "POLYGON((0 0,10 0,10 10,0 10,0 0))"),
        ("part", "POLYGON((0 0,5 0,5 5,0 5,0 0))"),
        ("corner", "POINT(0 0)"),
        ("top", "POINT(5 10)"),
        ("diagonal", "LINESTRING(0 0,10 10)"),
        ("notch", "LINESTRING(2 10,8 10)"),
        ("inhole", "POINT(25 25)"),
        ("holeborder", "POINT(22 25)"),
        ("ring", "POLYGON((20 20,30 20,30 30,20 30,20 20))"),
    ] {
        good(
            &s,
            &format!("PUT /g/_doc/{id}?refresh=true"),
            &json!({ "s": wkt }).to_string(),
        );
    }
    let ask = |relation: &str, wkt: &str| {
        let q =
            json!({"size": 20, "_source": false, "query": {"geo_shape": {"s": {"relation": relation, "shape": wkt}}}});
        let (st, r) = call(&s, "POST /g/_search", &q.to_string());
        let mut ids: Vec<String> = (r["hits"]["hits"].as_array().into_iter().flatten())
            .map(|h| h["_id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        (st, ids.join(" "), r)
    };
    let notched = "POLYGON((0 0,10 0,10 10,8 10,5 5,2 10,0 10,0 0))";
    let holed = "POLYGON((20 20,30 20,30 30,20 30,20 20),(22 22,22 28,28 28,28 22,22 22))";
    assert_eq!(ask("within", notched).1, "corner diagonal notch part");
    assert_eq!(ask("intersects", "POINT(5 10)").1, "notch square top");
    assert_eq!(ask("intersects", holed).1, "ring");
    assert_eq!(ask("within", holed).1, "");
    let (st, _, r) = ask("within", "LINESTRING(0 0,10 10)");
    assert_eq!(st, 400);
    assert!(r.to_string().contains("found an unsupported shape Line"), "{r}");
}

/// Two long borders that go along each other: only edges near each other are compared, by whichever axis they go.
#[test]
fn long_borders_are_compared_where_they_are_near() {
    for turned in [false, true] {
        let comb = |shift: f64| -> Vec<(f64, f64)> {
            let n = 60_000;
            (0..=n)
                .map(|i| {
                    let along = -170.0 + 340.0 * i as f64 / n as f64;
                    let p = (along, shift + if i % 2 == 0 { 0.0 } else { 40.0 });
                    if turned {
                        (p.1, p.0 / 2.0)
                    } else {
                        p
                    }
                })
                .collect()
        };
        let line = |r: Vec<(f64, f64)>| vec![vec![r]];
        let (a, b) = (line(comb(0.0)), line(comb(40.5)));
        let t = std::time::Instant::now();
        assert!(!crate::geo::shapes_intersect(&a, &b, crate::geo::bbox(&b)));
        assert!(t.elapsed().as_secs() < 10, "{turned} {:?}", t.elapsed());
    }
}

/// The bounds of `geo_distance` may be texts; ranges that overlap, have a hole between them or are empty count right.
#[test]
fn distance_ranges_count_by_stretches() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /g",
        r#"{"mappings":{"properties":{"p":{"type":"geo_point"}}}}"#,
    );
    for i in 0..10 {
        good(
            &s,
            &format!("PUT /g/_doc/{i}?refresh=true"),
            &json!({"p": {"lat": i, "lon": 0}}).to_string(),
        );
    }
    let q = json!({"size": 0, "aggs": {"d": {"geo_distance": {"field": "p", "origin": "0,0", "unit": "km", "ranges": [
        {"to": "150"}, {"from": "100", "to": 500}, {"from": 300}, {"from": 700, "to": 700}, {"from": "0", "to": "2000"}]}}}});
    let r = good(&s, "POST /g/_search", &q.to_string());
    let mut got: Vec<(String, i64)> = (r["aggregations"]["d"]["buckets"].as_array().unwrap().iter())
        .map(|b| (b["key"].as_str().unwrap().to_string(), b["doc_count"].as_i64().unwrap()))
        .collect();
    got.sort();
    let want = [
        ("*-150.0", 2),
        ("*-2000.0", 10),
        ("100.0-500.0", 4),
        ("300.0-*", 7),
        ("700.0-700.0", 0),
    ];
    assert_eq!(got, want.map(|(k, n)| (k.to_string(), n)), "{r}");
}

/// Integers divide as integers, a filter by a script sees only what the other clauses leave, and a score cannot be
/// negative or no number.
#[test]
fn scripts_count_as_in_elasticsearch() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /x",
        r#"{"mappings":{"properties":{"n":{"type":"integer"},"d":{"type":"double"}}}}"#,
    );
    for (i, d) in [r#"{"n":7,"d":2.5}"#, r#"{"n":-7}"#, r#"{"n":1,"d":0}"#]
        .iter()
        .enumerate()
    {
        good(&s, &format!("PUT /x/_doc/{i}?refresh=true"), d);
    }
    let field = |src: &str, params: J| {
        let q = json!({"sort": "_doc", "query": {"term": {"n": 7}},
            "script_fields": {"x": {"script": {"source": src, "params": params}}}});
        let (status, r) = call(&s, "POST /x/_search", &q.to_string());
        match status {
            200 => r["hits"]["hits"][0]["fields"]["x"][0].clone(),
            _ => r["error"]["failed_shards"][0]["reason"]["caused_by"]["reason"].clone(),
        }
    };
    for (src, want) in [
        ("doc['n'].value / 2", json!(3)),
        ("doc['n'].value / params.i", json!(3)),
        ("doc['n'].value / params.f", json!(3.5)),
        ("doc['d'].value / 2", json!(1.25)),
        ("doc['d'].value / 0", json!("Infinity")),
        ("doc['n'].value % 4", json!(3)),
        ("doc['n'].value / (params.i - 2)", json!("/ by zero")),
    ] {
        assert_eq!(field(src, json!({"i": 2, "f": 2.0})), want, "{src}");
    }
    // the second document has no `d`: a script that reads it fails where it is asked of that document
    let script = json!({"script": {"script": "doc['d'].value > 1"}});
    let alone = json!({"query": script});
    assert_eq!(call(&s, "POST /x/_search", &alone.to_string()).0, 400);
    let has = json!({"exists": {"field": "d"}});
    for q in [
        json!({"query": {"bool": {"filter": [script, has]}}}),
        json!({"query": {"bool": {"must": [script, has]}}}),
        json!({"query": {"bool": {"filter": [{"bool": {"filter": script}}, has]}}}),
        json!({"query": has, "post_filter": script}),
    ] {
        let r = good(&s, "POST /x/_search", &q.to_string());
        assert_eq!(r["hits"]["total"]["value"], 1, "{q}");
    }
    let q = json!({"size": 0, "query": has, "aggs": {"f": {"filter": script}}});
    let r = good(&s, "POST /x/_search", &q.to_string());
    assert_eq!(r["aggregations"]["f"]["doc_count"], 1);
    let why = |f: J| {
        let q = json!({"query": {"function_score": {"functions": [f]}}});
        let (status, r) = call(&s, "POST /x/_search", &q.to_string());
        assert_eq!(status, 400, "{r}");
        r["error"]["root_cause"][0]["reason"].as_str().unwrap().to_string()
    };
    assert_eq!(
        why(json!({"field_value_factor": {"field": "n"}})),
        "field value function must not produce negative scores, but got: [-7.0] for field value: [-7.0]"
    );
    assert!(why(json!({"weight": -1})).contains("[weight] cannot be negative"));
    assert!(why(json!({"script_score": {"script": "doc['n'].value"}})).contains("must not produce negative scores"));
}

/// Every letter of a date pattern is read and printed, and a number is a text where Elasticsearch takes it for one.
#[test]
fn dates_by_every_format() {
    let s = crate::oracle::server();
    let made = |format: &str| {
        call(&s, "DELETE /x", "");
        let m = json!({"mappings": {"properties": {"t": {"type": "date", "format": format}}}});
        call(&s, "PUT /x", &m.to_string())
    };
    let read = |v: J| {
        let (status, _) = call(&s, "PUT /x/_doc/1?refresh=true", &json!({"t": v}).to_string());
        let q = json!({"docvalue_fields": [{"field": "t", "format": "epoch_millis"}]});
        let r = good(&s, "POST /x/_search", &q.to_string());
        (status < 300).then(|| r["hits"]["hits"][0]["fields"]["t"][0].as_str().unwrap().to_string())
    };
    for (format, text, want) in [
        ("YYYY-'W'ww-e", json!("2024-W03-1"), Some("1705190400000")),
        ("week_date", json!("2020-W53-5"), Some("1609459200000")),
        ("week_date", json!("2021-W53-1"), None),
        ("weekyear_week", json!("2021-W53"), Some("1641168000000")),
        ("ordinal_date", json!("2024-60"), Some("1709164800000")),
        (
            "strict_date_hour_minute",
            json!("2024-01-05T05:06"),
            Some("1704431160000"),
        ),
        ("basic_date_time", json!("20240105T010203.4Z"), Some("1704416523400")),
        ("strict_date", json!("2024-01"), None),
        (
            "yyyy-MM-dd h B",
            json!("2024-01-02 5 in the afternoon"),
            Some("1704214800000"),
        ),
        ("yyyy-MM-dd HH O", json!("2024-01-02 10 GMT+3"), Some("1704178800000")),
        ("yyyy-MM-dd HH xxx", json!("2024-01-02 10 Z"), None),
        ("G yyyy", json!("BC 0001"), Some("-62167219200000")),
        ("yyyyMMdd", json!(20240115), Some("1705276800000")),
        ("epoch_second||epoch_millis", json!(5), Some("5000")),
        ("epoch_second", json!(1.5), Some("1500")),
        (
            "strict_date_optional_time||epoch_millis",
            json!(2024),
            Some("1704067200000"),
        ),
        ("strict_date_optional_time||epoch_millis", json!(20240), Some("20240")),
    ] {
        let (status, r) = made(format);
        assert_eq!(status, 200, "{format}: {r}");
        assert_eq!(read(text.clone()).as_deref(), want, "{format} {text}");
    }
    for bad in ["ddd", "yyyy#", "strict_basic_date", "yyyy||", ""] {
        assert_eq!(made(bad).0, 400, "{bad}");
    }
    made("yyyyMMdd");
    good(&s, "PUT /x/_doc/1?refresh=true", r#"{"t":"20240115"}"#);
    let hits = |q: J| {
        let r = good(&s, "POST /x/_count", &json!({"query": q}).to_string());
        r["count"].as_i64().unwrap()
    };
    // (without a format of the query a number is milliseconds, whatever the field says)
    assert_eq!(hits(json!({"range": {"t": {"gte": 20240116}}})), 1);
    assert_eq!(
        hits(json!({"range": {"t": {"gte": 20240116, "format": "yyyyMMdd"}}})),
        0
    );
    let q = r#"{"size":0,"aggs":{"d":{"date_range":{"field":"t","ranges":[{"from":20240115}]}},
        "h":{"date_histogram":{"field":"t","calendar_interval":"day","format":"yyyy 'Q'Q DDD"}}}}"#;
    let r = good(&s, "POST /x/_search", q);
    assert_eq!(
        r["aggregations"]["d"]["buckets"][0]["from_as_string"], "20240115",
        "{r}"
    );
    assert_eq!(r["aggregations"]["h"]["buckets"][0]["key_as_string"], "2024 Q1 015");
}

/// A runtime field without a script passes over values that are not of its type, and queries inside aggregations know it.
#[test]
fn runtime_fields_read_what_is_there() {
    let s = crate::oracle::server();
    good(&s, "PUT /x", r#"{"mappings":{"dynamic":false}}"#);
    for (i, v) in [json!("abc"), json!("1.5"), json!(true), json!([4, "x", 3]), json!(5)]
        .iter()
        .enumerate()
    {
        let line = format!("PUT /x/_doc/{i}?refresh=true");
        good(&s, &line, &json!({"v": v}).to_string());
    }
    let q = json!({"runtime_mappings": {"v": {"type": "long"}}, "sort": "_doc", "fields": ["v"], "aggs": {
        "s": {"stats": {"field": "v"}},
        "f": {"filter": {"range": {"v": {"gte": 3}}}},
        "g": {"filters": {"filters": {"a": {"term": {"v": 5}}, "b": {"bool": {"must_not": {"exists": {"field": "v"}}}}}}}}});
    let r = good(&s, "POST /x/_search", &q.to_string());
    let hits = r["hits"]["hits"].as_array().unwrap();
    let got: Vec<&J> = hits.iter().map(|h| &h["fields"]["v"]).collect();
    assert_eq!(got, [&J::Null, &json!([1]), &J::Null, &json!([3, 4]), &json!([5])]);
    let a = &r["aggregations"];
    assert_eq!(
        (a["s"]["count"].as_i64(), a["s"]["sum"].as_f64()),
        (Some(4), Some(13.0))
    );
    assert_eq!(a["f"]["doc_count"], 2);
    assert_eq!(a["g"]["buckets"], json!({"a": {"doc_count": 1}, "b": {"doc_count": 2}}));
}

/// The layers of a template are joined as Elasticsearch joins them: a field is replaced, an object keeps its fields,
/// dynamic templates are joined by their names, an alias is defined as a whole.
#[test]
fn layers_of_a_template() {
    let s = crate::oracle::server();
    let made = |a: J, b: J| {
        for i in ["DELETE /tp-1", "DELETE /_index_template/t"] {
            call(&s, i, "");
        }
        good(&s, "PUT /_component_template/a", &json!({"template": a}).to_string());
        good(&s, "PUT /_component_template/b", &json!({"template": b}).to_string());
        good(
            &s,
            "PUT /_index_template/t",
            r#"{"index_patterns":"tp-*","composed_of":["a","b"]}"#,
        );
        good(&s, "PUT /tp-1", "");
        good(&s, "GET /tp-1", "")["tp-1"].take()
    };
    let fields = |a: J, b: J| {
        made(
            json!({"mappings": {"properties": a}}),
            json!({"mappings": {"properties": b}}),
        )["mappings"]["properties"]
            .take()
    };
    let long = || json!({"type": "long"});
    let keyword = || json!({"type": "keyword"});
    assert_eq!(
        fields(
            json!({"m": {"type": "date", "format": "yyyy"}}),
            json!({"m": keyword()})
        ),
        json!({"m": keyword()})
    );
    assert_eq!(
        fields(json!({"m": keyword()}), json!({"m": {"properties": {"a": long()}}})),
        json!({"m": {"properties": {"a": long()}}})
    );
    assert_eq!(
        fields(
            json!({"m": {"properties": {"a": long(), "b": long()}}}),
            json!({"m.a": keyword()})
        ),
        json!({"m": {"properties": {"a": keyword(), "b": long()}}})
    );
    assert_eq!(
        fields(
            json!({"m": {"type": "nested", "properties": {"a": long()}}}),
            json!({"m": {"properties": {"b": long()}}})
        ),
        json!({"m": {"properties": {"a": long(), "b": long()}}})
    );
    let dynamic = |l: J| json!({"mappings": {"dynamic_templates": l}});
    let of = |to: &str, m: J| json!({"match": to, "mapping": m});
    let got = made(
        dynamic(json!([{"x": of("a*", keyword())}, {"y": of("b*", long())}])),
        dynamic(json!([{"z": of("c*", long())}, {"x": of("d*", long())}])),
    );
    assert_eq!(
        got["mappings"]["dynamic_templates"],
        json!([{"x": of("d*", long())}, {"y": of("b*", long())}, {"z": of("c*", long())}])
    );
    let got = made(
        json!({"aliases": {"al": {"filter": {"term": {"a": 1}}, "routing": "1"}}, "settings": {"refresh_interval": "5s"}}),
        json!({"aliases": {"al": {}}, "settings": {"refresh_interval": null}}),
    );
    assert_eq!(got["aliases"], json!({"al": {}}));
    assert!(got["settings"]["index"].get("refresh_interval").is_none(), "{got}");
}

/// What no index can be made of is refused when the template is put, not at the first document months later.
#[test]
fn templates_are_checked_when_they_are_put() {
    let s = crate::oracle::server();
    let status = |line: &str, b: J| call(&s, line, &b.to_string()).0;
    for t in [
        json!({"mappings": {"properties": {"a": {"type": "nosuch"}}}}),
        json!({"mappings": {"foo": 1}}),
        json!({"mappings": {"properties": [1]}}),
        json!({"mappings": {"properties": {"a": {"type": "text", "analyzer": "zz"}}}}),
        json!({"settings": {"analysis": {"analyzer": {"x": {"type": "custom", "tokenizer": "nope"}}}}}),
        json!({"settings": {"index.mapping.total_fields.limit": 1},
            "mappings": {"properties": {"a": {"type": "long"}, "b": {"type": "long"}}}}),
        json!({"aliases": {"al": {"filter": {"nosuch": {}}}}}),
        json!({"mappings": {"runtime": {"r": {"type": "long"}}}}),
    ] {
        let mut legacy = t.clone();
        legacy["index_patterns"] = json!(["q-*"]);
        assert_eq!(status("PUT /_template/t", legacy), 400, "{t}");
        assert_eq!(status("PUT /_component_template/t", json!({"template": t})), 400, "{t}");
        let whole = json!({"index_patterns": ["q-*"], "template": t});
        assert_eq!(status("PUT /_index_template/t", whole), 400, "{t}");
    }
    for b in [
        json!({"index_patterns": ["q", null]}),
        json!({"index_patterns": ["q"], "composed_of": {"a": 1}}),
        json!({"index_patterns": ["q"], "composed_of": "zz"}),
        json!({"index_patterns": ["q"], "foo": 1}),
        json!({"index_patterns": ["q"], "template": 3}),
        json!({"index_patterns": ["q"], "version": "x"}),
        json!({"index_patterns": ["q"], "data_stream": {}, "template": {"lifecycle": {"data_retention": "x"}}}),
    ] {
        assert_eq!(status("PUT /_index_template/t", b.clone()), 400, "{b}");
    }
    // a component that would break a template it is a part of
    let of = |t: J| json!({"template": {"mappings": {"properties": t}}});
    let analyzer = json!({"template": {"settings": {"analysis": {"analyzer": {"y": {"type": "standard"}}}}}});
    good(&s, "PUT /_component_template/c", &analyzer.to_string());
    let mut t = of(json!({"b": {"type": "text", "analyzer": "y"}}));
    t["index_patterns"] = json!("q-*");
    t["composed_of"] = json!("c");
    good(&s, "PUT /_index_template/t", &t.to_string());
    let (status, r) = call(&s, "PUT /_component_template/c", r#"{"template":{}}"#);
    assert_eq!(status, 400);
    let why = r["error"]["reason"].as_str().unwrap();
    assert!(
        why.starts_with("updating component template [c] results in invalid composable template [t]"),
        "{why}"
    );
    // one that may be missing; no index of a write alone
    good(
        &s,
        "PUT /_index_template/w",
        r#"{"index_patterns":["w-*"],"composed_of":["zz"],"ignore_missing_component_templates":["zz"],"allow_auto_create":false}"#,
    );
    assert_eq!(call(&s, "PUT /w-1/_doc/1", r#"{"a":1}"#).0, 404);
    good(&s, "PUT /w-1", "");
    good(&s, "PUT /w-1/_doc/1", r#"{"a":1}"#);
}

/// The name of a data stream is that of nothing else, and it keeps its template.
#[test]
fn names_of_data_streams() {
    let s = crate::oracle::server();
    good(&s, "PUT /ds-a", "");
    good(&s, "PUT /x", r#"{"aliases":{"ds-b":{}}}"#);
    good(
        &s,
        "PUT /_index_template/t",
        r#"{"index_patterns":["ds-*"],"data_stream":{}}"#,
    );
    for n in ["ds-a", "ds-b", "ds-A", "ds-a,b"] {
        assert_eq!(call(&s, &format!("PUT /_data_stream/{n}"), "").0, 400, "{n}");
    }
    good(&s, "PUT /_data_stream/ds-c", "");
    assert_eq!(
        call(&s, "PUT /_index_template/t", r#"{"index_patterns":["ds-*"]}"#).0,
        400
    );
    assert_eq!(call(&s, "DELETE /_index_template/t", "").0, 400);
    assert!(s.create_index_inner("ds-c", &J::Null).is_err());
    good(&s, "DELETE /_data_stream/ds-c", "");
    good(&s, "DELETE /_index_template/t", "");
}

/// An alias that says its only index is not written to has nothing to roll over.
#[test]
fn rollover_needs_a_write_index() {
    let s = crate::oracle::server();
    good(&s, "PUT /r-000001", r#"{"aliases":{"r":{"is_write_index":false}}}"#);
    assert_eq!(call(&s, "POST /r/_rollover", "").0, 400);
    assert!(good(&s, "GET /_alias/r", "")["r-000001"].is_object());
}

/// Lookups are resolved wherever a query may stand, and a missing index is an error.
#[test]
fn lookups_in_every_query() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /x",
        r#"{"mappings":{"properties":{"k":{"type":"keyword"},"n":{"type":"long"},"b":{"type":"text"},
        "v":{"type":"dense_vector","dims":2},"o":{"type":"nested","properties":{"k":{"type":"keyword"},"n":{"type":"long"}}}}}}"#,
    );
    good(&s, "PUT /l/_doc/1?refresh=true", r#"{"ks":["a","b"]}"#);
    for (i, k) in ["a", "b", "c"].iter().enumerate() {
        let d =
            json!({"k": k, "n": i, "b": format!("red {k}"), "v": [1, i], "o": [{"k": k, "n": i}, {"k": "z", "n": 9}]});
        good(&s, &format!("PUT /x/_doc/{i}?refresh=true"), &d.to_string());
    }
    let run = |index: &str| {
        let of = json!({"index": index, "id": 1, "path": "ks"});
        let q = json!({"terms": {"k": of}});
        let mut deep = q.clone();
        for _ in 0..29 {
            deep = json!({"bool": {"filter": [deep]}});
        }
        let knn = json!({"field": "v", "query_vector": [1, 2], "k": 3, "num_candidates": 10, "filter": q});
        [
            json!({"query": deep}),
            json!({"knn": knn}),
            json!({"knn": [knn]}),
            json!({"size": 0, "aggs": {"a": {"adjacency_matrix": {"filters": {"f": q}}}}}),
            json!({"size": 0, "aggs": {"a": {"significant_terms": {"field": "k", "min_doc_count": 1, "background_filter": q}}}}),
            json!({"query": {"match": {"b": "red"}}, "highlight": {"fields": {"b": {
                "highlight_query": {"terms": {"b": of}}}}}}),
            json!({"sort": [{"o.n": {"nested": {"path": "o", "filter": {"terms": {"o.k": of}}}}}]}),
        ]
        .map(|b| (call(&s, "POST /x/_search", &b.to_string()), b))
    };
    let missing = json!(i64::MAX);
    for (i, ((status, r), b)) in run("l").into_iter().enumerate() {
        assert_eq!(status, 200, "{b}: {r}");
        match i {
            0..=2 => assert_eq!(r["hits"]["hits"].as_array().unwrap().len(), 2, "{b}: {r}"),
            3 => assert_eq!(r["aggregations"]["a"]["buckets"][0]["doc_count"], 2, "{r}"),
            4 => assert_eq!(r["aggregations"]["a"]["bg_count"], 2, "{r}"),
            5 => {
                let marked = r["hits"]["hits"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|h| h["highlight"]["b"][0].as_str());
                let mut marked: Vec<&str> = marked.collect();
                marked.sort_unstable();
                assert_eq!(marked, ["red <em>a</em>", "red <em>b</em>"], "{r}");
            }
            _ => assert_eq!(r["hits"]["hits"][2]["sort"][0], missing, "{r}"),
        }
    }
    for ((status, r), b) in run("nope") {
        assert_eq!(
            (status, &r["error"]["type"]),
            (404, &json!("index_not_found_exception")),
            "{b}: {r}"
        );
    }
    let q = r#"{"query":{"terms":{"k":{"index":"l","id":"1","path":"ks"}}}}"#;
    assert_eq!(good(&s, "POST /x/_validate/query", q)["valid"], true);
    let q = r#"{"query":{"terms":{"k":{"index":"l","id":"1","path":"ks","foo":1}}}}"#;
    assert_eq!(call(&s, "POST /x/_search", q).0, 400);
}

/// The suggester reads the values of a field where the mapping says they are.
#[test]
fn completion_of_every_field() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /x",
        r#"{"mappings":{"properties":{"name":{"type":"text","fields":{"s":{"type":"completion"}}},"t":{"type":"text","copy_to":"c"},
        "c":{"type":"completion"},"al":{"type":"alias","path":"c"},"k":{"type":"keyword"},"o":{"properties":{"s":{"type":"completion"}}}}}}"#,
    );
    good(
        &s,
        "PUT /x/_doc/1?refresh=true",
        r#"{"name":["blue","Red fox"],"t":"red copy","o":[{"s":"x"},{"s":{"input":["red in","reed"],"weight":3}}]}"#,
    );
    let ask = |f: &str| {
        let q = json!({"suggest": {"s": {"prefix": "re", "completion": {"field": f}}}});
        call(&s, "POST /x/_search", &q.to_string())
    };
    for (f, want) in [
        ("name.s", "Red fox"),
        ("c", "red copy"),
        ("al", "red copy"),
        ("o.s", "red in"),
    ] {
        assert_eq!(ask(f).1["suggest"]["s"][0]["options"][0]["text"], want, "{f}");
    }
    assert_eq!((ask("k").0, ask("nope").0), (400, 400));
}

/// A unit of the calendar in `derivative` is as long as it is on average.
#[test]
fn derivative_by_calendar_units() {
    let s = crate::oracle::server();
    good(&s, "PUT /x", r#"{"mappings":{"properties":{"t":{"type":"date"}}}}"#);
    for (i, d) in ["2024-01-05", "2024-02-05", "2024-02-06"].iter().enumerate() {
        good(
            &s,
            &format!("PUT /x/_doc/{i}?refresh=true"),
            &json!({"t": d}).to_string(),
        );
    }
    let ask = |unit: J| {
        let q = json!({"size": 0, "aggs": {"h": {"date_histogram": {"field": "t", "calendar_interval": "month"},
            "aggs": {"d": {"derivative": {"buckets_path": "_count", "unit": unit}}}}}});
        call(&s, "POST /x/_search", &q.to_string())
    };
    for (unit, want) in [
        ("day", 1.0 / 31.0),
        ("1w", 7.0 / 31.0),
        ("month", 30.436875 / 31.0),
        ("1y", 365.2425 / 31.0),
    ] {
        let got = ask(json!(unit)).1["aggregations"]["h"]["buckets"][1]["d"]["normalized_value"].as_f64();
        assert!((got.unwrap() - want).abs() < 1e-12, "{unit}: {got:?}");
    }
    assert_eq!((ask(json!("x")).0, ask(json!(5)).0), (400, 400));
}

/// Numbers of a version may have more than nine digits, and those that older versions stored as texts are found.
#[test]
fn versions_with_long_numbers() {
    use crate::version::{key, old_key, text};
    let sorted = [
        "1.0.0-20230101120000",
        "1.0.0-20240101120000",
        "1.0.0",
        "1.0.20240101120",
        "2.0.0",
        "no version",
    ];
    for w in sorted.windows(2) {
        assert!(key(w[0]) < key(w[1]), "{w:?}");
    }
    assert!(sorted.iter().all(|v| text(&key(v)) == *v));
    assert_eq!(old_key("1.0.20240101120").as_deref(), Some("21.0.20240101120"));
    assert!(old_key("1.0.202401011").is_none() && old_key("x.20240101120").is_none());
    let s = crate::oracle::server();
    good(&s, "PUT /x", r#"{"mappings":{"properties":{"v":{"type":"version"}}}}"#);
    for v in sorted {
        good(&s, "POST /x/_doc?refresh=true", &json!({"v": v}).to_string());
    }
    let found = |q: J| {
        good(&s, "POST /x/_search", &json!({"query": q, "sort": ["v"]}).to_string())["hits"]["total"]["value"].clone()
    };
    assert_eq!(found(json!({"term": {"v": "1.0.0-20240101120000"}})), 1);
    assert_eq!(
        found(json!({"terms": {"v": ["1.0.0-20240101120000", "1.0.20240101120"]}})),
        2
    );
    assert_eq!(found(json!({"range": {"v": {"gt": "1.0.0", "lt": "2"}}})), 1);
}

/// The seed that `random_sampler` shows is the one the sample was drawn with, on every shard.
#[test]
fn the_seed_of_a_sample_is_shown() {
    let s = crate::oracle::server();
    good(&s, "PUT /x", r#"{"settings":{"number_of_shards":3}}"#);
    let docs: String = (0..3000)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    good(&s, "POST /x/_bulk?refresh=true", &docs);
    let ask = |sampler: J| {
        let q = json!({"size": 0, "aggs": {"r": {"random_sampler": sampler, "aggs": {"s": {"sum": {"field": "n"}}}}}});
        good(&s, "POST /x/_search", &q.to_string())["aggregations"]["r"].take()
    };
    let drawn = ask(json!({"probability": 0.1}));
    assert_eq!(ask(json!({"probability": 0.1, "seed": drawn["seed"]})), drawn);
    assert_ne!(ask(json!({"probability": 0.1}))["seed"], drawn["seed"]);
}

/// `position_increment_gap` of a field, or of its analyzer, is the distance of two values.
#[test]
fn the_gap_between_values() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /x",
        r#"{"settings":{"analysis":{"analyzer":{"a":{"type":"custom","tokenizer":"standard","position_increment_gap":2}}}},
        "mappings":{"properties":{"z":{"type":"text","position_increment_gap":0},"d":{"type":"text"},"a":{"type":"text","analyzer":"a"},
        "b":{"type":"text","analyzer":"a","position_increment_gap":"5"}}}}"#,
    );
    let names = json!(["John Abraham", "Lincoln Smith"]);
    let doc = json!({"z": names, "d": names, "a": names, "b": names});
    good(&s, "PUT /x/_doc/1?refresh=true", &doc.to_string());
    for (f, gap) in [("z", 0), ("a", 2), ("b", 5), ("d", 100)] {
        for slop in [gap, gap - 1] {
            if slop < 0 {
                continue;
            }
            let q = json!({"query": {"match_phrase": {f: {"query": "Abraham Lincoln", "slop": slop}}}, "highlight": {"fields": {f: {}}}});
            let r = good(&s, "POST /x/_search", &q.to_string());
            assert_eq!(r["hits"]["total"]["value"], i32::from(slop == gap), "{f} {slop}");
        }
        let v = good(&s, &format!("GET /x/_termvectors/1?fields={f}"), "");
        let at = &v["term_vectors"][f]["terms"];
        let at = at["lincoln"]["tokens"][0]["position"]
            .as_i64()
            .or(at["Lincoln"]["tokens"][0]["position"].as_i64());
        assert_eq!(at, Some(2 + gap), "{v}");
    }
    let bad = |f: J| {
        let m = json!({"mappings": {"properties": {"o": {"properties": {"t": f}}}}});
        call(&s, "PUT /y", &m.to_string()).0
    };
    assert_eq!(bad(json!({"type": "text", "position_increment_gap": -1})), 400);
}

/// A long rule of one word over a long text of it: each place is looked at in a few steps.
#[test]
fn a_long_rule_of_one_word() {
    let s = crate::oracle::server();
    let rule = vec!["w"; 100_000].join(" ") + " => found";
    let index = |kind: &str| {
        json!({"settings": {"analysis": {"filter": {"s": {"type": kind, "synonyms": [rule, "a b => ab", "a b c d => abcd", "b => x"]}},
            "analyzer": {"a": {"tokenizer": "whitespace", "filter": ["s"]}}}}, "mappings": {"properties": {"t": {"type": "text", "analyzer": "a"}}}})
    };
    for kind in ["synonym", "synonym_graph"] {
        good(&s, &format!("PUT /{kind}"), &index(kind).to_string());
        let words = |text: &str| -> Vec<String> {
            let r = good(
                &s,
                &format!("POST /{kind}/_analyze"),
                &json!({"analyzer": "a", "text": text}).to_string(),
            );
            let toks = r["tokens"].as_array().unwrap().iter();
            toks.map(|t| t["token"].as_str().unwrap().to_string()).collect()
        };
        // the longest that is there whole, also where a longer one begins
        assert_eq!(words("a b c d"), ["abcd"]);
        assert_eq!(words("a b c a b"), ["ab", "c", "ab"]);
        assert_eq!(words("b c a"), ["x", "c", "a"]);
        let began = std::time::Instant::now();
        good(
            &s,
            &format!("PUT /{kind}/_doc/1"),
            &json!({"t": vec!["w"; 99_999].join(" ")}).to_string(),
        );
        assert!(began.elapsed().as_secs() < 10, "{:?}", began.elapsed());
    }
}

/// What a script or a template does over and over is counted, however it is written.
#[test]
fn comparisons_and_lookups_are_counted() {
    let s = crate::oracle::server();
    good(&s, "PUT /x/_doc/1?refresh=true", r#"{"a":1}"#);
    let script = |source: String| {
        let began = std::time::Instant::now();
        let r = call(
            &s,
            "POST /x/_search",
            &json!({"fields": ["f"], "runtime_mappings": {"f": {"type": "long", "script": source}}}).to_string(),
        );
        assert!(began.elapsed().as_secs() < 30, "{:?}", began.elapsed());
        r
    };
    let lists = "def l = []; def k = []; for (int i = 0; i < 100000; i++) { l.add(1); k.add(1) }";
    let (st, r) = script(format!(
        "{lists} int n = 0; for (int i = 0; i < 2000; i++) {{ if (l == k) {{ n++ }} }} emit(n)"
    ));
    assert!(
        st == 400 && r.to_string().contains("maximum number of statements"),
        "{st} {r}"
    );
    let maps = "String t = 'abcdefgh'; for (int i = 0; i < 18; i++) { t = t + t } def a = [:]; a.put(t, 1); def b = [:]; b.put(t, 1);";
    let (st, r) = script(format!(
        "{maps} int n = 0; for (int i = 0; i < 300000; i++) {{ if (a == b) {{ n++ }} }} emit(n)"
    ));
    assert!(
        st == 400 && r.to_string().contains("maximum number of statements"),
        "{st} {r}"
    );
    // sixty scopes are asked for a name that none has
    let (open, close) = ("{{#o}}".repeat(60), "{{/o}}".repeat(60));
    let source = format!(
        "{open}{{{{#l}}}}{{{{#l}}}}{}{{{{/l}}}}{{{{/l}}}}{close}",
        "{{no}}".repeat(100)
    );
    let params = json!({"o": {"x": 1}, "l": vec![1; 40]});
    let (st, r) = call(
        &s,
        "POST /_render/template",
        &json!({"source": source, "params": params}).to_string(),
    );
    assert!(st == 400 && r.to_string().contains("repeat too often"), "{st} {r}");
}

/// Names with one Java hash code do not make the order of a map quadratic.
#[test]
fn names_with_one_hash_code() {
    let names: Vec<String> = (0..1 << 16)
        .map(|n: u32| (0..16).map(|b| if n >> b & 1 == 0 { "Aa" } else { "BB" }).collect())
        .collect();
    let began = std::time::Instant::now();
    let m: crate::jmap::JavaMap = names.iter().chain(&names).collect();
    assert!(m.keys().eq(names.iter().cloned()));
    assert!(began.elapsed().as_secs() < 5, "{:?}", began.elapsed());
}

/// Only the best hits of a nested sort are kept while the rows come: they are those of the whole order.
#[test]
fn a_nested_sort_keeps_the_best() {
    let s = crate::oracle::server();
    let map = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {"o": {"type": "nested", "properties": {"v": {"type": "long"}}}}}});
    good(&s, "PUT /ns", &map.to_string());
    let mut bulk = String::new();
    for i in 0..3000u64 {
        let v = |k: u64| (i * 7919 + k * 104_729) % 1000;
        let doc = json!({"o": [{"v": v(0)}, {"v": v(1)}]});
        bulk += &format!("{{\"index\": {{\"_id\": \"{i}\"}}}}\n{doc}\n");
    }
    good(&s, "POST /ns/_bulk?refresh=true", &bulk);
    let ids = |size: usize, order: &str| -> Vec<J> {
        let sort = json!([{"o.v": {"order": order, "nested": {"path": "o"}}}]);
        let r = good(&s, "POST /ns/_search", &json!({"size": size, "sort": sort}).to_string());
        let hits = r["hits"]["hits"].as_array().unwrap();
        hits.iter().map(|h| json!([h["_id"], h["sort"]])).collect()
    };
    for order in ["asc", "desc"] {
        let all = ids(3000, order);
        assert_eq!(all.len(), 3000);
        for size in [0, 1, 7, 100, 1500] {
            assert_eq!(ids(size, order), all[..size], "{order} {size}");
        }
    }
}

/// The metrics of an index go with it.
#[test]
fn the_series_of_a_deleted_index_are_dropped() {
    let labels = [("index", "gone-metrics")];
    crate::obs::count("a_test_total", &labels, 1);
    crate::obs::count("a_test_total", &[("index", "kept-metrics")], 1);
    let text_now = || {
        let mut text = String::new();
        crate::obs::render(&mut text, &[]);
        text
    };
    // (an index made for a moment under the name takes nothing with it)
    drop(crate::obs::Series::new("gone-metrics".into()));
    assert!(text_now().contains("gone-metrics"));
    let series = crate::obs::Series::new("gone-metrics".into());
    series.listed();
    drop(series);
    let text = text_now();
    assert!(!text.contains("gone-metrics") && text.contains("kept-metrics"));
}

/// `_source` says the same wherever it is given: answers of Elasticsearch 9.5.7.
#[test]
fn the_source_that_is_asked_for() {
    let s = crate::oracle::server();
    let doc = json!({"mail": "a", "n": {"b": 1, "c": 2}, "list": [{"x": 1, "y": 2}, {"x": 3}]});
    good(&s, "PUT /sx/_doc/1?refresh=true", &doc.to_string());
    let shown = |r: &J| {
        let at = [
            &r["hits"]["hits"][0],
            &r["docs"][0],
            &r["get"],
            &r["items"][0]["update"]["get"],
            r,
        ];
        at.iter().find_map(|x| x.get("_source").cloned())
    };
    let line =
        |of: &str| format!("{{\"update\":{{\"_index\":\"sx\",\"_id\":\"1\"{of}}}}}\n{{\"doc\":{{\"mail\":\"a\"}}}}\n");
    for (url, want) in [
        ("_source", doc.clone()),
        ("_source=", doc.clone()),
        ("_source=true", doc.clone()),
        ("_source=n", json!({"n": {"b": 1, "c": 2}})),
        ("_source=n&_source_excludes=n.c", json!({"n": {"b": 1}})),
        ("_source=mail&_source_includes=n.b", json!({"n": {"b": 1}})),
        ("_source=*.b", json!({"n": {"b": 1}})),
        ("_source_excludes=list.x,n", json!({"mail": "a", "list": [{"y": 2}]})),
        ("_source=,", doc.clone()),
    ] {
        for (path, body) in [
            ("GET /sx/_doc/1", String::new()),
            ("GET /sx/_search", String::new()),
            ("POST /sx/_mget", r#"{"ids":["1"]}"#.into()),
            ("POST /_bulk", line("")),
        ] {
            // (an update shows nothing unless it is asked to)
            let r = good(&s, &format!("{path}?{url}"), &body);
            assert_eq!(shown(&r).as_ref(), Some(&want), "{path}?{url}");
        }
    }
    // what is nearer to the document goes first
    let r = good(&s, "POST /_bulk?_source=mail", &line(r#","_source":"n.b""#));
    assert_eq!(shown(&r), Some(json!({"n": {"b": 1}})));
    let r = good(
        &s,
        "POST /sx/_mget?_source=mail",
        r#"{"docs":[{"_id":"1","_source":"n.b"}]}"#,
    );
    assert_eq!(shown(&r), Some(json!({"n": {"b": 1}})));
    let r = good(&s, "POST /sx/_mget", r#"{"docs":[{"_id":"1","_source":"false"}]}"#);
    assert_eq!(shown(&r), None);
    // a hit whose fields were read from its source has it as an object
    let of = |more: J| {
        let mut body = json!({"_source": {"excludes": ["n.b", "n.c"]}});
        body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        shown(&search(&s, "/sx/_search", body)).unwrap()["n"].clone()
    };
    assert_eq!(of(json!({})), J::Null);
    assert_eq!(of(json!({"fields": ["zz"]})), J::Null);
    assert_eq!(of(json!({"fields": ["mail"]})), json!({}));
    for (body, why) in [
        (r#"{"_source":1}"#, "Expected one of [VALUE_BOOLEAN"),
        (r#"{"_source":{"x":1}}"#, "Unknown key for a VALUE_NUMBER in [x]."),
        (r#"{"_source":null}"#, "Unknown key for a VALUE_NULL in [_source]."),
    ] {
        let (status, r) = call(&s, "POST /sx/_search", body);
        assert_eq!(status, 400);
        assert!(r["error"]["reason"].as_str().unwrap().starts_with(why), "{r}");
    }
}

/// An update that is none was refused alone, and the rest of the bulk was carried out; a condition in the body of an
/// update was passed over, so that it wrote over what another one had written.
#[test]
fn a_wrong_update_refuses_the_whole_request() {
    let s = crate::oracle::server();
    good(&s, "PUT /u/_doc/1?refresh=true", r#"{"m":7}"#);
    for body in [
        r#"{"foo":1}"#,
        r#"{"doc":1}"#,
        r#"{"doc":{},"script":"x"}"#,
        r#"{"upsert":{}}"#,
        r#"{"doc":{"m":1},"detect_noop":1}"#,
        r#"{"doc":{"m":1},"if_seq_no":0}"#,
        r#"{"doc":{"m":1},"_source":1}"#,
        r#"{"doc":{"m":1}"#,
        "[1]",
    ] {
        let bulk = format!(
            "{{\"index\":{{\"_index\":\"new\",\"_id\":\"1\"}}}}\n{{\"m\":1}}\n{{\"update\":{{\"_index\":\"u\",\"_id\":\"1\"}}}}\n{body}\n"
        );
        assert_eq!(call(&s, "POST /_bulk", &bulk).0, 400, "{body}");
        assert_eq!(call(&s, "POST /new/_update/1", body).0, 400, "{body}");
        assert_eq!(call(&s, "GET /new", "").0, 404, "{body}");
    }
    let r = call(
        &s,
        "POST /_bulk",
        "{\"update\":{\"_index\":\"u\"}}\n{}\n{\"delete\":{\"_index\":\"u\"}}\n{\"index\":{}}\n{}\n",
    )
    .1;
    assert_eq!(
        r["error"]["reason"],
        "Validation Failed: 1: id is missing;2: script or doc is missing;3: id is missing;4: index is missing;"
    );
    let at = good(&s, "GET /u/_doc/1", "");
    let body = json!({"doc": {"m": 8}, "if_seq_no": at["_seq_no"], "if_primary_term": at["_primary_term"]}).to_string();
    good(&s, "POST /u/_update/1", &body);
    let body = body.replace('8', "9");
    assert_eq!(call(&s, "POST /u/_update/1", &body).0, 409);
    let r = good(
        &s,
        "POST /_bulk",
        &format!("{{\"update\":{{\"_index\":\"u\",\"_id\":\"1\"}}}}\n{body}\n"),
    );
    assert_eq!(r["items"][0]["update"]["status"], 409);
    assert_eq!(good(&s, "GET /u/_doc/1", "")["_source"], json!({"m": 8}));
    // flags may be texts, and what comes after the body is not looked at
    good(&s, "POST /u/_update/2", r#"{"doc":{"m":1},"doc_as_upsert":"true"} x"#);
    assert_eq!(good(&s, "GET /u/_doc/2", "")["_source"], json!({"m": 1}));
}
