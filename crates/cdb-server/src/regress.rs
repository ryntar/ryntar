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
fn restarted(storage: &std::sync::Arc<dyn cdb_format::storage::Storage>) -> Server {
    let s = crate::oracle::server_on(storage.clone());
    s.load_catalog().unwrap();
    s
}

/// A crash between the first segment with a new field and the next save of the catalog left its column without a
/// name, and the next new field got the column of the old one.
#[test]
fn a_crash_keeps_the_columns_of_new_fields() {
    let storage: std::sync::Arc<dyn cdb_format::storage::Storage> =
        std::sync::Arc::new(cdb_format::storage::MemStorage::default());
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
