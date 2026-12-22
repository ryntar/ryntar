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
