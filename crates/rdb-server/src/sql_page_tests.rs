//! Pages of `_sql`, its asynchronous requests, forms and `_sql/translate`, as Elasticsearch 9.5.7 answers them.
use crate::api::Server;
use crate::http::{Request, Response};
use rdb_common::sync::Arc;
use serde_json::{json, Value as J};
use std::time::{Duration, Instant};

fn sent(s: &Server, line: &str, head: &J, body: &J) -> Response {
    let (method, path) = line.split_once(' ').unwrap();
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let decoded = |v: &str| {
        let mut parts = v.split('%');
        let mut out = parts.next().unwrap().as_bytes().to_vec();
        for p in parts {
            out.push(u8::from_str_radix(&p[..2], 16).unwrap());
            out.extend_from_slice(&p.as_bytes()[2..]);
        }
        String::from_utf8(out).unwrap()
    };
    let query = (query.split('&').filter(|q| !q.is_empty()))
        .map(|q| q.split_once('=').unwrap_or((q, "")))
        .map(|(k, v)| (k.to_string(), decoded(v)))
        .collect();
    let mut headers: Vec<(String, String)> = head
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
        .collect();
    if !body.is_null() {
        headers.push(("content-type".into(), "application/json".into()));
    }
    let body = match body {
        J::Null => vec![],
        // (the places in errors are those of a text with a space after each comma and colon)
        body => spaced(body).into(),
    };
    s.handle(&Request {
        method: method.into(),
        path: path.into(),
        query,
        headers,
        body,
    })
}

/// A body as the recorder wrote it.
fn spaced(v: &J) -> String {
    match v {
        J::Object(o) => {
            let all: Vec<String> = o.iter().map(|(k, v)| format!("{}: {}", json!(k), spaced(v))).collect();
            format!("{{{}}}", all.join(", "))
        }
        J::Array(a) => format!("[{}]", a.iter().map(spaced).collect::<Vec<_>>().join(", ")),
        v => v.to_string(),
    }
}

fn header<'a>(r: &'a Response, name: &str) -> Option<&'a str> {
    let h = r.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name));
    h.map(|(_, v)| v.as_str())
}

fn asked(s: &Server, line: &str, body: J) -> (u16, J) {
    let r = sent(s, line, &J::Null, &body);
    (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
}

#[track_caller]
fn good(s: &Server, line: &str, body: J) -> J {
    let (status, v) = asked(s, line, body.clone());
    assert!(status < 300, "{line} {body}: {status} {v}");
    v
}

pub(crate) fn started() -> Arc<Server> {
    let s = Arc::new(crate::oracle::server());
    let _ = s.me.set(Arc::downgrade(&s));
    s
}

/// The documents the answers were recorded with.
fn filled(s: &Server) {
    let none = json!({"number_of_replicas": 0});
    let props = json!({
        "k": {"type": "keyword"}, "n": {"type": "long"}, "d": {"type": "double"},
        "t": {"type": "text", "fields": {"raw": {"type": "keyword"}}}, "b": {"type": "boolean"},
        "at": {"type": "date"}, "tx": {"type": "text"}, "i": {"type": "integer"}, "f": {"type": "float"}
    });
    good(
        s,
        "PUT /fd_a",
        json!({"settings": none, "mappings": {"properties": props}}),
    );
    good(
        s,
        "PUT /fd_e",
        json!({"settings": none, "mappings": {"properties": {"k": {"type": "keyword"}}}}),
    );
    for i in 0..25 {
        let mut d = json!({
            "k": format!("k{}", i % 7), "n": i, "d": i as f64 * 1.5, "t": format!("word{} and", i % 3), "b": i % 2 == 0,
            "at": format!("2026-01-{:02}T10:00:00Z", i % 28 + 1), "tx": "some text", "i": i % 5, "f": i as f64 / 2.0
        });
        let o = d.as_object_mut().unwrap();
        if i % 9 == 4 {
            o.remove("k");
        }
        if i % 8 == 3 {
            o.remove("d");
        }
        good(s, &format!("PUT /fd_a/_doc/{i}"), d);
    }
    for (i, v) in [json!([1, 2]), json!([3]), json!(4), json!([])].into_iter().enumerate() {
        let w = if i == 0 { json!(["b", "a"]) } else { json!("c") };
        let d = json!({"v": v, "w": w, "q": format!("x,\"y;|\t{i}")});
        good(s, &format!("PUT /fd_mv/_doc/{i}"), d);
    }
    good(s, "POST /fd_*/_refresh", J::Null);
}

#[test]
fn numbers_are_cast_as_elasticsearch_does() {
    let s = started();
    filled(&s);
    let cast = |a: J, t: &str| {
        let source = "InternalQlScriptUtils.nullSafeCastNumeric(params.a, params.t)";
        let b = json!({"size": 1, "query": {"term": {"n": 1}},
            "script_fields": {"r": {"script": {"source": source, "params": {"a": a, "t": t}}}}});
        let (st, v) = asked(&s, "POST /fd_a/_search", b);
        match st {
            200 => v["hits"]["hits"][0]["fields"]["r"][0].clone(),
            _ => {
                let mut e = &v["error"];
                while e["caused_by"].is_object() {
                    e = &e["caused_by"];
                }
                e["reason"].clone()
            }
        }
    };
    for (a, t, want) in [
        (json!(3.0), "LONG", json!(3)),
        (json!(2.5), "LONG", json!(3)),
        (json!(-2.5), "LONG", json!(-2)),
        (json!(1e30), "INTEGER", json!("[1.0E30] out of [long] range")),
        (json!(1e10), "INTEGER", json!("[10000000000] out of [integer] range")),
        (json!(300), "BYTE", json!("[300] out of [byte] range")),
        (json!(300), "SHORT", json!(300)),
        (json!(2.5), "DOUBLE", json!(2.5)),
        (json!(2.5), "UNSIGNED_LONG", json!(2)),
        (
            json!(-2.5),
            "UNSIGNED_LONG",
            json!("[-2.5] out of [unsigned_long] range"),
        ),
        (
            json!(2.5),
            "HALF_FLOAT",
            json!("cannot convert from [2.5], type [double] to [half_float]"),
        ),
    ] {
        assert_eq!(cast(a.clone(), t), want, "{a} {t}");
    }
}

/// The names of aggregations are numbers of Elasticsearch's own: only which of them are the same is compared.
fn named(text: &str) -> String {
    let mut out = String::new();
    let mut seen: Vec<String> = Vec::new();
    let mut word = String::new();
    for c in text.chars().chain([' ']) {
        if c.is_ascii_alphanumeric() {
            word.push(c);
            continue;
        }
        let hex = word.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) && (6..=8).contains(&word.len());
        if hex && (word.contains(|c: char| c.is_ascii_digit()) || out.ends_with("having.")) {
            let at = seen.iter().position(|s| *s == word).unwrap_or(seen.len());
            if at == seen.len() {
                seen.push(word.clone());
            }
            word = format!("#{at}");
        }
        out.push_str(&word);
        word.clear();
        out.push(c);
    }
    out
}

/// What is compared of an answer: of an error its type, its reason and those of its cause.
fn compared(v: &J) -> String {
    let e = &v["error"];
    if e.is_object() {
        let of = |e: &J| format!("{}: {}", e["type"], e["reason"]);
        return format!("{} <- {}", of(e), of(&e["caused_by"]));
    }
    match v["aggregations"].is_object() {
        true => named(&v.to_string()),
        false => v.to_string(),
    }
}

/// What differs from Elasticsearch, by a part of the request: statements outside of what this server knows of SQL, and
/// conditions that mean the same.
const OTHERS: &[&str] = &[
    // (the place is behind the cursor, which is as long as its server makes it)
    r#"{"cursor":"$cursor","zz":1}"#,
    r#"{"cursor":"$cursor","fetch_size":"x"}"#,
    // (headers are looked at before a request comes here)
    r#""accept":"text/csv;delimiter=;""#,
    // rows are written as a table with the widths of the first page, whatever form that had
    r#"format=txt {} {"cursor":"$cursor"}"#,
    r#"GROUP BY 'k' LIMIT 3"#,
    r#"GROUP BY 1.5 LIMIT 3"#,
    // conditions that mean the same, and what is not translated
    r#"translate {} {"query":"SELECT 1"}"#,
    r#"translate {} {"query":"SELECT k,COUNT(*) FROM fd_a GROUP BY k HAVING MAX(at) BETWEEN '2026-01-01' AND '2026-01-09'"}"#,
    r#"translate {} {"query":"SELECT k,COUNT(*) FROM fd_a GROUP BY k HAVING SUM(n) NOT BETWEEN 3 AND 9"}"#,
    r#"translate {} {"query":"SELECT k,COUNT(*) FROM fd_a GROUP BY k HAVING k = 'k1'"}"#,
    r#"translate {} {"query":"SELECT k,COUNT(*) c FROM fd_a GROUP BY k ORDER BY k NULLS LAST"}"#,
    r#"translate {} {"query":"SELECT k,MAX(at) c FROM fd_a GROUP BY k HAVING c > '2026-01-05'"}"#,
    r#"translate {} {"query":"SELECT k,SUM(n) c FROM fd_a GROUP BY k HAVING SUM(n) > COUNT(*)"}"#,
    r#"translate {} {"query":"SELECT k,SUM(n) c FROM fd_a GROUP BY k HAVING SUM(n)+1 > 4"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE 1 = 1"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE MATCH('t, tx','word1')"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE MATCH(t,'a','operator=AND')"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE NOT b"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE NULL"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE QUERY('a','default_operator=AND')"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE at BETWEEN CAST('2026-01-05' AS DATE) AND CAST('2026-01-06' AS DATE)"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE at>CAST('2026-01-05' AS DATE)"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE b AND NOT b"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n = NULL"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n = n"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n BETWEEN 1 AND NULL"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n IN (1,1) OR b"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n IN (1,NULL)"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n IN (NULL)"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n+1 > 3"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n=1 OR b OR n=2 OR k='a' OR k='b' OR d=1"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n>3 AND (k='a' AND b)"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n>3 AND NULL"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n>3 OR NULL"}"#,
    r#"translate {} {"query":"SELECT n FROM fd_a WHERE n>NULL"}"#,
    r#"translate {} {"query":"SELECT n+1 x FROM fd_a ORDER BY x"}"#,
    r#"translate {} {"query":"SELECT n, SCORE() FROM fd_a WHERE MATCH(t,'word1')"}"#,
];

/// The requests of each line follow one another: `$cursor` and `$id` are those of the answer before.
#[test]
fn pages_and_translations_are_those_of_elasticsearch() {
    let s = started();
    filled(&s);
    let (mut wrong, mut count) = (Vec::new(), 0);
    let mut others = std::collections::HashSet::new();
    for line in include_str!("testdata/es_recorded_sql_pages.jsonl").lines() {
        let steps: Vec<J> = crate::jsonin::from_str(line).unwrap();
        let (mut cursor, mut id) = ("none".to_string(), "none".to_string());
        for step in steps {
            count += 1;
            let request = step[0].as_str().unwrap();
            let mut body = step[2].clone();
            if body["cursor"] == "$cursor" {
                body["cursor"] = cursor.clone().into();
            }
            let r = sent(&s, &request.replace("$id", &id), &step[1], &body);
            let json = r.content_type.contains("json");
            let mut v = match json {
                true => crate::jsonin::from_slice(&r.body).unwrap(),
                false => J::String(String::from_utf8(r.body.clone()).unwrap()),
            };
            if let Some(c) = header(&r, "cursor").or(v["cursor"].as_str()) {
                cursor = c.to_string();
            }
            if let Some(i) = header(&r, "async-id").or(v["id"].as_str()) {
                id = i.to_string();
            }
            if json {
                for key in ["expiration_time_in_millis", "start_time_in_millis"] {
                    if v.get(key).is_some() {
                        v[key] = 0.into();
                    }
                }
            }
            let mut heads = json!({});
            for h in ["cursor", "async-id", "async-partial", "async-running", "allow"] {
                if let Some(v) = header(&r, h) {
                    heads[h] = v.into();
                }
            }
            let shown = |text: String| text.replace(&cursor, "<cursor>").replace(&id, "<id>");
            let mut got = (r.status, shown(heads.to_string()), shown(compared(&v)));
            let mut expected = (
                step[3].as_u64().unwrap() as u16,
                step[5].to_string(),
                compared(&step[6]),
            );
            if r.status < 300 {
                got.1 += r.content_type;
                expected.1 += step[4].as_str().unwrap();
            }
            let lower = |t: &mut (u16, String, String)| t.1 = t.1.to_lowercase();
            lower(&mut got);
            lower(&mut expected);
            let all = format!("{request} {} {}", step[1], step[2]);
            let other = OTHERS.iter().position(|o| all.contains(o));
            match (got == expected, other) {
                (false, None) => wrong.push(format!("{all}\n   {expected:?}\n   {got:?}")),
                (false, Some(o)) => drop(others.insert(o)),
                _ => {}
            }
        }
    }
    assert!(wrong.is_empty(), "{} of {count}:\n{}", wrong.len(), wrong.join("\n"));
    let same: Vec<&&str> = (0..OTHERS.len())
        .filter(|i| !others.contains(i))
        .map(|i| &OTHERS[i])
        .collect();
    assert!(same.is_empty(), "no longer different: {same:?}");
    // (nothing is left open of the results that were read to their end or closed; the others are few)
    assert!(s.open_pits() < 20, "{}", s.open_pits());
}

/// All rows of a statement, in pages of `fetch`; how many pages there were.
fn read(s: &Server, query: &str, fetch: usize) -> (Vec<J>, usize) {
    let mut v = good(s, "POST /_sql", json!({"query": query, "fetch_size": fetch}));
    let (mut rows, mut pages) = (vec![], 1);
    loop {
        let page = v["rows"].as_array().unwrap();
        assert!(page.len() <= fetch, "{query}");
        rows.extend(page.iter().cloned());
        let Some(c) = v["cursor"].as_str() else {
            return (rows, pages);
        };
        v = good(s, "POST /_sql", json!({ "cursor": c }));
        pages += 1;
    }
}

/// A result read in pages is the one of the first search, whatever is written meanwhile.
#[test]
fn pages_are_of_one_moment() {
    let s = started();
    filled(&s);
    for q in [
        "SELECT n, k FROM fd_a ORDER BY k DESC, n",
        "SELECT k, i, COUNT(*) c FROM fd_a GROUP BY k, i ORDER BY k DESC, i",
        "SELECT k, i, SUM(n) c FROM fd_a GROUP BY k, i ORDER BY c DESC, k, i",
        "SELECT k, i FROM fd_a GROUP BY k, i HAVING SUM(n) > 7",
    ] {
        let whole = good(&s, "POST /_sql", json!({ "query": q }))["rows"].clone();
        for fetch in [1, 3, 7, 24, 25, 1000] {
            assert_eq!(J::Array(read(&s, q, fetch).0), whole, "{q} {fetch}");
        }
        let v = good(&s, "POST /_sql", json!({"query": q, "fetch_size": 2}));
        good(
            &s,
            "PUT /fd_a/_doc/new?refresh=true",
            json!({"n": 1000, "k": "zz", "i": 9}),
        );
        let next = good(&s, "POST /_sql", json!({"cursor": v["cursor"]}));
        // (what `HAVING` leaves out is missing in the page)
        let (rows, all) = (next["rows"].as_array().unwrap(), whole.as_array().unwrap());
        let had = v["rows"].as_array().unwrap().len();
        assert!(!rows.is_empty() && rows.len() <= 2, "{q}");
        assert_eq!(rows[..], all[had..had + rows.len()], "{q}");
        good(&s, "POST /_sql/close", json!({"cursor": next["cursor"]}));
        good(&s, "DELETE /fd_a/_doc/new?refresh=true", J::Null);
    }
    assert_eq!(read(&s, "SELECT n FROM fd_a", 5).1, 6);
    assert_eq!(s.open_pits(), 0);
    // (an error leaves nothing open either)
    let (st, v) = asked(
        &s,
        "POST /_sql",
        json!({"query": "SELECT v FROM fd_mv", "fetch_size": 1}),
    );
    assert_eq!(
        (st, &v["error"]["type"]),
        (400, &json!("invalid_argument_exception")),
        "{v}"
    );
    assert_eq!(s.open_pits(), 0);
}

#[test]
fn a_cursor_ends_with_its_time() {
    let s = started();
    filled(&s);
    for q in [
        "SELECT n FROM fd_a",
        "SELECT n, COUNT(*) c FROM fd_a GROUP BY n ORDER BY c",
    ] {
        let first = json!({"query": q, "fetch_size": 4, "page_timeout": "1s"});
        let c = good(&s, "POST /_sql", first)["cursor"].clone();
        // (each page is given more)
        let c = good(&s, "POST /_sql", json!({"cursor": c, "page_timeout": "2s"}))["cursor"].clone();
        std::thread::sleep(Duration::from_millis(1200));
        let c = good(&s, "POST /_sql", json!({"cursor": c, "page_timeout": "1ms"}))["cursor"].clone();
        std::thread::sleep(Duration::from_millis(2300));
        let (st, v) = asked(&s, "POST /_sql", json!({ "cursor": c }));
        assert_eq!(
            (st, &v["error"]["type"]),
            (404, &json!("search_context_missing_exception")),
            "{q}: {v}"
        );
        assert_eq!(good(&s, "POST /_sql/close", json!({ "cursor": c }))["succeeded"], false);
    }
    let (st, v) = asked(
        &s,
        "POST /_sql",
        json!({"query": "SELECT n FROM fd_a", "fetch_size": 4, "page_timeout": "2d"}),
    );
    assert!(
        st == 400 && v["error"]["reason"].as_str().unwrap().contains("too large"),
        "{v}"
    );
}

/// What a cursor says is not believed to be small, or to be one.
#[test]
fn cursors_that_are_none_are_refused() {
    use std::io::Write;
    let s = started();
    filled(&s);
    let packed = |text: &[u8]| {
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::best());
        z.write_all(text).unwrap();
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, z.finish().unwrap())
    };
    let real = good(
        &s,
        "POST /_sql",
        json!({"query": "SELECT n FROM fd_a", "fetch_size": 4}),
    );
    let real = real["cursor"].as_str().unwrap();
    let many = packed(&vec![b'['; 80 << 20]);
    let other = packed(br#"{"query":"SELECT n FROM fd_a","fetch":3,"pit":"none"}"#);
    for (c, status) in [
        ("zzzz", 400),
        ("a b", 400),
        ("é", 400),
        (&real[..real.len() / 8 * 4], 500),
        (&packed(b"{}"), 500),
        (&packed(br#"{"rows":"x","at":-1,"fetch":1}"#), 500),
        (&packed(br#"{"rows":"x","at":1,"fetch":1}"#), 404),
        (&other, 404),
        (&many, 500),
    ] {
        for line in ["POST /_sql", "POST /_sql/close"] {
            let (st, v) = asked(&s, line, json!({ "cursor": c }));
            match (line, status) {
                ("POST /_sql/close", 404) => assert_eq!((st, &v["succeeded"]), (200, &json!(false)), "{v}"),
                _ => assert_eq!(st, status, "{line} {}: {v}", &c[..c.len().min(80)]),
            }
        }
    }
    good(&s, "POST /_sql", json!({ "cursor": real }));
}

#[test]
fn a_statement_that_is_not_waited_for() {
    let s = started();
    filled(&s);
    let first = json!({"query": "SELECT n, k FROM fd_a ORDER BY n", "fetch_size": 2, "columnar": true,
        "wait_for_completion_timeout": "0s", "keep_alive": "2m"});
    let v = good(&s, "POST /_sql", first);
    let id = v["id"].as_str().unwrap().to_string();
    let end = Instant::now() + Duration::from_secs(20);
    let status = loop {
        let v = good(&s, &format!("GET /_sql/async/status/{id}"), J::Null);
        if v["is_running"] == false {
            break v;
        }
        assert!(Instant::now() < end);
    };
    assert_eq!(status["completion_status"], 200, "{status}");
    let path = format!("GET /_sql/async/{id}?wait_for_completion_timeout=10s&format=");
    let v = good(&s, &format!("{path}json"), J::Null);
    assert_eq!(
        (&v["is_running"], &v["is_partial"], &v["values"]),
        (&json!(false), &json!(false), &json!([[0, 1], ["k0", "k1"]])),
        "{v}"
    );
    let r = sent(&s, &format!("{path}csv&delimiter=%7C"), &J::Null, &J::Null);
    assert_eq!(String::from_utf8(r.body.clone()).unwrap(), "n|k\r\n0|k0\r\n1|k1\r\n");
    assert_eq!(header(&r, "Cursor"), v["cursor"].as_str());
    // (one of another kind is not there)
    assert_eq!(asked(&s, &format!("GET /_query/async/{id}"), J::Null).0, 404);
    good(&s, &format!("DELETE /_sql/async/delete/{id}"), J::Null);
    assert_eq!(asked(&s, &format!("{path}json"), J::Null).0, 404);
    good(&s, "POST /_sql/close", json!({"cursor": v["cursor"]}));
    assert_eq!(s.open_pits(), 0);
    // an error that comes later is told of the search
    let bad = json!({"query": "SELECT nope FROM fd_a", "wait_for_completion_timeout": "0s"});
    let (st, v) = asked(&s, "POST /_sql", bad);
    if st == 200 {
        let path = format!(
            "GET /_sql/async/{}?format=json&wait_for_completion_timeout=10s",
            v["id"].as_str().unwrap()
        );
        let (st, v) = asked(&s, &path, J::Null);
        let why = v["error"]["reason"].as_str().unwrap();
        assert!(
            st == 400 && why.starts_with("verification_exception: Found 1 problem"),
            "{v}"
        );
    }
}

/// The searches `_sql/translate` gives find here what the statements do.
#[test]
fn translations_are_searches_of_this_server() {
    let s = started();
    filled(&s);
    for c in [
        "n > 3 AND n < 10 AND k = 'k1'",
        "NOT (n > 3 OR k = 'k1')",
        "k IS NULL OR at > CAST('2026-01-20' AS DATETIME)",
        "k LIKE 'k%' AND NOT (k LIKE '%1' OR n IN (1, 2, 3))",
        "(n > 3 AND k = 'k2') OR (n > 3 AND b)",
        "at BETWEEN '2026-01-05' AND '2026-01-07' AND d != 9",
        "n = 1 OR n = 2 OR k = 'k3' OR n = 24",
        "MATCH(t, 'word1') AND n NOT BETWEEN 3 AND 20",
        "n BETWEEN 1 AND 9 AND n > 2 AND n != 9 AND n != 5",
    ] {
        let q = format!("SELECT n FROM fd_a WHERE {c} ORDER BY n");
        let rows = good(&s, "POST /_sql", json!({ "query": q }))["rows"].clone();
        let search = good(&s, "POST /_sql/translate", json!({ "query": q }));
        let hits = good(&s, "POST /fd_a/_search", search.clone())["hits"]["hits"].clone();
        let hits: Vec<J> = hits
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["fields"]["n"].clone())
            .collect();
        assert_eq!(rows, J::Array(hits), "{search}");
    }
    for h in [
        "COUNT(*) > 3",
        "SUM(n) > 30 AND MAX(n) < 23",
        "COUNT(*) < 3 OR SUM(n) >= 45",
        "SUM(n) BETWEEN 20 AND 40",
        "COUNT(*) IN (2, 3)",
        "NOT (MIN(n) IN (0, 1)) AND AVG(d) IS NOT NULL",
        "MAX(at) > '2026-01-20' AND COUNT(k) > 0",
    ] {
        let q = format!("SELECT k FROM fd_a GROUP BY k HAVING {h}");
        let rows = good(&s, "POST /_sql", json!({ "query": q }))["rows"].clone();
        let search = good(&s, "POST /_sql/translate", json!({ "query": q }));
        let found = good(&s, "POST /fd_a/_search", search.clone());
        let found = found["aggregations"]["groupby"]["buckets"].as_array().unwrap().clone();
        let keys = |b: &J| J::Array(b["key"].as_object().unwrap().values().cloned().collect());
        assert_eq!(rows, found.iter().map(keys).collect::<J>(), "{h}: {search}");
    }
}

/// Comments in one another: the time they take grows with the text, not with its square.
#[test]
fn comments_take_no_time() {
    let s = started();
    filled(&s);
    let n = 240_000;
    let begun = Instant::now();
    for (text, fine) in [
        // (the first one is never closed: each of the others is a comment in it, or none)
        ("/*/**/".repeat(n / 6), true),
        ("/*".repeat(n / 2), false),
        (format!("{}{}", "/*".repeat(n / 4), "*/".repeat(n / 4)), true),
        // (never closed, either: it ends with the first `*/`, and the next one is no word)
        (format!("{}{}", "/*".repeat(n / 4), "*/".repeat(n / 8)), false),
        ("/* */".repeat(n / 5), true),
        ("/*/".repeat(n / 3), false),
    ] {
        let q = format!("SELECT n {text} FROM fd_a LIMIT 1");
        let (st, v) = asked(&s, "POST /_sql", json!({ "query": q }));
        assert_eq!(
            st == 200,
            fine,
            "{} {}",
            &text[..30],
            crate::util::shortened(&v.to_string())
        );
    }
    assert!(begun.elapsed() < Duration::from_secs(20), "{:?}", begun.elapsed());
    for (q, n) in [
        ("SELECT n /* a /* b */ c */ FROM fd_a LIMIT 1", 1),
        ("SELECT n /* a */ FROM fd_a /* /* */ LIMIT 2 */", 25),
        ("SELECT n /* a /* b */ FROM fd_a LIMIT 1", 1),
        ("SELECT n /**/ FROM /***/ fd_a LIMIT 1 /*/ */", 1),
    ] {
        let v = good(&s, "POST /_sql", json!({ "query": q }));
        assert_eq!(v["rows"].as_array().unwrap().len(), n, "{q}");
    }
}
