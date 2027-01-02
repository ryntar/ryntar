//! ES|QL against recorded answers of Elasticsearch 9.5.7, and what no recording tells.
use crate::api::Server;
use serde_json::{json, Value as J};

fn send(s: &Server, line: &str, body: &str) -> (u16, J, Vec<String>) {
    let (method, path) = line.split_once(' ').unwrap();
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let query = (query.split('&').filter(|q| !q.is_empty()))
        .map(|q| q.split_once('=').unwrap_or((q, "")))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let r = s.handle(&crate::http::Request {
        method: method.into(),
        path: path.into(),
        query,
        headers: vec![],
        body: body.into(),
    });
    let warnings = (r.headers.iter())
        .filter(|(k, _)| k == "Warning")
        .map(|(_, w)| {
            let quoted = w.splitn(3, ' ').nth(2).unwrap();
            quoted[1..quoted.len() - 1].to_string()
        })
        .collect();
    (
        r.status,
        crate::jsonin::from_slice(&r.body).unwrap_or(J::Null),
        warnings,
    )
}

fn good(s: &Server, line: &str, body: &str) -> J {
    let (status, r, _) = send(s, line, body);
    assert!(status < 300, "{line} {body}: {status} {r}");
    r
}

/// The values of a query, or why it failed, which is a fault of the query.
fn ask(s: &Server, body: J) -> Result<J, String> {
    match send(s, "POST /_query", &body.to_string()) {
        (200, mut r, _) => Ok(r["values"].take()),
        (status, r, _) => {
            assert_eq!(status, 400, "{body}: {r}");
            Err(r["error"]["reason"].as_str().unwrap_or("").to_string())
        }
    }
}

fn esql(s: &Server, query: &str) -> Result<J, String> {
    ask(s, json!({"query": query}))
}

/// Whether two values are the same: numbers with a fraction but for what the last digits of a double may differ in.
fn alike(a: &J, b: &J) -> bool {
    match (a, b) {
        (J::Array(a), J::Array(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| alike(a, b)),
        (J::Number(x), J::Number(y)) if x.is_f64() && y.is_f64() => {
            let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap());
            x.is_sign_negative() == y.is_sign_negative() && (x - y).abs() <= 1e-12 * x.abs().max(y.abs())
        }
        (a, b) => a == b,
    }
}

/// Every function and operator over the types it takes, with null, with several values and with what it refuses, and the
/// queries of Elasticsearch's own cases that begin with `ROW`.
#[test]
fn answers_as_elasticsearch_does() {
    let s = crate::oracle::server();
    let all = include_str!("testdata/es_recorded_esql.jsonl");
    let mut lines = all.lines();
    let mapping = lines.next().unwrap();
    good(&s, "PUT /grid", mapping);
    // (no field is there for nothing)
    let mapping: J = crate::jsonin::from_str(mapping).unwrap();
    for f in mapping["mappings"]["properties"].as_object().unwrap().keys() {
        let word = |w: &str| w == f;
        let asked = (all.lines().skip(2))
            .filter(|l| l.starts_with("[\"FROM grid"))
            .filter(|l| l.split(|c: char| !c.is_alphanumeric() && c != '@').any(word))
            .count();
        assert!(asked > 5 || f == "@timestamp", "{f} is in {asked} queries");
    }
    good(&s, "PUT /grid/_doc/1?refresh=true", lines.next().unwrap());
    let mut wrong = Vec::new();
    let mut count = 0;
    for line in lines {
        let want: Vec<J> = crate::jsonin::from_str(line).unwrap();
        let (status, r, mut warnings) = send(&s, "POST /_query", &json!({"query": want[0]}).to_string());
        warnings.retain(|w| !w.starts_with("No limit defined"));
        warnings.sort();
        let same = match &want[..] {
            [_, why] => status == 400 && r["error"]["reason"] == *why,
            [_, columns, values, told] => {
                let name = |c: &J| format!("{}:{}", c["name"].as_str().unwrap(), c["type"].as_str().unwrap());
                let had: Vec<String> = r["columns"].as_array().into_iter().flatten().map(name).collect();
                json!(had) == *columns && alike(&r["values"], values) && json!(warnings) == *told
            }
            _ => unreachable!(),
        };
        count += 1;
        if !same {
            wrong.push(format!("{line}\n   {status} {r} {warnings:?}"));
        }
    }
    assert!(count > 2000);
    assert!(
        wrong.is_empty(),
        "{} of {count}:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(20)].join("\n")
    );
}

#[test]
fn a_view_stands_where_an_index_does() {
    let s = crate::oracle::server();
    for i in 1..=4 {
        good(
            &s,
            &format!("PUT /n/_doc/{i}?refresh=true"),
            &json!({"n": i}).to_string(),
        );
    }
    let put = |name: &str, q: &str| {
        send(
            &s,
            &format!("PUT /_query/view/{name}"),
            &json!({"query": q}).to_string(),
        )
    };
    assert_eq!(put("big", "FROM n\n| WHERE n > 2 | EVAL bad = n / 0").0, 200);
    assert_eq!(put("one", "FROM big | SORT n DESC | LIMIT 1 | KEEP n").0, 200);
    assert_eq!(esql(&s, "FROM one | EVAL m = n + 1"), Ok(json!([[4, 5]])));
    assert_eq!(esql(&s, "FROM big* | STATS COUNT(*)"), Ok(json!([[2]])));
    assert_eq!(esql(&s, "FROM n, -big | STATS COUNT(*)"), Ok(json!([[4]])));
    // what the view does not tell of its documents is null, what it tells is kept
    assert_eq!(esql(&s, "FROM one METADATA _index"), Ok(json!([[4, null]])));
    assert_eq!(put("told", "FROM n METADATA _index | LIMIT 1").0, 200);
    assert_eq!(esql(&s, "FROM told METADATA _index | KEEP _index"), Ok(json!([["n"]])));
    // a place in a view is told with its name
    let e = esql(&s, "FROM big | KEEP nope").unwrap_err();
    assert_eq!(e, "Found 1 problem\nline 1:17: Unknown column [nope]");
    assert_eq!(put("broken", "FROM n | KEEP nope").0, 200);
    let e = esql(&s, "FROM broken").unwrap_err();
    assert_eq!(
        e,
        "Found 1 problem\nline 1:15 (in view [broken]): Unknown column [nope]"
    );
    let (_, _, told) = send(&s, "POST /_query", r#"{"query":"FROM big | LIMIT 5"}"#);
    let at = "Line 2:28 (in view [big]): evaluation of [n / 0] failed, treating result as null.";
    assert!(told.iter().any(|w| w.starts_with(at)), "{told:?}");
    // views in a ring
    put("ring1", "FROM ring2");
    put("ring2", "FROM ring1");
    let e = esql(&s, "FROM ring1").unwrap_err();
    assert_eq!(e, "circular view reference 'ring1': ring1 -> ring2");
    // names are shared with indices
    assert_eq!(put("n", "FROM n").0, 400);
    assert_eq!(send(&s, "PUT /big", "").0, 400);
    for (name, q) in [
        ("Up", "FROM n"),
        ("bad", "FROMM n"),
        ("bad", ""),
        ("bad", "FROM n | WHERE n > ?x"),
    ] {
        assert_eq!(put(name, q).0, 400, "{name} {q}");
    }
    let names = |path: &str| {
        let r = good(&s, path, "");
        let names = r["views"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap().to_string());
        names.collect::<Vec<_>>().join(" ")
    };
    assert_eq!(names("GET /_query/view/ring*"), "ring1 ring2");
    assert_eq!(names("GET /_query/view/zz*"), "");
    assert_eq!(send(&s, "GET /_query/view/zz", "").0, 404);
    assert_eq!(send(&s, "DELETE /_query/view/ring*", "").0, 400);
    good(&s, "DELETE /_query/view/ring1,ring2", "");
    assert_eq!(names("GET /_query/view"), "big broken one told");
}

/// Views together with other views and with indices are the rows of all of them, as Elasticsearch 9.5.7 answered. What is
/// not of one type in all of them has no values (where it did not fail with a 500, it says so, too).
#[test]
fn views_stand_beside_indices() {
    let s = crate::oracle::server();
    // the rows by the names of their columns, in no order; the columns, in their order if the query gives one; the values
    // of the keys of the last `SORT`, row by row
    let rows = |q: &str, cols: &J, rows: &J| -> (Vec<String>, Vec<String>, Vec<String>) {
        let cols: Vec<&J> = cols.as_array().unwrap().iter().collect();
        let keys: Vec<&str> = match q.rsplit_once("| SORT ") {
            Some((_, keys)) => (keys.split('|').next().unwrap().split(','))
                .map(|k| k.split_whitespace().next().unwrap())
                .collect(),
            None => Vec::new(),
        };
        let keys: Vec<usize> = (keys.iter())
            .filter_map(|k| cols.iter().position(|c| c[0] == **k))
            .collect();
        let sorted = (rows.as_array().unwrap().iter())
            .map(|r| keys.iter().map(|k| r[*k].to_string()).collect::<Vec<_>>().join(" "))
            .collect();
        let mut all: Vec<String> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let mut one: Vec<String> = cols
                    .iter()
                    .zip(r.as_array().unwrap())
                    .map(|(c, v)| format!("{}={v}", c[0]))
                    .collect();
                one.sort();
                one.join(" ")
            })
            .collect();
        all.sort();
        let mut cols: Vec<String> = cols.iter().map(|c| c.to_string()).collect();
        if !q.contains("| KEEP ") || q.contains('*') {
            cols.sort();
        }
        (cols, all, sorted)
    };
    let (mut wrong, mut ordered) = (Vec::new(), 0);
    for line in include_str!("testdata/es_recorded_esql_views.jsonl").lines() {
        let l: J = crate::jsonin::from_str(line).unwrap();
        let q = l[0].as_str().unwrap();
        if q.starts_with("PUT ") {
            good(&s, q, &l[1].to_string());
            continue;
        }
        let body = if q.starts_with('{') {
            q.to_string()
        } else {
            json!({"query": q}).to_string()
        };
        let (status, r, _) = send(&s, "POST /_query", &body);
        if l[1].is_u64() {
            let why = r["error"]["reason"]
                .as_str()
                .unwrap_or("")
                .replace("Found 1 problem\n", "");
            // (the place and the order of the types are of its own)
            let both = l[2].as_str().is_some_and(|w| w.contains("has conflicting data types"));
            if l[1] != status || l[2] != why && !(both && why.contains("has conflicting data types")) {
                wrong.push(format!("{q}\n  want {} {}\n  got  {status} {why}", l[1], l[2]));
            }
            continue;
        }
        if status != 200 {
            wrong.push(format!("{q}\n  got  {status} {}", r["error"]["reason"]));
            continue;
        }
        let cols = r["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| match c.get("original_types") {
                Some(t) => json!([c["name"], c["type"], t]),
                None => json!([c["name"], c["type"]]),
            });
        let (want, got) = (rows(q, &l[1], &l[2]), rows(q, &cols.collect(), &r["values"]));
        ordered += usize::from(want.2.iter().any(|k| !k.is_empty()));
        if want != got {
            wrong.push(format!("{q}\n  want {want:?}\n  got  {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
    assert!(ordered > 15, "{ordered}");
    // (as many rows as the query wants, and no more are read)
    assert_eq!(esql(&s, "FROM u1, va | LIMIT 3 | STATS c = COUNT(*)"), Ok(json!([[3]])));
    // (null is of every type)
    assert_eq!(
        esql(&s, "FROM va, vn | SORT id, a | KEEP a"),
        Ok(json!([[1], [null], [2], [null]]))
    );
}

/// Full text (`testdata/es_recorded_esql_fulltext.jsonl`: the mappings and the documents of three indices, then the
/// answers of Elasticsearch 9.5.7).
#[test]
fn full_text_as_recorded() {
    let s = crate::oracle::server();
    let mut lines = include_str!("testdata/es_recorded_esql_fulltext.jsonl").lines();
    for index in ["ft", "ft2", "ft3"] {
        good(&s, &format!("PUT /{index}"), lines.next().unwrap());
        let docs: J = crate::jsonin::from_str(lines.next().unwrap()).unwrap();
        for d in docs.as_array().unwrap() {
            good(&s, &format!("PUT /{index}/_doc/{}", d["id"]), &d.to_string());
        }
        good(&s, &format!("POST /{index}/_refresh"), "");
    }
    let empty = include_str!("testdata/es_recorded_esql_fulltext.jsonl")
        .lines()
        .next()
        .unwrap();
    good(&s, "PUT /fte", empty);
    let alias = r#"{"actions":[{"add":{"index":"ft","alias":"fta","filter":{"term":{"k":"red"}}}}]}"#;
    good(&s, "POST /_aliases", alias);
    fn near(a: &J, b: &J) -> bool {
        match (a, b) {
            (J::Array(a), J::Array(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| near(a, b)),
            (J::Number(a), J::Number(b)) => {
                let (a, b) = (a.as_f64().unwrap(), b.as_f64().unwrap());
                (a - b).abs() <= 1e-6 * a.abs().max(b.abs())
            }
            _ => a == b,
        }
    }
    let plain = |why: &str| {
        let why = why.replace("Found 1 problem\n", "");
        // (the inner names of columns, what is similar of the fields that were asked for, and the token at which a
        // grammar gives up are of its own)
        for own in [
            ", found [k",
            "}#",
            "{f}",
            ", did you mean",
            ": no viable alternative",
            " expecting {",
            "not on [",
        ] {
            if let Some(at) = why.find(own) {
                return why[..at].to_string();
            }
        }
        why
    };
    // (a function that reads its field itself says so)
    let told = |w: &str| match w.split_once(": warnings during evaluation of [") {
        Some((at, w)) => format!(
            "{at}: evaluation of [{}",
            w.replace("]. Only", "] failed, treating result as null. Only")
        ),
        None => w.to_string(),
    };
    let mut wrong = Vec::new();
    for line in lines {
        let l: J = crate::jsonin::from_str(line).unwrap();
        let q = l[0].as_str().unwrap();
        let (status, r, h) = send(&s, "POST /_query", &json!({"query": q}).to_string());
        if let Some(want) = l[1].as_u64() {
            let why = plain(r["error"]["reason"].as_str().unwrap_or(""));
            let of = l[3].as_str().unwrap_or("");
            let same = plain(of) == why || of.contains("no viable alternative") && why.starts_with("line ");
            // (what Elasticsearch fails at itself is refused)
            let same = same && l[2] == r["error"]["type"];
            if want >= 500 && status == 400 || want == u64::from(status) && same {
                continue;
            }
            wrong.push(format!(
                "{q}\n  want {want} {} {}\n  got  {status} {} {why} {}",
                l[2], l[3], r["error"]["type"], r["values"]
            ));
            continue;
        }
        if status != 200 {
            wrong.push(format!(
                "{q}\n  want {}\n  got  {status} {}",
                l[2], r["error"]["reason"]
            ));
            continue;
        }
        let mut warned: Vec<&str> = h
            .iter()
            .map(String::as_str)
            .filter(|w| !w.contains("No limit defined"))
            .collect();
        let mut want: Vec<String> = l[3]
            .as_array()
            .unwrap()
            .iter()
            .map(|w| told(w.as_str().unwrap()))
            .collect();
        // (in no order between expressions)
        want.sort();
        warned.sort();
        if l[1] != r["columns"] || !near(&l[2], &r["values"]) || want != warned {
            let what = if l[1] == r["columns"] { "" } else { "columns " };
            wrong.push(format!(
                "{q}\n  want {what}{} {want:?}\n  got  {} {warned:?}",
                if what.is_empty() { &l[2] } else { &l[1] },
                if what.is_empty() { &r["values"] } else { &r["columns"] },
            ));
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
}

/// Queries of `_search` about the same documents, among them `kql` (`testdata/es_recorded_kql_search.jsonl`: the query,
/// then the ids and scores of Elasticsearch 9.5.7 or its status and the reason of the root cause).
#[test]
fn searches_as_recorded() {
    let s = crate::oracle::server();
    let mut lines = include_str!("testdata/es_recorded_esql_fulltext.jsonl").lines();
    good(&s, "PUT /ft", lines.next().unwrap());
    let docs: J = crate::jsonin::from_str(lines.next().unwrap()).unwrap();
    for d in docs.as_array().unwrap() {
        good(&s, &format!("PUT /ft/_doc/{}", d["id"]), &d.to_string());
    }
    good(&s, "POST /ft/_refresh", "");
    let mut wrong = Vec::new();
    for line in include_str!("testdata/es_recorded_kql_search.jsonl").lines() {
        let l: J = crate::jsonin::from_str(line).unwrap();
        let body = json!({"query": l[0], "_source": false});
        let (status, r, _) = send(&s, "POST /ft/_search", &body.to_string());
        let got = match status {
            200 => {
                let mut hits = r["hits"]["hits"].as_array().unwrap().clone();
                hits.sort_by_key(|h| h["_id"].as_str().unwrap().to_string());
                let one = |h: &J| json!([h["_id"], (h["_score"].as_f64().unwrap() * 1e3).round() / 1e3]);
                J::Array(hits.iter().map(one).collect())
            }
            _ => json!([status, r["error"]["root_cause"][0]["reason"]]),
        };
        // (where in the body it is, and what the inner exceptions say, are not told)
        let known =
            |w: &str| w.starts_with('[') && w.contains(':') || w.starts_with("line 1") || w.contains(": [failed");
        let loose = status == 400 && l[0].to_string().contains("kql") && l[1][1].as_str().is_some_and(known);
        if got != l[1] && !(loose && l[1][0] == 400) {
            wrong.push(format!("{}\n  want {}\n  got  {got}", l[0], l[1]));
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
}

/// Nothing else gets the name of a view, and a view no name of something (the texts are of Elasticsearch 9.5.7).
#[test]
fn a_name_is_of_one_thing() {
    let s = crate::oracle::server();
    good(&s, "PUT /i1", "");
    good(&s, "PUT /_query/view/v1", r#"{"query":"ROW a = 1"}"#);
    good(&s, "PUT /_query/view/w1", r#"{"query":"ROW a = 1"}"#);
    let template = r#"{"index_patterns":["v*"],"data_stream":{}}"#;
    good(&s, "PUT /_index_template/t", template);
    let alias = "Invalid alias name [v1]: an index, data stream, ESQL view, or ESQL dataset exists with the same name as the alias";
    let actions = r#"{"actions":[{"add":{"index":"i1","alias":"v1"}}]}"#;
    for (line, body, typ, why) in [
        ("PUT /i1/_alias/v1", "", "invalid_alias_name_exception", alias),
        ("POST /_aliases", actions, "invalid_alias_name_exception", alias),
        (
            "PUT /i2",
            r#"{"aliases":{"v1":{}}}"#,
            "invalid_alias_name_exception",
            alias,
        ),
        (
            "PUT /w1",
            "",
            "invalid_index_name_exception",
            "Invalid index name [w1], already exists as an ESQL view",
        ),
        (
            "PUT /_data_stream/v1",
            "",
            "resource_already_exists_exception",
            "data_stream [v1] already exists as an ESQL view",
        ),
    ] {
        let (status, r, _) = send(&s, line, body);
        let e = &r["error"];
        assert_eq!(
            (status, &e["type"], &e["reason"]),
            (400, &json!(typ), &json!(why)),
            "{line}"
        );
    }
    assert_eq!(send(&s, "GET /i2", "").0, 404);
    good(&s, "PUT /i1/_alias/a1", "");
    for (name, what) in [("i1", "concrete index"), ("a1", "alias")] {
        let (_, r, _) = send(&s, &format!("PUT /_query/view/{name}"), r#"{"query":"ROW a = 1"}"#);
        let why = format!("view [{name}] cannot be created, an existing {what} with that name is present");
        assert_eq!(r["error"]["reason"], why);
    }
}

/// Lengths of time have the range of `java.time.Duration`, periods that of three whole numbers (recorded from
/// Elasticsearch 9.5.7).
#[test]
fn spans_have_ends() {
    let s = crate::oracle::server();
    let at = |by: &str| {
        send(
            &s,
            "POST /_query",
            &json!({"query": format!("ROW x = {by}")}).to_string(),
        )
    };
    let date = "TO_DATETIME(\"2024-01-01\")";
    let day = |n: i64| {
        format!(
            "java.time.DateTimeException: Invalid value for EpochDay (valid values -365243219162 - 365241780471): {n}"
        )
    };
    let long = "java.lang.ArithmeticException: long overflow".to_string();
    let nanos = "java.time.DateTimeException: Date nanos out of range.  Must be between 1970-01-01T00:00:00Z and 2262-04-11T23:47:16.854775807".to_string();
    let year = "java.time.DateTimeException: Invalid value for Year (valid values -999999999 - 999999999): 2147485671";
    for (by, why) in [
        (format!("{date} + (- (-9223372036854775808 milliseconds))"), &long),
        (format!("{date} - (-9223372036854775808 milliseconds)"), &long),
        (
            format!("{date} + (9223372036854775807 milliseconds + 1 millisecond)"),
            &long,
        ),
        (
            format!("{date} + (9223372036854775807 seconds)"),
            &day(106_751_991_187_023),
        ),
        (format!("{date} + (2147483647 years)"), &year.to_string()),
        (
            "TO_DATE_NANOS(\"2024-01-01\") + (- (-9223372036854775808 milliseconds))".into(),
            &nanos,
        ),
    ] {
        let (_, r, told) = at(&by);
        assert_eq!(r["values"], json!([[null]]), "{by}: {r}");
        assert!(told.len() == 3 && told[2].ends_with(why.as_str()), "{by}: {told:?}");
    }
    for (by, want) in [
        (
            "(-9223372036854775807 milliseconds - 2 milliseconds)",
            "-292275001-05-16T16:47:04.191Z",
        ),
        ("(- (5 days - 3 days))", "2023-12-30T00:00:00.000Z"),
    ] {
        assert_eq!(at(&format!("{date} + {by}")).1["values"], json!([[want]]), "{by}");
    }
    for (by, why) in [
        (
            "(- (-2147483648 days))",
            "arithmetic exception in expression [- (-2147483648 days)]: [integer overflow]",
        ),
        (
            "(2147483647 days + 1 day)",
            "arithmetic exception in expression [2147483647 days + 1 day]: [integer overflow]",
        ),
        (
            "(9223372036854775807 minutes)",
            "line 1:38: Number [9223372036854775807] outside of [minutes] range",
        ),
    ] {
        let (status, r, _) = at(&format!("{date} + {by}"));
        assert_eq!((status, &r["error"]["reason"]), (400, &json!(why)));
    }
    // (a number of a query is not one of JSON: `-0` is whole, `-0.0` is not)
    assert_eq!(
        esql(&s, "ROW x = -0, y = -0.0, z = 0 * -1").unwrap().to_string(),
        "[[0,-0.0,0]]"
    );
}

/// The time a query may take is over in every operator, whatever multiplies the rows.
#[test]
fn a_query_ends_in_every_operator() {
    let s = crate::oracle::server();
    let many = (0..40).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
    let fields: Vec<String> = (0..9).map(|i| format!("c{i} = [{many}]")).collect();
    let expand: String = (0..9).map(|i| format!(" | MV_EXPAND c{i}")).collect();
    let row = format!("ROW {}{expand}", fields.join(", "));
    let keys = "c0, c1, c2, c3, c4, c5";
    for last in [
        "STATS c = COUNT(*)".to_string(),
        "WHERE c8 == 77 | LIMIT 1".into(),
        "EVAL s = CONCAT(TO_STRING(c0), \"-\") | WHERE s:\"x\" | LIMIT 1".into(),
        "EVAL s = CONCAT(TO_STRING(c0), \"-\") | DISSECT s \"%{a}-%{b}\" | WHERE a == \"x\"".into(),
        "EVAL s = CONCAT(TO_STRING(c0), \"-\") | GROK s \"%{NUMBER:n}-\" | WHERE n == \"x\"".into(),
        format!("STATS c = COUNT(*) BY {keys}"),
        "SORT c8 | LIMIT 10 | STATS COUNT(*)".into(),
        "INLINE STATS m = MAX(c8) BY c0 | STATS COUNT(*)".into(),
    ] {
        let body = json!({"query": format!("{row} | {last}")}).to_string();
        let req = crate::http::Request {
            method: "POST".into(),
            path: "/_query".into(),
            query: vec![],
            headers: vec![],
            body: body.into(),
        };
        let begun = std::time::Instant::now();
        let r = crate::esql::handle_within(&s, &req, std::time::Duration::from_millis(300));
        let e = r.map(|r| String::from_utf8_lossy(&r.body).into_owned()).unwrap_err();
        assert_eq!(
            (e.status, e.typ.as_str()),
            (429, "timeout_exception"),
            "{last}: {}",
            e.reason
        );
        assert!(begun.elapsed().as_secs() < 20, "{last}: {:?}", begun.elapsed());
    }
}

/// A document older than a field has no value of it, whatever `_source` says, however the query is read (recorded from
/// Elasticsearch 9.5.7: what leaves no trace in the index is as written).
#[test]
fn a_document_older_than_its_field_has_no_value() {
    let s = crate::oracle::server();
    let made =
        r#"{"settings":{"number_of_shards":1},"mappings":{"dynamic":false,"properties":{"id":{"type":"long"}}}}"#;
    good(&s, "PUT /late", made);
    let doc = r#"{"k": "x", "z": 5, "t": "some words", "kn": "y", "kx": "n", "kl": "abcdef", "tk": "some words", "sf": 1.25, "b": true, "d": "2024-01-01", "dn": "2024-01-01T00:00:00.000000001Z", "ip": "10.0.0.1", "v": "1.2.3", "g": [1.0, 2.0], "gs": "POINT (1 2)", "u": 7, "fl": {"a": "b"}, "tn": "no norms", "ti": "no index", "w": "wild", "ln": 9, "lnn": 9, "nv": null, "c": "copied", "tc": "a b c", "kn2": "q", "o": {"i": 3}}"#;
    let put = |id: u32| {
        let mut d: J = crate::jsonin::from_str(doc).unwrap();
        d["id"] = id.into();
        good(&s, &format!("PUT /late/_doc/{id}?refresh=true"), &d.to_string());
    };
    put(1);
    let fields = r#"{"k": {"type": "keyword"}, "z": {"type": "long"}, "t": {"type": "text"}, "kn": {"type": "keyword", "doc_values": false}, "kx": {"type": "keyword", "index": false, "doc_values": false}, "kl": {"type": "keyword", "ignore_above": 3}, "tk": {"type": "text", "fields": {"raw": {"type": "keyword"}}}, "sf": {"type": "scaled_float", "scaling_factor": 100}, "b": {"type": "boolean"}, "d": {"type": "date"}, "dn": {"type": "date_nanos"}, "ip": {"type": "ip"}, "v": {"type": "version"}, "g": {"type": "geo_point"}, "gs": {"type": "geo_shape"}, "u": {"type": "unsigned_long"}, "fl": {"type": "flattened"}, "tn": {"type": "text", "norms": false}, "ti": {"type": "text", "index": false}, "w": {"type": "wildcard"}, "ln": {"type": "long", "doc_values": false}, "lnn": {"type": "long", "doc_values": false, "index": false}, "nv": {"type": "keyword", "null_value": "NULL"}, "c": {"type": "keyword", "copy_to": "ct"}, "ct": {"type": "text"}, "tc": {"type": "token_count", "analyzer": "standard"}, "kn2": {"type": "keyword", "store": true, "doc_values": false}, "o": {"properties": {"i": {"type": "integer"}}}}"#;
    good(&s, "PUT /late/_mapping", &format!(r#"{{"properties":{fields}}}"#));
    put(2);
    // (`t` and `ct` are null in the first one there: here the words of a text are indexed from `_source` when they are
    // first looked for, so a search finds the older document, and its value is one)
    let want: J = crate::jsonin::from_str(r#"{"b": [null, true], "c": [null, "copied"], "ct": ["copied", "copied"], "d": [null, "2024-01-01T00:00:00.000Z"], "dn": [null, "2024-01-01T00:00:00.000000001Z"], "fl": [null, {"a": "b"}], "g": ["POINT (1.0 2.0)", "POINT (1.0 2.0)"], "gs": ["POINT (1.0 2.0)", "POINT (1.0 2.0)"], "id": [1, 2], "ip": [null, "10.0.0.1"], "k": [null, "x"], "kl": [null, null], "kn": [null, "y"], "kn2": [null, "q"], "kx": ["n", "n"], "ln": [null, 9], "lnn": [9, 9], "nv": [null, "NULL"], "o.i": [null, 3], "sf": [null, 1.25], "t": ["some words", "some words"], "tc": [null, 3], "ti": ["no index", "no index"], "tk": [null, "some words"], "tk.raw": [null, "some words"], "tn": ["no norms", "no norms"], "u": [null, 7], "v": [null, "1.2.3"], "w": [null, "wild"], "z": [null, 5]}"#).unwrap();
    let look = |how: &str| {
        for more in ["", " METADATA _id", " METADATA _source"] {
            let names: Vec<&String> = want.as_object().unwrap().keys().collect();
            let list = names.iter().map(|n| n.as_str()).collect::<Vec<_>>().join(", ");
            let rows = esql(&s, &format!("FROM late{more} | SORT id | KEEP {list}")).unwrap();
            for (i, n) in names.iter().enumerate() {
                assert_eq!(json!([rows[0][i], rows[1][i]]), want[n.as_str()], "{n} {how}{more}");
            }
        }
        for (cond, ids) in [
            ("kn == \"y\"", json!([[2]])),
            ("lnn == 9", json!([[1], [2]])),
            ("LENGTH(t) > 1", json!([[1], [2]])),
            ("LENGTH(ti) > 1", json!([[1], [2]])),
        ] {
            let got = esql(&s, &format!("FROM late | WHERE {cond} | SORT id | KEEP id"));
            assert_eq!(got, Ok(ids), "{cond} {how}");
        }
    };
    look("");
    crate::exec::with_legacy(true, || look("by scroll"));
    good(&s, "POST /late/_forcemerge?max_num_segments=1", "");
    look("merged");
}

/// Where the index has a value is asked once for many pages of rows; every page gets its own part of the answer.
#[test]
fn values_of_source_over_many_pages() {
    let s = crate::oracle::server();
    let made =
        r#"{"settings":{"number_of_shards":1},"mappings":{"dynamic":false,"properties":{"id":{"type":"long"}}}}"#;
    good(&s, "PUT /many", made);
    let put = |ids: std::ops::Range<u32>| {
        let line = |i: u32| {
            let kn = if i.is_multiple_of(3) {
                J::Null
            } else {
                json!(format!("v{}", i % 7))
            };
            format!("{{\"index\":{{}}}}\n{}\n", json!({"id": i, "kn": kn}))
        };
        good(&s, "POST /many/_bulk?refresh=true", &ids.map(line).collect::<String>());
    };
    put(0..4500);
    let kn = r#"{"properties":{"kn":{"type":"keyword","doc_values":false}}}"#;
    good(&s, "PUT /many/_mapping", kn);
    put(4500..20000);
    good(&s, "POST /many/_forcemerge?max_num_segments=1", "");
    let held = |from: u32| (from..20000).filter(|i| !i.is_multiple_of(3)).count();
    let sum = |from: u32| {
        (from..20000)
            .filter(|i| !i.is_multiple_of(3))
            .map(u64::from)
            .sum::<u64>()
    };
    let q = "FROM many | WHERE kn IS NOT NULL | STATS c = COUNT(*), s = SUM(id), least = MIN(id)";
    assert_eq!(esql(&s, q), Ok(json!([[held(4500), sum(4500), 4501]])));
    let q = "FROM many | STATS c = COUNT(kn), all = COUNT(*)";
    assert_eq!(esql(&s, q), Ok(json!([[held(4500), 20000]])));
    // (a scored search has all rows of a segment at once)
    let q = "FROM many METADATA _score | WHERE id >= 9000 | STATS c = COUNT(kn)";
    assert_eq!(esql(&s, q), Ok(json!([[held(9000)]])));
}

/// The zone of a request, also when it stands before the query.
#[test]
fn a_zone_is_that_of_texts_and_of_answers() {
    let s = crate::oracle::server();
    for (i, at) in ["2025-12-31T17:59:59Z", "2025-12-31T18:30:00Z"].iter().enumerate() {
        good(
            &s,
            &format!("PUT /d/_doc/{i}?refresh=true"),
            &json!({"at": at}).to_string(),
        );
    }
    let q = "FROM d | WHERE at < \"2026-01-01\"";
    let want = Ok(json!([["2025-12-31T23:59:59.000+06:00"]]));
    assert_eq!(ask(&s, json!({"query": q, "time_zone": "Asia/Bishkek"})), want);
    assert_eq!(esql(&s, &format!("SET time_zone=\"Asia/Bishkek\"; {q}")), want);
    assert_eq!(
        esql(&s, q),
        Ok(json!([["2025-12-31T17:59:59.000Z"], ["2025-12-31T18:30:00.000Z"]]))
    );
    for (set, why) in [
        ("SET nope=1;", "line 1:1: Unknown setting [nope]"),
        (
            "SET time_zone=1;",
            "line 1:1: Setting [time_zone] must be of type KEYWORD",
        ),
        (
            "SET time_zone=\"X/Y\";",
            "line 1:1: Error validating setting [time_zone]: Invalid time zone [X/Y]",
        ),
        (
            "SET time_zone=\"UTC\"",
            "line 1:21: mismatched input 'ROW' expecting ';'",
        ),
        ("SET time_zone;", "line 1:14: mismatched input ';' expecting '='"),
    ] {
        assert_eq!(esql(&s, &format!("{set} ROW a=1")).unwrap_err(), why, "{set}");
    }
    // (the places are those in all of the text)
    for (q, why) in [
        (
            "SET time_zone=\"UTC\"; ROW a = #",
            "line 1:30: token recognition error at: '#'",
        ),
        (
            "\n\nSET time_zone=\"UTC\"; ROW a = # ",
            "line 3:30: token recognition error at: '#'",
        ),
    ] {
        assert_eq!(esql(&s, q).unwrap_err(), why, "{q}");
    }
    let q = r#"SET /* ; */ time_zone = "UTC" ; ROW a = "x;y""#;
    assert_eq!(esql(&s, q), Ok(json!([["x;y"]])));
}

/// A field with several mappings is read by the index a row is of; what is done with it is done for each type.
#[test]
fn a_field_of_several_types_needs_a_conversion() {
    let s = crate::oracle::server();
    let index = |name: &str, ty: &str, v: J| {
        let m = json!({"mappings": {"properties": {"v": {"type": ty}, "@timestamp": {"type": ty}}}});
        good(&s, &format!("PUT /{name}"), &m.to_string());
        good(
            &s,
            &format!("PUT /{name}/_doc/1?refresh=true"),
            &json!({"v": v, "@timestamp": v}).to_string(),
        );
    };
    index("a1", "long", json!(12));
    index("a2", "keyword", json!("7"));
    let e = esql(&s, "FROM a1, a2 | SORT v").unwrap_err();
    assert!(
        e.contains("Cannot use field [v] due to ambiguities being mapped as [2] incompatible types"),
        "{e}"
    );
    assert_eq!(esql(&s, "FROM a1, a2 | STATS SUM(v::long)"), Ok(json!([[19]])));
    assert_eq!(esql(&s, "FROM a1, a2 | KEEP v"), Ok(json!([[null], [null]])));
    // dates of both resolutions are one type
    index("d1", "date", json!("2024-05-01T10:20:30Z"));
    index("d2", "date_nanos", json!("2024-05-01T10:40:30.123456789Z"));
    let hour = json!([[2, "2024-05-01T10:00:00.000Z"]]);
    for by in ["TBUCKET(1 hour)", "BUCKET(@timestamp, 1 hour)", "DATE_TRUNC(1 hour, v)"] {
        assert_eq!(
            esql(&s, &format!("FROM d1, d2 | STATS COUNT(*) BY {by}")),
            Ok(hour.clone()),
            "{by}"
        );
    }
    let max = json!([["2024-05-01T10:40:30.123456789Z"]]);
    assert_eq!(esql(&s, "FROM d1, d2 | STATS MAX(v)"), Ok(max));
}

/// `GROK`, `RLIKE` and the regular expressions of a search take an operator with nothing before it for a character.
#[test]
fn an_operator_with_nothing_before_it_is_a_character() {
    let s = crate::oracle::server();
    good(&s, "PUT /x", r#"{"mappings":{"properties":{"k":{"type":"keyword"}}}}"#);
    for (i, k) in ["*ab", "?iA", "+a", "{2}", "]a"].iter().enumerate() {
        good(
            &s,
            &format!("PUT /x/_doc/{i}?refresh=true"),
            &json!({"k": k}).to_string(),
        );
    }
    for (pattern, id) in [("*ab", "0"), ("(?i)A", "1"), ("+a", "2"), ("{2}", "3"), ("]a", "4")] {
        let q = json!({"query": {"regexp": {"k": pattern}}}).to_string();
        let r = good(&s, "POST /x/_search", &q);
        assert_eq!(r["hits"]["hits"][0]["_id"], *id, "{pattern}");
        assert_eq!(r["hits"]["total"]["value"], 1, "{pattern}");
    }
}

/// A star in backquotes is a character of the name, outside of them it stands for any.
#[test]
fn a_quoted_star_is_no_wildcard() {
    let s = crate::oracle::server();
    let two = "ROW a = 1 | EVAL `V*` = 2, V2 = 3";
    for (end, want) in [
        ("KEEP `V*`", json!([[2]])),
        ("KEEP V*", json!([[2, 3]])),
        ("KEEP `V*`*", json!([[2]])),
        ("DROP `V*`", json!([[1, 3]])),
        ("STATS COUNT(*) | RENAME `COUNT(*)` AS `n*` | KEEP `n*`", json!([[1]])),
    ] {
        assert_eq!(esql(&s, &format!("{two} | {end}")), Ok(want), "{end}");
    }
    for (end, why) in [
        ("KEEP `x*`", "Unknown column [x*]"),
        ("KEEP x*", "No matches found for pattern [x*]"),
        ("DROP `*`", "Unknown column [*]"),
        (
            "RENAME a* AS b",
            "Using wildcards [*] in RENAME is not allowed [a* AS b]",
        ),
        ("MV_EXPAND a*", "token recognition error at: '*'"),
    ] {
        let e = esql(&s, &format!("ROW a = 1 | {end}")).unwrap_err();
        assert!(e.ends_with(why), "{end}: {e}");
    }
}

/// A text with a keyword under it is read from the doc values of that one, unless it leaves out a value: recorded from
/// Elasticsearch 9.5.7.
#[test]
fn texts_are_read_from_the_keyword_under_them() {
    let s = crate::oracle::server();
    let kinds = [
        ("t1", json!({"type": "keyword"}), json!(["A", "B", "a", "z"])),
        ("t2", json!({"type": "keyword", "ignore_above": 256}), json!(["B", "a"])),
        (
            "t3",
            json!({"type": "keyword", "doc_values": false}),
            json!(["B", "a", "B"]),
        ),
        ("t4", json!({"type": "keyword", "index": false}), json!(["B", "a"])),
        (
            "t6",
            json!({"type": "keyword", "null_value": "N"}),
            json!(["B", "N", "a"]),
        ),
        ("t7", json!({"type": "keyword", "ignore_above": 1}), json!(["B", "a"])),
    ];
    let mut fields = serde_json::Map::new();
    let mut doc = serde_json::Map::new();
    for (name, k, _) in &kinds {
        fields.insert(name.to_string(), json!({"type": "text", "fields": {"k": k}}));
        doc.insert(name.to_string(), json!(["B", "a", "B"]));
    }
    fields.insert(
        "t5".into(),
        json!({"type": "text", "store": true, "fields": {"k": {"type": "keyword"}}}),
    );
    doc.insert("t5".into(), json!(["B", "a", "B"]));
    doc.insert("t6".into(), json!(["B", null, "a", "B"]));
    fields.insert("more".into(), json!({"type": "text", "copy_to": "t1"}));
    doc.insert("more".into(), json!(["z", "A"]));
    good(&s, "PUT /t", &json!({"mappings": {"properties": fields}}).to_string());
    good(&s, "PUT /t/_doc/1?refresh=true", &J::Object(doc).to_string());
    for (name, _, want) in &kinds {
        assert_eq!(
            esql(&s, &format!("FROM t | KEEP {name}")),
            Ok(json!([[want]])),
            "{name}"
        );
    }
    assert_eq!(esql(&s, "FROM t | KEEP t5"), Ok(json!([[["B", "a", "B"]]])));
    assert_eq!(esql(&s, "FROM t | STATS COUNT(t2)"), Ok(json!([[2]])));
    let long = json!({"t7": ["Bbbbbbb", "a", "B"]}).to_string();
    good(&s, "PUT /t/_doc/1?refresh=true", &long);
    assert_eq!(esql(&s, "FROM t | KEEP t7"), Ok(json!([[["Bbbbbbb", "a", "B"]]])));
}

/// What is read from columns is what `_source` tells, for every kind of field, in several segments, shards and indices.
#[test]
fn columns_and_source_tell_the_same() {
    let s = crate::oracle::server();
    let fields = json!({
        "n": {"type": "long", "null_value": 7}, "i": {"type": "integer"}, "u": {"type": "unsigned_long"},
        "d": {"type": "double"}, "f": {"type": "float"}, "h": {"type": "half_float"},
        "sc": {"type": "scaled_float", "scaling_factor": 100}, "b": {"type": "boolean"}, "at": {"type": "date"},
        "ns": {"type": "date_nanos"}, "ip": {"type": "ip"}, "v": {"type": "version"},
        "k": {"type": "keyword", "ignore_above": 5, "copy_to": "all"},
        "all": {"type": "keyword"}, "same": {"type": "alias", "path": "k"},
        "nodv": {"type": "keyword", "doc_values": false}, "c": {"type": "constant_keyword", "value": "x"},
        "t": {"type": "text", "fields": {"k": {"type": "keyword", "null_value": "none"}}},
        "g": {"type": "geo_point"}, "o": {"properties": {"x": {"type": "short"}}}
    });
    let settings = json!({"number_of_shards": 2, "number_of_replicas": 0});
    let made = json!({"settings": settings, "mappings": {"properties": fields}});
    good(&s, "PUT /p1", &made.to_string());
    good(
        &s,
        "PUT /p2",
        r#"{"mappings":{"properties":{"n":{"type":"long"},"k":{"type":"keyword"},"z":{"type":"long"}}}}"#,
    );
    for i in 0..60 {
        let mut d = json!({
            "n": i % 9, "i": [i, 3, i], "u": i * 11, "d": i as f64 / 3.0, "f": 0.1 * i as f64, "h": [1.1, i],
            "sc": i as f64 / 7.0, "b": [i % 2 == 0, true], "at": [1767225600000i64 + i * 1000, "2024-05-06"],
            "ns": "2024-05-06T01:02:03.123456789Z", "ip": ["10.0.0.9", format!("10.0.0.{i}")],
            "v": ["1.10.0", "1.2.0"], "k": ["b", "a", "b", "too long"], "nodv": ["q", "p"],
            "t": ["w", null, "a"], "g": [1.5, i], "o": [{"x": 2}, {"x": 1}]
        });
        match i % 5 {
            0 => d["n"] = J::Null,
            1 => d["k"] = json!([]),
            2 => d = json!({"n": [5, null], "t": null}),
            _ => {}
        }
        let refresh = if i % 13 == 0 { "?refresh=true" } else { "" };
        good(&s, &format!("PUT /p1/_doc/{i}{refresh}"), &d.to_string());
        good(
            &s,
            &format!("PUT /p2/_doc/{i}{refresh}"),
            &json!({"n": i, "k": "p2", "z": i}).to_string(),
        );
    }
    good(&s, "DELETE /p1/_doc/13", "");
    good(&s, "PUT /p1/_doc/14", r#"{"n":100}"#);
    good(&s, "POST /p1,p2/_refresh", "");
    let limited = r#"{"actions":[{"add":{"index":"p1","alias":"some","filter":{"term":{"k":"a"}}}}]}"#;
    good(&s, "POST /_aliases", limited);
    let routed = r#"{"actions":[{"add":{"index":"p1","alias":"routed","search_routing":"7"}}]}"#;
    good(&s, "POST /_aliases", routed);
    for from in ["p1", "p1,p2", "p*,-p2", "some", "some,p2", "routed,p2"] {
        let mut queries = vec![
            "WHERE n > 5 | LIMIT 1000".to_string(),
            "WHERE n > 3 AND k == \"a\" | STATS c = COUNT(*), m = MAX(d) BY k, b".to_string(),
            "STATS COUNT(*) BY b = BUCKET(at, 1 day) | SORT b".to_string(),
            "SORT ip DESC, n | LIMIT 20 | KEEP ip, n, k".to_string(),
            "EVAL x = MV_MAX(i) + n | STATS SUM(x), COUNT_DISTINCT(v), PERCENTILE(d, 50)".to_string(),
            "INLINE STATS m = AVG(n) BY k | LIMIT 1000".to_string(),
            "WHERE t.k == \"none\" | STATS COUNT(*)".to_string(),
            "KEEP _id, _version, _index, n, sc | LIMIT 1000".to_string(),
            "WHERE n > 2 | KEEP _source, k | LIMIT 1000".to_string(),
            "KEEP _ignored, _score, t | SORT t, _ignored | LIMIT 1000".to_string(),
        ];
        for f in fields
            .as_object()
            .unwrap()
            .keys()
            .chain([&"z".to_string(), &"t.k".to_string()])
        {
            queries.push(format!("KEEP {f} | LIMIT 1000"));
        }
        for q in queries {
            let from = match q.contains("INLINE") {
                true => from.to_string(),
                false => format!("{from} METADATA _index, _id, _version, _source, _ignored, _score"),
            };
            for filter in [J::Null, json!({"bool": {"filter": [{"range": {"n": {"gte": 2}}}]}})] {
                let mut body = json!({"query": format!("FROM {from} | {q}")});
                if !filter.is_null() {
                    body["filter"] = filter;
                }
                let mut told = [true, false].map(|legacy| {
                    let body = body.to_string();
                    let (status, mut r, w) =
                        crate::esql::native::with_legacy(legacy, || send(&s, "POST /_query", &body));
                    let parts = ["columns", "values", "documents_found", "values_loaded", "error"];
                    (status, parts.map(|p| r[p].take()), w)
                });
                // (an object is no column, and one field is in the other index alone)
                let none = q.starts_with("KEEP o ") || q.starts_with("KEEP z ") && !from.contains(",p2");
                let want = if none { 400 } else { 200 };
                assert_eq!(told[0].0, want, "{body}: {}", told[0].1[4]);
                let columns = told[1].clone();
                let rows = |t: &J| t.as_array().cloned().unwrap_or_default();
                let other = rows(&told[0].1[1])
                    .into_iter()
                    .zip(rows(&columns.1[1]))
                    .find(|(a, b)| a != b);
                assert_eq!(other, None, "{body}");
                assert_eq!(std::mem::take(&mut told[0]), columns, "{body}");
            }
        }
    }
    // (every text is null or has a null among its values; one document is deleted and one has none)
    let none = good(&s, "POST /p1/_count", r#"{"query":{"term":{"t.k":"none"}}}"#);
    assert_eq!(none["count"], 58);
}

/// A `flattened` and what may be done with it, against recorded answers of Elasticsearch 9.5.7.
#[test]
fn a_flattened_is_an_object_of_keywords() {
    let s = crate::oracle::server();
    let mut lines = include_str!("testdata/es_recorded_esql_flattened.jsonl").lines();
    good(&s, "PUT /fl1", lines.next().unwrap());
    let docs: Vec<J> = crate::jsonin::from_str(lines.next().unwrap()).unwrap();
    for (i, d) in docs.iter().enumerate() {
        good(&s, &format!("PUT /fl1/_doc/{}?refresh=true", i + 1), &d.to_string());
    }
    let mut wrong = Vec::new();
    for line in lines {
        let want: J = crate::jsonin::from_str(line).unwrap();
        let (status, r, _) = send(&s, "POST /_query", &json!({"query": want[0]}).to_string());
        let had = match status {
            200 => json!([want[0], r["columns"], r["values"]]),
            400 => json!([want[0], r["error"]["reason"]]),
            _ => json!([want[0], status, r]),
        };
        if had != want {
            wrong.push(format!("{line}\n   {had}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// What `JSON_EXTRACT` takes out of `_source` is written as it was sent.
#[test]
fn an_object_of_the_source_keeps_its_text() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /sp/_doc/1?refresh=true",
        r#"{ "a" : { "b": 1.50,  "c":"x" } }"#,
    );
    let q = "FROM sp METADATA _source | EVAL j = JSON_EXTRACT(_source, \"$.a\"), n = JSON_EXTRACT(_source, \"$.a.b\") | KEEP j, n";
    assert_eq!(esql(&s, q), Ok(json!([[r#"{ "b": 1.50,  "c":"x" }"#, "1.50"]])));
}

/// An index that is not there is told of as Elasticsearch does: alone, and beside one that is.
#[test]
fn an_index_that_is_not_there() {
    let s = crate::oracle::server();
    let ask = |method: &str, path: &str, body: &str| {
        let r = s.handle(&crate::oracle::request(method, path, body));
        let v: J = crate::jsonin::from_slice(&r.body).unwrap();
        (r.status, v["error"]["reason"].as_str().unwrap_or("").to_string())
    };
    assert_eq!(ask("PUT", "/pub1/_doc/1", r#"{"a":1}"#).0, 201);
    for (from, status, why) in [
        ("nothere", 400, "Unknown index [nothere]"),
        ("nothere,gone", 400, "Unknown index [nothere,gone]"),
        ("zz*,nothere", 400, "Unknown index [zz*,nothere]"),
        ("pub1,nothere", 404, "no such index [nothere]"),
        ("pub*,nothere", 404, "no such index [nothere]"),
        ("nothere,pub1,gone", 404, "no such index [nothere]"),
    ] {
        let (st, reason) = ask("POST", "/_query", &json!({"query": format!("FROM {from}")}).to_string());
        assert_eq!((st, &*reason), (status, why), "{from}");
    }
}

/// Columns made of a long expression are planned in the time of its length, not of its square.
#[test]
fn columns_of_a_long_expression() {
    let s = crate::oracle::server();
    good(&s, "PUT /few/_doc/1?refresh=true", r#"{"n":1}"#);
    let sum = vec!["n"; 950].join("+");
    let evals: Vec<String> = (0..300).map(|i| format!("a{i}=x+x")).collect();
    let started = std::time::Instant::now();
    let r = esql(
        &s,
        &format!("FROM few | EVAL x={sum} | EVAL {} | KEEP a299", evals.join(",")),
    );
    assert_eq!(r, Ok(json!([[1900]])));
    // (it took 15 s)
    assert!(started.elapsed().as_secs() < 5, "{:?}", started.elapsed());
}

/// The rows of a condition where Elasticsearch gives it to its index, and where it is worked out for every row.
fn found(s: &Server, condition: &str) -> (Result<J, String>, Result<J, String>) {
    let ids = |q: String| {
        esql(s, &q).map(|v| {
            let ids = v.as_array().unwrap().iter().map(|r| r[0].clone());
            J::Array(ids.collect())
        })
    };
    (
        ids(format!("FROM cmp | WHERE {condition} | SORT id | KEEP id")),
        ids(format!(
            "FROM cmp | EVAL w = {condition} | WHERE w IS NOT NULL AND w | SORT id | KEEP id"
        )),
    )
}

/// The index of the recorded conditions.
fn compared_index() -> (Server, std::str::Lines<'static>) {
    let s = crate::oracle::server();
    let mut lines = include_str!("testdata/es_recorded_esql_conditions.jsonl").lines();
    good(&s, "PUT /cmp", lines.next().unwrap());
    let docs: J = crate::jsonin::from_str(lines.next().unwrap()).unwrap();
    for d in docs.as_array().unwrap() {
        good(&s, &format!("PUT /cmp/_doc/{}", d["id"]), &d.to_string());
    }
    good(&s, "POST /cmp/_refresh", "");
    (s, lines)
}

/// Conditions on fields of all types with constants at and past their limits, fractions, zeros of both signs and dates of
/// both units, alone and joined (`testdata/es_recorded_esql_conditions.jsonl`: the index, its documents, then the
/// condition with what Elasticsearch 9.5.7 finds, and what it finds row by row if that is something else; 400 for what
/// it refuses). It answers some of them wrongly, which are not in there: a date compared with constants of both units
/// (500, or some of the rows), contradictions under `NOT` (also the rows without a value), and a null that a function
/// gave among constants under `NOT`. Where it refuses the condition of its index only (a constant that the field cannot
/// have), the rows are those it finds row by row.
#[test]
fn conditions_as_recorded() {
    let (s, lines) = compared_index();
    let mut wrong = Vec::new();
    for line in lines {
        let l: J = crate::jsonin::from_str(line).unwrap();
        let condition = l[0].as_str().unwrap();
        let (there, here) = found(&s, condition);
        let by_row = l.get(2).unwrap_or(&l[1]);
        for (want, got) in [(&l[1], there), (by_row, here)] {
            // (`ask` takes no other status than 400)
            let same = match &got {
                Ok(ids) if want.is_u64() => by_row == ids,
                Ok(ids) => ids == want,
                Err(_) => by_row.as_u64() == Some(400),
            };
            if !same {
                wrong.push(format!("{condition}: {got:?}, not {want}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} are wrong:\n{}", wrong.len(), wrong.join("\n"));
}

fn below(seed: &mut u64, n: usize) -> usize {
    *seed = (seed.wrapping_mul(6_364_136_223_846_793_005)).wrapping_add(1_442_695_040_888_963_407);
    (*seed >> 33) as usize % n
}

/// Some comparison of a field with some of the constants.
fn one_of(seed: &mut u64, f: &str, of: &[&str]) -> String {
    let (a, b) = (of[below(seed, of.len())], of[below(seed, of.len())]);
    match below(seed, 8) {
        0..=2 => format!("{f} == {a}"),
        3 | 4 => format!("{a} == {f}"),
        5 => format!("{f} IN ({a}, {b})"),
        6 => format!("{f} IN ({a})"),
        _ => format!("{f} {} {a}", ["<", "<=", ">", ">=", "!="][below(seed, 5)]),
    }
}

/// Conditions joined into one, or pushed into the search, find what each of them finds alone.
#[test]
fn conditions_joined_are_the_same() {
    let (s, _) = compared_index();
    // (no zeros and no parts of a millisecond: those are looked for in another way in an index)
    let numbers = [
        "1",
        "2",
        "2.0",
        "2.5",
        "-1",
        "-128",
        "-129",
        "127",
        "128",
        "32767",
        "32768",
        "2147483647",
        "2147483648",
        "-2147483649",
        "9223372036854775807",
        "1e19",
        "-1e19",
        "1e300",
        "-1e300",
        "NULL",
    ];
    let dates = [
        "\"2020-01-01\"",
        "\"2021-01-01\"",
        "TO_DATETIME(\"2020-01-01\")",
        "TO_DATETIME(\"2021-01-01\")",
        "TO_DATE_NANOS(\"2020-01-01\")",
        "TO_DATE_NANOS(\"2021-01-01\")",
        "\"2021-01-01T00:00:00.001Z\"",
        "NULL",
    ];
    let ips = [
        "\"1.2.3.4\"",
        "TO_IP(\"1.2.3.4\")",
        "\"::1\"",
        "TO_IP(\"::ffff:1.2.3.5\")",
        "NULL",
    ];
    let versions = ["\"1.2.0\"", "TO_VERSION(\"1.10.0\")", "\"x\"", "NULL"];
    let texts = ["\"a\"", "\"\"", "\"é\"", "k", "t", "CONCAT(\"a\", \" b\")", "NULL"];
    let fields: [(&str, &[&str]); 14] = [
        ("yt", &numbers),
        ("sh", &numbers),
        ("i", &numbers),
        ("n", &numbers),
        ("x", &numbers),
        ("sf", &numbers),
        ("f", &numbers),
        ("h", &numbers),
        ("d", &dates),
        ("dn", &dates),
        ("ip", &ips),
        ("v", &versions),
        ("k", &texts),
        ("t", &texts),
    ];
    let mut seed = 5u64;
    let mut answered = 0;
    for _ in 0..4_000 {
        let (f, of) = fields[below(&mut seed, fields.len())];
        let (a, b, own) = (
            one_of(&mut seed, f, of),
            one_of(&mut seed, f, of),
            one_of(&mut seed, f, of),
        );
        let (g, other) = fields[below(&mut seed, fields.len())];
        let c = match below(&mut seed, 3) {
            0 => one_of(&mut seed, g, other),
            _ => own,
        };
        let (joined, alone) = match below(&mut seed, 3) {
            0 => (
                format!("({a} OR {b}) AND {c}"),
                "(COALESCE(p, false) OR COALESCE(q, false)) AND COALESCE(r, false)",
            ),
            1 => (
                format!("{a} OR {b} OR {c}"),
                "COALESCE(p, false) OR COALESCE(q, false) OR COALESCE(r, false)",
            ),
            // (of what has a value: `NOT` of nothing is nothing)
            _ if [&a, &b, &c].iter().any(|x| x.contains("NULL")) => continue,
            _ => (
                format!("NOT ({a} OR {b}) OR {c}"),
                "CASE(p OR q, false, p IS NULL OR q IS NULL, false, true) OR COALESCE(r, false)",
            ),
        };
        let both =
            |q: String| esql(&s, &q).map(|v| (v.as_array().unwrap().iter()).map(|r| r[0].clone()).collect::<Vec<J>>());
        let joined = both(format!("FROM cmp | WHERE {joined} | SORT id | KEEP id"));
        let apart = both(format!(
            "FROM cmp | EVAL p = {a}, q = {b}, r = {c} | WHERE {alone} | SORT id | KEEP id"
        ));
        assert_eq!(joined.is_ok(), apart.is_ok(), "{a}, {b}, {c}: {joined:?} {apart:?}");
        if joined.is_ok() {
            answered += 1;
            assert_eq!(joined, apart, "{a}, {b}, {c}");
        }
    }
    assert!(answered > 2_000, "{answered}");
}

/// `TOP` keeps the first of all values in their order, those that are equal as they came, however they come; it takes no
/// longer when each of them goes before all the others.
#[test]
fn top_of_many_values() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /tops",
        r#"{"mappings":{"properties":{"v":{"type":"long"},"o":{"type":"long"}}}}"#,
    );
    let docs: String = (0..200)
        .map(|d| {
            let v: Vec<i64> = (0..1_000).map(|i| d * 1_000 + i).collect();
            format!("{{\"index\":{{\"_id\":\"{d}\"}}}}\n{}\n", json!({"v": v, "o": d % 7}))
        })
        .collect();
    good(&s, "POST /tops/_bulk?refresh=true", &docs);
    let started = std::time::Instant::now();
    for order in ["desc", "asc"] {
        let r = esql(&s, &format!("FROM tops | STATS t = TOP(v, 100000, \"{order}\")")).unwrap();
        let t = r[0][0].as_array().unwrap();
        assert_eq!(t.len(), 100_000);
        let want = |i: i64| if order == "desc" { 199_999 - i } else { i };
        assert!(t.iter().zip(0..).all(|(v, i)| *v == json!(want(i))), "{order}");
    }
    // (22 s when it put each value into its place)
    let took = started.elapsed();
    assert!(took.as_secs() < 6, "{took:?}");
    for most in [1, 2, 3, 30, 199, 200, 500] {
        for order in ["desc", "asc"] {
            let r = esql(&s, &format!("FROM tops | STATS t = TOP(o, {most}, \"{order}\")")).unwrap();
            let mut all: Vec<i64> = (0..200).map(|d| d % 7).collect();
            all.sort_by_key(|o| if order == "desc" { -o } else { *o });
            all.truncate(most);
            let want = if most == 1 { json!(all[0]) } else { json!(all) };
            assert_eq!(r[0][0], want, "{most} {order}");
        }
    }
}

/// Thousands of conditions on one field are put into one without comparing each with all.
#[test]
fn many_conditions_become_one() {
    let (s, _) = compared_index();
    let all: Vec<String> = (0..40)
        .map(|c| {
            let of: Vec<String> = (0..500).map(|i| (2 * (500 * c + i)).to_string()).collect();
            format!("n IN ({})", of.join(", "))
        })
        .collect();
    let started = std::time::Instant::now();
    let r = esql(&s, &format!("FROM cmp | WHERE {} | SORT id | KEEP n", all.join(" OR ")));
    assert_eq!(r.unwrap(), json!([[0], [2], [128]]));
    assert!(started.elapsed().as_secs() < 5, "{:?}", started.elapsed());
}

/// What a body may say beside the query is of its type, or refused.
#[test]
fn options_are_of_their_types() {
    let s = crate::oracle::server();
    let q = "ROW a=1, b=2";
    assert_eq!(ask(&s, json!({"query": q, "columnar": "true"})), Ok(json!([[1], [2]])));
    assert_eq!(ask(&s, json!({"query": q, "columnar": "false"})), Ok(json!([[1, 2]])));
    for (body, why) in [
        (
            json!({"query": q, "columnar": 5}),
            "columnar doesn't support values of type: VALUE_NUMBER",
        ),
        (
            json!({"query": q, "columnar": null}),
            "columnar doesn't support values of type: VALUE_NULL",
        ),
        (
            json!({"query": q, "profile": {}}),
            "profile doesn't support values of type: START_OBJECT",
        ),
        (
            json!({"query": q, "settings": 1}),
            "settings doesn't support values of type: VALUE_NUMBER",
        ),
        (
            json!({"query": q, "include_ccs_metadata": 1}),
            "include_ccs_metadata doesn't support values of type: VALUE_NUMBER",
        ),
        (
            json!({"query": q, "filter": "a"}),
            "filter doesn't support values of type: VALUE_STRING",
        ),
        (
            json!({"query": q, "columnar": "yes"}),
            "failed to parse field [columnar]",
        ),
        (json!({"query": q, "time_zone": 5}), "failed to parse field [time_zone]"),
    ] {
        let e = ask(&s, body.clone()).unwrap_err();
        assert!(e.ends_with(&format!("[esql/query] {why}")), "{body}: {e}");
    }
    let (status, r, _) = send(&s, "POST /_query", "[]");
    assert_eq!(status, 400, "{r}");
}

/// A column that has no values says why when it is renamed, and only it does: another one may take its name.
#[test]
fn a_new_name_keeps_why_there_are_no_values() {
    let s = crate::oracle::server();
    let m = r#"{"mappings":{"properties":{"bin":{"type":"binary"},"n":{"type":"long"},
        "v":{"type":"dense_vector","dims":2}}}}"#;
    good(&s, "PUT /i", m);
    good(&s, "PUT /i/_doc/1?refresh=true", r#"{"n":5}"#);
    let e = esql(&s, "FROM i | RENAME bin AS x | EVAL y = x").unwrap_err();
    assert!(e.contains("unsupported type [binary]"), "{e}");
    for q in [
        "FROM i | DROP n | RENAME v AS n | KEEP n",
        "FROM i | RENAME v AS n | KEEP n",
    ] {
        assert_eq!(esql(&s, q), Ok(json!([[null]])), "{q}");
    }
}

/// `_index_mode` is that of the index.
#[test]
fn the_mode_of_an_index() {
    let s = crate::oracle::server();
    let m = r#"{"settings":{"index.mode":"time_series","index.routing_path":["h"]},"mappings":{"properties":{
        "@timestamp":{"type":"date"},"h":{"type":"keyword","time_series_dimension":true}}}}"#;
    good(&s, "PUT /ts", m);
    let now = crate::util::now_ms() as u64;
    let doc = json!({"@timestamp": now, "h": "a"}).to_string();
    good(&s, "POST /ts/_doc?refresh=true", &doc);
    good(&s, "PUT /pl/_doc/1?refresh=true", &doc);
    let q = "FROM ts, pl METADATA _index_mode | SORT _index_mode | KEEP _index_mode";
    assert_eq!(esql(&s, q), Ok(json!([["standard"], ["time_series"]])));
    let q = "FROM ts METADATA _index_mode | EVAL x = @timestamp::string, y = _index_mode | KEEP y";
    assert_eq!(esql(&s, q), Ok(json!([["time_series"]])));
}

/// A condition that would be more clauses of a search than it may have is worked out row by row.
#[test]
fn conditions_past_the_limit_of_clauses() {
    let (s, _) = compared_index();
    let likes: Vec<String> = (0..4_097).map(|i| format!("\"a{i}*\"")).collect();
    let all = format!("k LIKE ({}, \"b*\")", likes.join(", "));
    assert_eq!(esql(&s, &format!("FROM cmp | WHERE {all} | KEEP id")), Ok(json!([[4]])));
    // (two that fit, each alone)
    let half = |from: usize| format!("k LIKE ({}, \"b*\")", likes[from..from + 2_040].join(", "));
    let both = format!("FROM cmp | WHERE {} AND {} | KEEP id", half(0), half(2_050));
    assert_eq!(esql(&s, &both), Ok(json!([[4]])));
    let both = format!("FROM cmp | WHERE {} | WHERE {} | KEEP id", half(0), half(2_050));
    assert_eq!(esql(&s, &both), Ok(json!([[4]])));
}

/// What the index cannot answer of a `geo_point` is asked of the rows.
#[test]
fn a_point_that_is_not_searched() {
    let s = crate::oracle::server();
    let m = r#"{"mappings":{"properties":{"p":{"type":"geo_point","index":false,"doc_values":false}}}}"#;
    good(&s, "PUT /g", m);
    good(&s, "PUT /g/_doc/1?refresh=true", r#"{"p":"POINT(0.001 0)"}"#);
    for c in [
        "ST_DISTANCE(p, TO_GEOPOINT(\"POINT(0 0)\")) < 1000",
        "ST_INTERSECTS(p, TO_GEOSHAPE(\"BBOX(-1, 1, 1, -1)\"))",
    ] {
        let q = format!("FROM g | WHERE {c} | STATS c = COUNT(*)");
        assert_eq!(esql(&s, &q), Ok(json!([[1]])), "{c}");
    }
}

/// A shape of a document may leave its rings open where the field closes them; one of a query always may.
#[test]
fn open_rings_are_closed() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /o",
        r#"{"mappings":{"properties":{"c":{"type":"geo_shape","coerce":true},"s":{"type":"geo_shape"}}}}"#,
    );
    let open = "POLYGON ((0 0, 1 0, 1 1, 0 1))";
    good(&s, "PUT /o/_doc/1?refresh=true", &json!({"c": open}).to_string());
    assert_eq!(send(&s, "PUT /o/_doc/2", &json!({"s": open}).to_string()).0, 400);
    let point = "POLYGON ((-1 -1, 2 -1, 2 2, -1 2))";
    let q = json!({"query": {"geo_shape": {"c": {"shape": point, "relation": "within"}}}});
    assert_eq!(good(&s, "POST /o/_search", &q.to_string())["hits"]["total"]["value"], 1);
}

/// A view in a view is planned once, however deep they are; what its text has of old words is told.
#[test]
fn views_in_views() {
    let s = crate::oracle::server();
    good(&s, "PUT /vi/_doc/1?refresh=true", r#"{"t":"a b"}"#);
    let view = |name: &str, q: &str| {
        good(
            &s,
            &format!("PUT /_query/view/{name}"),
            &json!({ "query": q }).to_string(),
        )
    };
    view("w0", "FROM vi | WHERE t:\"a\"");
    for i in 1..10 {
        view(&format!("w{i}"), &format!("FROM w{}, vi | WHERE t:\"a\"", i - 1));
    }
    let plans = |deep: usize| {
        let before = crate::esql::PLANNED.get();
        let r = esql(&s, &format!("FROM w{deep}, vi | WHERE t:\"b\" | STATS COUNT(*)"));
        assert_eq!(r, Ok(json!([[deep + 2]])));
        crate::esql::PLANNED.get() - before
    };
    // (it was twice as many with each of them)
    let (few, many) = (plans(4), plans(8));
    assert!(many < 3 * few, "{few} {many}");
    view("old", "FROM vi | INLINESTATS c = COUNT(*) | KEEP c");
    let (status, r, w) = send(&s, "POST /_query", r#"{"query":"FROM old | LIMIT 1"}"#);
    assert_eq!((status, &r["values"]), (200, &json!([[1]])), "{r}");
    let told = "Line 1:11: INLINESTATS is deprecated, use INLINE STATS instead";
    assert_eq!(w, [told], "{w:?}");
}

/// No more views than there may be, however many come at once.
#[test]
fn views_have_a_limit() {
    let s = crate::oracle::server();
    let put = |n: usize| send(&s, &format!("PUT /_query/view/m{n}"), r#"{"query":"ROW a = 1"}"#).0;
    for n in 0..499 {
        assert_eq!(put(n), 200);
    }
    let made = std::sync::atomic::AtomicUsize::new(0);
    rdb_common::thread::scope(|t| {
        for n in 0..8 {
            let (put, made) = (&put, &made);
            t.spawn(move || {
                if put(1_000 + n) == 200 {
                    made.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(made.into_inner(), 1);
    assert_eq!((put(0), put(2_000)), (200, 400));
}

/// A limit on operators one after another is one on the height of the tree they make.
#[test]
fn many_operators_side_by_side() {
    let s = crate::oracle::server();
    let ips: Vec<String> = (0..1_100)
        .map(|i| format!("\"10.0.{}.{}\"::ip", i / 250, i % 250))
        .collect();
    let q = format!(
        "ROW i = \"10.0.4.9\"::ip | WHERE i IN ({}) | STATS COUNT(*)",
        ips.join(", ")
    );
    assert_eq!(esql(&s, &q), Ok(json!([[1]])));
    let sums = vec!["(1 + 1)"; 600].join(", ");
    assert_eq!(esql(&s, &format!("ROW a = COALESCE({sums})")), Ok(json!([[2]])));
    let deep = vec!["1"; 1_200].join(" + ");
    assert!(esql(&s, &format!("ROW a = {deep}")).is_err());
    assert!(esql(&s, "ROW x = [-1, 18446744073709551615]").is_err());
}

/// The nearest points, when there are more of one distance than are wanted.
#[test]
fn the_nearest_of_equal_points() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT /np",
        r#"{"settings":{"number_of_shards":3},"mappings":{"properties":{"p":{"type":"geo_point"},"n":{"type":"long"}}}}"#,
    );
    let docs: String = (0..3_000)
        .map(|n| {
            let lon = if n % 1_000 == 7 { 1 } else { 2 };
            format!("{{\"index\":{{}}}}\n{}\n", json!({"p": [lon, 0], "n": n}))
        })
        .collect();
    good(&s, "POST /np/_bulk?refresh=true", &docs);
    let by = "FROM np | EVAL d = ST_DISTANCE(p, TO_GEOPOINT(\"POINT(0 0)\"))";
    let r = esql(&s, &format!("{by} | SORT d, n DESC | LIMIT 5 | KEEP n")).unwrap();
    assert_eq!(r, json!([[2007], [1007], [7], [2999], [2998]]));
    let r = esql(&s, &format!("{by} | SORT d | LIMIT 5 | KEEP n, p")).unwrap();
    let near: Vec<i64> = r.as_array().unwrap().iter().map(|r| r[0].as_i64().unwrap()).collect();
    assert_eq!(near.len(), 5);
    assert_eq!(near.iter().filter(|n| **n % 1_000 == 7).count(), 3, "{near:?}");
}

/// Texts that grow with every match or value are given up before they are made.
#[test]
fn texts_that_grow_too_long() {
    let s = crate::oracle::server();
    let q = "ROW a = REPEAT(\"a\", 1000000) | EVAL b = REPLACE(a, \"a\", \"$0$0$0$0$0$0$0$0$0$0\") | KEEP b";
    let (status, r, w) = send(&s, "POST /_query", &json!({ "query": q }).to_string());
    assert_eq!((status, &r["values"]), (200, &json!([[null]])), "{r}");
    assert!(w.iter().any(|w| w.contains("1048576")), "{w:?}");
}

/// Hundreds of conditions beside a list of many thousands of numbers do not each walk through it.
#[test]
fn a_long_list_among_many_conditions() {
    let (s, _) = compared_index();
    let list: Vec<String> = (0..60_000).map(|i| (i * 2).to_string()).collect();
    let more: String = (0..900).map(|i| format!(" AND n != {}", 1_000_001 + i)).collect();
    let q = format!(
        "FROM cmp | WHERE t:\"a\" AND n IN ({}){more} | STATS COUNT(*)",
        list.join(",")
    );
    let started = std::time::Instant::now();
    esql(&s, &q).unwrap();
    assert!(started.elapsed().as_secs() < 8, "{:?}", started.elapsed());
}
