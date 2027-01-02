//! The languages of queries, scripts and pipelines, as Elasticsearch 9.5.7 answers them.
use crate::api::Server;
use serde_json::{json, Value as J};

fn send(s: &Server, line: &str, body: &J) -> (u16, J) {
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
        body: if body.is_null() {
            vec![]
        } else {
            body.to_string().into()
        },
    });
    (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
}

fn good(s: &Server, line: &str, body: &J) -> J {
    let (status, r) = send(s, line, body);
    assert!(status < 300, "{line} {body}: {status} {r}");
    r
}

/// An index with documents, whose ids are their numbers from 0 on.
fn filled(s: &Server, index: &str, mapping: J, docs: &[J]) {
    good(s, &format!("PUT /{index}"), &mapping);
    for (i, d) in docs.iter().enumerate() {
        good(s, &format!("PUT /{index}/_doc/{i}"), d);
    }
    good(s, &format!("POST /{index}/_refresh"), &J::Null);
}

/// The ids of what a search finds, in their order; what it answers if it fails.
fn ids(s: &Server, index: &str, query: J) -> String {
    let (status, r) = send(
        s,
        &format!("POST /{index}/_search"),
        &json!({"query": query, "size": 100}),
    );
    if status != 200 {
        return format!("{status} {}", told(&r));
    }
    let hits = r["hits"]["hits"].as_array().unwrap();
    let mut all: Vec<&str> = hits.iter().map(|h| h["_id"].as_str().unwrap()).collect();
    all.sort_unstable();
    all.join(" ")
}

/// The reasons of an error, the outer one first.
fn told(r: &J) -> String {
    let mut all = Vec::new();
    let mut e = &r["error"];
    while e.is_object() {
        all.push(e["reason"].as_str().unwrap_or("").to_string());
        e = match &e["caused_by"] {
            J::Null => &e["failed_shards"][0]["reason"],
            c => c,
        };
    }
    all.join(" | ")
}

#[test]
fn eql_takes_what_a_request_may_say() {
    let s = crate::oracle::server();
    let mapping = json!({"settings": {"max_result_window": 20}, "mappings": {"properties": {
        "@timestamp": {"type": "date"}, "k": {"type": "keyword"}}}});
    let docs = [
        json!({"k": "a"}),
        json!({"k": "b", "@timestamp": 5}),
        json!({"k": "a", "@timestamp": 7}),
    ];
    filled(&s, "e", mapping, &docs);
    let eql = |body: J| send(&s, "POST /e/_eql/search", &body);
    for (more, why) in [
        (json!({"size": -1}), "size must be greater than or equal to 0;"),
        (json!({"size": "x"}), "[eql/search] failed to parse field [size]"),
        (
            json!({"size": null}),
            "[eql/search] size doesn't support values of type: VALUE_NULL",
        ),
        (
            json!({"size": true}),
            "[eql/search] size doesn't support values of type: VALUE_BOOLEAN",
        ),
        (
            json!({"size": 99999999999u64}),
            "[eql/search] failed to parse field [size]",
        ),
        (
            json!({"fetch_size": "x"}),
            "[eql/search] failed to parse field [fetch_size]",
        ),
        (json!({"fetch_size": 1}), "fetch size must be greater than 1;"),
        (
            json!({"timestamp_field": 5}),
            "timestamp_field doesn't support values of type: VALUE_NUMBER",
        ),
        (json!({"timestamp_field": ""}), "@timestamp field is null or empty;"),
        (
            json!({"event_category_field": {}}),
            "event_category_field doesn't support values of type: START_OBJECT",
        ),
        (
            json!({"filter": 5}),
            "filter doesn't support values of type: VALUE_NUMBER",
        ),
        (
            json!({"query": 5}),
            "query doesn't support values of type: VALUE_NUMBER",
        ),
        (json!({"query": ""}), "query is null or empty;"),
    ] {
        let mut body = json!({"query": "any where true"});
        body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let (status, r) = eql(body);
        assert_eq!(status, 400, "{more}");
        assert!(told(&r).contains(why), "{more}: {r}");
    }
    let (status, r) = eql(json!({"query": "any where true", "size": 50}));
    assert!(status == 400 && told(&r).contains("Result window is too large"), "{r}");
    for size in [json!("15"), json!(5.5), json!("5.5"), json!(3)] {
        let (status, r) = eql(json!({"query": "any where true", "size": size}));
        assert_eq!((status, &r["hits"]["total"]["value"]), (200, &json!(3)), "{size}: {r}");
    }
    // the events of a sequence have a time, and their number has nothing to do with the window of the index
    for (q, n) in [
        (r#"sequence [any where k=="a"] [any where k=="b"]"#, 0),
        (r#"sequence [any where k=="b"] [any where k=="a"]"#, 1),
    ] {
        let (status, r) = eql(json!({ "query": q }));
        assert_eq!((status, &r["hits"]["total"]["value"]), (200, &json!(n)), "{q}: {r}");
    }
    // a condition of the server itself is none of a client
    assert_eq!(
        eql(json!({"query": "any where length(k) == 1"})).1["hits"]["total"]["value"],
        3
    );
    let own = json!({"_eql_condition": {"steps": [{"value": true}]}});
    let e = ids(&s, "e", own.clone());
    assert!(e.starts_with("400 unknown query [_eql_condition]"), "{e}");
    let (status, _) = send(&s, "POST /e/_count", &json!({ "query": own }));
    assert_eq!(status, 400);
}

/// What a query string finds: the syntax itself is tested in `querystring`.
#[test]
fn query_strings_find_what_they_say() {
    let s = crate::oracle::server();
    let mapping = json!({"mappings": {"properties": {"t": {"type": "text"}, "k": {"type": "keyword"},
        "n": {"type": "integer"}, "l": {"type": "long"}, "d": {"type": "double"},
        "p": {"type": "integer", "ignore_malformed": true}}}});
    let docs = [
        json!({"t": "fox", "k": "A", "n": 5, "l": 5, "d": 5}),
        json!({"t": "quick brown", "k": "New\u{a0}York", "n": 10, "l": 10, "d": 1.5}),
        json!({"t": "x", "k": "a\"b", "p": "zz"}),
    ];
    filled(&s, "q", mapping, &docs);
    let of = |q: &str, more: J| {
        let mut body = json!({ "query": q });
        body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        ids(&s, "q", json!({ "query_string": body }))
    };
    let strict = json!({"lenient": false});
    for (q, more, want) in [
        ("k:New\u{a0}York", json!({}), "1"),
        (r#"k:["a\"b" TO "a\"c"]"#, json!({}), "2"),
        (r"k:\u0041", json!({}), "0"),
        (r#""quick" AND"brown""#, json!({}), "1"),
        (r#"x fox NOT"fox""#, json!({"default_field": "t"}), "2"),
        (">=10", json!({"default_field": "n"}), "1"),
        ("<10", json!({"default_field": "n"}), "0"),
        // the fields of the document itself
        ("_ignored:p", json!({}), "2"),
        ("_ignored:*", json!({}), "2"),
        ("_ignored:p*", json!({}), "2"),
        ("_ignored:?", json!({}), "2"),
        ("_ignored:/p/", json!({}), "2"),
        ("_ignored:[a TO z]", json!({}), "2"),
        ("_ignored:{p TO z]", json!({}), ""),
        ("_ignored:q", json!({}), ""),
        ("p", json!({"default_field": "_ignored"}), "2"),
        ("1", json!({"default_field": "_id"}), "1"),
        ("*", json!({"fields": ["_id"]}), "0 1 2"),
        ("1 fox", json!({"fields": ["_id", "t"]}), "0"),
        ("1 OR fox", json!({"fields": ["_id", "t"]}), "0 1"),
        ("q", json!({"default_field": "_index"}), "0 1 2"),
        // numbers as Java reads them
        ("n:nan", json!({}), ""),
        ("n:5d", strict.clone(), "0"),
        ("n:5.", strict.clone(), "0"),
        ("n:\" 5\"", strict.clone(), "0"),
        ("l:5d", json!({}), ""),
        ("l:5e0", strict.clone(), "0"),
        ("l:[nan TO 5]", json!({}), ""),
        ("d:[-Infinity TO 5]", strict.clone(), "0 1"),
    ] {
        assert_eq!(of(q, more.clone()), want, "{q} {more}");
    }
    for (q, more) in [
        (">=10", json!({"fields": ["n"]})),
        ("n:inf", strict.clone()),
        ("n:nan", strict.clone()),
        ("l:infinity", strict.clone()),
        ("l:5d", strict.clone()),
        ("l:\" 5\"", strict.clone()),
        ("l:[nan TO 5]", strict.clone()),
        ("n:[nan TO 5]", strict.clone()),
        (r"d:[\-inf TO 5]", strict.clone()),
        ("l:[5d TO 6]", strict),
    ] {
        let got = of(q, more);
        assert!(got.starts_with("400") && got.contains("For input string"), "{q}: {got}");
    }
    // (a term of a number is read by the same rules)
    assert!(ids(&s, "q", json!({"term": {"n": "inf"}})).starts_with("400"));
    // the syntax of a long text is looked at, too
    let long = format!("k:({}AND AND b)", "a ".repeat(70_000));
    assert!(of(&long, json!({})).starts_with("400"));
}

#[test]
fn kql_tells_where_it_failed() {
    let s = crate::oracle::server();
    filled(
        &s,
        "q",
        json!({"mappings": {"properties": {"k": {"type": "keyword"}}}}),
        &[json!({"k": "\u{1f600}"})],
    );
    let of = |q: &str| ids(&s, "q", json!({"kql": {"query": q}}));
    assert_eq!(of("k:\u{1f600}"), "0");
    for (q, why) in [
        (
            r"k:\ud83d\ude00",
            "Invalid unicode character code, [d83d] is a surrogate code",
        ),
        ("k:1 and\n(k:2", "line 2:5: "),
        (
            "k:1 and\n  zz:{a:1}",
            "line 2:3: [zz] is not a valid nested field name.",
        ),
    ] {
        let got = of(q);
        assert!(got.starts_with("400") && got.contains(why), "{q}: {got}");
    }
}

fn sql_server() -> Server {
    let s = crate::oracle::server();
    let sub = |names: &[&str]| -> J {
        let one = |n: &&str| match *n {
            "lower" => (n.to_string(), json!({"type": "keyword", "normalizer": "lowercase"})),
            n => (n.to_string(), json!({"type": "keyword"})),
        };
        json!({"type": "text", "fields": names.iter().map(one).collect::<serde_json::Map<_, _>>()})
    };
    let mapping = json!({"mappings": {"properties": {"k": {"type": "keyword"}, "al": {"type": "alias", "path": "n"},
        "n": {"type": "integer"}, "l": {"type": "long"}, "d": {"type": "double"}, "ts": {"type": "date"},
        "tx": sub(&["lower", "raw"]), "tl": sub(&["lower"]), "ta": {"type": "alias", "path": "tl"}}}});
    let docs = [
        json!({"k": "abc", "n": 1, "l": i64::MIN, "d": 1.5, "ts": "2020-01-02T03:04:05.678Z", "tx": "Bob", "tl": "Bob"}),
        json!({"k": "abd", "n": 3, "l": 5, "d": 0, "ts": "1970-01-01", "tx": "bob", "tl": "bob"}),
        json!({"k": "abd", "n": 5, "l": 7, "d": -2.5, "ts": "2021-01-01", "tx": "Bob", "tl": "z"}),
    ];
    filled(&s, "s", mapping, &docs);
    s
}

/// The rows, or the error. `@` stands for the one document with n = 1.
fn sql(s: &Server, q: &str) -> Result<J, String> {
    let q = q.replace('@', "FROM s WHERE n = 1");
    let (status, r) = send(s, "POST /_sql", &json!({ "query": q }));
    match status {
        200 => Ok(r["rows"].clone()),
        status => Err(format!("{status} {}", told(&r))),
    }
}

#[test]
fn sql_answers() {
    let s = sql_server();
    let (inf, nan) = ("Infinity", "NaN");
    for (q, want) in [
        // an alias of a field is a column
        ("SELECT al FROM s ORDER BY al DESC", json!([[5], [3], [1]])),
        ("SELECT al, k FROM s WHERE al = 3", json!([[3, "abd"]])),
        ("SELECT al, COUNT(*) FROM s GROUP BY al ORDER BY al", json!([[1, 1], [3, 1], [5, 1]])),
        ("SELECT SUM(al) FROM s", json!([[9]])),
        ("SELECT n FROM s WHERE ta = 'bob' ORDER BY n", json!([[1], [3]])),
        // HAVING and ORDER BY look at what is not in the result, too
        ("SELECT k FROM s GROUP BY k HAVING COUNT(*) > 1", json!([["abd"]])),
        ("SELECT k FROM s GROUP BY k ORDER BY COUNT(*) DESC", json!([["abd"], ["abc"]])),
        ("SELECT k FROM s GROUP BY k ORDER BY MAX(ts) DESC LIMIT 1", json!([["abd"]])),
        ("SELECT k FROM s GROUP BY k HAVING MAX(n) + 1 > 3", json!([["abd"]])),
        // (what is no number is above all)
        ("SELECT k FROM s GROUP BY k HAVING MAX(d) / 0.0 > 5", json!([["abc"], ["abd"]])),
        ("SELECT COUNT(*) FROM s GROUP BY k ORDER BY k DESC", json!([[2], [1]])),
        ("SELECT k, COUNT(*) FROM s GROUP BY k HAVING TRUE ORDER BY k", json!([["abc", 1], ["abd", 2]])),
        ("SELECT k AS x, COUNT(*) FROM s GROUP BY k ORDER BY k", json!([["abc", 1], ["abd", 2]])),
        ("SELECT k AS x, COUNT(*) FROM s GROUP BY x HAVING k = 'abd'", json!([["abd", 2]])),
        ("SELECT COUNT(*) FROM s GROUP BY k HAVING COUNT(*) IN (1+1)", json!([[2]])),
        ("SELECT CASE WHEN k = 'abc' THEN 'a' ELSE 'b' END FROM s GROUP BY k ORDER BY CASE WHEN k = 'abc' THEN 'a' ELSE 'b' END DESC",
            json!([["b"], ["a"]])),
        // values of literals
        ("SELECT n FROM s WHERE n IN (+5, 1+2) ORDER BY n", json!([[3], [5]])),
        ("SELECT n FROM s WHERE n BETWEEN 1 AND 2+1 ORDER BY n", json!([[1], [3]])),
        ("SELECT n FROM s WHERE n = 1+2", json!([[3]])),
        ("SELECT n FROM s WHERE d > 1/0.0", json!([])),
        // conversions
        ("SELECT CAST(ts AS DOUBLE), CAST(ts AS REAL), CAST(ts AS BOOLEAN), CAST(ts AS LONG) FROM s WHERE n < 5 ORDER BY n",
            json!([[1577934245678.0, 1577934300000.0, true, 1577934245678i64], [0.0, 0.0, false, 0]])),
        ("SELECT CAST(n AS DATETIME), CAST(d AS DATETIME), CAST(TRUE AS DATETIME) @",
            json!([["1970-01-01T00:00:00.001Z", "1970-01-01T00:00:00.002Z", "1970-01-01T00:00:00.001Z"]])),
        ("SELECT CAST('2020-01-01' AS DATETIME), CAST('2020-01-01 10:00:00' AS DATETIME) @",
            json!([["2020-01-01T00:00:00.000Z", "2020-01-01T10:00:00.000Z"]])),
        ("SELECT CAST(' 5' AS DOUBLE), CAST('NaN' AS DOUBLE), CAST(1e300 AS REAL), CAST(0.0/0.0 AS LONG) @",
            json!([[5.0, nan, inf, 0]])),
        // what is no number
        ("SELECT d / 0.0, 0.0/0.0, -1/0.0, -(d/0.0), ABS(-1/0.0) FROM s ORDER BY n", json!([
            [inf, nan, "-Infinity", "-Infinity", inf], [nan, nan, "-Infinity", nan, inf],
            ["-Infinity", nan, "-Infinity", inf, inf]])),
        ("SELECT (d / 0.0) IS NULL, COALESCE(SQRT(-1), 7), LOG(0), POWER(10, 400), ACOS(2) @",
            json!([[false, nan, "-Infinity", inf, nan]])),
        ("SELECT d/0.0 > 5, 0.0/0.0 = 0.0/0.0, 0.0/0.0 > 1, GREATEST(1.0, d/0.0), LEAST(1.0, d/0.0), NULLIF(d/0.0, d/0.0) @",
            json!([[true, true, true, inf, 1.0, null]])),
        // whole numbers stay whole
        ("SELECT ABS(18446744073709551615), ABS(-9223372036854775807) @", json!([[u64::MAX, i64::MAX]])),
        ("SELECT TRUNCATE(9223372036854775807, -1), ROUND(9223372036854775800, -2), ROUND(25, -1), ROUND(-25, -1), TRUNCATE(-27, -1), ROUND(15, -5), ROUND(25, -40) @",
            json!([[9223372036854775800i64, 9223372036854775800i64, 30, -30, -20, 0, 0]])),
        ("SELECT ROUND(18446744073709551615, -1), ROUND(25.55, 1), ROUND(-2.5), TRUNCATE(-2.55, 1), ROUND(1.5, 400), ROUND(1.5, -400) @",
            json!([[18446744073709551616.0, 25.6, -3.0, -2.5, 1.5, 0.0]])),
        // texts
        ("SELECT SUBSTRING(k, 0, 2), SUBSTRING(k, -5, 2), SUBSTRING(k, 2, 100), SUBSTRING(k, 5, 1) @", json!([["ab", "ab", "bc", ""]])),
        ("SELECT CHAR(-1), CHAR(65), CHAR(255), CHAR(256) @", json!([[null, "A", "ÿ", null]])),
        ("SELECT SPACE(0), SPACE(-1), SPACE(2), REPEAT(k, 0), REPEAT(k, 2), REPEAT('', 3) @", json!([["", null, "  ", null, "abcabc", ""]])),
        ("SELECT INSERT(k, 10, 1, 'x'), INSERT(k, 4, 1, 'x'), INSERT(k, 0, 1, 'x'), INSERT(k, 1, 0, 'x'), INSERT(k, 2, 100, 'x') @",
            json!([["abc", "abcx", "xbc", "xabc", "ax"]])),
        ("SELECT LENGTH('😀'), CHAR_LENGTH('😀'), BIT_LENGTH('😀'), OCTET_LENGTH('😀'), LENGTH('ab  '), ASCII('😀'), ASCII('') @",
            json!([[2, 2, 32, 4, 2, 55357, null]])),
        ("SELECT LEFT('😀b', 2), RIGHT(k, -1), LOCATE('b', '😀b'), LOCATE('b', 'bab', 2), LOCATE('b', 'bab', -5), LOCATE('b', 'bab', 9), REPLACE(k, '', 'x') @",
            json!([["😀", "", 3, 3, 1, 0, "abc"]])),
        // comments
        ("SELECT 5 --3\n@", json!([[5]])),
        ("SELECT /* x\n y */ n /**/ FROM s /* a /* b */ c */ WHERE n = 1 -- end", json!([[1]])),
        ("SELECT '-- a', '/* b */', n//* c */1 @", json!([["-- a", "/* b */", 1]])),
    ] {
        assert_eq!(sql(&s, q), Ok(want), "{q}");
    }
    for (q, why) in [
        ("SELECT CAST(k AS DATETIME) @", "400 cannot cast [abc] to [datetime]"),
        (
            "SELECT CAST('2020' AS DATETIME) @",
            "400 cannot cast [2020] to [datetime]",
        ),
        ("SELECT CAST('inf' AS DOUBLE) @", "400 cannot cast [inf] to [double]"),
        ("SELECT CAST(' 5' AS INTEGER) @", "400 cannot cast [ 5] to [integer]"),
        ("SELECT CAST(d/0.0 AS LONG) @", "400 [Infinity] out of [long] range"),
        ("SELECT FLOOR(1/0.0) @", "400 [Infinity] out of [long] range"),
        (
            "SELECT CAST(ts AS INTEGER) @",
            "400 [1577934245678] out of [integer] range",
        ),
        ("SELECT ABS(l) @", "400 [-9223372036854775808] cannot be negated"),
        ("SELECT ABS(CAST(-128 AS BYTE)) @", "400 [128] out of [byte] range"),
        ("SELECT ROUND(9223372036854775807, -1) @", "500 long overflow"),
        ("SELECT ROUND(2147483647, -1) @", "500 integer overflow"),
        (
            "SELECT SUBSTRING(k, l, 2) @",
            "400 [start] out of the allowed range [-2147483647, 2147483647], received [-9223372036854775808]",
        ),
        (
            "SELECT SUBSTRING(k, 1, n - 4) @",
            "400 [length] out of the allowed range [0, 2147483647], received [-3]",
        ),
        (
            "SELECT REPEAT(k, 1.5) @",
            "must be [integer], found value [1.5] type [double]",
        ),
        (
            "SELECT ROUND(25, 1.5) @",
            "line 1:8: second argument of [ROUND(25, 1.5)] must be [integer]",
        ),
        // the text field has several
        (
            "SELECT n FROM s WHERE tx = 'Bob'",
            "Multiple exact keyword candidates available for [tx]; specify which one to use",
        ),
        (
            "SELECT tx, COUNT(*) FROM s GROUP BY tx",
            "Multiple exact keyword candidates",
        ),
        // what is wrong is told whether there are rows or none
        (
            "SELECT k, COUNT(*) FROM s WHERE k = 'zz' GROUP BY k HAVING nosuch > 1",
            "400 Found 1 problem\nline 1:60: Unknown column [nosuch]",
        ),
        (
            "SELECT k FROM s WHERE k = 'zz' GROUP BY k HAVING COUNT(*)",
            "needs to be boolean, found [LONG]",
        ),
        (
            "SELECT COUNT(*) FROM s GROUP BY k HAVING n > 1",
            "Cannot use HAVING filter on non-aggregate [n]; use WHERE instead",
        ),
        (
            "SELECT COUNT(*) FROM s GROUP BY k ORDER BY n",
            "Cannot order by non-grouped column [n], expected [k]",
        ),
        (
            "SELECT k FROM s GROUP BY k ORDER BY MAX(n) + 1",
            "Cannot order by non-grouped column [MAX(n) + 1]",
        ),
        (
            "SELECT COUNT(*) AS c FROM s GROUP BY c",
            "line 1:8: Cannot use an aggregate [COUNT] for grouping",
        ),
    ] {
        let got = sql(&s, q).expect_err(q);
        assert!(got.contains(why), "{q}: {got}");
    }
}

/// The names of columns are the texts they were written as, and the forms of an answer those that are asked for.
#[test]
fn sql_names_and_forms() {
    let s = sql_server();
    let names = |q: &str| -> Vec<String> {
        let r = good(&s, "POST /_sql", &json!({ "query": q }));
        let all = r["columns"].as_array().unwrap();
        all.iter().map(|c| c["name"].as_str().unwrap().to_string()).collect()
    };
    assert_eq!(
        names("SELECT 'a\nb' x,\n n+1 , 'é', k FROM s"),
        ["x", "n+1", "'é'", "k"]
    );
    assert_eq!(names("SELECT n + /* c */ 1, n -- x\nFROM s"), ["n + /* c */ 1", "n"]);
    assert!(names("SELECT * FROM s").contains(&"al".to_string()));
    let (_, r) = send(&s, "POST /_sql", &json!({"query": "SELECT 'a\nb', zz FROM s"}));
    assert!(told(&r).contains("line 2:5: Unknown column [zz]"), "{r}");

    let ask = |accept: &str, format: &str| {
        let query = [("format", format)].into_iter().filter(|f| !f.1.is_empty());
        let r = s.handle(&crate::http::Request {
            method: "POST".into(),
            path: "/_sql".into(),
            query: query.map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            headers: vec![("Accept".into(), accept.into())],
            body: br#"{"query":"SELECT n, 'a\tb,' x FROM s WHERE n < 5 ORDER BY n"}"#.to_vec(),
        });
        (r.status, r.content_type, String::from_utf8(r.body.to_vec()).unwrap())
    };
    let present = "text/csv; charset=utf-8; header=present";
    let rows = "1,\"a\tb,\"\r\n3,\"a\tb,\"\r\n";
    assert_eq!(ask("text/csv", ""), (200, present, format!("n,x\r\n{rows}")));
    assert_eq!(ask("*/*", "csv"), (200, present, format!("n,x\r\n{rows}")));
    let absent = "text/csv; charset=utf-8; header=absent";
    assert_eq!(ask("text/csv; header=absent", ""), (200, absent, rows.to_string()));
    let tsv = ask("text/tab-separated-values", "");
    assert_eq!(tsv.2, "n\tx\n1\ta\\tb,\n3\ta\\tb,\n");
    assert_eq!(ask("", "tsv"), tsv);
    assert!(ask("text/plain", "").2.contains('|'));
    for (accept, format) in [("text/csv", "json"), ("*/*", ""), ("text/html,*/*;q=0.8", "")] {
        assert!(ask(accept, format).2.starts_with("{\"columns\""), "{accept} {format}");
    }
    assert_eq!(ask("text/html", "").0, 400);
}

#[test]
fn sql_takes_what_a_request_may_say() {
    let s = sql_server();
    let ask = |more: J| {
        let mut body = json!({"query": "SELECT n FROM s"});
        body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let (status, r) = send(&s, "POST /_sql", &body);
        (status, told(&r))
    };
    for (more, why) in [
        (json!({"request_timeout": "abc"}), "unit is missing or unrecognized"),
        (
            json!({"request_timeout": "1.5s"}),
            "fractional time values are not supported",
        ),
        (
            json!({"request_timeout": 5}),
            "[sql/query] request_timeout doesn't support values of type: VALUE_NUMBER",
        ),
        (
            json!({"request_timeout": null}),
            "request_timeout doesn't support values of type: VALUE_NULL",
        ),
        (
            json!({"page_timeout": "abc"}),
            "[sql/query] failed to parse field [page_timeout]",
        ),
        (
            json!({"time_zone": 5}),
            "time_zone doesn't support values of type: VALUE_NUMBER",
        ),
        (
            json!({"time_zone": "nope"}),
            "[sql/query] failed to parse field [time_zone] | Unknown time-zone ID: nope",
        ),
        (
            json!({"query": 5}),
            "query doesn't support values of type: VALUE_NUMBER",
        ),
        (json!({"query": ""}), "one of [query] or [cursor] is required;"),
    ] {
        let (status, told) = ask(more.clone());
        assert!(status == 400 && told.contains(why), "{more}: {told}");
    }
    for more in [
        json!({"request_timeout": "5 s"}),
        json!({"page_timeout": "45s", "time_zone": "UTC"}),
    ] {
        assert_eq!(ask(more).0, 200);
    }
}

/// What `_simulate` makes of documents: their fields, or the reasons of the error.
fn simulated(s: &Server, pipeline: J, docs: &[J]) -> Vec<Result<J, String>> {
    let docs: Vec<J> = docs.iter().map(|d| json!({ "_source": d })).collect();
    let pipeline = if pipeline.is_array() {
        json!({ "processors": pipeline })
    } else {
        pipeline
    };
    let r = good(
        s,
        "POST /_ingest/pipeline/_simulate",
        &json!({"pipeline": pipeline, "docs": docs}),
    );
    let one = |d: &J| match d.get("doc") {
        Some(d) => Ok(d["_source"].clone()),
        None => Err(told(d)),
    };
    r["docs"].as_array().unwrap().iter().map(one).collect()
}

/// One processor over one field `a`: what the field is then, or a part of the error.
#[test]
fn processors_make_of_values_what_elasticsearch_does() {
    let s = crate::oracle::server();
    let big = 9007199254740993i64;
    for (processor, cases) in [
        (
            json!({"bytes": {"field": "a"}}),
            vec![
                (json!("9007199254740993b"), Ok(json!(big))),
                (json!("8796093022209kb"), Ok(json!(9007199254742016i64))),
                (json!("9223372036854775807b"), Ok(json!(i64::MAX))),
                (json!("1.5kb"), Ok(json!(1536))),
                (json!("1.1gb"), Ok(json!(1181116007))),
                (json!("2.7TB"), Ok(json!(2968681394996i64))),
                (json!("1e3 kb"), Ok(json!(1024000))),
                (json!("-1b"), Ok(json!(-1))),
                (
                    json!("8192pb"),
                    Err("Values greater than 9223372036854775807 bytes are not supported: 8192pb"),
                ),
                (json!("-5kb"), Err("Values less than -1 bytes are not supported: -5kb")),
                (json!("1.5b"), Err("For input string: \"1.5\"")),
                (json!("nankb"), Err("For input string: \"nan\"")),
                (json!("5xb"), Err("For input string: \"5x\"")),
                (json!("1.001kb"), Err("with more than two decimals in value [1.001kb]")),
                (json!("2.5"), Err("as a size in bytes: unit is missing or unrecognized")),
            ],
        ),
        (
            json!({"sort": {"field": "a"}}),
            vec![
                (json!([big, big - 1]), Ok(json!([big - 1, big]))),
                (json!([u64::MAX, u64::MAX - 1]), Ok(json!([u64::MAX - 1, u64::MAX]))),
            ],
        ),
        (
            json!({"convert": {"field": "a", "type": "auto"}}),
            vec![
                (json!({"b": 1}), Ok(json!({"b": 1}))),
                (json!([null, "5", [1], ["2"]]), Ok(json!([null, 5, [1], ["2"]]))),
                (json!(u64::MAX), Ok(json!(u64::MAX))),
                (json!("0x10"), Ok(json!(16))),
                (json!("+5"), Ok(json!(5))),
                (json!("1.123456789012"), Ok(json!(1.1234568))),
                (json!("5d"), Ok(json!(5.0))),
                (json!("3000000000"), Ok(json!(3000000000i64))),
                (json!("TRUE"), Ok(json!(true))),
                (json!("#10"), Ok(json!("#10"))),
                (json!("NaN"), Ok(json!("NaN"))),
            ],
        ),
        (
            json!({"split": {"field": "a", "separator": ","}}),
            vec![
                (json!("1,2"), Ok(json!(["1", "2"]))),
                (
                    json!(["1,2", "3"]),
                    Err("[java.util.ArrayList] cannot be cast to [java.lang.String]"),
                ),
            ],
        ),
        (
            json!({"dissect": {"field": "a", "pattern": "%{a},%{y}"}}),
            vec![
                (json!("1,2"), Ok(json!("1"))),
                (
                    json!([1, 2]),
                    Err("field [a] of type [java.util.ArrayList] cannot be cast to [java.lang.String]"),
                ),
                (json!(5), Err("field [a] of type [java.lang.Integer] cannot be cast")),
            ],
        ),
        (
            json!({"csv": {"field": "a", "target_fields": ["a", "y"]}}),
            vec![
                (json!("1,2"), Ok(json!("1"))),
                (
                    json!([1, 2]),
                    Err("field [a] of type [java.util.ArrayList] cannot be cast"),
                ),
            ],
        ),
        (
            json!({"uri_parts": {"field": "a", "target_field": "a", "keep_original": false}}),
            vec![
                (
                    json!(["http://a"]),
                    Err("field [a] of type [java.util.ArrayList] cannot be cast"),
                ),
                (
                    json!("https://u%41:p%42@h/a%20b.t%41r?q=%41&x=%C3%A9#f%20g"),
                    Ok(json!({
                "path": "/a b.tAr", "fragment": "f g", "extension": "tAr", "password": "pB", "scheme": "https",
                "user_info": "uA:pB", "domain": "h", "query": "q=A&x=é", "username": "uA"})),
                ),
                // (one that is none for Java stays as it is written)
                (
                    json!("https://h/a b%20c?q=%41"),
                    Ok(json!({"path": "/a b%20c", "scheme": "https", "domain": "h", "query": "q=%41"})),
                ),
                (
                    json!("https://h/%zz"),
                    Ok(json!({"path": "/%zz", "scheme": "https", "domain": "h"})),
                ),
                (
                    json!("https://h/a+b?c+d"),
                    Ok(json!({"path": "/a+b", "scheme": "https", "domain": "h", "query": "c+d"})),
                ),
            ],
        ),
        // (an expression of Java: its classes are of ASCII)
        (
            json!({"gsub": {"field": "a", "pattern": "\\w|\\s", "replacement": "x"}}),
            vec![(json!("aé٢ 5\u{a0}"), Ok(json!("xé٢xx\u{a0}")))],
        ),
        (
            json!({"gsub": {"field": "a", "pattern": "\\bb", "replacement": "x"}}),
            vec![(json!("éb b"), Ok(json!("éx x")))],
        ),
        (
            json!({"kv": {"field": "{{a}}", "field_split": " ", "value_split": "=", "target_field": "{{t}}"}}),
            vec![(json!("m"), Ok(json!({"b": "1"})))],
        ),
    ] {
        let docs: Vec<J> = cases
            .iter()
            .map(|(v, _)| json!({"a": v, "m": "b=1", "t": "a2"}))
            .collect();
        for ((v, want), got) in cases.iter().zip(simulated(&s, json!([processor]), &docs)) {
            match (want, got) {
                (Ok(want), Ok(got)) => {
                    let at = if processor.get("kv").is_some() { "a2" } else { "a" };
                    assert_eq!(&got[at], want, "{processor} {v}");
                }
                (Err(want), Err(got)) => assert!(got.contains(want), "{processor} {v}: {got}"),
                (want, got) => panic!("{processor} {v}: {want:?} {got:?}"),
            }
        }
    }
}

/// Patterns of grok are expressions of Ruby.
#[test]
fn grok_reads_expressions_as_ruby_does() {
    let s = crate::oracle::server();
    for (pattern, text, want) in [
        (
            "(?m)^%{WORD:w} %{GREEDYDATA:g}$",
            "a b\nc",
            Some(json!({"w": "a", "g": "b\nc"})),
        ),
        (
            "^%{WORD:w} %{GREEDYDATA:g}$",
            "a b\nc",
            Some(json!({"w": "a", "g": "b"})),
        ),
        ("%{INT:n}$", "x 5\n", Some(json!({"n": "5"}))),
        ("^ERROR %{INT:n}", "a\nERROR 7", Some(json!({"n": "7"}))),
        ("\\AERROR %{INT:n}\\z", "a\nERROR 7", None),
        ("ERROR %{INT:n}\\Z", "ERROR 7\n", Some(json!({"n": "7"}))),
        ("(?m:a(?<x>.*))b", "a \n b", Some(json!({"x": " \n "}))),
        ("(?-m)a(?<x>.*)b", "a \n b", None),
        ("(?mi)A(?<x>.*)B", "a \n b", Some(json!({"x": " \n "}))),
        ("\\(?<tag> %{INT:n}", "(<tag> 5", Some(json!({"n": "5"}))),
        ("[(?<a>]%{INT:n}", "(5", Some(json!({"n": "5"}))),
        ("%{WORD:w}", "Жук abc", Some(json!({"w": "abc"}))),
        ("^%{YEAR:w}$", "٢٠٢٤", None),
        ("^a(?<b>\\s+)b$", "a\u{b}b", Some(json!({"b": "\u{b}"}))),
        ("^a(?<b>\\s+)b$", "a\u{a0}b", None),
        ("a(?<b>\\W)b", "aéb", Some(json!({"b": "é"}))),
        ("a(?<b>[\\w]+)", "aéb", None),
        ("a(?<b>[[:alpha:]]+)", "aéb", Some(json!({"b": "éb"}))),
        ("a(?<b>[^[:word:]]+)", "a é", Some(json!({"b": " "}))),
        ("\\bb(?<b>.)", "éb1 b2", Some(json!({"b": "2"}))),
        ("(?<b>\\h+)", "xyz af09", Some(json!({"b": "af09"}))),
    ] {
        let got = simulated(
            &s,
            json!([{"grok": {"field": "m", "patterns": [pattern]}}]),
            &[json!({ "m": text })],
        );
        let got = got.into_iter().next().unwrap();
        let fields = got.ok().map(|mut d| {
            d.as_object_mut().unwrap().remove("m");
            d
        });
        assert_eq!(fields, want, "{pattern} {text:?}");
    }
    let body = json!({"processors": [{"grok": {"field": "m", "patterns": ["(?s)a.b"]}}]});
    let (status, r) = send(&s, "PUT /_ingest/pipeline/g", &body);
    assert!(status == 400 && told(&r).contains("undefined group option"), "{r}");
    // the definitions are read once for a document, not once for each pattern
    let patterns: Vec<String> = (0..50).map(|i| format!("x{i} %{{MY{i}:a}}")).collect();
    let own: serde_json::Map<String, J> = (0..50).map(|i| (format!("MY{i}"), json!("y"))).collect();
    let all = json!([{"grok": {"field": "m", "patterns": patterns, "pattern_definitions": own}}]);
    let docs = [json!({"m": "x49 y"}), json!({"m": "x49 y"})];
    let before = crate::grok::DIGESTS.get();
    assert_eq!(simulated(&s, all, &docs)[1].as_ref().unwrap()["a"], "y");
    let read = crate::grok::DIGESTS.get() - before;
    assert!(read <= 4, "{read}");
}

#[test]
fn what_a_processor_cannot_do_leaves_the_document() {
    let s = crate::oracle::server();
    let one = |p: J, d: J| simulated(&s, p, &[d]).remove(0);
    let expand = json!([{"dot_expander": {"field": "a.b"}}]);
    for (before, after) in [
        (json!({"a": {"b": 1}, "a.b": [2, 3]}), json!([1, 2, 3])),
        (json!({"a": {"b": [1]}, "a.b": [2, [3]]}), json!([1, 2, [3]])),
        (
            json!({"a": {"b": {"c": 1}}, "a.b": {"d": 2}}),
            json!([{"c": 1}, {"d": 2}]),
        ),
        (json!({"a": {"b": 1}, "a.b": null}), json!([1, null])),
    ] {
        assert_eq!(one(expand.clone(), before), Ok(json!({"a": {"b": after}})));
    }
    let long = vec!["k"; 101].join(".");
    let mut deep = json!({"z": 1, "x.y": 2});
    deep[&long] = json!("kept");
    let got = one(json!([{"dot_expander": {"field": "*", "ignore_failure": true}}]), deep).unwrap();
    assert_eq!(got[&long], "kept", "{got}");
    let upper = json!({"uppercase": {"field": "_ingest._value", "ignore_missing": true}});
    let each = json!({"foreach": {"field": "l", "processor": upper}});
    for script in ["ctx.remove('_ingest')", "ctx.keySet().removeIf(k -> k == '_ingest')"] {
        assert_eq!(
            one(json!([{"script": {"source": script}}, each]), json!({"l": ["a"]})),
            Ok(json!({"l": ["A"]}))
        );
    }
    // a loop in a loop: the item around is back after it, and is not copied for each item in it
    let inner = json!({"foreach": {"field": "_ingest._value.l", "processor": upper}});
    let outer = json!({"foreach": {"field": "o", "processor": inner}});
    let after = json!({"set": {"field": "v", "value": "{{_ingest._value}}"}});
    let got = one(
        json!([outer, after]),
        json!({"o": [{"l": ["a", "b"], "n": 1}, {"l": ["c"]}]}),
    );
    assert_eq!(
        got,
        Ok(json!({"o": [{"l": ["A", "B"], "n": 1}, {"l": ["C"]}], "v": ""}))
    );
    // (with a copy for each these would take longer than a pipeline may)
    let got = one(json!([outer]), json!({"o": [{"l": vec!["x"; 20_000]}]})).unwrap();
    assert_eq!(got["o"][0]["l"][19_999], "X");
}

#[test]
fn pipelines_are_checked_and_told() {
    let s = crate::oracle::server();
    let put = |body: J| {
        let (status, r) = send(&s, "PUT /_ingest/pipeline/p", &body);
        if status == 200 {
            String::new()
        } else {
            format!("{status} {}", told(&r))
        }
    };
    let with = |p: J| json!({ "processors": [p] });
    for (body, why) in [
        (
            json!({"processors": [], "foo": 1, "bar": 2}),
            "pipeline [p] doesn't support one or more provided configuration parameters [foo, bar]",
        ),
        (json!({"processors": null}), "[processors] required property is missing"),
        (
            with(json!({"remove": {"field": null}})),
            "[field] required property is missing",
        ),
        (
            with(json!({"network_direction": {"internal_networks": null}})),
            "[internal_networks] or [internal_networks_field] must be specified",
        ),
        (
            json!({"processors": [], "field_access_pattern": "x"}),
            "pipeline [p] doesn't support value of [x] for parameter [field_access_pattern]",
        ),
        (
            json!({"processors": [], "field_access_pattern": 5}),
            "[field_access_pattern] property isn't a string, but of type [java.lang.Integer]",
        ),
        (
            json!({"processors": [], "field_access_pattern": "flexible"}),
            "[field_access_pattern] [flexible]",
        ),
    ] {
        let told = put(body.clone());
        assert!(told.starts_with("400") && told.contains(why), "{body}: {told}");
    }
    let null = json!({"processors": [], "version": null, "description": null, "_meta": null, "on_failure": null, "field_access_pattern": null});
    assert_eq!(put(null), "");
    assert_eq!(put(json!({"processors": [], "field_access_pattern": "classic"})), "");
    assert_eq!(put(with(json!({"community_id": {"seed": null}}))), "");

    let simulate = |processors: J, docs: J| {
        let body = json!({"pipeline": {"processors": processors}, "docs": docs});
        send(&s, "POST /_ingest/pipeline/_simulate", &body)
    };
    for (docs, why) in [
        (json!([]), "must specify at least one document in [docs]"),
        (
            json!(5),
            "[docs] property isn't a list, but of type [java.lang.Integer]",
        ),
        (json!([5]), "malformed [docs] section, should include an inner object"),
        (
            json!([{"_source": 5}]),
            "[_source] property isn't a map, but of type [java.lang.Integer]",
        ),
        (json!([{"_source": null}]), "[_source] required property is missing"),
        (
            json!([{"_id": true, "_source": {}}]),
            "[_id] property isn't a string or int, but of type [java.lang.Boolean]",
        ),
        (json!([{"_version": "x", "_source": {}}]), "For input string: \"x\""),
        (
            json!([{"_version_type": "x", "_source": {}}]),
            "No version type match [x]",
        ),
    ] {
        let (status, r) = simulate(json!([]), docs.clone());
        assert!(status == 400 && told(&r).contains(why), "{docs}: {r}");
    }
    // what is beside the fields of a document is seen by the processors, and no field of it
    let all = "{{_id}}|{{_index}}|{{_routing}}|{{_version}}|{{_version_type}}|{{_if_seq_no}}";
    let set = json!([{"set": {"field": "x", "value": all}}, {"set": {"field": "_if_primary_term", "value": 5}},
        {"set": {"field": "_dynamic_templates", "value": {"a": "t"}}}]);
    let given = json!([{"_id": 1, "_index": 7, "_routing": "r", "_version": 3, "_version_type": "external", "_if_seq_no": 4, "_source": {}}]);
    let (_, r) = simulate(set, given);
    let d = &r["docs"][0]["doc"];
    assert_eq!(d["_source"], json!({"x": "1|7|r|3|external|4"}));
    assert_eq!(
        (&d["_id"], &d["_version"], &d["_if_primary_term"]),
        (&json!("1"), &json!("3"), &json!("5"))
    );
    assert_eq!(d["_dynamic_templates"], "{a=t}");
}

/// The routing of a write is there for its pipelines; what they cannot set is refused.
#[test]
fn pipelines_of_writes() {
    let s = crate::oracle::server();
    let p = json!({"processors": [{"set": {"field": "r", "value": "{{_routing}}"}},
        {"set": {"field": "_routing", "value": "zz", "if": "ctx.z == 1"}},
        {"remove": {"field": "_routing", "if": "ctx.z == 2"}}, {"set": {"field": "_if_seq_no", "value": 7, "if": "ctx.z == 3"}}]});
    good(&s, "PUT /_ingest/pipeline/p", &p);
    good(&s, "PUT /i", &json!({"settings": {"index.default_pipeline": "p"}}));
    good(
        &s,
        "POST /_aliases",
        &json!({"actions": [{"add": {"index": "i", "alias": "al", "routing": "own"}}]}),
    );
    good(&s, "PUT /i/_doc/1?routing=x", &json!({"z": 0}));
    assert_eq!(good(&s, "GET /i/_source/1?routing=x", &J::Null)["r"], "x");
    let bulk = "{\"index\":{\"_index\":\"i\",\"_id\":\"2\",\"routing\":\"y\"}}\n{}\n{\"index\":{\"_index\":\"al\",\"_id\":\"3\"}}\n{}\n";
    let r = crate::medium_tests::good(&s, "POST /_bulk?refresh=true", bulk);
    assert_eq!(r["errors"], false, "{r}");
    assert_eq!(good(&s, "GET /i/_source/2?routing=y", &J::Null)["r"], "y");
    assert_eq!(good(&s, "GET /i/_source/3?routing=own", &J::Null)["r"], "");
    for (z, what) in [(1, "_routing"), (2, "_routing"), (3, "_if_seq_no")] {
        let (status, r) = send(&s, "PUT /i/_doc/9?routing=x", &json!({ "z": z }));
        let why = format!("setting [{what}] from an ingest pipeline is not supported");
        assert!(status == 400 && told(&r).contains(&why), "{r}");
    }
}

#[test]
fn names_of_time_zones_are_those_of_java() {
    let s = crate::oracle::server();
    let read = |letters: &str, name: &str| {
        let p = json!([{"date": {"field": "a", "formats": [format!("yyyy-MM-dd HH:mm {letters}")]}}]);
        let got = simulated(&s, p, &[json!({"a": format!("2024-07-01 10:00 {name}")})]).remove(0);
        got.ok().map(|d| d["@timestamp"].as_str().unwrap()[11..16].to_string())
    };
    for (name, utc) in [
        ("AKDT", "18:00"),
        ("AST", "13:00"),
        ("KST", "01:00"),
        ("AEST", "00:00"),
        ("NZST", "22:00"),
        ("ACST", "00:30"),
        ("AWST", "02:00"),
        ("SAST", "08:00"),
        ("HKT", "02:00"),
        ("PKT", "05:00"),
        ("NST", "12:30"),
        ("WIB", "03:00"),
        ("ChST", "00:00"),
        ("IDT", "07:00"),
        ("SST", "21:00"),
        ("PST", "17:00"),
        ("Europe/Paris", "08:00"),
    ] {
        assert_eq!(read("zzz", name).as_deref(), Some(utc), "{name}");
    }
    for (name, utc) in [
        ("Central European Time", "08:00"),
        ("Central European Summer Time", "08:00"),
        ("Pacific Standard Time", "17:00"),
        ("Pacific Time", "17:00"),
        ("India Standard Time", "04:30"),
        ("Coordinated Universal Time", "10:00"),
        ("Dumont d’Urville Time", "00:00"),
        ("St. Pierre & Miquelon Time", "12:00"),
        ("Europe/Paris", "08:00"),
        ("CET", "08:00"),
    ] {
        assert_eq!(read("zzzz", name).as_deref(), Some(utc), "{name}");
    }
    for (letters, name) in [
        ("zzz", "SGT"),
        ("zzz", "CHST"),
        ("zzz", "Central European Time"),
        ("zzzz", "PST"),
        ("zzzz", "EST"),
        ("zzzz", "pacific time"),
    ] {
        assert_eq!(read(letters, name), None, "{name}");
    }
}

/// Two documents with a field of each kind, and an empty index of the same mapping.
fn two(s: &Server) {
    let m = json!({"mappings": {"properties": {
        "n": {"type": "long"}, "d": {"type": "date"}, "k": {"type": "keyword"}, "t": {"type": "text"},
        "g": {"type": "geo_point"}, "status": {"type": "integer"}}}});
    let docs = [
        json!({"n": 1000000000000000001i64, "d": "2026-01-02", "k": "a", "t": "a b", "g": "1,1", "status": 1}),
        json!({"n": 3, "d": "2026-01-03", "k": "b", "t": "b", "g": "2,2", "status": 1}),
    ];
    filled(s, "two", m.clone(), &docs);
    filled(s, "none", m, &[]);
}

/// The scores of a `function_score`, or the reasons of its error.
#[test]
fn functions_of_a_score_are_read_as_given() {
    let s = crate::oracle::server();
    two(&s);
    let ask = |index: &str, body: &J| {
        let (status, r) = send(&s, &format!("POST /{index}/_search"), body);
        if status != 200 {
            return told(&r);
        }
        let mut all: Vec<(&J, f64)> = Vec::new();
        for h in r["hits"]["hits"].as_array().unwrap() {
            all.push((&h["_id"], h["_score"].as_f64().unwrap_or(-1.0)));
        }
        all.sort_by_key(|x| x.0.to_string());
        let all: Vec<String> = all.iter().map(|x| x.1.to_string()).collect();
        all.join(" ")
    };
    let n = |more: J| {
        let mut of = json!({"origin": 0, "scale": 1});
        of.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        json!({"gauss": {"n": of}})
    };
    let all = |f: J, mode: &str| json!({"functions": f, "score_mode": mode, "boost_mode": "replace"});
    let status = json!({"field": "status", "factor": 3});
    let of_a = json!({"term": {"k": "a"}});
    for (f, want) in [
        (json!({"gauss": {"typo": {"origin": 0, "scale": 1}}}), "unknown field [typo]"),
        (json!({"random_score": {"field": "typo", "seed": 1}}), "Field [typo] is not mapped on [[two/"),
        (json!({"random_score": {"seed": 1, "field": 5}}), "Field [5] is not mapped on [[two/"),
        (json!({"random_score": {"seed": 1.5}}), "random_score seed must be an int, long or string, not 'VALUE_NUMBER'"),
        (json!({"random_score": {"seed": true}}), "random_score seed must be an int/long or string, not 'VALUE_BOOLEAN'"),
        (json!({"random_score": {"seed": 1, "foo": 2}}), "random_score query does not support [foo]"),
        (json!({"random_score": 5}), "failed to parse [function_score] query. field [random_score] is not supported"),
        (json!({"field_value_factor": {"field": "n", "modifer": "ln"}}), "field_value_factor query does not support [modifer]"),
        (json!({"field_value_factor": {"field": "n", "modifier": 5}}), "FieldValueFactorFunction.Modifier.5"),
        (json!({"field_value_factor": {"field": "n", "modifier": "foo"}}), "FieldValueFactorFunction.Modifier.FOO"),
        (json!({"field_value_factor": {"field": "zz"}}), "Unable to find a field mapper for field [zz]. No 'missing' value defined."),
        (json!({"field_value_factor": {"field": "zz", "missing": "x"}}), "For input string: \"x\""),
        (json!({"field_value_factor": {"field": "status", "factor": "2"}}), "2 2"),
        (json!({"field_value_factor": {"field": ["status"]}}), "1 1"),
        (json!({"field_value_factor": {}}), "[field_value_factor] required field 'field' missing"),
        (n(json!({"ofset": 2})), "failed to create query: parameter [ofset] not supported!"),
        (n(json!({"scale": null})), "both [scale] and [origin] must be set for numeric fields."),
        (n(json!({"scale": -1})), "function_score : scale must be > 0.0."),
        (n(json!({"decay": 1})), "function_score : decay must be in the range [0..1]."),
        (n(json!({"offset": -1})), "function_score : offset must be > 0.0"),
        (n(json!({"origin": "x"})), "failed to create query: For input string: \"x\""),
        (n(json!({"scale": "2", "offset": "1"})), "0 0.5"),
        (json!({"gauss": {"n": {"origin": 0, "scale": 1}, "status": {"origin": 1, "scale": 1}}}), "1 1"),
        (json!({"gauss": {"n": {"origin": 0, "scale": 1}, "multi_value_mode": 5}}), "Illegal sort mode: 5"),
        (json!({"gauss": {"n": {"origin": 0, "scale": 1}, "foo": "x"}}), "malformed score function score parameters."),
        (json!({"gauss": {"n": 5}}), "malformed score function score parameters."),
        (json!({"gauss": {"k": {"origin": 0, "scale": 1}}}), "but only numeric types are supported."),
        (json!({"gauss": {"d": {"origin": "2026-01-02"}}}), "[scale] must be set for date fields."),
        (
            json!({"gauss": {"d": {"scale": "foo"}}}),
            "failed to parse setting [DecayFunctionParser.scale] with value [foo] as a time value: unit is missing or unrecognized",
        ),
        (json!({"gauss": {"d": {"scale": "1d", "offset": "-1d"}}}), "function_score : offset must be > 0.0"),
        (json!({"gauss": {"g": {"origin": "1,1"}}}), "[origin] and [scale] must be set for geo fields."),
        (json!({"gauss": {"g": {"origin": "1,1", "scale": "foo"}}}), "For input string: \"foo\""),
        (json!({"gauss": {"g": {"scale": "1km"}}}), "0 0"),
        (json!({"score_mode": 5}), "FunctionScoreQuery.ScoreMode.5"),
        (json!({"score_mode": "replace"}), "FunctionScoreQuery.ScoreMode.REPLACE"),
        (json!({"score_mode": null}), "1 1"),
        (json!({"boost_mode": "first"}), "CombineFunction.FIRST"),
        (json!({"foo": 1}), "failed to parse [function_score] query. field [foo] is not supported"),
        (json!({"script_score": {"script": "1", "foo": 2}}), "script_score query does not support [foo]"),
        (json!({"script_score": {}}), "script_score requires 'script' field"),
        (
            json!({"weight": 3, "random_score": {}}),
            "already found function [weight], now encountering [random_score]. use [functions] array",
        ),
        (json!({"weight": 3, "functions": [{"weight": 1}]}), "already found [weight], now encountering [functions].]"),
        (json!({"functions": [], "weight": 0}), "already found [functions] array, now encountering [weight].]"),
        (json!({"functions": [{"weight": 2, "foo": 1}]}), "field [foo] is not supported"),
        (
            json!({"functions": [{"random_score": {}, "script_score": {"script": "1"}}]}),
            "failed to parse function_score functions. already found [random_score], now encountering [script_score].",
        ),
        (json!({"functions": 5}), "field [functions] is not supported"),
        // what the functions give together
        (all(json!([{"weight": 0}, {"weight": 0}]), "sum"), "1 1"),
        (all(json!([{"weight": 0}, {"weight": 0}]), "avg"), "1 1"),
        (all(json!([{"weight": 0}, {"weight": 2}]), "avg"), "1 1"),
        (all(json!([{"weight": 0}]), "sum"), "0 0"),
        (all(json!([{"filter": {"match_all": {}}, "weight": 0}]), "sum"), "0 0"),
        (all(json!([{"filter": of_a, "weight": 0}]), "sum"), "1 1"),
        (all(json!([{"weight": 2, "field_value_factor": status}]), "avg"), "6 6"),
        (all(json!([{"filter": of_a, "weight": 2, "field_value_factor": status}]), "avg"), "3 1"),
    ] {
        let got = ask("two", &json!({"query": {"function_score": f}}));
        let fine = if want.len() < 9 { got == want } else { got.contains(want) };
        assert!(fine, "{f}: {got}");
    }
    // whatever there is to score
    let wrong = json!({"function_score": {"field_value_factor": {"field": "zz"}}});
    for (index, body) in [
        ("two", json!({"query": wrong, "size": 0})),
        ("two", json!({"query": {"bool": {"filter": [wrong]}}})),
        ("none", json!({"query": wrong, "size": 0})),
    ] {
        assert!(
            ask(index, &body).contains("Unable to find a field mapper"),
            "{index} {body}"
        );
    }
    let nothing = json!({"match_none": {}});
    let gauss = json!({"typo": {"origin": 0, "scale": 1}});
    assert_eq!(
        ask(
            "two",
            &json!({"query": {"function_score": {"query": nothing, "gauss": gauss}}})
        ),
        ""
    );
}

/// Long loops over the rows of a segment end with the time of the search.
#[test]
fn scores_end_in_time() {
    let s = crate::oracle::server();
    let m =
        json!({"mappings": {"properties": {"n": {"type": "long"}, "g": {"type": "geo_point"}, "d": {"type": "date"}}}});
    good(&s, "PUT /many", &m);
    let mut lines = String::new();
    for i in 0..20_000 {
        lines += &format!("{{\"index\":{{}}}}\n{{\"n\":{i},\"g\":\"1,{}\",\"d\":{i}}}\n", i % 90);
    }
    let r = s.handle(&crate::http::Request {
        method: "POST".into(),
        path: "/many/_bulk".into(),
        query: vec![("refresh".into(), "true".into())],
        headers: vec![],
        body: lines.into_bytes(),
    });
    assert_eq!(r.status, 200);
    let over = std::time::Instant::now();
    for q in [
        json!({"distance_feature": {"field": "g", "origin": "1,1", "pivot": "1km"}}),
        json!({"distance_feature": {"field": "d", "origin": "now", "pivot": "1d"}}),
        json!({"function_score": {"gauss": {"g": {"origin": "1,1", "scale": "1km"}}}}),
        json!({"function_score": {"field_value_factor": {"field": "n"}}}),
    ] {
        let parsed = crate::query::parse(&q).unwrap();
        let index = s.cat().indices["many"].clone();
        let snap = index.shards[0].snapshot();
        let mapping = index.mapping();
        let done = crate::util::finished_by(over, || {
            let ctx = crate::query::ShardCtx::new(&index, &snap, &mapping, true);
            snap.segs
                .iter()
                .map(|st| ctx.eval(&parsed, st, true).map(drop))
                .collect::<Vec<_>>()
        });
        assert!(done.is_none(), "{q}");
    }
}

#[test]
fn runtime_fields_are_used_where_they_are_named() {
    let s = crate::oracle::server();
    two(&s);
    let ask = |body: J| {
        let (status, r) = send(&s, "POST /two/_search", &body);
        if status != 200 {
            return told(&r);
        }
        let hits = r["hits"]["hits"].as_array().unwrap();
        let mut all: Vec<String> = hits
            .iter()
            .map(|h| match h["fields"]["r"][0].clone() {
                J::Null => h["_id"].as_str().unwrap().to_string(),
                v => v.to_string(),
            })
            .collect();
        all.sort();
        all.join(" ")
    };
    let field = |typ: &str, script: &str| json!({"r": {"type": typ, "script": script}});
    for (typ, script) in [
        ("long", "emit(5L)"),
        ("date", "emit(5L)"),
        ("double", "emit(5.0)"),
        ("boolean", "emit(true)"),
    ] {
        for (kind, name, of) in [
            ("prefix", "prefix", "keyword, text and wildcard"),
            ("wildcard", "wildcard", "keyword, text and wildcard"),
            ("regexp", "regexp", "keyword and text"),
            ("fuzzy", "fuzzy", "keyword and text"),
            ("match_phrase_prefix", "phrase prefix", "text"),
        ] {
            let got = ask(json!({"query": {kind: {"r": "5"}}, "runtime_mappings": field(typ, script)}));
            let want = format!(
                "failed to create query: Can only use {name} queries on {of} fields - not on [r] which is a runtime field of type [{typ}]"
            );
            assert!(got.contains(&want), "{kind} {typ}: {got}");
        }
    }
    let r = ask(json!({"query": {"prefix": {"r": "5"}}, "runtime_mappings": field("keyword", "emit('5a')")}));
    assert_eq!(r, "0 1");
    // formats, of the field and of the request
    for (format, want) in [
        (json!(5), "\"5\" \"5\""),
        (json!(["yyyy"]), "\"1970\" \"1970\""),
        (
            json!({"a": 1}),
            "Invalid format: [{a=1}]: Pattern includes reserved character: '{'",
        ),
    ] {
        let def = json!({"r": {"type": "date", "script": "emit(5L)", "format": format}});
        let got = ask(json!({"runtime_mappings": def, "fields": ["r"]}));
        assert!(got.starts_with(want), "{format}: {got}");
    }
    for (typ, script, format, want) in [
        ("date", "emit(5L)", json!("yyyy"), "\"1970\""),
        ("date", "emit(5L)", json!(null), "\"1970-01-01T00:00:00.005Z\""),
        ("long", "emit(5L)", json!("yyyy"), "\"yyyy5\""),
        ("double", "emit(5.0)", json!("yyyy"), "\"yyyy5\""),
        ("double", "emit(5.0)", json!(null), "5.0"),
        (
            "boolean",
            "emit(true)",
            json!("yyyy"),
            "error fetching [r]: Field [r] of type [boolean] does not support custom formats",
        ),
        (
            "keyword",
            "emit('5a')",
            json!("yyyy"),
            "error fetching [r]: Field [r] of type [keyword] does not support custom formats",
        ),
        (
            "long",
            "emit(5L)",
            json!(5),
            "[fetch_field_and_format] format doesn't support values of type: VALUE_NUMBER",
        ),
    ] {
        let fields = json!([{"field": "r", "format": format}]);
        let got = ask(json!({"runtime_mappings": field(typ, script), "fields": fields, "size": 1}));
        assert!(got.contains(want), "{typ} {format}: {got}");
    }
    let got = ask(json!({"fields": [{"field": "n", "format": 5}]}));
    assert!(
        got.contains("[fetch_field_and_format] format doesn't support values of type: VALUE_NUMBER"),
        "{got}"
    );
    // whole numbers above what a double holds
    for (bound, want) in [
        (json!({"gt": 1e18}), "0"),
        (json!({"gte": 1e18}), "0"),
        (json!({"lte": 1e18}), "1"),
        (json!({"gt": "1e18"}), "0"),
        (json!({"gt": 2.5}), "0 1"),
        (json!({"lt": 3.5}), "1"),
        (
            json!({"lt": 1e30}),
            "failed to create query: Value [1.0E30] is out of range for a long",
        ),
    ] {
        let defs = field("long", "emit(doc['n'].value)");
        let got = ask(json!({"query": {"range": {"r": bound}}, "runtime_mappings": defs}));
        assert!(got == want || want.len() > 9 && got.contains(want), "{bound}: {got}");
    }
    // the names of options are no fields
    let one = json!({"type": "long", "script": "emit(1)"});
    let text = json!({"type": "keyword", "script": "emit('a')"});
    let defs = json!({"value": one, "filter": one, "query": text, "type": text, "order": one});
    for (more, want) in [
        (json!({"query": {"term": {"status": {"value": 1}}}}), "0 1"),
        (json!({"query": {"bool": {"filter": [{"term": {"status": 1}}]}}}), "0 1"),
        (json!({"query": {"match": {"t": {"query": "a"}}}}), "0"),
        (json!({"query": {"term": {"value": 1}}}), "0 1"),
        (
            json!({"query": {"bool": {"filter": {"term": {"value": {"value": 2}}}}}}),
            "",
        ),
        (
            json!({"query": {"match": {"t": "a"}}, "highlight": {"fields": {"t": {"type": "unified"}}}}),
            "0",
        ),
        (json!({"script_fields": {"value": {"script": "1"}}}), "0 1"),
        (json!({"sort": [{"n": {"order": "asc"}}]}), "0 1"),
        (json!({"sort": [{"value": {"order": "asc"}}, "order"]}), "0 1"),
        (
            json!({"highlight": {"fields": {"value": {}}}}),
            "[highlight] on the runtime field [value]",
        ),
        (
            json!({"query": {"span_term": {"value": 1}}}),
            "on the runtime field [value]",
        ),
    ] {
        let mut body = more.clone();
        body["runtime_mappings"] = defs.clone();
        let got = ask(body);
        assert!(got == want || want.len() > 9 && got.contains(want), "{more}: {got}");
    }
}

/// A script of the `expression` language, in a field of the hits.
#[test]
fn expressions_say_what_is_wrong_with_them() {
    let s = crate::oracle::server();
    two(&s);
    let p = |v: J| json!({ "factor": v });
    for (source, params, want) in [
        (
            "max(1)",
            J::Null,
            "Invalid expression 'max(1)': Expected (2) arguments for function call (max), but found (1).",
        ),
        (
            "abs(1,2)",
            J::Null,
            "Invalid expression 'abs(1,2)': Expected (1) arguments for function call (abs), but found (2).",
        ),
        (
            "min(1,2,3)",
            J::Null,
            "Expected (2) arguments for function call (min), but found (3).",
        ),
        ("min(1,2)", J::Null, "1.0"),
        (
            "foo(1)",
            J::Null,
            "Invalid expression 'foo(1)': Unrecognized function call (foo).",
        ),
        ("pow(0-1,1/0)", J::Null, "\"NaN\""),
        ("doc['status'].value * factor", J::Null, "Unknown variable [factor]"),
        ("doc['status'].value * factor", p(json!(2)), "2.0"),
        (
            "doc['status'].value * factor",
            p(json!("2")),
            "Parameter [factor] must be a numeric type",
        ),
        (
            "doc['status'].value * factor",
            p(json!(true)),
            "Parameter [factor] must be a numeric type",
        ),
        (
            "doc['status'].value * factor",
            p(json!([1])),
            "Parameter [factor] must be a numeric type",
        ),
        ("1", p(json!("a")), "1.0"),
        ("params.factor", p(json!(2)), "Unknown variable [params]"),
        ("a.b", json!({"a.b": 3}), "3.0"),
        ("status", J::Null, "Unknown variable [status]"),
    ] {
        let mut script = json!({"lang": "expression", "source": source});
        if !params.is_null() {
            script["params"] = params;
        }
        let body = json!({"size": 1, "script_fields": {"x": {"script": script}}});
        let (status, r) = send(&s, "POST /two/_search", &body);
        let got = match status {
            200 => r["hits"]["hits"][0]["fields"]["x"][0].to_string(),
            _ => told(&r),
        };
        assert!(got == want || want.len() > 9 && got.contains(want), "{script}: {got}");
    }
}

#[test]
fn pipelines_of_buckets_know_their_parameters() {
    let s = crate::oracle::server();
    two(&s);
    let ask = |kind: &str, body: &J| {
        let p = json!({ kind: body });
        let sum = json!({"sum": {"field": "status"}});
        let mut days = json!({"date_histogram": {"field": "d", "calendar_interval": "day"}, "aggs": {"s": sum}});
        let aggs = match kind.ends_with("_bucket") || kind == "bucket_correlation" {
            true => json!({"d": days, "p": p}),
            false => {
                days["aggs"]["p"] = p;
                json!({ "d": days })
            }
        };
        let (status, r) = send(&s, "POST /two/_search", &json!({"size": 0, "aggs": aggs}));
        if status != 200 {
            return told(&r);
        }
        let d = &r["aggregations"]["d"]["buckets"];
        let all: Vec<String> = (d.as_array().unwrap().iter())
            .map(|b| b["p"]["value"].to_string())
            .collect();
        all.join(" ")
    };
    let max = "MovingFunctions.max(values)";
    let x = json!({"lang": "expression", "source": "x * 3"});
    let z = json!({"lang": "expression", "source": "x / z"});
    for (kind, body, want) in [
        ("serial_diff", json!({"lag": "1"}), "Unknown key for a VALUE_STRING in [p]: [lag]."),
        ("serial_diff", json!({"lag": 1.5}), "null 0.0"),
        ("serial_diff", json!({"lag": 0}), "Lag must be a positive, non-zero integer.  Value supplied was0 in [p]: [lag]."),
        ("serial_diff", json!({"lags": 1}), "Unknown key for a VALUE_NUMBER in [p]: [lags]."),
        ("serial_diff", json!({"gap_policy": 5}), "Unknown key for a VALUE_NUMBER in [p]: [gap_policy]."),
        ("serial_diff", json!({"gap_policy": "foo"}), "Invalid gap policy: [foo], accepted values: [insert_zeros, skip, keep_values]"),
        ("derivative", json!({"units": "day"}), "Unknown key for a VALUE_STRING in [p]: [units]."),
        ("derivative", json!({"unit": 5}), "Unexpected token VALUE_NUMBER in [p]."),
        ("moving_fn", json!({"window": "2", "script": max}), "null 1.0"),
        ("moving_fn", json!({"window": 2.5, "script": max}), "null 1.0"),
        ("moving_fn", json!({"window": 2, "shift": "1", "script": max}), "1.0 1.0"),
        ("moving_fn", json!({"window": 2, "shfit": 1, "script": max}), "[moving_fn] unknown field [shfit] did you mean [shift]?"),
        ("moving_fn", json!({"window": 0, "script": max}), "[moving_fn] failed to parse field [script] | Failed to build [moving_fn] after last required field arrived | [window] must be a positive, non-zero integer."),
        ("moving_fn", json!({"script": max}), "Required [window]"),
        ("cumulative_sum", json!({"foo": 1}), "[cumulative_sum] unknown field [foo]"),
        ("cumulative_sum", json!({"gap_policy": "skip"}), "[cumulative_sum] unknown field [gap_policy]"),
        ("cumulative_cardinality", json!({"foo": 1}), "[cumulative_cardinality] unknown field [foo]"),
        ("bucket_script", json!({"buckets_path": {"x": "s"}, "script": "params.x", "foo": 1}), "[bucket_script] unknown field [foo]"),
        ("bucket_script", json!({"buckets_path": {"x": "s"}, "script": "params.x", "gap_policy": "foo"}), "[bucket_script] failed to parse field [gap_policy] | Invalid gap policy: [foo]"),
        ("bucket_script", json!({"buckets_path": {"x": "s"}, "script": x}), "3.0 3.0"),
        ("bucket_script", json!({"buckets_path": {"x": "s"}, "script": z}), "null null"),
        ("bucket_selector", json!({"buckets_path": {"x": "s"}, "script": "true", "foo": 1}), "Unexpected token VALUE_NUMBER in [p]."),
        ("bucket_sort", json!({"size": 1, "foo": 1, "buckets_path": null}), "[bucket_sort] unknown field [foo]"),
        ("normalize", json!({"method": "percent_of_sum", "foo": 1}), "[normalize] unknown field [foo]"),
        ("normalize", json!({"method": 5}), "[normalize] method doesn't support values of type: VALUE_NUMBER"),
        ("max_bucket", json!({"foo": 1}), "Unexpected token VALUE_NUMBER [foo] in [p]"),
        ("avg_bucket", json!({"gap_policy": 5}), "Unexpected token VALUE_NUMBER [gap_policy] in [p]"),
        ("extended_stats_bucket", json!({"sigma": "2"}), "Unexpected token VALUE_STRING [sigma] in [p]"),
        ("percentiles_bucket", json!({"keyed": "false"}), "Unexpected token VALUE_STRING [keyed] in [p]"),
        ("percentiles_bucket", json!({"percents": ["50"]}), "null null"),
        ("percentiles_bucket", json!({"percents": [101]}), "percents must only contain non-null doubles from 0.0-100.0 inclusive"),
        ("bucket_correlation", json!({"foo": 5}), "[bucket_correlation] unknown field [foo]"),
    ] {
        let mut body = body;
        let o = body.as_object_mut().unwrap();
        if !o.contains_key("buckets_path") {
            let sibling = kind.ends_with("_bucket") || kind == "bucket_correlation";
            o.insert("buckets_path".into(), json!(if sibling { "d>s" } else { "s" }));
        }
        o.retain(|k, v| k != "buckets_path" || !v.is_null());
        let got = ask(kind, &body);
        assert!(got == want || want.len() > 9 && got.contains(want), "{kind} {body}: {got}");
    }
}
