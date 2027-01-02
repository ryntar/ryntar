//! Transforms, their life and what they write. The ids, documents, mappings and errors are those of Elasticsearch 9.5.7.
use super::run::{again, once};
use crate::api::Server;
use crate::medium_tests::{call, good, refused};
use serde_json::{json, Value as J};

fn shop() -> Server {
    let s = crate::oracle::server();
    let fields = json!({"mappings": {"properties": {
        "who": {"type": "keyword"}, "city": {"type": "keyword"}, "sum": {"type": "double"}, "n": {"type": "integer"},
        "at": {"type": "date"}, "loc": {"type": "geo_point"}
    }}});
    good(&s, "PUT /shop", &fields.to_string());
    let mut lines = String::new();
    for i in 0..60 {
        let city = ["Oslo", "Rome", "Bern"][i % 3];
        let mut d = json!({
            "sum": (i * 7 % 50) as f64 + 0.5, "n": i % 9, "city": city,
            "at": format!("2026-01-{:02}T{:02}:00:00Z", 1 + i % 28, i % 24), "loc": {"lat": i % 50, "lon": i % 90}
        });
        if i % 10 > 0 {
            d["who"] = format!("u{}", i % 7).into();
        }
        lines += &format!("{}\n{d}\n", json!({"index": {"_id": i.to_string()}}));
    }
    good(&s, "POST /shop/_bulk?refresh=true", &lines);
    s
}

fn put(s: &Server, id: &str, def: &J) {
    good(s, &format!("PUT /_transform/{id}"), &def.to_string());
}

/// Makes the transform and does all of it.
fn run(s: &Server, id: &str, def: &J) {
    put(s, id, def);
    good(s, &format!("POST /_transform/{id}/_start"), "");
    once(s);
}

fn stats(s: &Server, id: &str) -> J {
    good(s, &format!("GET /_transform/{id}/_stats"), "")["transforms"][0].clone()
}

/// The documents of an index by id.
fn docs(s: &Server, index: &str) -> Vec<(String, J)> {
    good(s, &format!("POST /{index}/_refresh"), "");
    let r = good(s, &format!("GET /{index}/_search?size=1000"), "");
    let hits = r["hits"]["hits"].as_array().unwrap();
    let mut all: Vec<_> = hits
        .iter()
        .map(|h| (h["_id"].as_str().unwrap().to_string(), h["_source"].clone()))
        .collect();
    all.sort_by(|a, b| a.0.cmp(&b.0));
    all
}

fn sums(s: &Server, index: &str, key: &str) -> Vec<(J, J)> {
    let mut all: Vec<_> = docs(s, index)
        .into_iter()
        .map(|(_, d)| (d[key].clone(), d["v"].clone()))
        .collect();
    all.sort_by_key(|(k, _)| k.to_string());
    all
}

/// The `_id` of a group is the one Elasticsearch gives it, for every kind of key.
#[test]
fn documents_have_the_ids_of_elasticsearch() {
    let s = shop();
    good(
        &s,
        "PUT /shop/_mapping",
        r#"{"properties": {"b": {"type": "boolean"}, "ip": {"type": "ip"}}}"#,
    );
    good(
        &s,
        "POST /shop/_update/1?refresh=true",
        r#"{"doc": {"b": true, "ip": "10.0.0.1"}}"#,
    );
    let terms = |f: &str| json!({"terms": {"field": f}});
    let two = json!({"who": terms("who"), "city": terms("city")});
    let missing = json!({"who": {"terms": {"field": "who", "missing_bucket": true}}});
    let week = json!({"d": {"date_histogram": {"field": "at", "calendar_interval": "1w"}}});
    let cases = [
        (
            two,
            "QnWpyTdvMpE2FqXcg7mdK5cjAAAAAAAA",
            json!({"who": "u0", "city": "Bern", "total": 136.5}),
        ),
        (
            json!({"n": terms("n")}),
            "AIPt_PyKcjinZnMRC08MY0AAAAAAAAAA",
            json!({"n": 0, "total": 126.5}),
        ),
        (
            json!({"s": terms("sum")}),
            "P9TdodSCElxJFU18Xq3BNHwAAAAAAAAA",
            json!({"s": 0.5, "total": 1.0}),
        ),
        (
            json!({"h": {"histogram": {"field": "sum", "interval": 10}}}),
            "AIPt_PyKcjinZnMRC08MY0AAAAAAAAAA",
            json!({"h": 0.0, "total": 64.5}),
        ),
        (
            week,
            "AMoGsSt1vBWPVGnW0-KvGUkAAAAAAAAA",
            json!({"d": "2025-12-29T00:00:00.000Z", "total": 234.0}),
        ),
        (
            missing,
            "Xy_cEPawfBodqd3xVPy9vEgAAAAAAAAA",
            json!({"who": null, "total": 103.0}),
        ),
        (
            json!({"b": terms("b")}),
            "Abb8gkhhoMEbfmWA9lU9LIMAAAAAAAAA",
            json!({"b": true, "total": 7.5}),
        ),
        (
            json!({"ip": terms("ip")}),
            "Mdoa7ruKMV0jv-h3Pb9dyjwAAAAAAAAA",
            json!({"ip": "10.0.0.1", "total": 7.5}),
        ),
    ];
    for (i, (by, id, want)) in cases.into_iter().enumerate() {
        let name = format!("t{i}");
        let def = json!({
            "source": {"index": "shop"}, "dest": {"index": format!("d{i}")},
            "pivot": {"group_by": by, "aggregations": {"total": {"sum": {"field": "sum"}}}}
        });
        run(&s, &name, &def);
        assert_eq!(stats(&s, &name)["state"], "stopped", "{}", stats(&s, &name));
        let all = docs(&s, &format!("d{i}"));
        let found = all.iter().find(|(x, _)| x == id);
        assert_eq!(found.map(|(_, d)| d), Some(&want), "{by}: {all:?}");
    }
    let tile = json!({
        "source": {"index": "shop"}, "dest": {"index": "tiles"}, "settings": {"max_page_search_size": 10},
        "pivot": {
            "group_by": {"g": {"geotile_grid": {"field": "loc", "precision": 3}}},
            "aggregations": {"total": {"sum": {"field": "sum"}}}
        }
    });
    run(&s, "tile", &tile);
    let all = docs(&s, "tiles");
    let of = |id: &str| all.iter().find(|(x, _)| x == id).map(|(_, d)| d.clone());
    let d = of("M_8dF8bR9bgVLPTHzFdH7pUAAAAAAAAA").expect("the tile 3/4/2");
    assert_eq!((&d["total"], &d["g"]["type"]), (&json!(92.0), &json!("polygon")));
    assert_eq!(d["g"]["coordinates"][0][1][0], 0.0);
    let latest = json!({
        "source": {"index": "shop"}, "dest": {"index": "newest"}, "latest": {"unique_key": ["who", "city"], "sort": "at"}
    });
    run(&s, "latest", &latest);
    let all = docs(&s, "newest");
    let found = all.iter().find(|(x, _)| x == "Ql_eLzY_YR_gYvFz2JFQhoh2AAAAAAAA");
    assert_eq!(found.map(|(_, d)| &d["at"]), Some(&json!("2026-01-23T02:00:00Z")));
}

/// Whatever the size of a page is, the same documents come out, each counted once.
#[test]
fn small_pages_give_what_a_large_one_gives() {
    let s = shop();
    let mut seen = Vec::new();
    for size in [10, 500] {
        let def = json!({
            "source": {"index": "shop"}, "dest": {"index": format!("p{size}")}, "settings": {"max_page_search_size": size},
            "pivot": {
                "group_by": {"g": {"geotile_grid": {"field": "loc", "precision": 5}}, "n": {"terms": {"field": "n"}}},
                "aggregations": {"v": {"sum": {"field": "sum"}}}
            }
        });
        run(&s, &format!("p{size}"), &def);
        let st = stats(&s, &format!("p{size}"));
        assert_eq!(
            (&st["state"], &st["stats"]["documents_processed"]),
            (&json!("stopped"), &json!(60))
        );
        let n = st["stats"]["documents_indexed"].as_u64().unwrap() as usize;
        assert_eq!(st["stats"]["pages_processed"], (n.div_ceil(size) + 1) as u64);
        let all = docs(&s, &format!("p{size}"));
        assert_eq!(all.len(), n);
        seen.push(all);
    }
    assert_eq!(seen[0], seen[1]);
}

#[test]
fn definitions_are_kept_changed_and_deleted() {
    let s = shop();
    let def = json!({
        "source": {"index": "shop"}, "dest": {"index": "out"}, "description": "x",
        "pivot": {"group_by": {"who": {"terms": {"field": "who"}}}, "aggs": {"v": {"sum": {"field": "sum"}}}},
        "settings": {"docs_per_second": -1}
    });
    put(&s, "a", &def);
    refused(
        &s,
        "PUT /_transform/a",
        &def.to_string(),
        400,
        "resource_already_exists_exception",
    );
    let shown = good(&s, "GET /_transform/a?exclude_generated=true", "")["transforms"][0].clone();
    assert_eq!(shown["source"], json!({"index": ["shop"]}));
    assert_eq!(shown["pivot"]["aggregations"], def["pivot"]["aggs"]);
    assert_eq!(shown["settings"], json!({}));
    let whole = good(&s, "GET /_transform/a", "")["transforms"][0].clone();
    assert!(whole["create_time"].is_i64() && whole.get("stamp").is_none() && whole.get("as").is_none());
    let r = good(
        &s,
        "POST /_transform/a/_update",
        r#"{"description": "y", "settings": {"unattended": true}}"#,
    );
    assert_eq!(
        (&r["description"], &r["settings"]["unattended"]),
        (&json!("y"), &json!(true))
    );
    assert_eq!(r["create_time"], whole["create_time"]);
    refused(
        &s,
        "POST /_transform/a/_update",
        r#"{"pivot": {}}"#,
        400,
        "unknown field [pivot]",
    );
    refused(
        &s,
        "PUT /_transform/Bad",
        &def.to_string(),
        400,
        "Invalid id; 'Bad' can contain lowercase",
    );
    refused(
        &s,
        "GET /_transform/b",
        "",
        404,
        "Transform with id [b] could not be found",
    );
    refused(
        &s,
        "PUT /_transform/b",
        r#"{"source": {"index": "shop"}}"#,
        400,
        "Required [dest]",
    );
    let mut itself = def.clone();
    itself["dest"]["index"] = "shop".into();
    let why = "Destination index [shop] is included in source expression [shop]";
    refused(&s, "PUT /_transform/b", &itself.to_string(), 400, why);
    itself["dest"]["index"] = "out".into();
    itself["pivot"]["aggs"] = json!({"h": {"top_hits": {}}});
    refused(
        &s,
        "PUT /_transform/b",
        &itself.to_string(),
        400,
        "Unsupported aggregation type [top_hits]",
    );
    good(&s, "POST /_transform/a/_start", "");
    refused(&s, "DELETE /_transform/a", "", 409, "as the task is running");
    once(&s);
    assert_eq!(good(&s, "GET /out/_count", "")["count"], 7);
    let meta = good(&s, "GET /out/_mapping", "")["out"]["mappings"].clone();
    assert_eq!(
        (&meta["_meta"]["created_by"], &meta["_meta"]["_transform"]["transform"]),
        (&json!("transform"), &json!("a"))
    );
    assert_eq!(
        meta["properties"],
        json!({"who": {"type": "keyword"}, "v": {"type": "double"}})
    );
    // a reset takes back what it made; an index of somebody else stays
    good(&s, "POST /_transform/a/_reset", "");
    refused(&s, "GET /out/_count", "", 404, "index_not_found_exception");
    assert_eq!(stats(&s, "a")["checkpointing"]["last"]["checkpoint"], 0);
    good(&s, "PUT /out", "");
    good(&s, "POST /_transform/a/_start", "");
    once(&s);
    good(&s, "POST /_transform/a/_reset", "");
    assert_eq!(good(&s, "GET /out/_count", "")["count"], 7);
    good(&s, "DELETE /_transform/a?delete_dest_index=true", "");
    assert_eq!(call(&s, "GET /out", "").0, 404);
    assert_eq!(good(&s, "GET /_transform", ""), json!({"count": 0, "transforms": []}));
}

fn nap() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn doc(s: &Server, id: u32, k: J, v: i64, at: i64) {
    let d = json!({"k": k, "v": v, "at": at});
    good(s, &format!("PUT /src/_doc/{id}?refresh=true"), &d.to_string());
}

fn source(s: &Server) {
    let fields = r#"{"mappings": {"properties": {
        "at": {"type": "date"}, "k": {"type": "keyword"}, "v": {"type": "long"}, "w": {"type": "date"}
    }}}"#;
    good(s, "PUT /src", fields);
}

fn follow(dest: &str, by: J) -> J {
    json!({
        "source": {"index": "src"}, "dest": {"index": dest}, "frequency": "1s",
        "sync": {"time": {"field": "at", "delay": "0s"}},
        "pivot": {"group_by": by, "aggregations": {"v": {"sum": {"field": "v"}}}}
    })
}

/// New documents bring their groups up to date, from all of the documents of these groups, and no other group.
#[test]
fn a_continuous_transform_follows_its_source() {
    let s = crate::oracle::server();
    source(&s);
    let now = super::now();
    doc(&s, 1, json!("a"), 1, now - 5000);
    doc(&s, 2, json!("b"), 2, now - 4000);
    doc(&s, 3, json!(["b", "c"]), 3, now - 3000);
    doc(&s, 4, J::Null, 4, now - 3000);
    nap();
    let by = json!({"k": {"terms": {"field": "k", "missing_bucket": true}}});
    run(&s, "t", &follow("out", by));
    let start = vec![
        (json!("a"), json!(1.0)),
        (json!("b"), json!(5.0)),
        (json!("c"), json!(3.0)),
        (J::Null, json!(4.0)),
    ];
    assert_eq!(sums(&s, "out", "k"), start);
    assert_eq!(stats(&s, "t")["state"], "started");
    again(&s);
    assert_eq!(
        stats(&s, "t")["checkpointing"]["last"]["checkpoint"],
        1,
        "nothing is new"
    );
    // (3 is also of the group b, which has no new document: its sum is not that of 3 alone)
    good(&s, "DELETE /src/_doc/1?refresh=true", "");
    doc(&s, 5, json!("c"), 10, super::now());
    doc(&s, 6, J::Null, 10, super::now());
    nap();
    again(&s);
    let then = vec![
        (json!("a"), json!(1.0)),
        (json!("b"), json!(5.0)),
        (json!("c"), json!(13.0)),
        (J::Null, json!(14.0)),
    ];
    assert_eq!(sums(&s, "out", "k"), then);
    let st = stats(&s, "t");
    assert_eq!(st["checkpointing"]["last"]["checkpoint"], 2);
    assert_eq!(st["stats"]["documents_indexed"], 6);
    good(&s, "POST /_transform/t/_stop?wait_for_completion=true", "");
    assert_eq!(stats(&s, "t")["state"], "stopped");
    doc(&s, 7, json!("a"), 7, super::now());
    nap();
    again(&s);
    assert_eq!(sums(&s, "out", "k"), then, "it was stopped");
    good(&s, "POST /_transform/t/_start", "");
    again(&s);
    assert_eq!(sums(&s, "out", "k")[0].1, 7.0);
}

/// The buckets of a histogram that have new documents are computed from all of theirs.
#[test]
fn changed_buckets_are_whole() {
    let s = crate::oracle::server();
    source(&s);
    let now = super::now();
    for i in 0..40u32 {
        let d = json!({"k": "x", "v": i, "at": now - 1000, "w": 1_767_225_600_000i64 + i as i64 * 3_600_000});
        good(&s, &format!("PUT /src/_doc/{i}"), &d.to_string());
    }
    good(&s, "POST /src/_refresh", "");
    let day = json!({"d": {"date_histogram": {"field": "w", "calendar_interval": "1d"}}});
    let ten = json!({"h": {"histogram": {"field": "v", "interval": 10}}});
    run(&s, "day", &follow("days", day.clone()));
    run(&s, "ten", &follow("tens", ten.clone()));
    let new = json!({"k": "x", "v": 15, "at": super::now(), "w": 1_767_225_600_000i64 + 30 * 3_600_000});
    good(&s, "PUT /src/_doc/new?refresh=true", &new.to_string());
    nap();
    again(&s);
    for (id, dest, by) in [("day", "days", day), ("ten", "tens", ten)] {
        assert_eq!(stats(&s, id)["checkpointing"]["last"]["checkpoint"], 2, "{id}");
        let whole = format!("{dest}-whole");
        run(&s, &whole, &follow(&whole, by));
        assert_eq!(docs(&s, dest), docs(&s, &whole), "{id}");
    }
    let st = stats(&s, "day");
    assert_eq!(st["stats"]["documents_indexed"], 3, "two days, then the second again");
}

#[test]
fn the_newest_document_of_a_key_replaces_the_one_before_and_old_ones_go() {
    let s = crate::oracle::server();
    source(&s);
    let now = super::now();
    doc(&s, 1, json!("a"), 1, now - 7_200_000);
    doc(&s, 2, json!("b"), 2, now - 5000);
    doc(&s, 3, json!("b"), 3, now - 4000);
    let def = json!({
        "source": {"index": "src"}, "dest": {"index": "out"}, "sync": {"time": {"field": "at", "delay": "0s"}},
        "latest": {"unique_key": "k", "sort": "at"}, "retention_policy": {"time": {"field": "at", "max_age": "1h"}}
    });
    run(&s, "l", &def);
    assert_eq!(sums(&s, "out", "k"), vec![(json!("b"), json!(3))]);
    assert_eq!(stats(&s, "l")["stats"]["documents_deleted"], 1);
    doc(&s, 4, json!("b"), 4, super::now());
    doc(&s, 5, json!("c"), 5, super::now());
    nap();
    again(&s);
    assert_eq!(
        sums(&s, "out", "k"),
        vec![(json!("b"), json!(4)), (json!("c"), json!(5))]
    );
}

/// An error that stays stops the transform and is told; one that may pass is tried again.
#[test]
fn a_transform_that_fails_says_why() {
    let s = shop();
    good(
        &s,
        "PUT /out",
        r#"{"mappings": {"properties": {"who": {"type": "long"}}}}"#,
    );
    let mut def = json!({
        "source": {"index": "shop"}, "dest": {"index": "out"},
        "pivot": {"group_by": {"who": {"terms": {"field": "who"}}}, "aggs": {"v": {"sum": {"field": "sum"}}}}
    });
    run(&s, "bad", &def);
    let st = stats(&s, "bad");
    assert_eq!(
        (&st["state"], &st["health"]["status"]),
        (&json!("failed"), &json!("red"))
    );
    let why = "Failed to index documents into destination index due to permanent error";
    assert!(st["reason"].as_str().unwrap().starts_with(why), "{st}");
    refused(&s, "POST /_transform/bad/_start", "", 409, "as it is in a failed state");
    refused(&s, "POST /_transform/bad/_stop", "", 409, "Use force stop");
    good(&s, "POST /_transform/bad/_stop?force=true", "");
    assert_eq!(stats(&s, "bad")["state"], "stopped");
    good(&s, "DELETE /out", "");
    good(&s, "POST /_transform/bad/_start", "");
    again(&s);
    assert_eq!(stats(&s, "bad")["stats"]["index_failures"], 1);
    assert_eq!(good(&s, "GET /out/_count", "")["count"], 7);
    // (the index goes and comes back)
    def["source"]["index"] = "later".into();
    def["dest"]["index"] = "out2".into();
    def["settings"] = json!({"num_failure_retries": 1});
    let whos = r#"{"mappings": {"properties": {"who": {"type": "keyword"}}}}"#;
    good(&s, "PUT /later", whos);
    put(&s, "gone", &def);
    good(&s, "POST /_transform/gone/_start", "");
    good(&s, "DELETE /later", "");
    once(&s);
    let st = stats(&s, "gone");
    assert_eq!(
        (&st["health"]["status"], &st["state"]),
        (&json!("yellow"), &json!("started")),
        "{st}"
    );
    good(&s, "PUT /later", whos);
    good(&s, "PUT /later/_doc/1?refresh=true", r#"{"who": "x", "sum": 1}"#);
    again(&s);
    let st = stats(&s, "gone");
    assert_eq!(
        (&st["health"]["status"], &st["state"]),
        (&json!("green"), &json!("stopped")),
        "{st}"
    );
    assert_eq!(sums(&s, "out2", "who"), vec![(json!("x"), json!(1.0))]);
    // (it goes for good: what failed before is not counted any more)
    good(&s, "POST /_transform/gone/_start", "");
    good(&s, "DELETE /later", "");
    once(&s);
    assert_eq!(stats(&s, "gone")["state"], "started");
    again(&s);
    let st = stats(&s, "gone");
    assert_eq!(st["state"], "failed");
    assert!(st["reason"].as_str().unwrap().contains("more than 1 failures"), "{st}");
}

/// What another request does in the middle of this one.
fn meanwhile(at: &'static str, does: impl FnOnce(&Server) + 'static) {
    super::MEANWHILE.with(|m| *m.borrow_mut() = Some((at, Box::new(does))));
}

fn plain(dest: &str) -> J {
    json!({
        "source": {"index": "shop"}, "dest": {"index": dest},
        "pivot": {"group_by": {"who": {"terms": {"field": "who"}}}, "aggs": {"v": {"sum": {"field": "sum"}}}}
    })
}

#[test]
fn a_put_leaves_the_state_of_the_one_that_was_first() {
    let s = shop();
    meanwhile("put", |s| {
        put(s, "t", &plain("out"));
        good(s, "POST /_transform/t/_start", "");
    });
    refused(
        &s,
        "PUT /_transform/t",
        &plain("out").to_string(),
        400,
        "already exists",
    );
    assert_eq!(s.meta_doc(super::STATE, "t").unwrap()["started"], true);
}

#[test]
fn what_is_deleted_at_this_moment_leaves_nothing() {
    let s = shop();
    put(&s, "t", &plain("out"));
    good(&s, "POST /_transform/t/_start", "");
    meanwhile("begin", |s| {
        good(s, "DELETE /_transform/t?force=true&delete_dest_index=true", "");
    });
    once(&s);
    assert_eq!(call(&s, "GET /out", "").0, 404);
    assert!(s.meta_doc(super::STATE, "t").is_none());
    put(&s, "t", &plain("out"));
    meanwhile("start", |s| {
        good(s, "DELETE /_transform/t", "");
    });
    refused(&s, "POST /_transform/t/_start", "", 404, "could not be found");
    assert!(s.meta_doc(super::STATE, "t").is_none());
}

#[test]
fn a_panic_is_a_failure_and_the_transform_goes_on() {
    let s = shop();
    put(&s, "t", &plain("out"));
    good(&s, "POST /_transform/t/_start", "");
    meanwhile("begin", |_| panic!("on purpose"));
    once(&s);
    let st = stats(&s, "t");
    assert_eq!(
        (&st["state"], &st["health"]["status"]),
        (&json!("started"), &json!("yellow"))
    );
    assert!(
        st["health"]["issues"][0]["details"]
            .as_str()
            .unwrap()
            .contains("on purpose"),
        "{st}"
    );
    again(&s);
    assert_eq!(good(&s, "GET /out/_count", "")["count"], 7);
}

/// Failures with a page written between them are not in a row.
#[test]
fn a_page_that_is_written_ends_a_row_of_failures() {
    let s = shop();
    let mut def = plain("out");
    def["pivot"]["group_by"] = json!({"at": {"terms": {"field": "at"}}});
    def["settings"] = json!({"num_failure_retries": 1, "max_page_search_size": 10});
    put(&s, "t", &def);
    good(&s, "POST /_transform/t/_start", "");
    for round in 0..3 {
        meanwhile("page", |_| panic!("on purpose"));
        again(&s);
        let st = stats(&s, "t");
        assert_eq!(st["state"], "started", "{round}: {st}");
        assert_eq!(st["health"]["issues"][0]["count"], 1, "{round}: {st}");
    }
    again(&s);
    let st = stats(&s, "t");
    assert_eq!(
        (&st["state"], &st["health"]["status"]),
        (&json!("stopped"), &json!("green")),
        "{st}"
    );
}

#[test]
fn the_destination_behind_an_alias_is_deleted() {
    let s = shop();
    good(&s, "PUT /one", r#"{"aliases": {"two": {}, "both": {}}}"#);
    good(&s, "PUT /other", r#"{"aliases": {"both": {"is_write_index": true}}}"#);
    for (dest, gone) in [("both", "other"), ("two", "one")] {
        put(&s, "t", &plain(dest));
        good(&s, "DELETE /_transform/t?delete_dest_index=true", "");
        assert_eq!(call(&s, &format!("GET /{gone}"), "").0, 404, "{dest}");
    }
}

#[test]
fn the_source_of_many_is_asked_once_and_for_a_table_not_at_all() {
    let s = shop();
    for id in ["a", "b", "c"] {
        run(&s, id, &plain(&format!("out-{id}")));
    }
    let asked = || super::shape::ASKED.with(|n| n.replace(0));
    asked();
    assert_eq!(good(&s, "GET /_transform/_stats", "")["count"], 3);
    assert_eq!(asked(), 1);
    let t = good(&s, "GET /_cat/transforms?format=json&s=create_time,id:desc", "");
    assert_eq!(asked(), 0);
    assert_eq!(t.as_array().unwrap().len(), 3);
    assert_eq!(t[0].as_object().unwrap().len(), 7);
}

/// The script that failed is told, not only that all shards did.
#[test]
fn the_cause_of_a_failed_search_is_told() {
    let s = shop();
    let mut def = plain("out");
    def["source"]["query"] = json!({"script": {"script": "1000 / (doc['n'].value - doc['n'].value) >= 0"}});
    good(&s, "PUT /_transform/t?defer_validation=true", &def.to_string());
    super::change_or_make(&s, "t", true, |st| {
        st.insert("started".into(), true.into());
        st.insert("run".into(), "r".into());
        Ok(())
    })
    .unwrap();
    once(&s);
    let st = stats(&s, "t").to_string();
    assert!(st.contains("/ by zero"), "{st}");
}

/// A pass that ends in the middle goes on there, with what it had counted.
#[test]
fn a_pass_goes_on_where_it_was() {
    let s = shop();
    let def = json!({
        "source": {"index": "shop"}, "dest": {"index": "out"}, "settings": {"max_page_search_size": 10},
        "pivot": {"group_by": {"at": {"terms": {"field": "at"}}}, "aggs": {"v": {"sum": {"field": "sum"}}}}
    });
    run(&s, "whole", &def);
    let whole = docs(&s, "out");
    good(&s, "DELETE /_transform/whole?delete_dest_index=true", "");
    put(&s, "t", &def);
    good(&s, "POST /_transform/t/_start", "");
    let after = &whole[20].1["at"];
    let ms = crate::datemath::resolve(after, false, &crate::datemath::DateOpts::new(None, None).unwrap()).unwrap();
    super::change(&s, "t", |st| {
        let stamp = s.meta_doc(super::SECTION, "t").unwrap()["stamp"].clone();
        let next = json!({"time": 5, "total": 60, "processed": 7, "indexed": 7, "after": {"at": ms}, "stamp": stamp});
        st.insert("next".into(), next);
        st.insert("busy".into(), true.into());
        Ok(())
    })
    .unwrap();
    assert_eq!(
        stats(&s, "t")["checkpointing"]["next"]["position"]["indexer_position"],
        json!({"at": ms})
    );
    once(&s);
    let rest: Vec<_> = whole
        .iter()
        .filter(|(_, d)| d["at"].as_str() > after.as_str())
        .cloned()
        .collect();
    assert_eq!(docs(&s, "out"), rest);
    let st = stats(&s, "t");
    assert_eq!(
        (&st["state"], &st["checkpointing"]["last"]["timestamp_millis"]),
        (&json!("stopped"), &json!(5))
    );
}

#[test]
fn an_upgrade_pauses_all_and_previews_write_nothing() {
    let s = shop();
    let mut def = json!({
        "source": {"index": "shop"},
        "pivot": {"group_by": {"who": {"terms": {"field": "who"}}}, "aggs": {"v": {"sum": {"field": "sum"}}}}
    });
    let r = good(&s, "POST /_transform/_preview", &def.to_string());
    assert_eq!(r["preview"].as_array().unwrap().len(), 7);
    assert_eq!(
        r["generated_dest_index"]["mappings"]["properties"]["v"],
        json!({"type": "double"})
    );
    def["dest"] = json!({"index": "out"});
    put(&s, "t", &def);
    good(&s, "POST /_transform/t/_start", "");
    good(&s, "POST /_transform/set_upgrade_mode?enabled=true", "");
    once(&s);
    assert_eq!(good(&s, "GET /out/_count", "")["count"], 0);
    for line in [
        "POST /_transform/t/_start",
        "POST /_transform/t/_stop",
        "POST /_transform/t/_reset",
        "POST /_transform/t/_schedule_now",
        "DELETE /_transform/t",
    ] {
        refused(&s, line, "", 409, "is upgrading");
    }
    refused(
        &s,
        "POST /_transform/t/_update",
        r#"{"description": "x"}"#,
        409,
        "is upgrading",
    );
    refused(&s, "PUT /_transform/t2", &def.to_string(), 409, "is upgrading");
    good(&s, "POST /_transform/set_upgrade_mode?enabled=false", "");
    // (one that writes and does not stop is not passed over)
    let busy = |on: bool| {
        super::change(&s, "t", |st| {
            st.insert("busy".into(), on.into());
            Ok(())
        })
        .unwrap()
    };
    busy(true);
    let short = "POST /_transform/set_upgrade_mode?enabled=true&timeout=10ms";
    refused(&s, short, "", 408, "still writing");
    busy(false);
    good(&s, short, "");
    good(&s, "POST /_transform/set_upgrade_mode?enabled=false", "");
    refused(&s, "POST /_transform/t/_stop?timeout=abc", "", 400, "timeout");
    assert_eq!(s.meta_doc(super::STATE, "t").unwrap()["started"], true);
    once(&s);
    assert_eq!(good(&s, "GET /out/_count", "")["count"], 7);
    let table = crate::medium_tests::good(&s, "GET /_cat/transforms?format=json", "");
    assert_eq!(
        (&table[0]["id"], &table[0]["state"], &table[0]["checkpoint"]),
        (&json!("t"), &json!("stopped"), &json!("1"))
    );
}

/// A transform reads and writes with the rights of who made it, not with those of the server.
#[test]
fn it_has_the_rights_of_who_made_it() {
    use crate::auth::Accounts;
    let s = shop();
    let role =
        r#"{"cluster": ["manage_transform"], "indices": [{"names": ["shop", "mine-*"], "privileges": ["all"]}]}"#;
    good(&s, "PUT /secret/_doc/1?refresh=true", r#"{"who": "x", "sum": 1}"#);
    let put_role = |body: &str| {
        let req = crate::http::Request {
            method: "PUT".into(),
            path: "/_security/role/r".into(),
            query: vec![],
            headers: vec![],
            body: body.as_bytes().to_vec(),
        };
        crate::rights::routed(&s, &req, &["role", "r"]).unwrap().unwrap();
    };
    put_role(role);
    let req = crate::http::Request {
        method: "PUT".into(),
        path: "/_security/user/ann".into(),
        query: vec![],
        headers: vec![],
        body: br#"{"password": "secret1", "roles": ["r"]}"#.to_vec(),
    };
    crate::rights::routed(&s, &req, &["user", "ann"]).unwrap().unwrap();
    let ann = s.user(b"ann", b"secret1").unwrap();
    let def = |from: &str, to: &str| {
        json!({
            "source": {"index": from}, "dest": {"index": to},
            "pivot": {"group_by": {"who": {"terms": {"field": "who"}}}, "aggs": {"v": {"sum": {"field": "sum"}}}}
        })
        .to_string()
    };
    {
        let _as = crate::scope::enter(Some(ann.clone()));
        // (to ask for one at all takes the role admin here: what the transform may do then is looked at)
        let ask = |method: &str, parts: &[&str], body: &str| {
            let req = crate::http::Request {
                method: method.into(),
                path: format!("/_transform/{}", parts.join("/")),
                query: vec![("defer_validation".into(), "true".into())],
                headers: vec![],
                body: body.as_bytes().to_vec(),
            };
            super::route(&s, &req, parts).map(|r| r.status)
        };
        for (id, d) in [("reads", def("secret", "mine-1")), ("writes", def("shop", "theirs"))] {
            let r = ask("PUT", &[id], &d).and_then(|_| ask("POST", &[id, "_start"], ""));
            assert!(r.is_err_and(|e| matches!(e.status, 400 | 403 | 404)), "{id}");
        }
        assert_eq!(ask("PUT", &["good"], &def("shop", "mine-2")).unwrap(), 200);
        assert_eq!(ask("POST", &["good", "_start"], "").unwrap(), 200);
    }
    once(&s);
    assert_eq!(good(&s, "GET /mine-2/_count", "")["count"], 7);
    let shown = good(&s, "GET /_transform/good", "")["transforms"][0]["authorization"].clone();
    assert_eq!(shown, json!({"roles": ["r"]}));
    for index in ["theirs", "mine-1"] {
        assert_eq!(call(&s, &format!("GET /{index}"), "").0, 404, "{index}");
    }
}

/// A tile is a source of a `composite`: with a page after another, points with several values, and none at all.
#[test]
fn tiles_are_a_source_of_a_composite() {
    let s = shop();
    good(
        &s,
        "POST /shop/_doc?refresh=true",
        r#"{"loc": [{"lat": 1, "lon": 1}, {"lat": -60, "lon": -100}], "sum": 1}"#,
    );
    good(&s, "POST /shop/_doc?refresh=true", r#"{"sum": 1}"#);
    let ask = |size: usize, after: &J| {
        let tile = json!({"g": {"geotile_grid": {"field": "loc", "precision": 4, "missing_bucket": true}}});
        let mut c = json!({"size": size, "sources": [tile]});
        if after.is_object() {
            c["after"] = after.clone();
        }
        let body = json!({"size": 0, "aggs": {"c": {"composite": c}}}).to_string();
        good(&s, "POST /shop/_search", &body)["aggregations"]["c"].take()
    };
    let whole = ask(1000, &J::Null)["buckets"].clone();
    let (mut after, mut parts) = (J::Null, Vec::new());
    loop {
        let r = ask(3, &after);
        parts.extend(r["buckets"].as_array().unwrap().iter().cloned());
        after = r["after_key"].clone();
        if !after.is_object() {
            break;
        }
    }
    assert_eq!(J::Array(parts), whole);
    let n: u64 = whole
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["doc_count"].as_u64().unwrap())
        .sum();
    assert_eq!(n, 63);
    assert_eq!(whole[0]["key"]["g"], J::Null);
}

#[test]
fn a_time_is_in_the_bucket_that_holds_it() {
    let of = |def: J, ms: i64| crate::aggs::date_bucket(&def, ms).unwrap();
    let hour = 3_600_000;
    let at = 1_767_225_600_000 + 5 * hour + 7;
    let fixed = json!({"field": "at", "fixed_interval": "1h"});
    assert_eq!(
        of(fixed, at),
        (1_767_225_600_000 + 5 * hour, 1_767_225_600_000 + 6 * hour)
    );
    let oslo = json!({"field": "at", "calendar_interval": "1d", "time_zone": "Europe/Oslo"});
    assert_eq!(of(oslo, at), (1_767_225_600_000 - hour, 1_767_225_600_000 + 23 * hour));
    let month = json!({"field": "at", "calendar_interval": "month"});
    assert_eq!(of(month, at), (1_767_225_600_000, 1_767_225_600_000 + 31 * 24 * hour));
}
