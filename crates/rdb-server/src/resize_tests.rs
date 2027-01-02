//! `_clone`, `_shrink` and `_split`: what the new index has, that the source keeps what it had, and what is left of a
//! copy that a crash cuts short.
use crate::api::Server;
use crate::snaptests::{good, server, server_on, Dir};
use rdb_common::sync::Arc;
use rdb_format::storage::{FaultyStorage, LocalFs, Storage};
use serde_json::{json, Value as J};
use std::collections::HashSet;

fn call(s: &Server, method: &str, path: &str, body: &J) -> (u16, J) {
    let text = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    crate::oracle::http(s, method, path, text.as_bytes())
}

/// Every document with its version, number, routing and source.
fn all(s: &Server, index: &str) -> Vec<String> {
    good(s, "POST", &format!("/{index}/_refresh"), J::Null);
    let of = json!({"size": 10000, "version": true, "seq_no_primary_term": true, "query": {"match_all": {}}});
    let r = good(s, "POST", &format!("/{index}/_search"), of);
    let hits = r["hits"]["hits"].as_array().unwrap();
    assert_eq!(r["hits"]["total"]["value"], hits.len(), "{index}");
    assert_eq!(r["_shards"]["failed"], 0, "{r}");
    let mut out: Vec<String> = hits
        .iter()
        .map(|h| {
            format!(
                "{} v{} s{} r{} {}",
                h["_id"], h["_version"], h["_seq_no"], h["_routing"], h["_source"]
            )
        })
        .collect();
    out.sort();
    out
}

/// An index with updated, deleted and routed documents in several segments, and a block for writes.
fn filled(s: &Server, index: &str, shards: u32, docs: usize) {
    let made = json!({
        "settings": {"number_of_shards": shards, "number_of_replicas": 0, "index.refresh_interval": "-1",
            "analysis": {"analyzer": {"own": {"tokenizer": "whitespace", "filter": ["lowercase"]}}}},
        "mappings": {"properties": {"k": {"type": "keyword"}, "n": {"type": "long"}, "t": {"type": "text", "analyzer": "own"},
            "o": {"type": "nested", "properties": {"x": {"type": "long"}}}}},
        "aliases": {format!("{index}-alias"): {}}
    });
    good(s, "PUT", &format!("/{index}"), made);
    for round in 0..3 {
        let mut b = String::new();
        for i in 0..docs {
            if round > 0 && i % (round + 2) != 0 {
                continue;
            }
            let routing = if i % 5 == 0 {
                format!(",\"routing\":\"r{}\"", i % 3)
            } else {
                String::new()
            };
            if round == 2 && i % 8 == 0 {
                b.push_str(&format!("{{\"delete\":{{\"_id\":\"d{i}\"{routing}}}}}\n"));
                continue;
            }
            b.push_str(&format!(
                "{{\"index\":{{\"_id\":\"d{i}\"{routing}}}}}\n{{\"n\":{i},\"k\":\"k{}\",\"t\":\"Round{round} word\",\"o\":[{{\"x\":{i}}},{{\"x\":{round}}}]}}\n",
                i % 4
            ));
        }
        let r = good(s, "POST", &format!("/{index}/_bulk?refresh=true"), J::String(b));
        assert_eq!(r["errors"], false, "{r}");
    }
    good(
        s,
        "PUT",
        &format!("/{index}/_settings"),
        json!({"index.blocks.write": true}),
    );
}

/// Each document is found by its `_id` on the shard it belongs to, and by its words.
fn sound(s: &Server, index: &str, docs: usize) {
    let mut there = 0;
    for i in 0..docs {
        let q = if i % 5 == 0 {
            format!("?routing=r{}", i % 3)
        } else {
            String::new()
        };
        let (st, r) = call(s, "GET", &format!("/{index}/_doc/d{i}{q}"), &J::Null);
        assert_eq!(st, if i % 8 == 0 { 404 } else { 200 }, "d{i}: {r}");
        there += u64::from(st == 200);
        if st == 200 {
            let sep = if q.is_empty() { "?" } else { "&" };
            let found = json!({"query": {"bool": {"filter": [{"term": {"n": i}}, {"match": {"t": "WORD"}},
                {"nested": {"path": "o", "query": {"term": {"o.x": i}}}}]}}});
            let r = good(
                s,
                "POST",
                &format!("/{index}/_count{q}{sep}ignore_unavailable=false"),
                found,
            );
            assert_eq!(r["count"], 1, "d{i}");
        }
    }
    assert_eq!(good(s, "GET", &format!("/{index}/_count"), J::Null)["count"], there);
}

/// The files there are belong to indices there are.
fn no_garbage(s: &Server, st: &dyn Storage) {
    let live: HashSet<String> = s.cat().indices.values().map(|i| i.uuid.clone()).collect();
    for f in st.list("").unwrap() {
        let first = f.split('/').next().unwrap();
        // (the directories of indices are their uuids)
        if f.contains("/seg-") || f.contains("/manifest") {
            assert!(live.contains(first), "{f}");
        }
        assert_ne!(first, "restoring", "{f}");
    }
}

#[test]
fn a_clone_has_what_the_source_has_and_both_go_their_own_way() {
    let dir = Dir::new("clone");
    let s = server(&dir.0);
    filled(&s, "a", 3, 200);
    let before = all(&s, "a");
    let made = json!({"settings": {"index.number_of_replicas": 0, "index.blocks.write": null, "index.refresh_interval": "5s"},
        "aliases": {"both": {"filter": {"term": {"k": "k1"}}}}});
    let r = good(&s, "PUT", "/a/_clone/b", made);
    assert_eq!(
        r,
        json!({"acknowledged": true, "shards_acknowledged": true, "index": "b"})
    );
    assert_eq!(all(&s, "b"), before);
    sound(&s, "b", 200);
    let of = |i: &str, what: &str| good(&s, "GET", &format!("/{i}/{what}"), J::Null)[i].clone();
    assert_eq!(of("a", "_mapping"), of("b", "_mapping"));
    let set = of("b", "_settings")["settings"]["index"].clone();
    assert_eq!(set["blocks"], J::Null);
    assert_eq!(
        (
            &set["refresh_interval"],
            &set["number_of_shards"],
            &set["provided_name"]
        ),
        (&json!("5s"), &json!("3"), &json!("b"))
    );
    assert_eq!(set["analysis"], of("a", "_settings")["settings"]["index"]["analysis"]);
    assert_ne!(set["uuid"], of("a", "_settings")["settings"]["index"]["uuid"]);
    let names = of("b", "_alias")["aliases"].clone();
    assert_eq!(names, json!({"both": {"filter": {"term": {"k": "k1"}}}}));
    // what is written into one is not in the other, and merging or deleting one leaves the other whole
    good(&s, "PUT", "/b/_doc/new", json!({"n": 1}));
    good(&s, "DELETE", "/b/_doc/d1", J::Null);
    good(&s, "POST", "/b/_forcemerge?max_num_segments=1", J::Null);
    assert_eq!(all(&s, "a"), before);
    let changed = all(&s, "b");
    assert_ne!(changed, before);
    good(&s, "POST", "/a/_clone/c", J::Null);
    good(&s, "DELETE", "/a", J::Null);
    assert_eq!(all(&s, "b"), changed);
    assert_eq!(all(&s, "c"), before);
    drop(s);
    let s = server(&dir.0);
    assert_eq!(all(&s, "b"), changed);
    assert_eq!(all(&s, "c"), before);
    sound(&s, "c", 200);
    no_garbage(&s, &*s.storage);
}

#[test]
fn a_split_and_a_shrink_put_every_document_where_it_belongs() {
    let dir = Dir::new("split");
    let s = server(&dir.0);
    filled(&s, "a", 2, 300);
    let before = all(&s, "a");
    let n = |n: u32| json!({"settings": {"index.number_of_shards": n, "index.blocks.write": true}});
    good(&s, "PUT", "/a/_split/a8", n(8));
    good(&s, "PUT", "/a8/_split/a16", n(16));
    good(&s, "PUT", "/a16/_shrink/b4", n(4));
    good(&s, "PUT", "/b4/_shrink/b1", J::Null);
    good(&s, "PUT", "/b1/_split/c6", n(6));
    good(&s, "PUT", "/c6/_shrink/c3", n(3));
    for i in ["a8", "a16", "b4", "b1", "c6", "c3"] {
        assert_eq!(all(&s, i), before, "{i}");
        sound(&s, i, 300);
        // (a document that is written again replaces the one there is)
        good(
            &s,
            "PUT",
            &format!("/{i}/_settings"),
            json!({"index.blocks.write": null}),
        );
        let r = good(&s, "PUT", &format!("/{i}/_doc/d1?refresh=true"), json!({"n": 7}));
        assert_eq!(r["result"], "updated", "{i}");
        good(&s, "DELETE", &format!("/{i}/_doc/d5?routing=r2"), J::Null);
        good(&s, "POST", &format!("/{i}/_forcemerge?max_num_segments=1"), J::Null);
        assert_eq!(all(&s, i).len(), before.len() - 1, "{i}");
    }
    assert_eq!(all(&s, "a"), before);
    drop(s);
    let s = server(&dir.0);
    assert_eq!(all(&s, "a"), before);
    assert_eq!(all(&s, "c3").len(), before.len() - 1);
    no_garbage(&s, &*s.storage);
}

/// A process that ends after any number of bytes written: the source is what it was, and the copy is whole or not there.
#[test]
fn a_copy_that_a_crash_cuts_short_is_not_there() {
    let dir = Dir::new("cut");
    {
        let s = server(&dir.0);
        filled(&s, "a", 2, 60);
    }
    let copy_of = |to: &str| {
        let d = Dir::new(to);
        fn go(from: &std::path::Path, to: &std::path::Path) {
            std::fs::create_dir_all(to).unwrap();
            for e in std::fs::read_dir(from).unwrap().map(|e| e.unwrap()) {
                match e.file_type().unwrap().is_dir() {
                    true => go(&e.path(), &to.join(e.file_name())),
                    false => drop(std::fs::copy(e.path(), to.join(e.file_name())).unwrap()),
                }
            }
        }
        go(&dir.0, &d.0);
        d
    };
    let requests = [
        ("/a/_clone/b", J::Null),
        ("/a/_split/b", json!({"settings": {"number_of_shards": 4}})),
        ("/a/_shrink/b", J::Null),
    ];
    let start = |d: &Dir| {
        let disk = Arc::new(FaultyStorage::new(
            Arc::new(LocalFs::with_options(&d.0, false, false).unwrap()),
            i64::MAX,
        ));
        (server_on(disk.clone(), 256 << 20), disk)
    };
    for (path, body) in requests {
        let (before, needs) = {
            let d = copy_of("cut0");
            let (s, disk) = start(&d);
            let before = all(&s, "a");
            let left = disk.remaining();
            good(&s, "PUT", path, body.clone());
            assert_eq!(all(&s, "b"), before);
            (before, left - disk.remaining())
        };
        let (mut whole, mut none) = (0, 0);
        for step in 0..=24 {
            let d = copy_of("cut1");
            {
                let (s, disk) = start(&d);
                good(&s, "POST", "/a/_refresh", J::Null);
                disk.set_disk_full_mode(false, needs * step / 23);
                let (st, _) = call(&s, "PUT", path, &body);
                assert_eq!(st == 200, s.cat().indices.contains_key("b"), "{path} {step}");
            }
            let s = server(&d.0);
            assert_eq!(all(&s, "a"), before, "{path} {step}");
            match s.cat().indices.contains_key("b") {
                true => {
                    assert_eq!(all(&s, "b"), before, "{path} {step}");
                    whole += 1;
                }
                false => none += 1,
            }
            no_garbage(&s, &*s.storage);
            // (and nothing is in the way of the next one)
            if !s.cat().indices.contains_key("b") {
                good(&s, "PUT", path, body.clone());
                assert_eq!(all(&s, "b"), before);
            }
        }
        assert!(whole > 0 && none > 10, "{path}: {whole} {none}");
    }
}

/// A file of the source that is not what it was when it was written does not get into a copy.
#[test]
fn a_damaged_source_is_not_copied() {
    let dir = Dir::new("damaged");
    {
        let s = server(&dir.0);
        filled(&s, "a", 1, 50);
    }
    let disk = Arc::new(FaultyStorage::new(
        Arc::new(LocalFs::with_options(&dir.0, false, false).unwrap()),
        i64::MAX,
    ));
    let s = server_on(disk.clone(), 256 << 20);
    let before = all(&s, "a");
    disk.corrupt_every(1);
    let (st, r) = call(&s, "PUT", "/a/_clone/b", &J::Null);
    disk.corrupt_every(0);
    assert!(st >= 500, "{st} {r}");
    assert!(!s.cat().indices.contains_key("b"));
    no_garbage(&s, &*s.storage);
    assert_eq!(all(&s, "a"), before);
}

/// Answers of Elasticsearch 9.5.7.
#[test]
fn requests_that_cannot_be_done_are_refused_as_in_elasticsearch() {
    let s = crate::oracle::server();
    let made = |n: u32| json!({"settings": {"number_of_shards": n, "number_of_replicas": 0}});
    good(&s, "PUT", "/two", made(2));
    good(&s, "PUT", "/four", made(4));
    good(&s, "PUT", "/one", made(1));
    good(&s, "PUT", "/two/_alias/al", J::Null);
    let shards = |n: i64| json!({"settings": {"index.number_of_shards": n}});
    let blocked = [
        (
            "/two/_clone/t",
            J::Null,
            500,
            "index two must be read-only to resize index. use \"index.blocks.write=true\"",
        ),
        (
            "/two/_split/t",
            J::Null,
            400,
            "Validation Failed: 1: index.number_of_shards is required for split operations;",
        ),
    ];
    let cases = [
        ("/two/_clone/BAD", J::Null, 400, "Invalid index name [BAD], must be lowercase"),
        ("/two/_clone/_bad", J::Null, 400, "Invalid index name [_bad], must not start with '_', '-', or '+'"),
        ("/two/_clone/al", J::Null, 400, "Invalid index name [al], already exists as alias"),
        ("/al/_clone/t", J::Null, 404, "no such index [al]"),
        ("/tw*/_clone/t", J::Null, 404, "no such index [tw*]"),
        ("/none/_clone/t", J::Null, 404, "no such index [none]"),
        ("/two/_clone/t", shards(3), 400, "the number of target shards (3) must be the same as the number of  source shards ( 2)"),
        ("/two/_clone/t", json!({"mappings": {}}), 400, "[1:2] [resize_request] unknown field [mappings]"),
        ("/two/_clone/t", json!({"settings": []}), 400, "[1:13] [resize_request] settings doesn't support values of type: START_ARRAY"),
        ("/two/_clone/t", json!({"settings": {"nope": 3}}), 400, "unknown setting [index.nope] did you mean any of [index.mode, index.codec]?"),
        ("/two/_clone/t", json!({"settings": {"index.sort.field": "a"}}), 400, "Validation Failed: 1: can't override index sort when resizing an index;"),
        ("/two/_clone/t", json!({"settings": {"routing_partition_size": 1}}), 400, "cannot provide a routing partition size value when resizing an index"),
        ("/two/_clone/t", json!({"settings": {"number_of_routing_shards": 8}}), 400, "cannot provide index.number_of_routing_shards on resize"),
        ("/two/_clone/t", json!({"settings": {"index.soft_deletes.enabled": false}}), 400, "Can't disable [index.soft_deletes.enabled] setting on resize"),
        ("/two/_clone/t", json!({"settings": {"index.mode": "standard"}}), 400, "can't change setting [index.mode] during resize"),
        ("/two/_clone/t", json!({"settings": {"index.mapping.source.mode": "stored"}}), 400, "can't change setting [index.mapping.source.mode] during resize"),
        ("/two/_clone/t", json!({"aliases": {"two": {}}}), 400, "Invalid alias name [two]: an index, data stream, ESQL view, or ESQL dataset exists with the same name as the alias"),
        ("/two/_clone/t", json!({"aliases": {"t": {}}}), 400, "alias name [t] self-conflicts with index name"),
        ("/two/_clone/t", json!({"aliases": {"q": {"filter": {"nope": {}}}}}), 400, "failed to parse filter for alias [q]"),
        ("/two/_clone/t", json!({"max_primary_shard_size": "0b"}), 400, "Validation Failed: 1: max_primary_shard_size must be greater than 0;"),
        ("/two/_clone/t", json!({"settings": {"number_of_replicas": -1}}), 400, "Failed to parse value [-1] for setting [index.number_of_replicas] must be >= 0"),
        ("/two/_clone/t?wait_for_active_shards=3", J::Null, 400, "invalid wait_for_active_shards[3]: cannot be greater than number of shard copies [2]"),
        ("/two/_clone/t?foo=1", J::Null, 400, "request [/two/_clone/t] contains unrecognized parameter: [foo]"),
        ("/four/_split/t", shards(1), 400, "the number of source shards [4] must be less that the number of target shards [1]"),
        ("/four/_split/t", shards(6), 400, "the number of source shards [4] must be a factor of [6]"),
        ("/four/_split/t", shards(12), 500, "the number of routing shards [1024] must be a multiple of the target shards [12]"),
        ("/four/_shrink/t", shards(3), 400, "the number of source shards [4] must be a multiple of [3]"),
        ("/four/_shrink/t", shards(8), 400, "the number of target shards [8] must be less that the number of source shards [4]"),
        ("/one/_shrink/t", J::Null, 400, "can't shrink an index with only one shard"),
        ("/four/_shrink/t", json!({"settings": {"index.number_of_shards": 1}, "max_primary_shard_size": "5gb"}), 400, "Cannot set both index.number_of_shards and max_primary_shard_size for the target index"),
    ];
    let run = |(path, body, status, why): &(&str, J, u16, &str)| {
        let (st, r) = call(&s, "PUT", path, body);
        assert_eq!(
            (st, r["error"]["reason"].as_str()),
            (*status, Some(*why)),
            "{path} {body}: {r}"
        );
    };
    blocked.iter().for_each(run);
    let (st, r) = call(&s, "PUT", "/two/_clone/four", &J::Null);
    assert_eq!(
        (st, &r["error"]["type"]),
        (400, &json!("resource_already_exists_exception")),
        "{r}"
    );
    for i in ["one", "two", "four"] {
        good(
            &s,
            "PUT",
            &format!("/{i}/_settings"),
            json!({"index.blocks.write": true}),
        );
    }
    cases.iter().for_each(run);
    assert_eq!(s.cat().indices.len(), 3);
    good(&s, "PUT", "/four/_settings", json!({"index.blocks.write": null}));
    for i in 0..20 {
        good(&s, "PUT", &format!("/four/_doc/{i}?refresh=true"), json!({"n": i}));
    }
    good(&s, "PUT", "/four/_settings", json!({"index.blocks.write": true}));
    // (no smaller than that: as many as there are)
    good(
        &s,
        "PUT",
        "/four/_shrink/small",
        json!({"max_primary_shard_size": "1b"}),
    );
    good(
        &s,
        "PUT",
        "/four/_shrink/large",
        json!({"max_primary_shard_size": "50gb"}),
    );
    good(&s, "POST", "/two/_close", J::Null);
    good(&s, "PUT", "/two/_clone/open", J::Null);
    let n = |i: &str| s.cat().indices[i].shard_count();
    assert_eq!((n("small"), n("large"), n("open")), (4, 1, 2));
    assert!(!s.cat().indices["open"].is_closed());
}
