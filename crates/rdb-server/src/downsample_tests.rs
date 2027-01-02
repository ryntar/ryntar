//! Downsampling, `aggregate_metric_double` and `_doc_count` against recorded answers of Elasticsearch 9.5.7, and that
//! the source keeps what it has, whatever happens.
use crate::api::Server;
use crate::oracle::http;
use crate::snaptests::{good, server, server_on, Dir};
use rdb_common::sync::Arc;
use rdb_format::storage::{FaultyStorage, LocalFs, Storage};
use serde_json::{json, Value as J};
use std::collections::HashSet;

fn call(s: &Server, method: &str, path: &str, body: &J) -> (u16, J) {
    let text = match body {
        J::Null => String::new(),
        J::String(t) => t.clone(),
        b => b.to_string(),
    };
    http(s, method, path, text.as_bytes())
}

/// Equal but for the last digits of numbers.
fn same(a: &J, b: &J) -> bool {
    match (a, b) {
        (J::Number(x), J::Number(y)) => {
            let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap());
            x == y || (x - y).abs() <= 1e-12 * x.abs().max(y.abs())
        }
        (J::Array(x), J::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y)),
        (J::Object(x), J::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => a == b,
    }
}

fn no_uuid(text: &str) -> String {
    match (text.split_once('/'), text.split_once("] already exists")) {
        (Some((a, _)), Some((_, b))) if a.starts_with("index [") => format!("{a}/*] already exists{b}"),
        _ => text.to_string(),
    }
}

/// What the recording keeps of an answer.
fn kept(how: &str, status: u16, r: &J) -> J {
    if status >= 400 {
        let e = &r["error"];
        let c = e["root_cause"].get(0).unwrap_or(e);
        let mut out = json!({"type": c["type"], "reason": no_uuid(c["reason"].as_str().unwrap_or(""))});
        if let Some(k) = e.get("caused_by") {
            if e["type"] != "search_phase_execution_exception" {
                out["cause"] = k["reason"].clone();
            }
        }
        return json!({ "error": out });
    }
    let hits = || r["hits"]["hits"].as_array().cloned().unwrap_or_default();
    match how {
        "aggs" => r["aggregations"].clone(),
        "src" => hits().iter().map(|h| h["_source"].clone()).collect(),
        "fields" => hits().iter().map(|h| json!([h.get("fields"), h.get("sort")])).collect(),
        "count" => r["hits"]["total"]["value"].clone(),
        "map" => r.as_object().unwrap().values().next().unwrap()["mappings"]["properties"].clone(),
        "caps" => r["fields"].clone(),
        _ => r.clone(),
    }
}

/// `testdata/es_recorded_downsample.jsonl`: method, path, body, what is kept of the answer, status, and that.
#[test]
fn answers_are_those_of_elasticsearch() {
    let s = crate::oracle::server();
    let (mut n, mut wrong) = (0, Vec::new());
    for line in include_str!("testdata/es_recorded_downsample.jsonl").lines() {
        let c: J = crate::jsonin::from_str(line).unwrap();
        let (method, path, how) = (c[0].as_str().unwrap(), c[1].as_str().unwrap(), c[3].as_str().unwrap());
        let (status, r) = call(&s, method, path, &c[2]);
        if how == "ok" {
            assert!(status < 300 && r["errors"] != true, "{method} {path}: {r}");
            continue;
        }
        n += 1;
        // (where in a document: Elasticsearch names the end of a value it has read whole, this its beginning)
        let place = |mut a: J| {
            let e = &mut a["error"];
            if e["type"] == "document_parsing_exception" {
                e["reason"] = e["reason"].as_str().unwrap().split_once("] ").unwrap().1.into();
            }
            a
        };
        let (es, got) = match status >= 400 {
            true => (place(c[5].clone()), place(kept(how, status, &r))),
            false => (c[5].clone(), kept(how, status, &r)),
        };
        if c[4] != status || !same(&es, &got) {
            let body: String = c[2].to_string().chars().take(300).collect();
            wrong.push(format!(
                "{method} {path} {body}\n  es  {} {}\n  own {status} {got}",
                c[4], c[5]
            ));
        }
    }
    assert!(wrong.is_empty(), "{} of {n}:\n{}", wrong.len(), wrong.join("\n"));
}

const DAY: &str = "2026-01-01T";

/// A time series index of `hosts` hosts with a point every 5 minutes, and a block for writes.
fn filled(s: &Server, index: &str, shards: u32, hosts: usize, points: usize) {
    let made = json!({
        "settings": {"index": {"mode": "time_series", "routing_path": ["host"], "number_of_shards": shards,
            "number_of_replicas": 0, "time_series": {"start_time": "2026-01-01T00:00:00Z", "end_time": "2026-01-02T00:00:00Z"}}},
        "mappings": {"properties": {"@timestamp": {"type": "date"},
            "host": {"type": "keyword", "time_series_dimension": true},
            "cpu": {"type": "double", "time_series_metric": "gauge"},
            "reqs": {"type": "long", "time_series_metric": "counter"}, "label": {"type": "keyword"}}},
        "aliases": {format!("{index}-alias"): {}}
    });
    good(s, "PUT", &format!("/{index}"), made);
    for h in 0..hosts {
        let mut b = String::new();
        for i in 0..points {
            b.push_str(&format!(
                "{{\"create\":{{}}}}\n{{\"@timestamp\":\"{DAY}{:02}:{:02}:00Z\",\"host\":\"h{h}\",\"cpu\":{i}.5,\"reqs\":{},\"label\":\"l{i}\"}}\n",
                i / 12,
                i % 12 * 5,
                i * 3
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

/// Every document of an index.
fn all(s: &Server, index: &str) -> Vec<String> {
    good(s, "POST", &format!("/{index}/_refresh"), J::Null);
    let of = json!({"size": 10000, "version": true, "seq_no_primary_term": true});
    let r = good(s, "POST", &format!("/{index}/_search"), of);
    assert_eq!(r["_shards"]["failed"], 0, "{r}");
    let hits = r["hits"]["hits"].as_array().unwrap();
    assert_eq!(r["hits"]["total"]["value"], hits.len());
    let mut out: Vec<String> = hits
        .iter()
        .map(|h| format!("{} v{} s{} {}", h["_id"], h["_version"], h["_seq_no"], h["_source"]))
        .collect();
    out.sort();
    out
}

/// Every point of the source is counted once, and its sums are kept.
fn sound(s: &Server, index: &str, hosts: usize, points: usize) {
    good(s, "POST", &format!("/{index}/_refresh"), J::Null);
    let of = json!({"size": 0, "aggs": {"h": {"terms": {"field": "host", "size": 1000}, "aggs": {
        "n": {"value_count": {"field": "cpu"}}, "sum": {"sum": {"field": "cpu"}}, "max": {"max": {"field": "cpu"}}}}}});
    let r = good(s, "POST", &format!("/{index}/_search"), of);
    let b = r["aggregations"]["h"]["buckets"].as_array().unwrap();
    assert_eq!(b.len(), hosts, "{index}");
    for b in b {
        assert_eq!(b["doc_count"], points, "{index} {b}");
        assert_eq!(b["n"]["value"], points, "{index} {b}");
        assert_eq!(b["max"]["value"], points as f64 - 0.5, "{index} {b}");
        assert_eq!(b["sum"]["value"], (points * points) as f64 / 2.0, "{index} {b}");
    }
}

fn no_garbage(s: &Server, st: &dyn Storage) {
    let live: HashSet<String> = s.cat().indices.values().map(|i| i.uuid.clone()).collect();
    for f in st.list("").unwrap() {
        let first = f.split('/').next().unwrap();
        // (what a run that is over has left under `resizing` goes when a server starts: see below)
        if first != "resizing" && (f.contains("/seg-") || f.contains("/manifest")) {
            assert!(live.contains(first), "{f}");
        }
        assert!(first != "restoring", "{f}");
    }
}

#[test]
fn a_downsampling_that_a_crash_cuts_short_is_not_there() {
    let (hosts, points) = (6, 40);
    let go = json!({"fixed_interval": "1h"});
    let start = |d: &Dir| {
        let fs = Arc::new(LocalFs::with_options(&d.0, false, false).unwrap());
        let disk = Arc::new(FaultyStorage::new(fs, i64::MAX));
        (server_on(disk.clone(), 256 << 20), disk)
    };
    let needs = {
        let d = Dir::new("dcut0");
        let (s, disk) = start(&d);
        filled(&s, "a", 2, hosts, points);
        let before = all(&s, "a");
        let left = disk.remaining();
        good(&s, "POST", "/a/_downsample/b", go.clone());
        assert_eq!(all(&s, "a"), before);
        sound(&s, "b", hosts, points);
        left - disk.remaining()
    };
    let (mut whole, mut none) = (0, 0);
    for step in 0..=20 {
        let d = Dir::new("dcut1");
        let before = {
            let s = server(&d.0);
            filled(&s, "a", 2, hosts, points);
            all(&s, "a")
        };
        {
            let (s, disk) = start(&d);
            good(&s, "POST", "/a/_refresh", J::Null);
            disk.set_disk_full_mode(false, needs * step / 19);
            let (st, r) = call(&s, "POST", "/a/_downsample/b", &go);
            assert_eq!(st == 200, s.cat().indices.contains_key("b"), "{step}: {r}");
        }
        let s = server(&d.0);
        // (as a server that starts does)
        crate::snaprestore::sweep_local(&s).unwrap();
        crate::resize::sweep(&s);
        assert_eq!(all(&s, "a"), before, "{step}");
        match s.cat().indices.contains_key("b") {
            true => whole += 1,
            false => none += 1,
        }
        no_garbage(&s, &*s.storage);
        // (also where it is there: it is done)
        good(&s, "POST", "/a/_downsample/b", go.clone());
        sound(&s, "b", hosts, points);
        assert_eq!(all(&s, "a"), before, "{step}");
    }
    assert!(whole > 0 && none > 0, "{whole} {none}");
}

#[test]
fn what_another_run_had_not_finished_is_removed() {
    let d = Dir::new("dsweep");
    let s = server(&d.0);
    let file = "resizing/arun/anindex/0/seg-00000001.seg";
    let mut w = s.storage.create(file).unwrap();
    w.write_all(b"x").unwrap();
    w.finish().unwrap();
    assert!(s.storage.exists(file).unwrap());
    crate::resize::sweep(&s);
    assert!(!s.storage.exists(file).unwrap());
}

#[test]
fn a_damaged_source_is_not_downsampled() {
    let d = Dir::new("ddamage");
    let fs = Arc::new(LocalFs::with_options(&d.0, false, false).unwrap());
    let disk = Arc::new(FaultyStorage::new(fs, i64::MAX));
    {
        let s = server(&d.0);
        filled(&s, "a", 1, 3, 30);
    }
    let s = server_on(disk.clone(), 256 << 20);
    disk.corrupt_every(1);
    let (st, r) = call(&s, "POST", "/a/_downsample/b", &json!({"fixed_interval": "1h"}));
    disk.corrupt_every(0);
    // (what was read before the damage is right)
    if st == 200 {
        sound(&s, "b", 3, 30);
    } else {
        assert!(!s.cat().indices.contains_key("b"), "{r}");
    }
    assert_eq!(all(&s, "a").len(), 90);
}

/// More documents than one page of the reader holds, over several shards and segments.
#[test]
fn every_document_of_a_larger_source_is_counted() {
    let s = crate::oracle::server();
    filled(&s, "a", 3, 60, 280);
    let before = good(&s, "GET", "/a/_count", J::Null)["count"].clone();
    good(&s, "POST", "/a/_downsample/b", json!({"fixed_interval": "1h"}));
    sound(&s, "b", 60, 280);
    good(&s, "POST", "/b/_downsample/c", json!({"fixed_interval": "3h"}));
    sound(&s, "c", 60, 280);
    assert_eq!(good(&s, "GET", "/a/_count", J::Null)["count"], before);
    assert_eq!(before, 60 * 280);
}

/// Waits until the lifecycles have done what `done` looks for.
fn until(s: &Arc<Server>, index: &str, done: impl Fn() -> bool) {
    for _ in 0..200 {
        if done() {
            return;
        }
        // (the catalog is not held while the step changes it)
        let there = s.cat().indices.get(index).cloned();
        if let Some(i) = there {
            crate::ilmrun::advance(s, &i).unwrap();
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    panic!("{}", good(s, "GET", "/_all/_ilm/explain", J::Null));
}

#[test]
fn a_policy_puts_the_downsampled_index_in_the_place_of_the_source() {
    crate::ilmrun::RUNNER.store(true, std::sync::atomic::Ordering::Relaxed);
    let s = Arc::new(crate::oracle::server());
    let policy = json!({"policy": {"phases": {"warm": {"min_age": "0ms", "actions": {
        "downsample": {"fixed_interval": "1h", "force_merge_index": true}, "set_priority": {"priority": 7}}}}}});
    good(&s, "PUT", "/_ilm/policy/p", policy);
    filled(&s, "a", 2, 4, 50);
    good(&s, "PUT", "/a/_settings", json!({"index.lifecycle.name": "p"}));
    let to = "downsample-1h-a";
    until(&s, "a", || !s.cat().indices.contains_key("a"));
    sound(&s, to, 4, 50);
    sound(&s, "a-alias", 4, 50);
    until(&s, to, || {
        let r = good(&s, "GET", &format!("/{to}/_ilm/explain"), J::Null);
        r["indices"][to]["step"] == "complete"
    });
    let r = good(&s, "GET", &format!("/{to}/_settings?flat_settings=true"), J::Null);
    assert_eq!(r[to]["settings"]["index.priority"], "7", "{r}");
    assert_eq!(r[to]["settings"]["index.lifecycle.name"], "p", "{r}");
}

/// A name that is taken by other documents: the source stays.
#[test]
fn a_policy_does_not_delete_the_source_for_an_index_of_the_same_name() {
    crate::ilmrun::RUNNER.store(true, std::sync::atomic::Ordering::Relaxed);
    let s = Arc::new(crate::oracle::server());
    let policy = json!({"policy": {"phases": {"warm": {"min_age": "0ms", "actions": {
        "downsample": {"fixed_interval": "1h"}}}}}});
    good(&s, "PUT", "/_ilm/policy/p", policy);
    good(&s, "PUT", "/downsample-1h-a", json!({}));
    filled(&s, "a", 1, 2, 30);
    let before = all(&s, "a");
    good(&s, "PUT", "/a/_settings", json!({"index.lifecycle.name": "p"}));
    until(&s, "a", || {
        good(&s, "GET", "/a/_ilm/explain", J::Null)["indices"]["a"]["step"] == "ERROR"
    });
    assert_eq!(all(&s, "a"), before);
}

/// A stream whose first index has old documents and is not written to any more.
fn stream(s: &Server, lifecycle: J) -> (String, String) {
    let t = json!({"index_patterns": ["m*"], "data_stream": {}, "template": {
        "settings": {"index": {"mode": "time_series", "routing_path": ["host"], "number_of_replicas": 0}},
        "mappings": {"properties": {"@timestamp": {"type": "date"},
            "host": {"type": "keyword", "time_series_dimension": true},
            "cpu": {"type": "double", "time_series_metric": "gauge"}}}, "lifecycle": lifecycle}});
    good(s, "PUT", "/_index_template/t", t);
    good(s, "PUT", "/_data_stream/m", J::Null);
    filled(s, "old", 1, 3, 40);
    // (an index of old documents, as if the stream had been there then)
    let seen = crate::datastream::get(s, "m").unwrap();
    let mut with = J::clone(&seen);
    with["indices"].as_array_mut().unwrap().insert(0, json!("old"));
    assert!(s
        .meta_replace(crate::datastream::SECTION, "m", Some(&seen), Some(with))
        .unwrap());
    let r = good(s, "GET", "/_data_stream/m", J::Null);
    let list = r["data_streams"][0]["indices"].as_array().unwrap();
    assert_eq!(list.len(), 2, "{r}");
    let write = list[1]["index_name"].as_str().unwrap().to_string();
    ("old".into(), write)
}

#[test]
fn the_lifecycle_of_a_data_stream_downsamples_its_old_indices() {
    let s = Arc::new(crate::oracle::server());
    let l = json!({"downsampling": [{"after": "0ms", "fixed_interval": "10m"}, {"after": "1ms", "fixed_interval": "1h"},
        {"after": "3000d", "fixed_interval": "1d"}]});
    let (old, write) = stream(&s, l.clone());
    let to = "downsample-1h-old";
    for _ in 0..200 {
        crate::dslife::run(&s);
        if !s.cat().indices.contains_key(&old) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let names: Vec<String> = s.cat().indices.keys().cloned().collect();
    assert!(names.iter().any(|n| n == to) && names.contains(&write), "{names:?}");
    assert_eq!(names.len(), 2, "{names:?}");
    let r = good(&s, "GET", "/_data_stream/m", J::Null);
    assert_eq!(r["data_streams"][0]["indices"][0]["index_name"], to, "{r}");
    assert_eq!(
        r["data_streams"][0]["lifecycle"]["downsampling"], l["downsampling"],
        "{r}"
    );
    sound(&s, "m", 3, 40);
    // (and it stays as it is)
    crate::dslife::run(&s);
    assert_eq!(s.cat().indices.len(), 2);
    sound(&s, "m", 3, 40);
}

/// Between the two steps of a swap the source is no part of the stream any more, and still there.
#[test]
fn a_source_that_was_replaced_goes_also_after_a_crash() {
    use crate::datastream::{get, ROLLOVERS, SECTION};
    let s = Arc::new(crate::oracle::server());
    let (old, _) = stream(&s, json!({}));
    let to = "downsample-1h-old";
    good(&s, "PUT", "/old/_settings", json!({"index.blocks.write": true}));
    good(
        &s,
        "POST",
        &format!("/old/_downsample/{to}"),
        json!({"fixed_interval": "1h"}),
    );
    let seen = get(&s, "m").unwrap();
    let mut with = J::clone(&seen);
    with["indices"][0] = json!(to);
    assert!(s.meta_replace(SECTION, "m", Some(&seen), Some(with)).unwrap());
    // (a client may have done that, and wants to keep it)
    crate::dslife::run(&s);
    assert!(s.cat().indices.contains_key(&old));
    let uuid = s.cat().indices[to].uuid.clone();
    s.meta_put(ROLLOVERS, &old, json!({"replaced by": uuid})).unwrap();
    crate::dslife::run(&s);
    assert!(!s.cat().indices.contains_key(&old));
    sound(&s, "m", 3, 40);
}

/// A client takes the source out of the stream while it is downsampled: it is not deleted, also not later.
#[test]
fn a_source_that_left_its_stream_meanwhile_stays() {
    let s = Arc::new(crate::oracle::server());
    let (old, _) = stream(&s, json!({}));
    let to = "downsample-1h-old";
    good(&s, "PUT", "/old/_settings", json!({"index.blocks.write": true}));
    good(
        &s,
        "POST",
        &format!("/old/_downsample/{to}"),
        json!({"fixed_interval": "1h"}),
    );
    let modify = |kind: &str, index: &str| {
        let actions = json!({"actions": [{kind: {"data_stream": "m", "index": index}}]});
        good(&s, "POST", "/_data_stream/_modify", actions);
    };
    modify("remove_backing_index", &old);
    let of = |name: &str| s.cat().indices[name].clone();
    let e = crate::downsample::swap_in_stream(&s, "m", &of(&old), &of(to)).unwrap_err();
    assert!(e.reason.contains("not found in data stream [m]"), "{}", e.reason);
    modify("add_backing_index", to);
    crate::dslife::run(&s);
    assert!(s.cat().indices.contains_key(&old));
}

/// Answers of Elasticsearch 9.5.7.
#[test]
fn rounds_that_make_no_sense_are_refused() {
    let s = crate::oracle::server();
    good(
        &s,
        "PUT",
        "/_index_template/t",
        json!({"index_patterns": ["m*"], "data_stream": {}}),
    );
    good(&s, "PUT", "/_data_stream/m", J::Null);
    let r = |after: &str, i: &str| json!({"after": after, "fixed_interval": i});
    let many: Vec<J> = (1..12).map(|i| r(&format!("{i}d"), &format!("{}h", 1 << i))).collect();
    let cases = [
        ("at least one round configured", json!([])),
        ("supports maximum 10 configured rounds. Found: 11", J::Array(many)),
        (
            "must have a later 'after' value than the proceeding, 1d is not after 2d",
            json!([r("2d", "1h"), r("1d", "2h")]),
        ),
        (
            "must be a multiple of the source index interval [1h]",
            json!([r("1d", "1h"), r("2d", "90m")]),
        ),
        ("at least five minutes but found: 1m", json!([r("1d", "1m")])),
    ];
    for (why, rounds) in cases {
        let (st, a) = call(
            &s,
            "PUT",
            "/_data_stream/m/_lifecycle",
            &json!({ "downsampling": rounds }),
        );
        assert!(st == 400 && a.to_string().contains(why), "{why}: {st} {a}");
    }
    let (st, a) = call(
        &s,
        "PUT",
        "/_data_stream/m/_lifecycle",
        &json!({"downsampling_method": "last_value"}),
    );
    assert!(
        st == 400 && a.to_string().contains("at least one downsampling round"),
        "{a}"
    );
}

/// Answers of Elasticsearch 9.5.7.
#[test]
fn a_policy_makes_an_index_only_coarser() {
    let s = crate::oracle::server();
    let put = |next: J| {
        let hot = json!({"actions": {"rollover": {"max_docs": 1}, "downsample": {"fixed_interval": "1h"}}});
        let body = json!({"policy": {"phases": {"hot": hot, "cold": {"actions": {"downsample": next}}}}});
        call(&s, "PUT", "/_ilm/policy/p", &body)
    };
    for (next, why) in [
        (json!({"fixed_interval": "90m"}), "Downsampling interval [90m] for phase [cold] must be a multiple of the interval [1h] for phase [hot];"),
        (json!({"fixed_interval": "1h"}), "Downsampling interval [1h] for phase [cold] must be greater than the interval [1h] for phase [hot];"),
        (json!({"fixed_interval": "2h", "sampling_method": "last_value"}), "Downsampling method [last_value] for phase [cold] must be compatible with the method [aggregate] for phase [hot];"),
        (json!({"fixed_interval": "2h", "sampling_method": "foo"}), "Sampling method [foo] is not one of the accepted methods [aggregate, last_value]."),
    ] {
        let (st, r) = put(next);
        assert!(st == 400 && r.to_string().contains(why), "{why}: {st} {r}");
    }
    assert_eq!(put(json!({"fixed_interval": "2h"})).0, 200);
    let r = good(&s, "GET", "/_ilm/policy/p", J::Null);
    assert_eq!(
        r["p"]["policy"]["phases"]["cold"]["actions"]["downsample"],
        json!({"fixed_interval": "2h", "wait_timeout": "1d"})
    );
}
