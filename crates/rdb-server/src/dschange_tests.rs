//! Changes of data streams (the answers were compared with Elasticsearch 9.5.7).
use super::*;
use crate::regress::{call, good};

type Files = Arc<dyn rdb_format::storage::Storage>;

fn files() -> Files {
    Arc::new(rdb_format::storage::MemStorage::default())
}

fn started(files: &Files) -> Server {
    let s = crate::oracle::server_on(files.clone());
    s.load_catalog().unwrap();
    s
}

const TIMED: &str = r#"{"settings":{"number_of_replicas":0},"mappings":{"properties":{"@timestamp":{"type":"date"}}}}"#;

/// The streams `d-a` and `d-b`, and the index `i1`, which has one document.
fn seeded(files: &Files) -> Server {
    let s = started(files);
    let t = r#"{"index_patterns":["d-*"],"data_stream":{},"template":{"settings":{"number_of_replicas":0,"refresh_interval":"3s"},
                "mappings":{"properties":{"m":{"type":"keyword"}}}}}"#;
    good(&s, "PUT /_index_template/t", t);
    good(&s, "PUT /_data_stream/d-a", "");
    good(&s, "PUT /_data_stream/d-b", "");
    good(&s, "PUT /i1", TIMED);
    good(&s, "PUT /i1/_doc/1?refresh=true", r#"{"@timestamp":"2020-01-01"}"#);
    s
}

fn stream(s: &Server, name: &str) -> J {
    good(s, &format!("GET /_data_stream/{name}"), "")["data_streams"][0].clone()
}

fn indices(s: &Server, name: &str) -> Vec<String> {
    datastream::get(s, name).map_or(vec![], |d| indices_of(&d))
}

fn action(kind: &str, stream: &str, index: &str) -> J {
    json!({ kind: {"data_stream": stream, "index": index} })
}

fn modify_with(s: &Server, actions: &[J]) -> (u16, J) {
    call(
        s,
        "POST /_data_stream/_modify",
        &json!({ "actions": actions }).to_string(),
    )
}

#[track_caller]
fn refused(r: (u16, J), status: u16, what: &str) {
    let reason = r.1["error"]["reason"].as_str().unwrap_or_default();
    assert!(r.0 == status && reason.contains(what), "{} {}", r.0, r.1);
}

/// The actions of one request are all done or none; what they did is there after a restart.
#[test]
fn the_indices_of_a_stream_are_changed_together() {
    let files = files();
    let s = seeded(&files);
    let count = |s: &Server| good(s, "GET /d-a/_count", "")["count"].clone();
    let (add, nope) = (action(ADD, "d-a", "i1"), action(ADD, "d-b", "nope"));
    refused(modify_with(&s, &[add.clone(), nope]), 400, "index [nope] not found");
    assert_eq!((indices(&s, "d-a").len(), count(&s)), (1, json!(0)));
    assert!(good(&s, "GET /i*/_settings", "")["i1"].is_object());
    good(
        &s,
        "POST /_aliases",
        r#"{"actions":[{"add":{"index":"d-a","alias":"al","filter":{"term":{"m":"x"}}}}]}"#,
    );
    assert_eq!(modify_with(&s, std::slice::from_ref(&add)).0, 200);
    // (again: it is there, and nothing changes)
    assert_eq!(modify_with(&s, &[add]).0, 200);
    drop(s);
    let s = started(&files);
    let list = indices(&s, "d-a");
    assert_eq!((list.len(), list[0].as_str(), count(&s)), (2, "i1", json!(1)));
    assert_eq!(stream(&s, "d-a")["generation"], 2);
    assert_eq!(good(&s, "GET /i*/_settings", ""), json!({}));
    // (an alias of the stream is one of all its indices, with its filter)
    assert_eq!(good(&s, "GET /al/_count", "")["count"], 0);
    assert!(good(&s, "GET /i1/_alias", "")["i1"]["aliases"]["al"]["filter"].is_object());
    // (writes go to the last index, by the alias, too)
    let r = good(&s, "POST /al/_doc?op_type=create", r#"{"@timestamp":"2021-01-01"}"#);
    assert_eq!(r["_index"], json!(list[1]));
    refused(call(&s, "DELETE /_data_stream/al", ""), 400, "matches an alias");
    refused(
        modify_with(&s, &[action(ADD, "d-b", "i1")]),
        400,
        "already a backing index on data stream [d-a]",
    );
    refused(
        modify_with(&s, &[action(REMOVE, "d-a", &list[1])]),
        400,
        "because it is the write index",
    );
    // from one to the other at once
    let moves = [action(REMOVE, "d-a", "i1"), action(ADD, "d-b", "i1")];
    assert_eq!(modify_with(&s, &moves).0, 200);
    assert_eq!((indices(&s, "d-a").len(), indices(&s, "d-b").len()), (1, 2));
    assert_eq!(
        good(&s, "GET /i1/_alias?expand_wildcards=all", "")["i1"]["aliases"],
        json!({})
    );
    assert_eq!(modify_with(&s, &[action(REMOVE, "d-b", "i1")]).0, 200);
    assert!(good(&s, "GET /i*/_settings", "")["i1"].is_object());
    assert_eq!(stream(&s, "d-b")["generation"], 3);
    good(&s, "DELETE /i1", "");
}

/// A rollover that waits for the next write is not forgotten when the stream gets another index.
#[test]
fn a_rollover_waits_through_a_change() {
    let s = seeded(&files());
    good(&s, "POST /d-a/_rollover?lazy=true", "");
    assert_eq!(modify_with(&s, &[action(ADD, "d-a", "i1")]).0, 200);
    assert_eq!(stream(&s, "d-a")["rollover_on_write"], true);
    good(&s, "POST /d-a/_doc", r#"{"@timestamp":"2021-01-01"}"#);
    assert!(indices(&s, "d-a")[2].ends_with("-000003"));
}

/// An alias becomes a stream with its indices, and the stream goes on as any other.
#[test]
fn an_alias_becomes_a_stream() {
    let files = files();
    let s = seeded(&files);
    good(&s, "PUT /i2", TIMED);
    let aliases = r#"{"actions":[{"add":{"index":"i1","alias":"d-m","is_write_index":true}},{"add":{"index":"i2","alias":"d-m"}}]}"#;
    good(&s, "POST /_aliases", aliases);
    good(&s, "POST /_data_stream/_migrate/d-m", "");
    drop(s);
    let s = started(&files);
    assert_eq!(indices(&s, "d-m"), ["i2", "i1"]);
    assert!(!good(&s, "GET /_alias", "").to_string().contains("d-m"));
    assert_eq!(good(&s, "GET /d-m/_count", "")["count"], 1);
    good(&s, "POST /d-m/_rollover", "");
    assert!(indices(&s, "d-m")[2].ends_with("-000002"));
    refused(
        call(&s, "POST /_data_stream/_migrate/d-m", ""),
        400,
        "alias [d-m] does not exist",
    );
    // (the alias of a stream)
    good(
        &s,
        "POST /_aliases",
        r#"{"actions":[{"add":{"index":"d-a","alias":"d-x"}}]}"#,
    );
    refused(
        call(&s, "POST /_data_stream/_migrate/d-x", ""),
        400,
        "of the data stream [d-a]",
    );
    good(&s, "DELETE /_data_stream/d-m", "");
    assert_eq!(call(&s, "GET /i1", "").0, 404);
}

/// The next index has what the stream says over its template, also when its lifecycle makes it, and after a restart.
#[test]
fn a_stream_lays_its_settings_and_mappings_over_its_template() {
    let files = files();
    let s = seeded(&files);
    let index = |s: &Server, at: usize| {
        let name = indices(s, "d-a")[at].clone();
        good(s, &format!("GET /{name}"), "")[&name].clone()
    };
    let of = |i: &J, k: &str| i["settings"]["index"][k].clone();
    let put = r#"{"index":{"refresh_interval":"7s","number_of_shards":2,"number_of_replicas":1}}"#;
    good(&s, "PUT /_data_stream/d-a/_settings?dry_run=true", put);
    assert_eq!(stream(&s, "d-a")["settings"], json!({}));
    good(&s, "POST /d-a/_rollover", "");
    good(&s, "PUT /_data_stream/d-a/_settings", put);
    let (old, now) = (index(&s, 0), index(&s, 1));
    assert_eq!(
        (of(&old, "refresh_interval"), of(&old, "number_of_replicas")),
        ("7s".into(), "0".into())
    );
    assert_eq!(
        (of(&now, "refresh_interval"), of(&now, "number_of_replicas")),
        ("7s".into(), "1".into())
    );
    assert_eq!(of(&now, "number_of_shards"), "1");
    good(
        &s,
        "PUT /_data_stream/d-a/_mappings",
        r#"{"properties":{"m":{"type":"text"},"n":{"type":"long"}}}"#,
    );
    drop(s);
    let s = started(&files);
    good(&s, "POST /d-a/_rollover", "");
    let new = index(&s, 2);
    assert_eq!(of(&new, "number_of_shards"), "2");
    assert_eq!(new["mappings"]["properties"]["m"]["type"], "text");
    assert_eq!(new["mappings"]["properties"]["n"]["type"], "long");
    let other = good(&s, "POST /_index_template/_simulate_index/d-a", "");
    assert_eq!(other["template"]["settings"]["index"]["refresh_interval"], "7s");
    // (what the template says again, for the indices there are, too)
    good(
        &s,
        "PUT /_data_stream/d-a/_settings",
        r#"{"index.refresh_interval":null}"#,
    );
    assert_eq!(of(&index(&s, 0), "refresh_interval"), "3s");
    good(&s, "PUT /_data_stream/d-a/_mappings", "{}");
    good(&s, "POST /d-a/_rollover", "");
    assert_eq!(index(&s, 3)["mappings"]["properties"]["m"]["type"], "keyword");
}

/// What is not kept is refused, and nothing of it is there.
#[test]
fn a_failure_store_is_refused() {
    let s = seeded(&files());
    for body in [
        r#"{"failure_store":{"enabled":true}}"#,
        r#"{"failure_store":{"enabled":false,"lifecycle":{"data_retention":"1d"}}}"#,
    ] {
        refused(call(&s, "PUT /_data_stream/d-a/_options", body), 400, "failure store");
    }
    let r = json!({"actions": [{"add_backing_index": {"data_stream": "d-a", "index": "i1", "failure_store": true}}]});
    refused(
        call(&s, "POST /_data_stream/_modify", &r.to_string()),
        400,
        "failure store",
    );
    let options = |s: &Server| good(s, "GET /_data_stream/d-a/_options", "")["data_streams"][0]["options"].clone();
    assert_eq!(options(&s), J::Null);
    good(
        &s,
        "PUT /_data_stream/d-*/_options",
        r#"{"failure_store":{"enabled":"false"}}"#,
    );
    assert_eq!(options(&s), json!({"failure_store": {"enabled": false}}));
    good(&s, "DELETE /_data_stream/d-a/_options", "");
    assert_eq!(options(&s), J::Null);
}

/// A snapshot has the streams with what they lay over their templates.
#[test]
fn a_restored_stream_has_its_own_settings() {
    let s = seeded(&files());
    good(&s, "PUT /_data_stream/d-a/_settings", r#"{"index.number_of_shards":3}"#);
    good(
        &s,
        "PUT /_data_stream/d-a/_mappings",
        r#"{"properties":{"n":{"type":"long"}}}"#,
    );
    assert_eq!(modify_with(&s, &[action(ADD, "d-a", "i1")]).0, 200);
    let dir = crate::snaptests::Dir::new("streams");
    let reg = crate::snaptests::Reg::new(crate::snaptests::fs(&dir.0));
    good(&s, "PUT /_snapshot/r", &reg.def().to_string());
    good(
        &s,
        "PUT /_snapshot/r/s?wait_for_completion=true",
        r#"{"indices":"d-a"}"#,
    );
    good(&s, "DELETE /_data_stream/d-a", "");
    good(
        &s,
        "POST /_snapshot/r/s/_restore?wait_for_completion=true",
        r#"{"indices":"d-a"}"#,
    );
    assert_eq!(indices(&s, "d-a")[0], "i1");
    assert_eq!(stream(&s, "d-a")["settings"]["index"]["number_of_shards"], "3");
    good(&s, "POST /d-a/_rollover", "");
    let last = indices(&s, "d-a").pop().unwrap();
    let i = good(&s, &format!("GET /{last}"), "")[&last].clone();
    assert_eq!(i["settings"]["index"]["number_of_shards"], "3");
    assert_eq!(i["mappings"]["properties"]["n"]["type"], "long");
}

/// What the lifecycle could not do is told of by its statistics and by the explanation of the index, until it is done.
#[test]
fn the_lifecycle_tells_of_its_errors() {
    let s = seeded(&files());
    good(&s, "POST /d-a/_rollover", "");
    good(&s, "PUT /_data_stream/d-a/_lifecycle", r#"{"data_retention":"1ms"}"#);
    let old = indices(&s, "d-a")[0].clone();
    let block = |on: J| {
        let b = json!({ "index.blocks.read_only": on }).to_string();
        good(&s, &format!("PUT /{old}/_settings"), &b);
    };
    block(json!(true));
    std::thread::sleep(std::time::Duration::from_millis(5));
    let stats = || good(&s, "GET /_lifecycle/stats", "");
    let of = |total: u64, wrong: u64| json!([{"name": "d-a", "backing_indices_in_total": total, "backing_indices_in_error": wrong}]);
    assert_eq!(stats(), json!({"data_stream_count": 1, "data_streams": of(2, 0)}));
    crate::dslife::run(&s);
    crate::dslife::run(&s);
    let now = stats();
    assert_eq!(now["data_streams"], of(2, 1));
    assert!(now["last_run_duration_in_millis"].is_u64() && now["time_between_starts_in_millis"].is_u64());
    let e = good(&s, "GET /d-a/_lifecycle/explain", "")["indices"][&old]["error"].clone();
    assert_eq!(e["retry_count"], 1, "{e}");
    assert!(
        e["message"].as_str().unwrap().contains("cluster_block_exception"),
        "{e}"
    );
    assert!(e["first_occurrence_millis"].as_u64() <= e["last_recorded_millis"].as_u64());
    block(J::Null);
    crate::dslife::run(&s);
    assert_eq!(stats()["data_streams"], of(1, 0));
}

/// What a master looks at before it changes a stream with its indices.
#[test]
fn a_change_from_another_state_is_not_made() {
    let s = seeded(&files());
    good(&s, "PUT /i2", r#"{"aliases":{"d-m":{}}}"#);
    let cat = s.catalog();
    let uuid = |i: &str| cat.indices.get(i).map(|i| i.uuid.clone());
    let same = |seen: J| as_seen(uuid, &cat.aliases, &cat.meta, &seen);
    let (i1, i2) = (uuid("i1").unwrap(), uuid("i2").unwrap());
    assert!(same(json!({"indices": [["i1", i1, []], ["i2", i2, ["d-m"]]]})));
    assert!(!same(json!({"indices": [["i1", i2, []]]})));
    assert!(!same(json!({"indices": [["gone", J::Null, []]]})));
    assert!(!same(json!({"indices": [["i2", i2, []]]})));
    let back = &indices(&s, "d-a")[0];
    assert!(!same(json!({"indices": [[back, uuid(back), []]]})));
    assert!(same(json!({"indices": [], "alias": ["d-m", cat.aliases["d-m"]]})));
    assert!(!same(json!({"indices": [], "alias": ["d-m", {}]})));
}

/// The requests of `testdata/es_recorded_streams.jsonl` (request, body, status, answer; `null`: known to differ, only
/// sent) get the recorded answers of Elasticsearch 9.5.7, one after the other.
#[test]
fn es_recorded_streams() {
    crate::ilmrun::RUNNER.store(true, std::sync::atomic::Ordering::Relaxed);
    let s = crate::oracle::server();
    let days = datastream::today();
    let mut wrong = Vec::new();
    for line in include_str!("testdata/es_recorded_streams.jsonl").lines() {
        let (request, body, status, want): (String, String, u16, J) = crate::jsonin::from_str(line).unwrap();
        let dated = |t: &str| t.replace("{DATE}", &days);
        let (got, mut v) = call(&s, &dated(&request), &dated(&body));
        made_same(&mut v, "", &days);
        if !want.is_null() && (got, &v) != (status, &want) {
            wrong.push(format!("{request} {body}\n  want {status} {want}\n  got  {got} {v}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Takes out of an answer what is another thing each time, as the recorder of the file did.
fn made_same(v: &mut J, key: &str, day: &str) {
    let other = |k: &str| {
        k.ends_with("_uuid")
            || k.ends_with("_millis")
            || k.starts_with("time_since")
            || [
                "uuid",
                "creation_date",
                "generation_time",
                "created",
                "store_size_bytes",
                "total_store_size_bytes",
            ]
            .contains(&k)
    };
    match v {
        J::Object(o) => {
            o.shift_remove("root_cause");
            o.shift_remove("took");
            let all = std::mem::take(o);
            for (k, mut x) in all {
                made_same(&mut x, &k, day);
                o.insert(k.replace(&format!("{day}-"), "DATE-"), x);
            }
        }
        J::Array(l) => l.iter_mut().for_each(|x| made_same(x, "", day)),
        _ if other(key) => *v = "*".into(),
        J::String(t) => *t = t.replace(&format!("{day}-"), "DATE-"),
        _ => {}
    }
}
