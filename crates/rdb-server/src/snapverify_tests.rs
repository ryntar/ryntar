//! What the check of a repository finds: every kind of damage, and nothing where there is none.
use super::*;
use crate::snaptests::{bad, bulk, call, fs, good, server, Dir, Reg, Watched};

const CHECK: &str = "/_snapshot/r/_verify_integrity";

/// The findings of an answer without what differs from run to run, and its result.
fn found(v: &J) -> (Vec<J>, J) {
    let log = v["log"].as_array().unwrap();
    let all = log.iter().filter(|l| !l["anomaly"].is_null()).cloned();
    assert_eq!(v["results"]["total_anomalies"], json!(all.clone().count()), "{v}");
    (all.collect(), v["results"]["result"].clone())
}

/// (restorable, all) snapshots of each index.
fn restorable(v: &J) -> Vec<(String, u64, u64)> {
    let of = |l: &J| {
        let n = |k: &str| l["snapshot_restorability"][k].as_u64().unwrap();
        (
            l["index"]["name"].as_str().unwrap().to_string(),
            n("restorable_snapshot_count"),
            n("total_snapshot_count"),
        )
    };
    let log = v["log"].as_array().unwrap().iter();
    log.filter(|l| !l["snapshot_restorability"].is_null()).map(of).collect()
}

/// A repository with two snapshots, of two indices and of one of them.
fn filled(tag: &str) -> (Arc<Server>, Store, Reg, (Dir, Dir)) {
    let (d, rd) = (Dir::new(tag), Dir::new(&format!("{tag}-repo")));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    for i in ["a", "b"] {
        good(
            &s,
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"number_of_shards": 2}}),
        );
        bulk(&s, i, 0..30, i);
    }
    good(
        &s,
        "PUT",
        "/_snapshot/r/one?wait_for_completion=true",
        json!({"metadata": {"who": "me"}}),
    );
    good(
        &s,
        "PUT",
        "/_snapshot/r/two?wait_for_completion=true",
        json!({"indices": "a"}),
    );
    (s, st, reg, (d, rd))
}

fn doc(st: &Store, name: &str) -> J {
    crate::jsonin::from_slice(&st.get(name).unwrap().unwrap()).unwrap()
}

#[test]
fn a_whole_repository_passes() {
    let (s, st, _reg, _dirs) = filled("viok");
    let before = st.list_sized("").unwrap();
    let v = good(&s, "POST", CHECK, J::Null);
    assert_eq!(found(&v), (vec![], json!("pass")), "{v}");
    assert_eq!(restorable(&v), [("a".into(), 2, 2), ("b".into(), 1, 1)]);
    let listed = good(&s, "GET", "/_snapshot/r/_all", J::Null);
    let mut told: Vec<J> = v["log"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["snapshot"].clone())
        .collect();
    told.retain(|t| !t.is_null());
    told.sort_by_key(|t| t["start_time_in_millis"].as_u64());
    assert_eq!(J::Array(told), listed["snapshots"]);
    let status = &v["results"]["status"];
    let files: usize = ["one", "two"]
        .iter()
        .map(|n| {
            let d = Doc::new(st.get(&format!("snap-{n}.json")).unwrap().unwrap()).unwrap();
            let all = d.indices().flat_map(|(_, t)| Doc::shards(t).unwrap());
            all.map(|x| x.size().0 as usize).sum::<usize>()
        })
        .sum();
    assert_eq!(
        *status,
        json!({"repository": {"name": "r", "uuid": doc(&st, "repository.json")["uuid"], "generation": 2},
               "snapshots": {"verified": 2, "total": 2}, "indices": {"verified": 2, "total": 2},
               "index_snapshots": {"verified": 3, "total": 3}, "blobs": {"verified": files}})
    );
    assert_eq!(v["results"]["final_repository_generation"], 2);
    // each file is read once
    let v = good(
        &s,
        "POST",
        &format!("{CHECK}?verify_blob_contents=true&human=true&blob_thread_pool_concurrency=1"),
        J::Null,
    );
    assert_eq!(found(&v), (vec![], json!("pass")), "{v}");
    let bytes: u64 = st.list_sized("blobs/").unwrap().iter().map(|b| b.1).sum();
    let blobs = &v["results"]["status"]["blobs"];
    assert_eq!(blobs["verified_size_in_bytes"], bytes);
    assert!(
        blobs["verified_size"].is_string() && blobs["throttled_time"].is_string(),
        "{blobs}"
    );
    assert!(v["log"][0]["timestamp"].is_string());
    // at a rate of its own
    let t = Instant::now();
    let slow = bytes * 2;
    good(
        &s,
        "POST",
        &format!("{CHECK}?verify_blob_contents=true&max_bytes_per_sec={slow}b"),
        J::Null,
    );
    assert!(t.elapsed() > Duration::from_millis(250), "{:?}", t.elapsed());
    // it reads only, a repository nobody may write to as well
    assert_eq!(st.list_sized("").unwrap(), before);
}

#[test]
fn every_kind_of_damage_is_told() {
    let (s, st, _reg, _dirs) = filled("vidmg");
    let one = doc(&st, "snap-one.json");
    let of_a = &one["payload"]["a"]["shards"][0]["segs"][0];
    let (base, file) = (of_a["base"].as_str().unwrap(), &of_a["files"][0]);
    let (ext, len) = (file[0].as_str().unwrap(), file[1].as_u64().unwrap());
    let blob = blob_name(base, ext);
    let whole = st.get(&blob).unwrap().unwrap();
    let uuid = |n: &str| doc(&st, &format!("snap-{n}.json"))["uuid"].clone();
    let ids = [
        json!({"snapshot": "one", "uuid": uuid("one")}),
        json!({"snapshot": "two", "uuid": uuid("two")}),
    ];
    let a = json!({"name": "a", "uuid": one["payload"]["a"]["meta"]["uuid"], "shards": 2});
    let check = |q: &str| good(&s, "POST", &format!("{CHECK}{q}"), J::Null);
    let told = |v: &J, what: &str| {
        let (mut all, result) = found(v);
        assert_eq!((all.len(), &result), (2, &json!("fail")), "{what}: {v}");
        all.sort_by_key(|x| x["snapshot"]["snapshot"].to_string());
        for (x, id) in all.iter().zip(&ids) {
            assert_eq!(
                (&x["anomaly"], &x["snapshot"], &x["index"]),
                (&json!(what), id, &a),
                "{x}"
            );
            assert_eq!((&x["shard_id"], &x["blob_name"]), (&json!(0), &json!(blob)), "{x}");
            assert_eq!(
                (&x["part_count"], &x["file_length_in_bytes"]),
                (&json!(1), &json!(len)),
                "{x}"
            );
        }
        assert_eq!(restorable(v), [("a".into(), 0, 2), ("b".into(), 1, 1)]);
        all
    };
    // a file is gone
    st.delete(&blob).unwrap();
    for q in ["", "?verify_blob_contents=true"] {
        let x = &told(&check(q), "missing blob")[0];
        assert_eq!(
            (&x["part_index"], &x["part_length_in_bytes"]),
            (&json!(0), &json!(len)),
            "{x}"
        );
        assert!(x["blob_length_in_bytes"].is_null() && x["exception"].is_null());
    }
    // it is shorter, or longer
    for other in [whole[1..].to_vec(), [&whole[..], b"x"].concat(), vec![]] {
        st.put(&blob, &other).unwrap();
        for q in ["", "?verify_blob_contents=true"] {
            let x = &told(&check(q), "mismatched blob length")[0];
            assert_eq!(x["blob_length_in_bytes"], other.len(), "{x}");
        }
    }
    // one of its bytes is another
    let mut other = whole.clone();
    *other.last_mut().unwrap() ^= 1;
    st.put(&blob, &other).unwrap();
    assert_eq!(found(&check("")).1, "pass");
    let x = &told(&check("?verify_blob_contents=true"), "corrupt data blob")[0];
    assert!(x["part_index"].is_null(), "{x}");
    let e = &x["exception"];
    assert_eq!(
        (&e["error"]["type"], &e["status"]),
        (&json!("corrupt_index_exception"), &json!("INTERNAL_SERVER_ERROR"))
    );
    let sums = format!(
        "expected={:x} actual={:x} ",
        crc32fast::hash(&whole),
        crc32fast::hash(&other)
    );
    assert!(e["error"]["reason"].as_str().unwrap().contains(&sums), "{e}");
    st.put(&blob, &whole).unwrap();
    assert_eq!(found(&check("?verify_blob_contents=true")).1, "pass");

    // the descriptions: of a snapshot, of its indices, of its global state
    let text = st.get("snap-one.json").unwrap().unwrap();
    let only = |v: &J, what: &str, restored: u64| {
        let (all, result) = found(v);
        assert_eq!(
            (all.len(), &all[0]["anomaly"], &result),
            (1, &json!(what), &json!("fail")),
            "{v}"
        );
        let a = restorable(v).into_iter().find(|x| x.0 == "a").unwrap();
        assert_eq!(a.1, restored, "{v}");
        all[0].clone()
    };
    for cut in [0, 1, text.len() / 2, text.len() - 1] {
        st.put("snap-one.json", &text[..cut]).unwrap();
        let v = check("");
        let x = only(&v, "failed to load snapshot info", 1);
        assert_eq!(x["snapshot"], json!({"snapshot": "one", "uuid": "_na_"}));
        assert_eq!(x["exception"]["error"]["type"], "snapshot_exception", "{x}");
        assert_eq!(v["results"]["status"]["snapshots"], json!({"verified": 2, "total": 2}));
    }
    let changed = |f: &dyn Fn(&mut J)| {
        let mut v = one.clone();
        f(&mut v);
        st.put("snap-one.json", v.to_string().as_bytes()).unwrap();
        check("")
    };
    only(
        &changed(&|v| v["payload"] = json!([])),
        "failed to load snapshot info",
        1,
    );
    only(
        &changed(&|v| v["state"] = json!("?")),
        "failed to load snapshot info",
        1,
    );
    only(
        &changed(&|v| v["indices"] = json!(["a"])),
        "snapshot contents mismatch",
        2,
    );
    only(
        &changed(&|v| v["snapshot"] = json!("x")),
        "snapshot contents mismatch",
        2,
    );
    only(
        &changed(&|v| v["global"] = json!("x")),
        "failed to load global metadata",
        2,
    );
    only(
        &changed(&|v| v["global"]["pipelines"] = json!(1)),
        "failed to load global metadata",
        2,
    );
    let x = only(
        &changed(&|v| v["payload"]["a"]["meta"]["shards"] = json!("x")),
        "failed to load index metadata",
        1,
    );
    assert_eq!((&x["snapshot"], &x["index"]["name"]), (&ids[0], &json!("a")));
    only(
        &changed(&|v| v["payload"]["a"]["shards"][1]["segs"] = json!("x")),
        "failed to load index metadata",
        1,
    );
    let up = json!("../../x");
    only(
        &changed(&|v| v["payload"]["a"]["shards"][0]["segs"][0]["base"] = up.clone()),
        "failed to load index metadata",
        1,
    );
    // the keys of the kv module
    let keys = json!({"shards": [{"blob": "kv/k-0.resp", "size_in_bytes": 3, "crc32": crc32fast::hash(b"abc")}]});
    let with_keys = |v: &mut J| v["global"]["kv"] = keys.clone();
    let x = only(&changed(&with_keys), "missing blob", 2);
    assert_eq!((&x["blob_name"], &x["index"]), (&json!("kv/k-0.resp"), &J::Null));
    st.put("kv/k-0.resp", b"abcd").unwrap();
    only(&check(""), "mismatched blob length", 2);
    st.put("kv/k-0.resp", b"abd").unwrap();
    assert_eq!(found(&check("")).1, "pass");
    only(&check("?verify_blob_contents=true"), "corrupt data blob", 2);
    st.put("kv/k-0.resp", b"abc").unwrap();
    assert_eq!(found(&check("?verify_blob_contents=true")).1, "pass");

    // a shard that failed is no damage, but cannot be restored; too many of them end the check
    let v = changed(&|v| {
        v["payload"]["b"]["shards"][0]["failed"] = json!(true);
        v["payload"]["b"]["shards"][0]["segs"] = json!([]);
        v["failures"] = json!([{"index": "b", "shard_id": 0}, {"index": "b", "shard_id": 1}]);
    });
    assert_eq!(
        (found(&v).1, restorable(&v)),
        (json!("pass"), vec![("a".into(), 2, 2), ("b".into(), 0, 1)])
    );
    assert_eq!(found(&check("?max_failed_shard_snapshots=2")).1, "pass");
    let v = check("?max_failed_shard_snapshots=1");
    assert!(v["results"].is_null() && v["log"].as_array().unwrap().len() == 2, "{v}");
    let why = v["exception"]["error"]["reason"].as_str().unwrap();
    assert!(
        why.contains("there are [2] shard snapshot failures but [?max_failed_shard_snapshots] is set to [1]"),
        "{why}"
    );

    // the repository's own file
    st.put("snap-one.json", &text).unwrap();
    let own = st.get("repository.json").unwrap().unwrap();
    st.put("repository.json", b"{").unwrap();
    let x = only(&check(""), "failed to load repository data", 2);
    assert_eq!(x["blob_name"], "repository.json");
    st.put("repository.json", &own).unwrap();
    assert_eq!(found(&check("?verify_blob_contents=true")).1, "pass");
}

/// A snapshot that is deleted or made during the check is no damage.
#[test]
fn changes_during_the_check() {
    let (s, st, _reg, _dirs) = filled("vichg");
    /// Deletes a snapshot before the n-th list of files.
    struct Meanwhile {
        inner: Store,
        then: Box<dyn Fn(&str) + Send + Sync>,
    }
    impl ObjectStore for Meanwhile {
        fn put(&self, n: &str, d: &[u8]) -> EsResult<()> {
            self.inner.put(n, d)
        }
        fn get(&self, n: &str) -> EsResult<Option<Vec<u8>>> {
            self.inner.get(n)
        }
        fn list(&self, p: &str) -> EsResult<Vec<String>> {
            (self.then)(p);
            self.inner.list(p)
        }
        fn delete(&self, n: &str) -> EsResult<()> {
            self.inner.delete(n)
        }
        fn describe(&self) -> String {
            "meanwhile".into()
        }
        fn put_if_absent(&self, n: &str, d: &[u8]) -> EsResult<bool> {
            self.inner.put_if_absent(n, d)
        }
        fn head(&self, n: &str) -> EsResult<Option<u64>> {
            self.inner.head(n)
        }
    }
    let d2 = Dir::new("vichg2");
    let other = server(&d2.0);
    let plain = Reg::new(st.clone());
    good(&other, "PUT", "/_snapshot/r", plain.def());
    good(&other, "PUT", "/c", J::Null);
    bulk(&other, "c", 0..5, "c");
    for (method, target) in [
        ("DELETE", "/_snapshot/r/one"),
        ("PUT", "/_snapshot/r/three?wait_for_completion=true"),
    ] {
        let once = AtomicBool::new(true);
        let o = other.clone();
        let then = Box::new(move |p: &str| {
            if p == "blobs/" && once.swap(false, Ordering::SeqCst) {
                good(&o, method, target, J::Null);
            }
        });
        let reg = Reg::new(Arc::new(Meanwhile {
            inner: st.clone(),
            then,
        }));
        good(&s, "PUT", "/_snapshot/r", reg.def());
        let v = good(&s, "POST", &format!("{CHECK}?verify_blob_contents=true"), J::Null);
        assert_eq!(
            found(&v),
            (vec![], json!("inconclusive due to concurrent writes")),
            "{v}"
        );
        let at = v["results"]["status"]["repository"]["generation"].as_u64().unwrap();
        assert_eq!(v["results"]["final_repository_generation"], at + 1);
    }
}

#[test]
fn what_the_check_refuses() {
    let (d, rd) = (Dir::new("viref"), Dir::new("viref-repo"));
    let s = server(&d.0);
    let reg = Reg::new(fs(&rd.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    let empty = "repository is empty, cannot verify its integrity";
    assert_eq!(
        bad(&s, "POST", CHECK, J::Null),
        (400, "illegal_argument_exception".into(), empty.into())
    );
    // (one that had snapshots is not empty)
    good(&s, "PUT", "/_snapshot/r/x?wait_for_completion=true", J::Null);
    good(&s, "DELETE", "/_snapshot/r/x", J::Null);
    assert_eq!(found(&good(&s, "POST", CHECK, J::Null)).1, "pass");
}

/// It is a task that can be cancelled, and its answer says so with what was found until then.
#[test]
fn the_check_can_be_cancelled() {
    let (s, st, _reg, _dirs) = filled("vican");
    let watched = Reg::new(Arc::new(Watched {
        inner: st.clone(),
        before: Box::new(|_| {}),
    }));
    good(&s, "PUT", "/_snapshot/r", watched.def());
    let t = {
        let s = s.clone();
        rdb_common::thread::spawn(move || {
            call(
                &s,
                "POST",
                &format!("{CHECK}?verify_blob_contents=true&max_bytes_per_sec=100b"),
                J::Null,
            )
        })
    };
    let until = Instant::now() + Duration::from_secs(30);
    let task = loop {
        assert!(Instant::now() < until);
        let v = good(&s, "GET", &format!("/_tasks?actions={ACTION}&detailed=true"), J::Null);
        let tasks = v["nodes"]
            .as_object()
            .into_iter()
            .flatten()
            .flat_map(|n| n.1["tasks"].as_object().unwrap());
        let found = tasks.map(|(id, t)| (id.clone(), t.clone())).next();
        match found.filter(|(_, t)| !t["status"]["snapshots"].is_null()) {
            Some(t) => break t,
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    };
    assert_eq!(
        (&task.1["cancellable"], &task.1["status"]["repository"]["name"]),
        (&json!(true), &json!("r"))
    );
    good(&s, "POST", &format!("/_tasks/{}/_cancel", task.0), J::Null);
    let (status, v) = t.join().unwrap();
    assert_eq!(
        (status, &v["exception"]["error"]["type"]),
        (200, &json!("task_cancelled_exception")),
        "{v}"
    );
    assert!(v["results"].is_null() && !v["log"].as_array().unwrap().is_empty());
}

#[test]
fn times_for_people() {
    for (nanos, text) in [
        (0, "0s"),
        (1, "1nanos"),
        (88_625, "88.62micros"),
        (107_007_779, "107ms"),
        (59_579_616, "59.57ms"),
        (60_000_000_000, "1m"),
        (1_500_000_000, "1.5s"),
    ] {
        assert_eq!(human_time(nanos), text);
    }
}

#[test]
fn the_check_answers_as_elasticsearch() {
    let text = include_str!("testdata/es_recorded_verify_integrity.jsonl");
    assert_eq!(super::clone::tests::as_recorded(text), 53);
}
