//! Crashes of a single node: a copy of the data directory as it is at one moment is what a server that ends there leaves.
//! A new server on the copy has every write that was acknowledged.
use crate::api::{Server, ServerConf};
use crate::btree::BTreeMap;
use crate::http::Request;
use rdb_common::sync::Arc;
use rdb_format::cache::BlockCache;
use rdb_format::storage::{FaultyStorage, LocalFs, Storage};
use serde_json::{json, Value as J};
use std::path::{Path, PathBuf};

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        Dir(std::env::temp_dir().join(format!("ryntar-journal-{}", crate::util::new_id())))
    }

    /// What a crash leaves now. (Batches may be written out meanwhile, and a copy is not one moment: first the manifests,
    /// then what they name, which is there before them.)
    fn crash(&self) -> Dir {
        fn copy(from: &Path, to: &Path, manifests: bool) {
            std::fs::create_dir_all(to).unwrap();
            for e in std::fs::read_dir(from).unwrap().flatten() {
                let (name, to) = (e.file_name(), to.join(e.file_name()));
                if e.path().is_dir() {
                    copy(&e.path(), &to, manifests);
                } else if (name == "manifest.json") == manifests {
                    // (a file that is written beside its name and then renamed may be gone)
                    let done = std::fs::copy(e.path(), to);
                    assert!(done.is_ok() || !e.path().exists(), "{name:?}: {done:?}");
                }
            }
        }
        let to = Dir::new();
        copy(&self.0, &to.0, true);
        copy(&self.0, &to.0, false);
        to
    }

    fn journals(&self, uuid: &str) -> Vec<String> {
        crate::journal::files(&LocalFs::new(&self.0).unwrap(), uuid).unwrap()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct S(Server);

impl S {
    fn on(storage: Arc<dyn Storage>, journaled: bool) -> S {
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap());
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        let s = Server::new(conf, storage, cache, pool, budget);
        s.journaled.store(journaled, std::sync::atomic::Ordering::SeqCst);
        s.load_catalog().unwrap();
        S(s)
    }

    /// (without syncs: a copy of the files sees what is written, synced or not)
    fn open(dir: &Dir) -> S {
        S::on(Arc::new(LocalFs::with_options(&dir.0, false, false).unwrap()), true)
    }

    fn call(&self, method: &str, path: &str, body: &str) -> (u16, J) {
        let (path, q) = path.split_once('?').unwrap_or((path, ""));
        let query = q.split('&').filter_map(|kv| kv.split_once('='));
        let r = self.0.handle(&Request {
            method: method.into(),
            path: path.into(),
            query: query.map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            headers: vec![],
            body: body.as_bytes().to_vec(),
        });
        (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
    }

    fn ok(&self, method: &str, path: &str, body: J) -> J {
        let body = if body.is_null() {
            String::new()
        } else {
            body.to_string()
        };
        let (st, r) = self.call(method, path, &body);
        assert!(st < 300, "{method} {path}: {st} {r}");
        r
    }

    fn index(&self, name: &str) -> Arc<crate::index::Index> {
        self.0.indices().into_iter().find(|i| i.name == name).unwrap()
    }

    fn uuid(&self, index: &str) -> String {
        self.0.cat().indices[index].uuid.clone()
    }
}

/// Numbers by a fixed formula.
struct Random(u64);

impl Random {
    fn next(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// id → (source, version, seq_no, routing)
type Model = BTreeMap<String, (J, u64, u64, Option<String>)>;

fn same(s: &S, m: &Model, gone: &[String], at: &str) {
    for (id, (source, version, seq, routing)) in m {
        let q = routing.as_ref().map_or(String::new(), |r| format!("?routing={r}"));
        let (st, r) = s.call("GET", &format!("/t/_doc/{id}{q}"), "");
        assert_eq!(st, 200, "{at}: [{id}] is lost: {r}");
        assert_eq!(&r["_source"], source, "{at}: [{id}]");
        assert_eq!(
            (&r["_version"], &r["_seq_no"]),
            (&json!(version), &json!(seq)),
            "{at}: [{id}]"
        );
    }
    for id in gone.iter().filter(|id| !m.contains_key(*id)) {
        assert_eq!(
            s.call("GET", &format!("/t/_doc/{id}"), "").0,
            404,
            "{at}: [{id}] is back"
        );
    }
    s.ok("POST", "/t/_refresh", J::Null);
    let r = s.ok(
        "POST",
        "/t/_search",
        json!({"size": 100, "track_total_hits": true, "version": true, "seq_no_primary_term": true}),
    );
    let mut seen = std::collections::HashSet::new();
    for h in r["hits"]["hits"].as_array().unwrap() {
        let id = h["_id"].as_str().unwrap();
        assert!(
            m.contains_key(id) && seen.insert(id),
            "{at}: found {h}, known is {:?}",
            m.get(id)
        );
    }
    assert_eq!(r["hits"]["total"]["value"], json!(m.len()), "{at}: documents found");
    // (counted without looking at the hits. The cache is one for all servers of a process: not asked, because the other
    // copies of the index have the same name for another state)
    let r = s.ok(
        "POST",
        "/t/_search?request_cache=false",
        json!({"size": 0, "track_total_hits": true}),
    );
    assert_eq!(r["hits"]["total"]["value"], json!(m.len()), "{at}: documents counted");
}

/// Writes of every kind, with refreshes and merges among them, and a crash after any of them.
#[test]
fn every_acknowledged_write_outlives_a_crash() {
    let first = std::env::var("JOURNAL_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1u64);
    for seed in first..first + 6 {
        let mut rnd = Random(seed * 0x9e37_79b9);
        let mut dir = Dir::new();
        let mut s = S::open(&dir);
        let shards = 1 + rnd.next(3);
        s.ok(
            "PUT",
            "/t",
            json!({"settings": {"number_of_shards": shards, "refresh_interval": "-1"}}),
        );
        // (in half of the runs the buffers are written out between the refreshes)
        let small = |s: &S| {
            if seed % 2 == 0 {
                s.index("t").set_flush_bytes(3 << 10);
            }
        };
        small(&s);
        let (mut m, mut gone): (Model, Vec<String>) = Default::default();
        for step in 0..160 {
            let id = rnd.next(40).to_string();
            let source =
                json!({"n": step, "t": format!("word{} text", rnd.next(9)), format!("f{}", rnd.next(12)): rnd.next(5)});
            // (a document keeps to its routing: with another one it would be another document)
            let routing = (id.len() == 1).then(|| format!("r{id}"));
            let q = routing.as_ref().map_or(String::new(), |r| format!("?routing={r}"));
            let numbers = |r: &J| (r["_version"].as_u64().unwrap(), r["_seq_no"].as_u64().unwrap());
            match rnd.next(12) {
                0..=4 => {
                    let r = s.ok("PUT", &format!("/t/_doc/{id}{q}"), source.clone());
                    let (v, n) = numbers(&r);
                    m.insert(id, (source, v, n, routing));
                }
                5 | 6 => {
                    let (st, _) = s.call("DELETE", &format!("/t/_doc/{id}{q}"), "");
                    assert_eq!(st == 200, m.remove(&id).is_some());
                    gone.push(id);
                }
                7 => {
                    let doc = json!({"doc": {"u": step}, "doc_as_upsert": true});
                    let r = s.ok("POST", &format!("/t/_update/{id}{q}"), doc);
                    let (v, n) = numbers(&r);
                    let mut now = m.get(&id).map_or(json!({}), |d| d.0.clone());
                    now["u"] = json!(step);
                    m.insert(id, (now, v, n, routing));
                }
                8 | 9 => {
                    let mut body = String::new();
                    for k in 0..12 {
                        body += &format!("{}\n", json!({"index": {"_id": format!("b{k}")}}));
                        body += &format!("{}\n", json!({"n": step, "k": k}));
                    }
                    body += &format!("{}\n", json!({"delete": {"_id": "b3"}}));
                    let r = s.call("POST", "/t/_bulk", &body).1;
                    for (k, i) in r["items"].as_array().unwrap().iter().take(12).enumerate() {
                        let (v, n) = numbers(&i["index"]);
                        m.insert(format!("b{k}"), (json!({"n": step, "k": k}), v, n, None));
                    }
                    m.remove("b3");
                    gone.push("b3".into());
                }
                10 => drop(s.ok("POST", "/t/_refresh", J::Null)),
                _ => drop(s.ok("POST", "/t/_forcemerge?max_num_segments=1", J::Null)),
            }
            if rnd.next(10) == 0 {
                let left = dir.crash();
                let after = S::open(&left);
                same(&after, &m, &gone, &format!("seed {seed}, step {step}"));
                if rnd.next(2) == 0 {
                    // (goes on there: crashes after a crash)
                    s.0.close_data();
                    (s, dir) = (after, left);
                    small(&s);
                }
            }
        }
        s.0.close_data();
    }
}

/// A load without refreshes: a crash leaves the last buffers to be done again, not all of it, and until then nobody sees
/// what no refresh has published. A merge that is published in between keeps what is in the manifest.
#[test]
fn full_buffers_are_not_done_again() {
    let dir = Dir::new();
    let s = S::open(&dir);
    s.ok(
        "PUT",
        "/t",
        json!({"settings": {"number_of_shards": 1, "refresh_interval": "-1"}}),
    );
    let load = |from: usize, to: usize| {
        for i in from..to {
            s.ok("PUT", &format!("/t/_doc/{}", i % 700), json!({"n": i}));
        }
    };
    let count = |s: &S| s.ok("GET", "/t/_count", J::Null)["count"].clone();
    load(0, 20);
    s.ok("POST", "/t/_refresh", J::Null);
    load(20, 40);
    s.ok("POST", "/t/_refresh", J::Null);
    let i = s.index("t");
    i.set_flush_bytes(16 << 10);
    load(40, 1500);
    let kept = |i: &crate::index::Index| {
        let path = format!("{}/0/manifest.json", i.uuid);
        let text = std::fs::read(dir.0.join(path)).unwrap();
        let m: J = crate::jsonin::from_slice(&text).unwrap();
        (m["next"].as_u64().unwrap(), m["segs"].as_array().unwrap().len())
    };
    let t = std::time::Instant::now();
    while kept(&i).0 < 1200 {
        assert!(t.elapsed().as_secs() < 20, "{:?}", kept(&i));
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(count(&s), json!(40), "nothing is published");
    let before = kept(&i);
    assert!(i.merge_with_writes_between(0, &[0, 1], || load(1500, 1510)).unwrap());
    let after = kept(&i);
    assert!(after.0 >= before.0 && after.1 > 2, "{before:?} {after:?}");
    assert_eq!(count(&s), json!(40), "a merge publishes nothing of it");
    let left = S::open(&dir.crash());
    assert_eq!(count(&left), json!(700));
    for (id, n) in [(0, 1400), (109, 1509), (110, 810), (699, 1399)] {
        assert_eq!(
            left.ok("GET", &format!("/t/_doc/{id}"), J::Null)["_source"]["n"],
            json!(n)
        );
    }
}

/// The first document decides the type of a field: done again in the order of the shards, the second would.
#[test]
fn the_mapping_is_there_before_the_documents() {
    let dir = Dir::new();
    let s = S::open(&dir);
    s.ok("PUT", "/t", json!({"settings": {"number_of_shards": 5}}));
    for i in 0..20 {
        s.ok("PUT", &format!("/t/_doc/a{i}"), json!({format!("f{i}"): "some words"}));
        s.ok("PUT", &format!("/t/_doc/b{i}"), json!({format!("f{i}"): "2020-01-01"}));
    }
    let before = s.ok("GET", "/t/_mapping", J::Null);
    let after = S::open(&dir.crash());
    assert_eq!(after.ok("GET", "/t/_mapping", J::Null), before);
    after.ok("POST", "/t/_refresh", J::Null);
    assert_eq!(after.ok("GET", "/t/_count", J::Null)["count"], json!(40));
}

/// What a write makes beside the document: an index, a data stream, a mapping by a template.
#[test]
fn what_a_write_makes_is_there_too() {
    let dir = Dir::new();
    let s = S::open(&dir);
    s.ok(
        "PUT",
        "/_index_template/logs",
        json!({"index_patterns": ["lx-*"], "data_stream": {}, "priority": 500}),
    );
    s.ok(
        "POST",
        "/lx-1/_doc",
        json!({"@timestamp": "2026-01-01T00:00:00Z", "m": 1}),
    );
    s.ok("PUT", "/made/_doc/1", json!({"x": 1}));
    let after = S::open(&dir.crash());
    assert_eq!(
        after.ok("GET", "/_data_stream/lx-1", J::Null)["data_streams"][0]["name"],
        json!("lx-1")
    );
    after.ok("POST", "/lx-1,made/_refresh", J::Null);
    assert_eq!(after.ok("GET", "/lx-1/_count", J::Null)["count"], json!(1));
    assert_eq!(after.ok("GET", "/made/_count", J::Null)["count"], json!(1));
}

#[test]
fn the_files_go_once_nobody_needs_them() {
    let dir = Dir::new();
    let s = S::open(&dir);
    s.ok("PUT", "/t/_doc/1", json!({"x": 1}));
    let uuid = s.uuid("t");
    assert_eq!(dir.journals(&uuid).len(), 1);
    let log = s.ok("GET", "/t/_stats/translog", J::Null)["_all"]["primaries"]["translog"].clone();
    assert!(
        log["operations"] == json!(1) && log["size_in_bytes"].as_u64() > Some(50),
        "{log}"
    );
    // a start takes what is in them into segments
    let left = dir.crash();
    let after = S::open(&left);
    assert!(left.journals(&uuid).is_empty());
    assert_eq!(after.ok("GET", "/t/_count", J::Null)["count"], json!(1));
    // a server that stops in order keeps what it has not written out
    after.ok("PUT", "/t/_doc/2", json!({"x": 2}));
    after.0.close_data();
    drop(after);
    let after = S::open(&left);
    assert_eq!(after.ok("GET", "/t/_count", J::Null)["count"], json!(2));
    // an index that is deleted takes them along
    after.ok("PUT", "/t/_doc/3", json!({"x": 3}));
    assert_eq!(left.journals(&uuid).len(), 1);
    after.ok("DELETE", "/t", J::Null);
    assert!(left.journals(&uuid).is_empty());
}

/// A version without a journal has written to the index in between: its documents stay.
#[test]
fn a_journal_older_than_the_segments_is_set_aside() {
    let dir = Dir::new();
    let s = S::open(&dir);
    s.ok("PUT", "/t/_doc/1", json!({"x": "journal"}));
    s.ok("PUT", "/t/_doc/1", json!({"x": "journal"}));
    let (left, uuid) = (dir.crash(), s.uuid("t"));
    // (as such a version writes: no journal, and a manifest that says nothing of one)
    let old = S::on(Arc::new(LocalFs::new(&left.0).unwrap()), false);
    old.ok("PUT", "/t/_doc/1?refresh=true", json!({"x": "later"}));
    old.0.close_data();
    let path = left.0.join(format!("{uuid}/0/manifest.json"));
    let mut m: J = crate::jsonin::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    m.as_object_mut().unwrap().remove("next");
    std::fs::write(&path, m.to_string()).unwrap();
    let s = S::open(&left);
    assert_eq!(s.ok("GET", "/t/_doc/1", J::Null)["_source"]["x"], json!("later"));
    assert!(left
        .0
        .join(&uuid)
        .read_dir()
        .unwrap()
        .flatten()
        .any(|f| f.path().extension() == Some("stale".as_ref())));
}

/// A damaged journal is told, and does not take the other indices along.
#[test]
fn a_damaged_journal_closes_its_index() {
    let dir = Dir::new();
    let s = S::open(&dir);
    s.ok("PUT", "/other/_doc/1", json!({"x": 1}));
    for i in 0..5 {
        s.ok("PUT", &format!("/t/_doc/{i}"), json!({"x": i}));
    }
    let left = dir.crash();
    let path = left.0.join(&left.journals(&s.uuid("t"))[0]);
    let mut b = std::fs::read(&path).unwrap();
    let at = b.len() / 2;
    b[at] ^= 1;
    std::fs::write(&path, &b).unwrap();
    let after = S::open(&left);
    let (st, r) = after.call("GET", "/t/_doc/1", "");
    assert!(st == 503 && r.to_string().contains("damaged at byte"), "{st} {r}");
    assert_eq!(after.ok("GET", "/_cluster/health", J::Null)["status"], json!("red"));
    after.ok("GET", "/other/_doc/1", J::Null);
    assert_eq!(std::fs::read(&path).unwrap(), b);
}

/// A full disk: a write that cannot be written down is not acknowledged, and once there is room it goes on.
#[test]
fn a_full_disk_refuses_writes_and_loses_none() {
    let dir = Dir::new();
    let inner = Arc::new(LocalFs::with_options(&dir.0, false, false).unwrap());
    let disk = Arc::new(FaultyStorage::new(inner, i64::MAX));
    let s = S::on(disk.clone(), true);
    s.ok(
        "PUT",
        "/t",
        json!({"settings": {"refresh_interval": "-1"}, "mappings": {"properties": {"x": {"type": "long"}}}}),
    );
    s.ok("PUT", "/t/_doc/before", json!({"x": 1}));
    disk.set_disk_full_mode(true, 30);
    let put = |id: &str| s.call("PUT", &format!("/t/_doc/{id}"), "{\"x\":2}");
    let (st, r) = put("during");
    assert_eq!((st, &r["error"]["type"]), (500, &json!("translog_exception")), "{r}");
    let (st, r) = put("after");
    assert_eq!(
        (st, &r["error"]["type"]),
        (429, &json!("cluster_block_exception")),
        "{r}"
    );
    let left = S::open(&dir.crash());
    left.ok("GET", "/t/_doc/before", J::Null);
    assert_eq!(left.call("GET", "/t/_doc/after", "").0, 404);
    // no room for segments either: it stays as it is
    let i = s.0.cat().indices["t"].clone();
    std::thread::sleep(std::time::Duration::from_millis(1050));
    assert!(i.tend_journal().is_err());
    assert_eq!(put("after").0, 429);
    disk.set_disk_full_mode(false, i64::MAX);
    std::thread::sleep(std::time::Duration::from_millis(1050));
    i.tend_journal().unwrap();
    assert_eq!(put("after").0, 201);
    let left = S::open(&dir.crash());
    for id in ["before", "during", "after"] {
        left.ok("GET", &format!("/t/_doc/{id}"), J::Null);
    }
}

/// Many clients at once, and what a crash leaves at any moment of it: each document that was acknowledged before the
/// copy was begun. (The files are copied one after another: a file that goes meanwhile is one of those the manifest,
/// copied later, does not need. So the copy is made between two writes, and the clients wait.)
#[test]
fn clients_side_by_side() {
    let dir = Dir::new();
    let s = S::open(&dir);
    s.ok("PUT", "/t", json!({"settings": {"number_of_shards": 3}}));
    let gate = std::sync::RwLock::new(());
    let done = std::sync::Mutex::new(BTreeMap::<String, u64>::new());
    rdb_common::thread::scope(|sc| {
        for c in 0..6u64 {
            let (s, gate, done) = (&s, &gate, &done);
            sc.spawn(move || {
                let mut rnd = Random(c + 77);
                for n in 0..60u64 {
                    let _in = gate.read().unwrap();
                    let id = format!("{c}-{}", rnd.next(10));
                    s.ok("PUT", &format!("/t/_doc/{id}"), json!({"n": n}));
                    done.lock().unwrap().insert(id, n);
                    if n % 15 == c {
                        s.ok("POST", "/t/_refresh", J::Null);
                    }
                }
            });
        }
        for _ in 0..5 {
            std::thread::sleep(std::time::Duration::from_millis(40));
            let (left, now) = {
                let _all = gate.write().unwrap();
                (dir.crash(), done.lock().unwrap().clone())
            };
            let after = S::open(&left);
            for (id, n) in now {
                let r = after.ok("GET", &format!("/t/_doc/{id}"), J::Null);
                assert_eq!(r["_source"]["n"], json!(n), "{id}");
            }
        }
    });
}

/// Any document may have new keys of a flattened field: the mapping, which has all of them, is written with the segments
/// that name their columns, and not for each. After a crash they come back with the documents.
#[test]
fn new_keys_of_a_flattened_field_do_not_write_the_mapping() {
    let dir = Dir::new();
    let s = S::open(&dir);
    let fields = json!({"f": {"type": "flattened"}, "g": {"type": "text", "fields": {"k": {"type": "keyword"}}}});
    s.ok(
        "PUT",
        "/a",
        json!({"settings": {"refresh_interval": "-1"}, "mappings": {"properties": fields}}),
    );
    let file = dir.0.join(format!("{}/mapping.json", s.uuid("a")));
    let written = || std::fs::read_to_string(&file).unwrap();
    s.ok("PUT", "/a/_doc/0", json!({"f": {"k0": "v0"}, "g": "one"}));
    let first = std::fs::read(&file).ok();
    for i in 1..50 {
        s.ok(
            "PUT",
            &format!("/a/_doc/{i}"),
            json!({"f": {format!("k{i}"): format!("v{i}")}}),
        );
    }
    assert!(std::fs::read(&file).ok() == first);
    // (a field of its own is written down, and the keys with it)
    s.ok("PUT", "/a/_doc/50", json!({"n": 1}));
    assert!(written().contains("f.k49"));
    s.ok("PUT", "/a/_doc/51", json!({"f": {"last": "v51"}, "g": "two"}));
    assert!(!written().contains("f.last"));
    let after = S::open(&dir.crash());
    after.ok("POST", "/a/_refresh", J::Null);
    for q in [
        json!({"f.k7": "v7"}),
        json!({"f.last": "v51"}),
        json!({"f": "v20"}),
        json!({"g.k": "two"}),
    ] {
        let r = after.ok("POST", "/a/_search", json!({"query": {"term": q}}));
        assert_eq!(r["hits"]["total"]["value"], 1, "{q}");
    }
    s.ok("POST", "/a/_refresh", J::Null);
    assert!(written().contains("f.last"));
}
