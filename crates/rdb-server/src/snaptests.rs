//! Snapshots end to end on servers in this process: the API, a point in time under writes, a crash at every
//! step, damaged repositories, several servers with one repository, and S3 against a fake service that checks
//! signatures and misbehaves on request.
use crate::api::{Server, ServerConf};
use crate::btree::{BTreeMap, BTreeSet};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::objstore::{FsStore, ObjectStore, TEST_STORES};
use crate::snaprepo;
use crate::util;
use rdb_common::sync::{Arc, Mutex};
use serde_json::{json, Value as J};
use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

// ------------------------------------------------------------------ servers and stores

pub(crate) struct Dir(pub(crate) PathBuf);
impl Dir {
    pub(crate) fn new(tag: &str) -> Dir {
        let d = std::env::temp_dir().join(format!("snapt-{tag}-{}", util::new_id()));
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn server_with(dir: &Path, ingest: usize) -> Arc<Server> {
    // (with fsync off: a crash here is a process that stops, not a power failure)
    let fs = rdb_format::storage::LocalFs::with_options(dir, false, false).unwrap();
    server_on(Arc::new(fs), ingest)
}

pub(crate) fn server_on(fs: Arc<dyn rdb_format::Storage>, ingest: usize) -> Arc<Server> {
    let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, ingest);
    let cache = rdb_format::BlockCache::new(64 << 20, budget.clone());
    let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap());
    let conf = ServerConf {
        version: "9.5.7".into(),
        cluster_name: "t".into(),
        node_name: "n".into(),
    };
    let s = Arc::new(Server::new(conf, fs, cache, pool, budget));
    s.load_catalog().unwrap();
    crate::snaprestore::sweep_local(&s).unwrap();
    crate::snapshot::start(&s, Arc::default());
    s
}

pub(crate) fn server(dir: &Path) -> Arc<Server> {
    server_with(dir, 256 << 20)
}

pub(crate) fn call(s: &Server, method: &str, path_q: &str, body: J) -> (u16, J) {
    let (path, q) = path_q.split_once('?').unwrap_or((path_q, ""));
    let query = q
        .split('&')
        .filter(|x| !x.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (k.to_string(), v.to_string())
        })
        .collect();
    let body = match body {
        J::Null => vec![],
        J::String(s) => s.into_bytes(),
        b => b.to_string().into_bytes(),
    };
    let r = s.handle(&Request {
        method: method.into(),
        path: path.into(),
        query,
        headers: vec![],
        body,
    });
    (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
}

#[track_caller]
pub(crate) fn good(s: &Server, method: &str, path_q: &str, body: J) -> J {
    let (st, v) = call(s, method, path_q, body);
    assert!(st < 300, "{method} {path_q}: {st} {v}");
    v
}

#[track_caller]
pub(crate) fn bad(s: &Server, method: &str, path_q: &str, body: J) -> (u16, String, String) {
    let (st, v) = call(s, method, path_q, body);
    assert!(st >= 400, "{method} {path_q}: {st} {v}");
    (
        st,
        v["error"]["type"].as_str().unwrap_or("").into(),
        v["error"]["reason"].as_str().unwrap_or("").into(),
    )
}

pub(crate) fn bulk(s: &Server, index: &str, ids: std::ops::Range<usize>, v: &str) {
    let mut b = String::new();
    for i in ids {
        b.push_str(&format!(
            "{{\"index\":{{\"_index\":\"{index}\",\"_id\":\"{i}\"}}}}\n{{\"n\":{i},\"v\":\"{v}\",\"t\":\"word{} common\"}}\n",
            i % 7
        ));
    }
    let r = good(s, "POST", "/_bulk", J::String(b));
    assert_eq!(r["errors"], false);
}

/// id → source of every document of an index.
pub(crate) fn contents(s: &Server, index: &str) -> BTreeMap<String, J> {
    good(s, "POST", &format!("/{index}/_refresh"), J::Null);
    let r = good(s, "POST", &format!("/{index}/_search"), json!({"size": 10000}));
    r["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| (h["_id"].as_str().unwrap().to_string(), h["_source"].clone()))
        .collect()
}

/// A repository of type `test` over a store; unregistered on drop.
pub(crate) struct Reg(String);
impl Reg {
    pub(crate) fn new(st: Arc<dyn ObjectStore>) -> Reg {
        let name = util::uuid();
        TEST_STORES.lock().unwrap().push((name.clone(), st));
        Reg(name)
    }
    pub(crate) fn def(&self) -> J {
        json!({"type": "test", "settings": {"location": self.0, "max_snapshot_bytes_per_sec": "0"}})
    }
}
impl Drop for Reg {
    fn drop(&mut self) {
        TEST_STORES.lock().unwrap().retain(|x| x.0 != self.0);
    }
}

pub(crate) fn fs(dir: &Path) -> Arc<dyn ObjectStore> {
    Arc::new(FsStore::new(dir).unwrap())
}

/// A store whose process is killed at the n-th operation: that one is not done (or done, without an answer), and
/// nothing after it, clean-up included.
pub(crate) struct Dying {
    pub(crate) inner: Arc<dyn ObjectStore>,
    ops: AtomicU64,
    die_at: AtomicU64,
    /// the last operation is still carried out
    applied: AtomicBool,
}

impl Dying {
    pub(crate) fn new(inner: Arc<dyn ObjectStore>) -> Arc<Dying> {
        Arc::new(Dying {
            inner,
            ops: AtomicU64::new(0),
            die_at: AtomicU64::new(u64::MAX),
            applied: AtomicBool::new(false),
        })
    }
    pub(crate) fn arm(&self, n: u64, applied: bool) {
        self.ops.store(0, Ordering::SeqCst);
        self.applied.store(applied, Ordering::SeqCst);
        self.die_at.store(n, Ordering::SeqCst);
    }
    pub(crate) fn dead(&self) -> bool {
        self.ops.load(Ordering::SeqCst) > self.die_at.load(Ordering::SeqCst)
    }
    fn run<T>(&self, f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
        let n = self.ops.fetch_add(1, Ordering::SeqCst);
        let at = self.die_at.load(Ordering::SeqCst);
        if n < at {
            return f();
        }
        if n == at && self.applied.load(Ordering::SeqCst) {
            let _ = f();
        }
        Err(EsError::new(503, "storage_exception", "killed"))
    }
}

impl ObjectStore for Dying {
    fn put(&self, n: &str, d: &[u8]) -> EsResult<()> {
        self.run(|| self.inner.put(n, d))
    }
    fn get(&self, n: &str) -> EsResult<Option<Vec<u8>>> {
        self.run(|| self.inner.get(n))
    }
    fn list(&self, p: &str) -> EsResult<Vec<String>> {
        self.run(|| self.inner.list(p))
    }
    fn list_replaced(&self, p: &str) -> EsResult<Vec<String>> {
        self.run(|| self.inner.list_replaced(p))
    }
    fn delete(&self, n: &str) -> EsResult<()> {
        self.run(|| self.inner.delete(n))
    }
    fn describe(&self) -> String {
        "dying".into()
    }
    fn put_if_absent(&self, n: &str, d: &[u8]) -> EsResult<bool> {
        self.run(|| self.inner.put_if_absent(n, d))
    }
    fn head(&self, n: &str) -> EsResult<Option<u64>> {
        self.run(|| self.inner.head(n))
    }
    fn open(&self, n: &str) -> EsResult<Option<(u64, Box<dyn Read + Send>)>> {
        self.run(|| self.inner.open(n))
    }
    fn put_stream(&self, n: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        self.run(|| self.inner.put_stream(n, r, len))
    }
}

/// A store that calls `before` with the name of every object that is about to be written.
pub(crate) struct Watched {
    pub(crate) inner: Arc<dyn ObjectStore>,
    pub(crate) before: Box<dyn Fn(&str) + Send + Sync>,
}

impl ObjectStore for Watched {
    fn put(&self, n: &str, d: &[u8]) -> EsResult<()> {
        (self.before)(n);
        self.inner.put(n, d)
    }
    fn get(&self, n: &str) -> EsResult<Option<Vec<u8>>> {
        self.inner.get(n)
    }
    fn list(&self, p: &str) -> EsResult<Vec<String>> {
        self.inner.list(p)
    }
    fn delete(&self, n: &str) -> EsResult<()> {
        self.inner.delete(n)
    }
    fn describe(&self) -> String {
        "watched".into()
    }
    fn put_if_absent(&self, n: &str, d: &[u8]) -> EsResult<bool> {
        (self.before)(n);
        self.inner.put_if_absent(n, d)
    }
    fn head(&self, n: &str) -> EsResult<Option<u64>> {
        self.inner.head(n)
    }
    fn put_stream(&self, n: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        (self.before)(n);
        self.inner.put_stream(n, r, len)
    }
}

/// A store whose files of segments are written only while the gate is open.
fn gated(inner: Arc<dyn ObjectStore>) -> (Arc<dyn ObjectStore>, Arc<AtomicBool>) {
    let open = Arc::new(AtomicBool::new(false));
    let gate = open.clone();
    let before = Box::new(move |n: &str| {
        let end = Instant::now() + Duration::from_secs(120);
        while n.starts_with("blobs/") && !gate.load(Ordering::SeqCst) {
            assert!(Instant::now() < end, "nobody opened the gate");
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    (Arc::new(Watched { inner, before }), open)
}

/// Makes every marker and lock of a repository look old, as after a quarter of an hour.
pub(crate) fn age(st: &dyn ObjectStore) {
    for n in st.list("").unwrap() {
        if n.starts_with("snap-") || n == snaprepo::GC_LOCK || n.starts_with("takeover-") {
            let mut v: J = crate::jsonin::from_slice(&st.get(&n).unwrap().unwrap()).unwrap();
            if v["state"] == "IN_PROGRESS" || n.starts_with("takeover-") {
                v["heartbeat_ms"] = json!(1);
                st.put(&n, v.to_string().as_bytes()).unwrap();
            }
        }
    }
}

/// Every blob of the repository is named by a snapshot, and the other way round.
#[track_caller]
pub(crate) fn no_garbage(st: &dyn ObjectStore) {
    let mut used = HashSet::new();
    for n in st.list("snap-").unwrap() {
        let v = snaprepo::Doc::new(st.get(&n).unwrap().unwrap()).unwrap();
        snaprepo::referenced(&v, &mut used).expect("a finished snapshot");
    }
    let mut have: HashSet<String> = st.list("blobs/").unwrap().into_iter().collect();
    have.extend(st.list("kv/").unwrap());
    assert_eq!(have, used);
    let rest: Vec<String> = st
        .list("")
        .unwrap()
        .into_iter()
        .filter(|n| !["snap-", "blobs/", "kv/", "takeover-"].iter().any(|p| n.starts_with(p)) && n != "repository.json")
        .collect();
    assert!(rest.is_empty(), "{rest:?}");
}

fn states(s: &Server, repo: &str) -> BTreeMap<String, String> {
    good(s, "GET", &format!("/_snapshot/{repo}/_all"), J::Null)["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            (
                v["snapshot"].as_str().unwrap().to_string(),
                v["state"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

/// Restores `index` of a snapshot under another name, returns its contents and deletes it again.
#[track_caller]
pub(crate) fn restored(s: &Server, repo: &str, snap: &str, index: &str) -> BTreeMap<String, J> {
    let r = good(
        s,
        "POST",
        &format!("/_snapshot/{repo}/{snap}/_restore?wait_for_completion=true"),
        json!({"indices": index, "rename_pattern": "(.+)", "rename_replacement": "r-$1", "include_aliases": false}),
    );
    assert_eq!(r["snapshot"]["indices"], json!([format!("r-{index}")]));
    let c = contents(s, &format!("r-{index}"));
    good(s, "DELETE", &format!("/r-{index}"), J::Null);
    c
}

/// A segment that could not be written leaves no files: a full disk is not filled further by every attempt.
#[test]
fn a_failed_build_leaves_no_files() {
    let d = Dir::new("full");
    let fs: Arc<dyn rdb_format::Storage> = Arc::new(rdb_format::LocalFs::with_options(&d.0, false, false).unwrap());
    let faulty = Arc::new(rdb_format::FaultyStorage::new(fs.clone(), i64::MAX));
    let s = server_on(faulty.clone(), 256 << 20);
    let map =
        json!({"settings": {"index.refresh_interval": "-1"}, "mappings": {"properties": {"t": {"type": "text"}}}});
    good(&s, "PUT", "/a", map);
    let uuid = s.cat().indices["a"].uuid.clone();
    let segments = || -> Vec<String> {
        let all = fs.list(&format!("{uuid}/0/")).unwrap();
        all.into_iter().filter(|f| f.contains("/seg-")).collect()
    };
    let put = |from: usize| {
        for i in from..from + 200 {
            let t: String = (0..40).map(|k| format!("w{} ", i * k)).collect();
            good(&s, "PUT", &format!("/a/_doc/{i}"), json!({"t": t}));
        }
    };
    put(0);
    good(&s, "POST", "/a/_refresh", J::Null);
    let first = segments();
    assert!(!first.is_empty());
    put(1000);
    let mut failed = 0;
    for room in [0, 100, 1000, 5000, 20_000] {
        faulty.set_disk_full_mode(true, room);
        if call(&s, "POST", "/a/_refresh", J::Null).1["_shards"]["failed"] != 0 {
            failed += 1;
            assert_eq!(segments(), first, "room {room}");
        }
    }
    assert!(failed >= 2, "{failed}");
    faulty.set_disk_full_mode(false, i64::MAX);
    // (after several failures an attempt is made only every few seconds)
    let until = std::time::Instant::now() + Duration::from_secs(30);
    while call(&s, "POST", "/a/_refresh", J::Null).1["_shards"]["failed"] != 0 {
        assert!(std::time::Instant::now() < until);
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(good(&s, "GET", "/a/_count", J::Null)["count"], 400);
    // a merge that finds no room keeps its sources
    let two = segments();
    faulty.set_disk_full_mode(true, 5000);
    let (_, v) = call(&s, "POST", "/a/_forcemerge?max_num_segments=1", J::Null);
    assert_ne!(v["_shards"]["failed"], 0, "{v}");
    assert_eq!(segments(), two);
    faulty.set_disk_full_mode(false, i64::MAX);
    assert_eq!(good(&s, "GET", "/a/_count", J::Null)["count"], 400);
}

/// The deleted rows of a description are text, not a list of numbers; both are read.
#[test]
fn deleted_rows_in_a_description() {
    let (d, rd) = (Dir::new("rows"), Dir::new("rows-repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/a", json!({"settings": {"number_of_shards": 1}}));
    bulk(&s, "a", 0..100, "one");
    good(&s, "POST", "/a/_refresh", J::Null);
    for i in [3, 50, 77] {
        good(&s, "DELETE", &format!("/a/_doc/{i}"), J::Null);
    }
    good(&s, "POST", "/a/_refresh", J::Null);
    let many = vec!["a"; 100_000].join(",");
    let body = json!({"indices": many});
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", body);
    let want = contents(&s, "a");
    assert_eq!(want.len(), 97);
    let mut v: J = crate::jsonin::from_slice(&st.get("snap-s.json").unwrap().unwrap()).unwrap();
    assert_eq!(restored(&s, "r", "s", "a"), want);
    let mut texts = 0;
    for f in v["payload"]["a"]["shards"][0]["segs"].as_array_mut().unwrap() {
        if let Some(t) = f["deletes"].as_str() {
            use base64::Engine;
            texts += 1;
            f["deletes"] = json!(base64::engine::general_purpose::STANDARD.decode(t).unwrap());
        }
    }
    assert!(texts > 0);
    st.put("snap-s.json", v.to_string().as_bytes()).unwrap();
    assert_eq!(restored(&s, "r", "s", "a"), want);
}

/// A segment goes into a snapshot as the few files it is on the disk, however many columns it has, and comes back with all of
/// its indexes: what is in its pack is not made again from the documents.
#[test]
fn a_segment_of_thousands_of_columns_is_few_files() {
    let (d, rd) = (Dir::new("pack"), Dir::new("pack-repo"));
    let local = rdb_format::LocalFs::with_options(&d.0, false, false).unwrap();
    let s = server_on(Arc::new(rdb_format::pack::PackFs::new(local)), 256 << 20);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    let map = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {"f": {"type": "flattened"},
        "t": {"type": "text"}, "g": {"type": "geo_point"}}}});
    good(&s, "PUT", "/a", map);
    let keys: serde_json::Map<String, J> = (0..4500).map(|k| (format!("k{k}"), json!("v"))).collect();
    let doc = json!({"f": keys, "t": "some words", "g": {"lat": 1, "lon": 2}, "n": 7});
    good(&s, "PUT", "/a/_doc/1?refresh=true", doc);
    good(
        &s,
        "PUT",
        "/_snapshot/r/s?wait_for_completion=true",
        json!({"indices": "a"}),
    );
    let of = |index: &str| {
        let index = s.cat().indices[index].clone();
        let (seg, _) = index.shard_segments(0).remove(0);
        let (mut all, carried) = (seg.file_suffixes().unwrap(), seg.carried_suffixes().unwrap());
        all.sort();
        (all, carried)
    };
    let (all, carried) = of("a");
    assert!(all.len() > 4096, "{}", all.len());
    assert!(
        carried.len() < 10 && carried.contains(&"pack".to_string()),
        "{carried:?}"
    );
    let v: J = crate::jsonin::from_slice(&st.get("snap-s.json").unwrap().unwrap()).unwrap();
    let files = v["payload"]["a"]["shards"][0]["segs"][0]["files"]
        .as_array()
        .unwrap()
        .len();
    assert_eq!(files, carried.len());
    let body = json!({"indices": "a", "rename_pattern": "a", "rename_replacement": "b"});
    good(&s, "POST", "/_snapshot/r/s/_restore?wait_for_completion=true", body);
    assert_eq!(of("b"), (all, carried));
    assert_eq!(contents(&s, "b"), contents(&s, "a"));
    let q = json!({"query": {"bool": {"filter": [{"term": {"f.k4499": "v"}}, {"match": {"t": "words"}}, {"term": {"n": 7}}]}}});
    assert_eq!(good(&s, "GET", "/b/_count", q)["count"], 1);
}

// ------------------------------------------------------------------ the API

#[test]
fn snapshot_api_on_a_single_node() {
    let (d, rd) = (Dir::new("api"), Dir::new("repo"));
    let s = server(&d.0);
    let reg = Reg::new(fs(&rd.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    assert_eq!(good(&s, "GET", "/_snapshot/r", J::Null)["r"]["type"], "test");
    good(
        &s,
        "PUT",
        "/a",
        json!({"settings": {"number_of_shards": 2, "index.refresh_interval": "-1", "analysis": {"analyzer": {"x": {"type": "custom", "tokenizer": "whitespace"}}}},
               "mappings": {"properties": {"v": {"type": "keyword"}, "t": {"type": "text", "analyzer": "x"}}},
               "aliases": {"al": {"filter": {"term": {"v": "one"}}}}}),
    );
    bulk(&s, "a", 0..300, "one");
    bulk(&s, "b", 0..10, "one");
    good(&s, "PUT", "/_ingest/pipeline/p", json!({"processors": []}));
    good(&s, "PUT", "/_template/old", json!({"index_patterns": ["zz-*"]}));

    // nothing was refreshed: the documents are in the snapshot all the same, and not in searches
    let hits = |i: &str| {
        good(&s, "GET", &format!("/{i}/_count"), J::Null)["count"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(hits("a"), 0);
    let r = good(
        &s,
        "PUT",
        "/_snapshot/r/one?wait_for_completion=true",
        json!({"metadata": {"by": "me"}}),
    );
    let i = &r["snapshot"];
    assert_eq!(
        (i["state"].as_str(), &i["indices"]),
        (Some("SUCCESS"), &json!(["a", "b"]))
    );
    assert_eq!(i["shards"], json!({"total": 3, "failed": 0, "successful": 3}));
    assert_eq!(i["metadata"], json!({"by": "me"}));
    let keys: Vec<&String> = i.as_object().unwrap().keys().collect();
    assert_eq!(
        keys,
        [
            "snapshot",
            "uuid",
            "repository",
            "version_id",
            "version",
            "indices",
            "data_streams",
            "include_global_state",
            "metadata",
            "state",
            "start_time",
            "start_time_in_millis",
            "end_time",
            "end_time_in_millis",
            "duration_in_millis",
            "failures",
            "shards",
            "feature_states"
        ]
    );
    assert_eq!(hits("a"), 0);
    assert!(good(&s, "GET", "/_snapshot/r", J::Null)["r"]["uuid"].is_string());

    // errors
    let name = |e: (u16, String, String)| (e.0, e.1);
    let e = bad(&s, "PUT", "/_snapshot/r/one", J::Null);
    assert_eq!((e.0, e.1.as_str()), (400, "snapshot_name_already_in_use_exception"));
    assert!(e.2.ends_with("snapshot with the same name already exists"));
    assert_eq!(
        name(bad(&s, "PUT", "/_snapshot/r/Bad", J::Null)),
        (400, "invalid_snapshot_name_exception".into())
    );
    assert_eq!(
        name(bad(&s, "PUT", "/_snapshot/no/x", J::Null)),
        (404, "repository_missing_exception".into())
    );
    assert_eq!(
        name(bad(&s, "GET", "/_snapshot/r/none", J::Null)),
        (404, "snapshot_missing_exception".into())
    );
    assert_eq!(
        name(bad(&s, "DELETE", "/_snapshot/r/none", J::Null)),
        (404, "snapshot_missing_exception".into())
    );
    assert_eq!(
        name(bad(&s, "PUT", "/_snapshot/r/x", json!({"indices": "nope"}))),
        (404, "index_not_found_exception".into())
    );
    assert_eq!(
        name(bad(&s, "POST", "/_snapshot/r/one/_restore", json!({"bogus": 1}))),
        (400, "illegal_argument_exception".into())
    );
    for (m, p) in [
        ("POST", "/_snapshot/r/_analyze?register_operation_count=100001"),
        ("POST", "/_snapshot/r/one/_mount"),
    ] {
        assert!(bad(&s, m, p, J::Null).2.contains("not supported by this server"), "{p}");
    }
    assert!(bad(&s, "PUT", "/_snapshot/r/x", json!({"feature_states": ["geoip"]}))
        .2
        .contains("not supported"));
    assert!(good(&s, "GET", "/_snapshot/r/none*", J::Null)["snapshots"]
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(
        good(&s, "GET", "/_snapshot/r/none?ignore_unavailable=true", J::Null)["total"],
        0
    );

    // a second one, of part of the indices, without waiting
    bulk(&s, "a", 100..150, "two");
    assert_eq!(
        good(
            &s,
            "PUT",
            "/_snapshot/r/two",
            json!({"indices": ["a", "zz"], "ignore_unavailable": true, "include_global_state": false})
        ),
        json!({"accepted": true})
    );
    let end = Instant::now() + Duration::from_secs(20);
    while states(&s, "r").get("two").map(String::as_str) != Some("SUCCESS") {
        assert!(Instant::now() < end);
        std::thread::sleep(Duration::from_millis(5));
    }
    let list = |q: &str| -> Vec<String> {
        good(&s, "GET", &format!("/_snapshot/r/{q}"), J::Null)["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x["snapshot"].as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(list("*"), ["one", "two"]);
    assert_eq!(list("*?order=desc"), ["two", "one"]);
    assert_eq!(list("*?sort=index_count"), ["two", "one"]);
    assert_eq!(list("*,-one"), ["two"]);
    assert!(list("_current").is_empty());
    let page = good(&s, "GET", "/_snapshot/r/*?size=1&sort=name", J::Null);
    assert_eq!((page["total"].as_u64(), page["remaining"].as_u64()), (Some(2), Some(1)));
    let next = page["next"].as_str().unwrap().replace('=', "");
    let page = good(
        &s,
        "GET",
        &format!("/_snapshot/r/*?size=1&sort=name&after={next}"),
        J::Null,
    );
    assert_eq!(
        (page["snapshots"][0]["snapshot"].as_str(), page["remaining"].as_u64()),
        (Some("two"), Some(0))
    );
    assert!(page["next"].is_null());
    // (it is in the repository a moment before it is no longer one that runs)
    let mut st = good(&s, "GET", "/_snapshot/r/two/_status", J::Null);
    while st["snapshots"][0]["state"] == "STARTED" {
        std::thread::sleep(std::time::Duration::from_millis(10));
        st = good(&s, "GET", "/_snapshot/r/two/_status", J::Null);
    }
    let st = &st["snapshots"][0];
    assert_eq!(
        (st["state"].as_str(), st["shards_stats"]["done"].as_u64()),
        (Some("SUCCESS"), Some(2))
    );
    let (inc, all) = (
        &st["stats"]["incremental"]["file_count"],
        &st["stats"]["total"]["file_count"],
    );
    assert!(inc.as_u64().unwrap() > 0 && inc.as_u64() < all.as_u64(), "{inc} {all}");
    let cat = s.handle(&Request {
        method: "GET".into(),
        path: "/_cat/snapshots/r".into(),
        query: vec![("h".into(), "id,repository,status,total_shards".into())],
        headers: vec![],
        body: vec![],
    });
    let text = String::from_utf8(cat.body).unwrap();
    let words: Vec<Vec<&str>> = text.lines().map(|l| l.split_whitespace().collect()).collect();
    assert_eq!(words, [["one", "r", "SUCCESS", "3"], ["two", "r", "SUCCESS", "2"]]);

    // restore
    let want = contents(&s, "a");
    let e = bad(&s, "POST", "/_snapshot/r/two/_restore", J::Null);
    assert_eq!((e.0, e.1.as_str()), (500, "snapshot_restore_exception"));
    assert!(e.2.contains("an open index with same name already exists"), "{}", e.2);
    assert_eq!(restored(&s, "r", "two", "a"), want);
    let old = restored(&s, "r", "one", "a");
    assert_eq!((old.len(), &old["120"]["v"]), (300, &json!("one")));
    good(&s, "DELETE", "/a,b", J::Null);
    good(&s, "DELETE", "/_ingest/pipeline/p", J::Null);
    good(&s, "DELETE", "/_template/old", J::Null);
    let r = good(
        &s,
        "POST",
        "/_snapshot/r/one/_restore?wait_for_completion=true",
        json!({"include_global_state": true, "index_settings": {"index.number_of_replicas": 0}, "ignore_index_settings": ["index.refresh_interval"]}),
    );
    assert_eq!(
        r,
        json!({"snapshot": {"snapshot": "one", "indices": ["a", "b"], "shards": {"total": 3, "failed": 0, "successful": 3}}})
    );
    good(&s, "GET", "/_ingest/pipeline/p", J::Null);
    good(&s, "GET", "/_template/old", J::Null);
    let set = good(&s, "GET", "/a/_settings", J::Null)["a"]["settings"]["index"].clone();
    assert_eq!(
        (&set["number_of_replicas"], &set["refresh_interval"]),
        (&json!("0"), &J::Null)
    );
    assert_eq!(set["analysis"]["analyzer"]["x"]["tokenizer"], "whitespace");
    // the alias came with its filter
    good(&s, "POST", "/a/_doc/new?refresh=true", json!({"v": "two"}));
    assert_eq!((hits("a"), hits("al")), (301, 300));

    // the restored catalog is on disk already: a server started now has it
    let again = server(&d.0);
    assert_eq!(contents(&again, "b").len(), 10);
    drop(again);

    good(&s, "DELETE", "/_snapshot/r/one,two", J::Null);
    let st = fs(&rd.0);
    assert!(st.list("blobs/").unwrap().is_empty());
    no_garbage(&*st);
    assert_eq!(
        good(&s, "POST", "/_snapshot/r/_cleanup", J::Null),
        json!({"results": {"deleted_bytes": 0, "deleted_blobs": 0}})
    );
    good(&s, "POST", "/_snapshot/r/_verify", J::Null);
    good(&s, "DELETE", "/_snapshot/r", J::Null);
    assert_eq!(bad(&s, "GET", "/_snapshot/r", J::Null).0, 404);
}

#[test]
fn data_streams_and_partial_requests() {
    let (d, rd) = (Dir::new("ds"), Dir::new("repo"));
    let s = server(&d.0);
    let reg = Reg::new(fs(&rd.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(
        &s,
        "PUT",
        "/_index_template/t",
        json!({"index_patterns": ["logs-*"], "data_stream": {}}),
    );
    good(
        &s,
        "POST",
        "/logs-x/_doc?refresh=true",
        json!({"@timestamp": "2026-12-14T00:00:00Z", "m": 1}),
    );
    bulk(&s, "other", 0..5, "x");
    let r = good(
        &s,
        "PUT",
        "/_snapshot/r/s?wait_for_completion=true",
        json!({"indices": "logs-*"}),
    );
    assert_eq!(r["snapshot"]["data_streams"], json!(["logs-x"]));
    assert_eq!(r["snapshot"]["indices"].as_array().unwrap().len(), 1);
    assert!(bad(&s, "POST", "/_snapshot/r/s/_restore", J::Null)
        .2
        .contains("already exists"));
    good(&s, "DELETE", "/_data_stream/logs-x", J::Null);
    good(&s, "POST", "/_snapshot/r/s/_restore?wait_for_completion=true", J::Null);
    let n = || good(&s, "GET", "/logs-x/_count", J::Null)["count"].clone();
    assert_eq!(n(), 1);
    good(
        &s,
        "POST",
        "/logs-x/_doc?refresh=true",
        json!({"@timestamp": "2026-12-14T00:00:01Z", "m": 2}),
    );
    assert_eq!(n(), 2);
}

#[test]
fn unchanged_segments_are_copied_once() {
    let (d, rd) = (Dir::new("inc"), Dir::new("repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..200, "one");
    let copied = |snap: &str| {
        good(
            &s,
            "PUT",
            &format!("/_snapshot/r/{snap}?wait_for_completion=true"),
            J::Null,
        );
        let v: J = crate::jsonin::from_slice(&st.get(&snaprepo::snap_key(snap)).unwrap().unwrap()).unwrap();
        (
            v["stats"]["files_copied"].as_u64().unwrap(),
            v["stats"]["files_reused"].as_u64().unwrap(),
        )
    };
    let first = copied("s1").0;
    assert!(first > 0);
    assert_eq!(copied("s2"), (0, first));
    // only deleted rows changed: no file is copied
    good(&s, "DELETE", "/a/_doc/5", J::Null);
    assert_eq!(copied("s3"), (0, first));
    bulk(&s, "a", 200..210, "two");
    let (c, r) = copied("s4");
    assert!(c > 0 && r == first, "{c} {r}");
    // a restored index is another index with the same segments: they are recognised by content
    let want = contents(&s, "a");
    good(&s, "DELETE", "/a", J::Null);
    good(&s, "POST", "/_snapshot/r/s4/_restore?wait_for_completion=true", J::Null);
    assert_eq!(copied("s5").0, 0);
    // the first snapshot goes; what the others use stays
    good(&s, "DELETE", "/_snapshot/r/s1,s2,s4", J::Null);
    no_garbage(&*st);
    assert_eq!(restored(&s, "r", "s3", "a").len(), 199);
    assert_eq!(restored(&s, "r", "s5", "a"), want);
    good(&s, "DELETE", "/_snapshot/r/*", J::Null);
    assert!(st.list("blobs/").unwrap().is_empty());
}

#[test]
fn retention_drops_the_oldest_not_the_first_by_name() {
    let (d, rd) = (Dir::new("keep"), Dir::new("repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    let mut def = reg.def();
    def["settings"]["max_snapshots"] = json!(2);
    good(&s, "PUT", "/_snapshot/r", def);
    for (n, name) in ["c", "b", "a"].iter().enumerate() {
        bulk(&s, "i", n * 10..n * 10 + 10, "x");
        good(
            &s,
            "PUT",
            &format!("/_snapshot/r/{name}?wait_for_completion=true"),
            J::Null,
        );
        std::thread::sleep(Duration::from_millis(3));
    }
    assert_eq!(states(&s, "r").into_keys().collect::<Vec<_>>(), ["a", "b"]);
    no_garbage(&*st);
    assert_eq!(restored(&s, "r", "a", "i").len(), 30);
}

#[test]
fn failed_snapshots_do_not_push_out_the_good_ones() {
    let (d, rd) = (Dir::new("keepgood"), Dir::new("repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    let mut def = reg.def();
    def["settings"]["max_snapshots"] = json!(2);
    good(&s, "PUT", "/_snapshot/r", def);
    let take = |name: &str| {
        good(
            &s,
            "PUT",
            &format!("/_snapshot/r/{name}?wait_for_completion=true"),
            J::Null,
        );
        std::thread::sleep(Duration::from_millis(3));
    };
    bulk(&s, "i", 0..10, "x");
    take("g1");
    take("g2");
    for f in ["f1", "f2", "f3"] {
        let doc = json!({"snapshot": f, "uuid": f, "state": "FAILED", "payload": {},
            "start_time_in_millis": crate::util::now_ms()});
        st.put(&crate::snaprepo::snap_key(f), doc.to_string().as_bytes())
            .unwrap();
        std::thread::sleep(Duration::from_millis(3));
    }
    take("g3");
    assert_eq!(
        states(&s, "r").into_keys().collect::<Vec<_>>(),
        ["f1", "f2", "f3", "g2", "g3"]
    );
    take("g4");
    assert_eq!(states(&s, "r").into_keys().collect::<Vec<_>>(), ["g3", "g4"]);
}

// ------------------------------------------------------------------ a point in time

/// One writer makes a known sequence of changes while snapshots are taken, the shard is refreshed and merged,
/// and older snapshots are deleted. Every snapshot must be the state after some prefix of the sequence, not
/// shorter than what was acknowledged before the request (a prefix of operations, not of bulk requests).
#[test]
fn a_snapshot_is_one_moment_of_the_shard() {
    let (d, rd) = (Dir::new("pit"), Dir::new("repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(
        &s,
        "PUT",
        "/a",
        json!({"settings": {"number_of_shards": 1, "refresh_interval": "-1"}}),
    );
    // step i is three operations: document i is written; document i-20 is written again with v = "new"; document
    // i-40 is deleted. The state after `steps` whole steps and `ops` operations of the next one:
    let state = |steps: usize, ops: usize| -> BTreeMap<String, J> {
        let written = steps + (ops > 0) as usize;
        let renewed = steps + (ops > 1) as usize;
        (0..written)
            .filter(|i| i + 40 >= steps)
            .map(|i| {
                (
                    i.to_string(),
                    json!({"v": if i + 20 < renewed { "new" } else { "old" }}),
                )
            })
            .collect()
    };
    let (acked, stop) = (AtomicU64::new(0), AtomicBool::new(false));
    rdb_common::thread::scope(|sc| {
        sc.spawn(|| {
            let mut i = 0usize;
            while !stop.load(Ordering::SeqCst) {
                // (a bulk request is not atomic, here as in Elasticsearch: its operations are, in order)
                let mut b = format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"v\":\"old\"}}\n");
                if i >= 20 {
                    b.push_str(&format!(
                        "{{\"index\":{{\"_id\":\"{}\"}}}}\n{{\"v\":\"new\"}}\n",
                        i - 20
                    ));
                }
                if i >= 40 {
                    b.push_str(&format!("{{\"delete\":{{\"_id\":\"{}\"}}}}\n", i - 40));
                }
                good(&s, "POST", "/a/_bulk", J::String(b));
                i += 1;
                acked.store(i as u64, Ordering::SeqCst);
            }
        });
        sc.spawn(|| {
            let mut n = 0;
            while !stop.load(Ordering::SeqCst) {
                good(&s, "POST", "/a/_refresh", J::Null);
                n += 1;
                if n % 5 == 0 {
                    good(&s, "POST", "/a/_forcemerge?max_num_segments=1", J::Null);
                }
                std::thread::sleep(Duration::from_millis(3));
            }
        });
        // (also when an assertion fails: the scope waits for its threads)
        struct Stop<'a>(&'a AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let _stop = Stop(&stop);
        let begun = std::time::Instant::now();
        while acked.load(Ordering::SeqCst) < 100 {
            assert!(begun.elapsed().as_secs() < 120, "the writer does not get on");
            std::thread::sleep(Duration::from_millis(1));
        }
        for n in 0..25 {
            let before = acked.load(Ordering::SeqCst) as usize;
            good(
                &s,
                "PUT",
                &format!("/_snapshot/r/s{n}?wait_for_completion=true"),
                json!({"indices": "a"}),
            );
            let after = acked.load(Ordering::SeqCst) as usize + 1;
            let got = restored(&s, "r", &format!("s{n}"), "a");
            let at = (before..=after).find(|k| (0..3).any(|ops| state(*k, ops) == got));
            assert!(
                at.is_some(),
                "snapshot {n} is no state between steps {before} and {after}: {got:?}"
            );
            if n >= 3 {
                good(&s, "DELETE", &format!("/_snapshot/r/s{}", n - 3), J::Null);
            }
        }
        stop.store(true, Ordering::SeqCst);
    });
    no_garbage(&*st);
}

/// The index is deleted, merged and written to after the capture and before the copy.
#[test]
fn files_stay_until_they_are_copied() {
    let (d, rd) = (Dir::new("pin"), Dir::new("repo"));
    let s = server(&d.0);
    let (st, gate) = gated(fs(&rd.0));
    let reg = Reg::new(st);
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..2000, "one");
    good(&s, "POST", "/a/_refresh", J::Null);
    bulk(&s, "a", 2000..2500, "one");
    let want = contents(&s, "a");
    good(&s, "PUT", "/_snapshot/r/s", json!({"partial": true}));
    bulk(&s, "a", 0..300, "two");
    good(&s, "POST", "/a/_forcemerge?max_num_segments=1", J::Null);
    let cur = good(&s, "GET", "/_snapshot/r/_current", J::Null);
    assert_eq!(cur["snapshots"][0]["state"], "IN_PROGRESS");
    let run = good(&s, "GET", "/_snapshot/_status", J::Null);
    assert_eq!(run["snapshots"][0]["state"], "STARTED");
    assert_eq!(
        bad(&s, "DELETE", "/_snapshot/r", J::Null).1,
        "repository_conflict_exception"
    );
    assert!(bad(&s, "PUT", "/_snapshot/r/s", J::Null)
        .2
        .ends_with("already in-progress"));
    // `partial` allows the deletion
    good(&s, "DELETE", "/a", J::Null);
    gate.store(true, Ordering::SeqCst);
    let end = Instant::now() + Duration::from_secs(60);
    while states(&s, "r")["s"] == "IN_PROGRESS" {
        assert!(Instant::now() < end);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(states(&s, "r")["s"], "SUCCESS");
    assert_eq!(restored(&s, "r", "s", "a"), want);
}

#[test]
fn deleting_a_running_snapshot_aborts_it() {
    let (d, d2, rd) = (Dir::new("abort"), Dir::new("abort2"), Dir::new("repo"));
    let (s, other) = (server(&d.0), server(&d2.0));
    let (st, gate) = gated(fs(&rd.0));
    let reg = Reg::new(st.clone());
    let mut def = reg.def();
    def["settings"]["max_snapshot_bytes_per_sec"] = json!("20kb");
    good(&s, "PUT", "/_snapshot/r", def.clone());
    good(&other, "PUT", "/_snapshot/r", def);
    bulk(&s, "a", 0..3000, "one");
    for by in [&s, &other] {
        gate.store(false, Ordering::SeqCst);
        good(&s, "PUT", "/_snapshot/r/s", J::Null);
        assert_eq!(bad(&s, "DELETE", "/a", J::Null).1, "snapshot_in_progress_exception");
        gate.store(true, Ordering::SeqCst);
        let t = Instant::now();
        good(by, "DELETE", "/_snapshot/r/s", J::Null);
        assert!(t.elapsed() < Duration::from_secs(20));
        assert!(states(&s, "r").is_empty());
        // the thread that made it removes its files (it may have none yet, and still take the lock to look)
        let end = Instant::now() + Duration::from_secs(20);
        while crate::snapshot::in_flight(&s) > 0 {
            assert!(Instant::now() < end);
            std::thread::sleep(Duration::from_millis(10));
        }
        no_garbage(&*st);
    }
    good(&s, "DELETE", "/a", J::Null);
}

// ------------------------------------------------------------------ crashes

/// Kills a server at every operation on the repository while it creates a snapshot, and while it deletes one.
#[test]
fn a_crash_at_any_step_leaves_the_repository_usable() {
    let d = Dir::new("crash");
    let s = server(&d.0);
    bulk(&s, "a", 0..120, "one");
    let one = contents(&s, "a");
    // (the same data for every round: the second snapshot has one new segment)
    let base = Dir::new("base");
    let reg = Reg::new(fs(&base.0));
    good(&s, "PUT", "/_snapshot/base", reg.def());
    good(&s, "PUT", "/_snapshot/base/s1?wait_for_completion=true", J::Null);
    bulk(&s, "a", 100..140, "two");
    let two = contents(&s, "a");
    let copy_dir = |to: &Path| {
        let (a, b) = (fs(&base.0), fs(to));
        for n in a.list("").unwrap() {
            b.put(&n, &a.get(&n).unwrap().unwrap()).unwrap();
        }
    };
    let checker_dir = Dir::new("crash2");
    let checker = server(&checker_dir.0);
    for what in ["create", "delete"] {
        for applied in [false, true] {
            let mut n = 0;
            loop {
                let rd = Dir::new("repo");
                copy_dir(&rd.0);
                let dying = Dying::new(fs(&rd.0));
                let reg = Reg::new(dying.clone());
                good(&s, "PUT", "/_snapshot/r", reg.def());
                if what == "delete" {
                    good(&s, "PUT", "/_snapshot/r/s2?wait_for_completion=true", J::Null);
                }
                dying.arm(n, applied);
                let (status, _) = match what {
                    "create" => call(&s, "PUT", "/_snapshot/r/s2?wait_for_completion=true", J::Null),
                    _ => call(&s, "DELETE", "/_snapshot/r/s1", J::Null),
                };
                let died = dying.dead();
                let at = format!("{what}, operation {n}, applied {applied}");

                // another server, after the crash
                let st = fs(&rd.0);
                let reg2 = Reg::new(st.clone());
                good(&checker, "PUT", "/_snapshot/r", reg2.def());
                let now = states(&checker, "r");
                if what == "create" {
                    assert_eq!(now["s1"], "SUCCESS", "{at}");
                    assert_eq!(restored(&checker, "r", "s1", "a"), one, "{at}");
                    if status < 300 {
                        assert_eq!(now["s2"], "SUCCESS", "{at}");
                    }
                    if now.get("s2").is_some_and(|x| x == "SUCCESS") {
                        assert_eq!(restored(&checker, "r", "s2", "a"), two, "{at}");
                    }
                } else {
                    assert_eq!(restored(&checker, "r", "s2", "a"), two, "{at}");
                }
                // once the dead server is known to be dead, its name is free and its garbage is collected
                age(&*st);
                // (until then the snapshot it was deleting is not restored: it may still go)
                if what != "create" && now.contains_key("s1") {
                    assert_eq!(restored(&checker, "r", "s1", "a"), one, "{at}");
                }
                if now.get("s2").is_none_or(|x| x != "SUCCESS") {
                    let r = call(&checker, "PUT", "/_snapshot/r/s2?wait_for_completion=true", J::Null);
                    assert_eq!(r.0, 200, "{at}: {}", r.1);
                }
                good(&checker, "PUT", "/_snapshot/r/s3?wait_for_completion=true", J::Null);
                good(&checker, "DELETE", "/_snapshot/r/s3", J::Null);
                no_garbage(&*st);
                if what == "create" {
                    assert_eq!(restored(&checker, "r", "s1", "a"), one, "{at}");
                }
                if !died {
                    assert!(n > 10, "{at}: the test killed nothing");
                    break;
                }
                n += 1;
            }
        }
    }
}

#[test]
fn a_restarted_server_removes_what_it_left() {
    let (d, rd) = (Dir::new("own"), Dir::new("repo"));
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    {
        let s = server(&d.0);
        good(&s, "PUT", "/_snapshot/r", reg.def());
        let me = crate::snapshot::identity(&s);
        let left = json!({"snapshot": "x", "state": "IN_PROGRESS", "uuid": "u1", "server": me.server, "run": me.run,
                          "heartbeat_ms": util::now_ms() as u64});
        st.put("snap-x.json", left.to_string().as_bytes()).unwrap();
        let mut foreign = left.clone();
        (foreign["server"], foreign["snapshot"]) = (json!("someone"), json!("y"));
        st.put("snap-y.json", foreign.to_string().as_bytes()).unwrap();
        st.put("blobs/u~u1_0_seg-1.seg", b"x").unwrap();
    }
    let s = server(&d.0);
    // (without a cluster it ends after its first round)
    crate::snapshot::janitor(&s, &AtomicBool::new(false));
    assert_eq!(st.head("snap-x.json").unwrap(), None);
    // the marker of another server may be alive: it stays, and so do the files
    assert!(st.head("snap-y.json").unwrap().is_some());
    assert_eq!(st.list("blobs/").unwrap().len(), 1);
}

/// The repository fails at every step of a restore: no index appears and no file stays.
#[test]
fn a_restore_is_all_or_nothing() {
    let (d, rd) = (Dir::new("res"), Dir::new("repo"));
    let s = server(&d.0);
    let dying = Dying::new(fs(&rd.0));
    let reg = Reg::new(dying.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..50, "one");
    bulk(&s, "b", 0..50, "one");
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    good(&s, "DELETE", "/a,b", J::Null);
    let files = || -> BTreeSet<String> {
        let l = s.storage.list("").unwrap();
        l.into_iter().filter(|f| f.contains("/")).collect()
    };
    let before = files();
    let mut n = 0;
    loop {
        dying.arm(n, false);
        let (status, v) = call(&s, "POST", "/_snapshot/r/s/_restore?wait_for_completion=true", J::Null);
        if status < 300 {
            break;
        }
        assert!(s.cat().indices.is_empty(), "{n}: {v}");
        assert_eq!(files(), before, "{n}");
        n += 1;
        assert!(n < 10_000, "it fails without a failure of the repository: {v}");
    }
    assert!(n > 5, "{n}");
    assert_eq!((contents(&s, "a").len(), contents(&s, "b").len()), (50, 50));
}

/// A closed index is replaced by the one of the snapshot (recorded from Elasticsearch 9.5.7); the files of the old one go.
#[test]
fn a_restore_takes_the_place_of_a_closed_index() {
    let (d, rd) = (Dir::new("resclosed"), Dir::new("repo"));
    let s = server(&d.0);
    let reg = Reg::new(fs(&rd.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..50, "one");
    good(&s, "PUT", "/a/_alias/then", J::Null);
    let two = json!({"settings": {"number_of_shards": 2}});
    good(&s, "PUT", "/two", two);
    good(&s, "POST", "/two/_close", J::Null);
    // (a wildcard of a snapshot stands for closed indices, too, unless it is told otherwise)
    let taken = |snap: &str, body: J| {
        let r = good(
            &s,
            "PUT",
            &format!("/_snapshot/r/{snap}?wait_for_completion=true"),
            body,
        );
        let mut l: Vec<String> = serde_json::from_value(r["snapshot"]["indices"].clone()).unwrap();
        l.sort();
        l
    };
    assert_eq!(taken("s", J::Null), ["a", "two"]);
    assert_eq!(
        taken("open", json!({"indices": "*", "expand_wildcards": "open"})),
        ["a"]
    );
    assert_eq!(
        taken("closed", json!({"indices": "*", "expand_wildcards": "closed"})),
        ["two"]
    );
    bulk(&s, "a", 50..70, "two");
    good(&s, "POST", "/a/_close", J::Null);
    good(&s, "DELETE", "/a/_alias/then", J::Null);
    good(&s, "PUT", "/a/_alias/now", J::Null);
    let restore = "/_snapshot/r/s/_restore?wait_for_completion=true";
    let e = bad(
        &s,
        "POST",
        restore,
        json!({"indices": "a", "rename_pattern": "a", "rename_replacement": "two"}),
    );
    assert_eq!(e.0, 500);
    let why = "cannot restore index [two] with [2] shards from a snapshot of index [a] with [1] shards";
    assert!(e.2.contains(why), "{}", e.2);
    let old = s.cat().indices["a"].uuid.clone();
    good(&s, "POST", restore, json!({"indices": "a", "include_aliases": false}));
    assert_eq!(contents(&s, "a").len(), 50);
    let names = |s: &Server| -> Vec<String> { s.cat().aliases.keys().cloned().collect() };
    assert_eq!(names(&s), ["now"]);
    // (as after its deletion: two small descriptions stay)
    let left = s.storage.list(&old).unwrap();
    let left: Vec<_> = left.iter().filter(|f| f.contains("/seg-")).collect();
    assert!(left.is_empty(), "the files of the closed index stayed: {left:?}");
    good(&s, "POST", "/a/_close", J::Null);
    good(&s, "POST", restore, json!({"indices": "a,two"}));
    assert_eq!(names(&s), ["then"]);
    assert_eq!(contents(&s, "a").len(), 50);
    assert!(!s.cat().indices["two"].is_closed(), "what is restored is open");
}

/// The settings of a request are held to the limits of a new index, and what is refused leaves the closed one.
#[test]
fn a_restore_makes_no_more_replicas_than_an_index_may_have() {
    let (d, rd) = (Dir::new("resreplicas"), Dir::new("repo"));
    let s = server(&d.0);
    let reg = Reg::new(fs(&rd.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..5, "one");
    good(&s, "PUT", "/a/_alias/then", J::Null);
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    good(&s, "POST", "/a/_close", J::Null);
    let uuid = s.cat().indices["a"].uuid.clone();
    let restore = "/_snapshot/r/s/_restore?wait_for_completion=true";
    let with = |n: u32| json!({"indices": "a", "index_settings": {"index.number_of_replicas": n}});
    let e = bad(&s, "POST", restore, with(3500));
    assert!(e.2.contains("[3500] replicas"), "{}", e.2);
    assert_eq!(s.cat().indices["a"].uuid, uuid);
    assert!(s.cat().aliases.contains_key("then"));
    good(&s, "POST", restore, with(64));
    assert_eq!(contents(&s, "a").len(), 5);
    // the names of views are taken, too
    good(&s, "PUT", "/_query/view/v", json!({"query": "ROW a = 1"}));
    let to = |what: &str, to: &str| json!({"indices": "a", "rename_pattern": what, "rename_replacement": to});
    assert!(bad(&s, "POST", restore, to("a", "v"))
        .2
        .contains("already exists as an ESQL view"));
}

/// The process is killed while it restores: the next start removes the files.
#[test]
fn a_restore_cut_short_is_removed_at_the_next_start() {
    let d = Dir::new("cut");
    let uuid = {
        let s = server(&d.0);
        bulk(&s, "a", 0..20, "one");
        good(&s, "POST", "/a/_refresh", J::Null);
        s.save_catalog().unwrap();
        s.storage.put_atomic("restoring/deadbeef", b"{}").unwrap();
        s.storage.put("deadbeef/0/seg-1.seg", b"half").unwrap();
        // killed between the write of the catalog and the removal of the note
        let uuid = s.cat().indices["a"].uuid.clone();
        s.storage.put_atomic(&format!("restoring/{uuid}"), b"{}").unwrap();
        // (a killed process does not drop its segments)
        std::mem::forget(s);
        uuid
    };
    let s = server(&d.0);
    assert!(s.storage.list("deadbeef").unwrap_or_default().is_empty());
    assert!(s.storage.list("restoring").unwrap_or_default().is_empty());
    assert_eq!(s.cat().indices["a"].uuid, uuid);
    assert_eq!(contents(&s, "a").len(), 20);
}

// ------------------------------------------------------------------ damage

#[test]
fn damaged_and_missing_files_are_reported() {
    let (d, rd) = (Dir::new("dmg"), Dir::new("repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..50, "one");
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    let want = contents(&s, "a");
    good(&s, "DELETE", "/a", J::Null);
    let restore = || call(&s, "POST", "/_snapshot/r/s/_restore?wait_for_completion=true", J::Null);
    for b in st.list("blobs/").unwrap() {
        let whole = st.get(&b).unwrap().unwrap();
        let mut flipped = whole.clone();
        let at = flipped.len() / 2;
        flipped[at] ^= 1;
        for (damage, why) in [
            (Some(flipped), "checksum mismatch"),
            (Some(whole[..whole.len() - 1].to_vec()), "bytes, the snapshot recorded"),
            (None, "missing blob"),
        ] {
            match damage {
                Some(x) => st.put(&b, &x).unwrap(),
                None => st.delete(&b).unwrap(),
            }
            let (status, v) = restore();
            let reason = v["error"]["reason"].as_str().unwrap_or("");
            assert_eq!(status, 500, "{v}");
            assert!(reason.contains(why) && reason.contains(&b), "{reason}");
            assert!(s.cat().indices.is_empty());
        }
        st.put(&b, &whole).unwrap();
    }
    assert_eq!(restore().0, 200);
    assert_eq!(contents(&s, "a"), want);
    // a description that cannot be read: the others are listed, it can be deleted, nothing else goes with it
    st.put("snap-bad.json", b"{ torn").unwrap();
    assert_eq!(states(&s, "r").len(), 1);
    assert_eq!(bad(&s, "GET", "/_snapshot/r/bad", J::Null).1, "snapshot_exception");
    good(&s, "DELETE", "/_snapshot/r/bad", J::Null);
    no_garbage(&*st);
    assert_eq!(restored(&s, "r", "s", "a"), want);
}

#[test]
fn a_shard_that_cannot_be_read_makes_the_snapshot_partial() {
    let (d, rd) = (Dir::new("part"), Dir::new("repo"));
    let s = server(&d.0);
    let reg = Reg::new(fs(&rd.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..50, "one");
    bulk(&s, "b", 0..50, "one");
    good(&s, "POST", "/_refresh", J::Null);
    let base = s.cat().indices["a"].shard_segments(0)[0].0.base.clone();
    std::fs::remove_file(d.0.join(format!("{base}.src"))).unwrap();
    let r = good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null)["snapshot"].clone();
    assert_eq!(
        (r["state"].as_str(), r["shards"]["failed"].as_u64()),
        (Some("PARTIAL"), Some(1))
    );
    assert_eq!(r["failures"][0]["index"], "a");
    let e = bad(
        &s,
        "POST",
        "/_snapshot/r/s/_restore",
        json!({"rename_pattern": "^", "rename_replacement": "r"}),
    );
    assert!(e.2.contains("wasn't fully snapshotted"), "{}", e.2);
    assert_eq!(restored(&s, "r", "s", "b").len(), 50);
    let r = good(
        &s,
        "POST",
        "/_snapshot/r/s/_restore?wait_for_completion=true",
        json!({"partial": true, "indices": "a", "rename_pattern": "^", "rename_replacement": "r"}),
    );
    assert_eq!(r["snapshot"]["shards"]["failed"], 1);
    assert!(contents(&s, "ra").is_empty());
}

fn packed_server(dir: &Path) -> Arc<Server> {
    let fs = rdb_format::storage::LocalFs::with_options(dir, false, false).unwrap();
    server_on(Arc::new(rdb_format::pack::PackFs::new(fs)), 256 << 20)
}

fn flip_a_byte(file: &Path) {
    let mut b = std::fs::read(file).unwrap();
    let at = b.len() / 2;
    b[at] ^= 1;
    std::fs::write(file, b).unwrap();
}

#[test]
fn a_file_changed_on_the_disk_does_not_get_into_a_good_snapshot() {
    let (d, rd) = (Dir::new("rot"), Dir::new("repo"));
    let reg = Reg::new(fs(&rd.0));
    let mut s = packed_server(&d.0);
    good(&s, "PUT", "/_snapshot/r", reg.def());
    for ext in ["seg", "src", "meta", "pack"] {
        bulk(&s, ext, 0..50, "one");
    }
    good(&s, "POST", "/_refresh", J::Null);
    // (of the files of a segment that was opened again the sums are known too)
    for again in [false, true] {
        if again {
            drop(s);
            s = packed_server(&d.0);
        }
        for ext in ["seg", "src", "meta", "pack"] {
            let base = s.cat().indices[ext].shard_segments(0)[0].0.base.clone();
            let file = d.0.join(format!("{base}.{ext}"));
            flip_a_byte(&file);
            let path = format!("/_snapshot/r/{ext}-{again}?wait_for_completion=true");
            let r = good(&s, "PUT", &path, J::Null)["snapshot"].clone();
            flip_a_byte(&file);
            assert_eq!(r["state"], "PARTIAL", "{ext}: {r}");
            assert_eq!(r["failures"][0]["index"], ext);
            let why = r["failures"][0]["reason"].as_str().unwrap();
            assert!(why.contains("checksum mismatch"), "{why}");
            good(&s, "DELETE", &format!("/_snapshot/r/{ext}-{again}"), J::Null);
        }
    }
    let r = good(&s, "PUT", "/_snapshot/r/whole?wait_for_completion=true", J::Null);
    assert_eq!(r["snapshot"]["state"], "SUCCESS", "{r}");
}

/// An index restored by a version that notes no sums: its files are compared once, not at every snapshot.
#[test]
fn a_restored_index_is_compared_with_the_repository_once() {
    let (d, rd) = (Dir::new("once"), Dir::new("repo"));
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    let uuid = {
        let s = packed_server(&d.0);
        good(&s, "PUT", "/_snapshot/r", reg.def());
        bulk(&s, "a", 0..50, "one");
        good(&s, "PUT", "/_snapshot/r/s1?wait_for_completion=true", J::Null);
        good(&s, "DELETE", "/a", J::Null);
        good(&s, "POST", "/_snapshot/r/s1/_restore?wait_for_completion=true", J::Null);
        let uuid = s.cat().indices["a"].uuid.clone();
        uuid
    };
    let path = d.0.join(format!("{uuid}/0/manifest.json"));
    let mut m: J = crate::jsonin::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    for f in m["segs"].as_array_mut().unwrap() {
        f["files"] = json!([]);
    }
    std::fs::write(&path, m.to_string()).unwrap();
    let s = packed_server(&d.0);
    let copied = |snap: &str| {
        let path = format!("/_snapshot/r/{snap}?wait_for_completion=true");
        good(&s, "PUT", &path, J::Null);
        let v: J = crate::jsonin::from_slice(&st.get(&snaprepo::snap_key(snap)).unwrap().unwrap()).unwrap();
        v["stats"]["files_copied"].as_u64().unwrap()
    };
    assert_eq!(copied("s2"), 0);
    // (were the files read, they would be found to differ and copied)
    let base = s.cat().indices["a"].shard_segments(0)[0].0.base.clone();
    flip_a_byte(&d.0.join(format!("{base}.src")));
    assert_eq!(copied("s3"), 0);
}

#[test]
fn an_index_that_cannot_be_opened_is_not_a_good_snapshot() {
    let (d, rd) = (Dir::new("shut"), Dir::new("repo"));
    let reg = Reg::new(fs(&rd.0));
    let uuid = {
        let s = server(&d.0);
        good(&s, "PUT", "/_snapshot/r", reg.def());
        bulk(&s, "a", 0..50, "one");
        good(&s, "POST", "/_flush", J::Null);
        let uuid = s.cat().indices["a"].uuid.clone();
        uuid
    };
    std::fs::write(d.0.join(format!("{uuid}/0/manifest.json")), "{").unwrap();
    let s = server(&d.0);
    let whole = call(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    assert_eq!(whole.0, 500, "{}", whole.1);
    let part = json!({"partial": true});
    let r = good(&s, "PUT", "/_snapshot/r/s2?wait_for_completion=true", part)["snapshot"].clone();
    assert_ne!(r["state"], "SUCCESS", "{r}");
    assert_eq!(r["shards"]["successful"], 0, "{r}");
}

// ------------------------------------------------------------------ several servers, versions, memory

/// Two servers create, delete and clean up in one repository at the same time.
#[test]
fn two_servers_share_a_repository() {
    let (d1, d2, rd) = (Dir::new("two1"), Dir::new("two2"), Dir::new("repo"));
    let servers = [server(&d1.0), server(&d2.0)];
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    for (k, s) in servers.iter().enumerate() {
        good(s, "PUT", "/_snapshot/r", reg.def());
        bulk(s, &format!("i{k}"), 0..60, "one");
    }
    let wins = AtomicU64::new(0);
    rdb_common::thread::scope(|sc| {
        for (k, s) in servers.iter().enumerate() {
            let wins = &wins;
            sc.spawn(move || {
                for n in 0..15 {
                    bulk(s, &format!("i{k}"), n * 3..n * 3 + 5, &format!("v{n}"));
                    // the same name on both: one of them gets it
                    if call(
                        s,
                        "PUT",
                        &format!("/_snapshot/r/same{n}?wait_for_completion=true"),
                        J::Null,
                    )
                    .0 == 200
                    {
                        wins.fetch_add(1, Ordering::SeqCst);
                    }
                    good(
                        s,
                        "PUT",
                        &format!("/_snapshot/r/own{k}-{n}?wait_for_completion=true"),
                        J::Null,
                    );
                    if n >= 2 {
                        let (c, v) = call(s, "DELETE", &format!("/_snapshot/r/own{k}-{}", n - 2), J::Null);
                        assert!(
                            c == 200 || v["error"]["type"] == "concurrent_snapshot_execution_exception",
                            "{v}"
                        );
                    }
                }
            });
        }
    });
    assert_eq!(wins.load(Ordering::SeqCst), 15);
    good(&servers[0], "POST", "/_snapshot/r/_cleanup", J::Null);
    no_garbage(&*st);
    for (name, state) in states(&servers[0], "r") {
        assert_eq!(state, "SUCCESS");
        let v = good(&servers[0], "GET", &format!("/_snapshot/r/{name}"), J::Null);
        let index = v["snapshots"][0]["indices"][0].as_str().unwrap().to_string();
        assert_eq!(restored(&servers[1], "r", &name, &index).len(), 60, "{name}");
    }
}

/// The description and the blob names as version 1.0.0 wrote them.
#[test]
fn snapshots_of_the_first_release_stay_readable() {
    let (d, rd) = (Dir::new("v1"), Dir::new("repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..80, "one");
    good(&s, "DELETE", "/a/_doc/7", J::Null);
    good(
        &s,
        "POST",
        "/_aliases",
        json!({"actions": [{"add": {"index": "a", "alias": "al"}}]}),
    );
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    let want = contents(&s, "a");
    let v: J = crate::jsonin::from_slice(&st.get("snap-s.json").unwrap().unwrap()).unwrap();
    let tag = format!("~{}", v["uuid"].as_str().unwrap());
    for b in st.list("blobs/").unwrap() {
        st.put(&b.replace(&tag, ""), &st.get(&b).unwrap().unwrap()).unwrap();
        st.delete(&b).unwrap();
    }
    let mut payload = v["payload"].clone();
    for sh in payload["a"]["shards"].as_array_mut().unwrap() {
        sh.as_object_mut().unwrap().remove("stats");
        for f in sh["segs"].as_array_mut().unwrap() {
            f["base"] = json!(f["base"].as_str().unwrap().replace(&tag, ""));
        }
    }
    let t = &v["start_time_in_millis"];
    let old = json!({"snapshot": "s", "uuid": v["uuid"], "repository": "r", "version_id": 9_050_799, "version": "9.5.7",
        "indices": ["a"], "data_streams": [], "include_global_state": true, "state": "SUCCESS",
        "start_time_in_millis": t, "end_time_in_millis": t, "duration_in_millis": 0, "failures": [],
        "shards": {"total": 1, "failed": 0, "successful": 1},
        "stats": {"files_copied": 1, "files_reused": 0, "bytes_copied": 1}, "payload": payload});
    st.put("snap-s.json", old.to_string().as_bytes()).unwrap();
    st.delete("repository.json").unwrap();

    assert_eq!(states(&s, "r")["s"], "SUCCESS");
    good(&s, "GET", "/_snapshot/r/s/_status", J::Null);
    assert_eq!(restored(&s, "r", "s", "a"), want);
    assert!(bad(
        &s,
        "POST",
        "/_snapshot/r/s/_restore",
        json!({"include_global_state": true, "indices": "x*"})
    )
    .2
    .contains("did not store it"));
    // its files are used by later snapshots, and go with the last one
    good(&s, "PUT", "/_snapshot/r/s2?wait_for_completion=true", J::Null);
    let v: J = crate::jsonin::from_slice(&st.get("snap-s2.json").unwrap().unwrap()).unwrap();
    assert_eq!(v["stats"]["files_copied"], 0);
    good(&s, "DELETE", "/_snapshot/r/s", J::Null);
    no_garbage(&*st);
    assert_eq!(restored(&s, "r", "s2", "a"), want);
}

#[test]
fn copy_buffers_are_part_of_the_memory_budget() {
    let (d, rd) = (Dir::new("mem"), Dir::new("repo"));
    let s = server_with(&d.0, 1 << 20);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/a/_doc/1?refresh=true", json!({"v": 1}));
    let (status, v) = call(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    assert_eq!(status, 429, "{v}");
    assert!(states(&s, "r").is_empty());
    no_garbage(&*st);
}

// ------------------------------------------------------------------ S3

pub(crate) const BUCKET: &str = "snaps";

#[derive(Default)]
pub(crate) struct FakeS3 {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    uploads: Mutex<BTreeMap<String, (String, BTreeMap<u32, Vec<u8>>)>>,
    requests: AtomicU64,
    refused: AtomicU64,
    /// every n-th request is answered with `SlowDown` (0 — none)
    pub(crate) throttle: AtomicU64,
    /// so many downloads are cut in the middle
    cut: AtomicU64,
    /// so many writes are done, but the connection closes without an answer
    lose: AtomicU64,
    /// so many completions are done, but the connection closes without an answer
    lose_complete: AtomicU64,
    /// so many requests were answered with `SlowDown`
    throttled: AtomicU64,
    /// so many completions fail inside a 200 answer
    fail_complete: AtomicU64,
    /// so many requests are refused as signed with a key that is not known (any more)
    stale_keys: AtomicU64,
    /// `If-None-Match` is ignored
    pub(crate) unconditional: AtomicBool,
    log: Mutex<Vec<String>>,
}

type Parts = (String, String, BTreeMap<String, String>, Vec<u8>);

/// One HTTP request: method, target, headers with lower-case names, body. `None` — the connection ended.
fn read_request(c: &std::net::TcpStream) -> Option<Parts> {
    // (requests are not pipelined: nothing is read ahead)
    let mut r = BufReader::new(c.try_clone().ok()?);
    let mut line = String::new();
    if r.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut it = line.split_whitespace();
    let (method, target) = (it.next()?.to_string(), it.next()?.to_string());
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    loop {
        let mut h = String::new();
        r.read_line(&mut h).ok()?;
        let Some((k, v)) = h.trim_end().split_once(':') else {
            break;
        };
        headers.insert(k.to_ascii_lowercase(), v.trim().to_string());
    }
    let len: usize = headers.get("content-length").and_then(|x| x.parse().ok()).unwrap_or(0);
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).ok()?;
    Some((method, target, headers, body))
}

fn decode(s: &str) -> String {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::new(), 0);
    while i < b.len() {
        if b[i] == b'%' {
            out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

/// The object name (from the JSON metadata part) and the bytes (the second part) of a multipart upload.
fn multipart_object(body: &[u8]) -> (String, Vec<u8>) {
    let line_end = body.windows(2).position(|w| w == b"\r\n").unwrap();
    let delim = [b"\r\n", &body[..line_end]].concat();
    let parts: Vec<&[u8]> = {
        let mut v = Vec::new();
        let mut rest = &body[line_end..];
        while let Some(p) = rest.windows(delim.len()).position(|w| w == delim.as_slice()) {
            v.push(&rest[..p]);
            rest = &rest[p + delim.len()..];
        }
        v
    };
    // each part (after its boundary line): headers, a blank line, content
    let content = |p: &[u8]| -> Vec<u8> {
        let at = p.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        p[at + 4..].to_vec()
    };
    let meta: serde_json::Value = crate::jsonin::from_slice(&content(parts[0]))
        .unwrap_or_else(|e| panic!("{e}: {:?}", String::from_utf8_lossy(body)));
    (meta["name"].as_str().unwrap().to_string(), content(parts[1]))
}

fn parse_query(q: &str) -> BTreeMap<String, String> {
    q.split('&')
        .filter(|x| !x.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (decode(k), decode(v))
        })
        .collect()
}

fn take(n: &AtomicU64) -> bool {
    n.try_update(Ordering::SeqCst, Ordering::SeqCst, |x| x.checked_sub(1))
        .is_ok()
}

impl FakeS3 {
    /// Whether it holds neither an object nor a part of one.
    pub(crate) fn is_empty(&self) -> bool {
        self.objects.lock().unwrap().is_empty() && self.uploads.lock().unwrap().is_empty()
    }

    fn start(secret: &str) -> (Arc<FakeS3>, String) {
        let me = Arc::new(FakeS3::default());
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let (m, secret) = (me.clone(), secret.to_string());
        rdb_common::thread::spawn(move || {
            for c in l.incoming().flatten() {
                let (m, secret) = (m.clone(), secret.clone());
                rdb_common::thread::spawn(move || while m.serve(&c, &secret).is_some() {});
            }
        });
        (me, format!("http://{addr}"))
    }

    /// One request of a connection; `None` — the connection ends.
    fn serve(&self, c: &std::net::TcpStream, secret: &str) -> Option<()> {
        let (method, target, headers, body) = read_request(c)?;
        let n = self.requests.fetch_add(1, Ordering::SeqCst) + 1;
        self.log.lock().unwrap().push(format!("{method} {target}"));
        let mut w = c;
        let mut answer = |status: &str, extra: &str, body: &[u8], sent: usize| -> Option<()> {
            let head = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n{extra}\r\n", body.len());
            w.write_all(head.as_bytes()).ok()?;
            if method != "HEAD" {
                w.write_all(&body[..sent.min(body.len())]).ok()?;
            }
            if sent < body.len() {
                let _ = c.shutdown(std::net::Shutdown::Both);
                return None;
            }
            Some(())
        };
        let all = usize::MAX;
        let error = |code: &str| {
            format!("<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>m</Message></Error>").into_bytes()
        };
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));

        // the signature, computed again from what arrived
        let auth = headers.get("authorization").cloned().unwrap_or_default();
        let names = auth
            .split("SignedHeaders=")
            .nth(1)
            .and_then(|x| x.split(',').next())
            .unwrap_or("")
            .to_string();
        let signed: Vec<(String, String)> = names
            .split(';')
            .map(|k| (k.to_string(), headers.get(k).cloned().unwrap_or_default()))
            .collect();
        use sha2::Digest;
        let sha = crate::s3::hex(&sha2::Sha256::digest(&body));
        let creds = crate::s3::Creds::new("test-access", secret, None);
        let date = headers.get("x-amz-date").cloned().unwrap_or_default();
        let complete = ["host", "x-amz-date", "x-amz-content-sha256"]
            .iter()
            .all(|k| names.split(';').any(|n| n == *k))
            && headers
                .keys()
                .filter(|k| k.starts_with("x-amz-"))
                .all(|k| names.split(';').any(|n| n == k));
        let valid = complete
            && date.len() == 16
            && headers.get("x-amz-content-sha256") == Some(&sha)
            && auth == crate::s3::authorization(&creds, "us-east-1", &method, path, query, &signed, &sha, &date);
        if !valid {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return answer("403 Forbidden", "", &error("SignatureDoesNotMatch"), all);
        }
        if take(&self.stale_keys) {
            return answer("403 Forbidden", "", &error("InvalidAccessKeyId"), all);
        }
        let every = self.throttle.load(Ordering::SeqCst);
        if every > 0 && n.is_multiple_of(every) {
            self.throttled.fetch_add(1, Ordering::SeqCst);
            return answer("503 Slow Down", "", &error("SlowDown"), all);
        }

        let q = parse_query(query);
        let Some(rest) = path.strip_prefix(&format!("/{BUCKET}")) else {
            return answer("404 Not Found", "", &error("NoSuchBucket"), all);
        };
        let key = decode(rest.trim_start_matches('/'));
        let etag = |b: &[u8]| format!("\"{:08x}-{}\"", crc32fast::hash(b), b.len());
        let mut objects = self.objects.lock().unwrap();
        let mut uploads = self.uploads.lock().unwrap();
        let lost = |w: bool| w && take(&self.lose);
        let drop_connection = || {
            let _ = c.shutdown(std::net::Shutdown::Both);
            None
        };
        match (method.as_str(), key.is_empty()) {
            ("GET", true) if q.contains_key("uploads") => {
                // pages of one
                let of = |k: &str| q.get(k).cloned().unwrap_or_default();
                let (prefix, after) = (of("prefix"), (of("key-marker"), of("upload-id-marker")));
                let mut l: Vec<_> = uploads.iter().map(|(id, (key, _))| (key.clone(), id.clone())).collect();
                l.retain(|u| u.0.starts_with(&prefix) && *u > after);
                l.sort();
                let mut x = String::from("<ListMultipartUploadsResult>");
                if l.len() > 1 {
                    x.push_str(&format!(
                        "<IsTruncated>true</IsTruncated><NextKeyMarker>{}</NextKeyMarker><NextUploadIdMarker>{}</NextUploadIdMarker>",
                        l[0].0, l[0].1
                    ));
                }
                for (key, id) in l.iter().take(1) {
                    x.push_str(&format!(
                        "<Upload><Key>{key}</Key><UploadId>{id}</UploadId><Initiated>2020-01-01T00:00:00.000Z</Initiated></Upload>"
                    ));
                }
                x.push_str("</ListMultipartUploadsResult>");
                answer("200 OK", "", x.as_bytes(), all)
            }
            ("GET", true) => {
                // pages of three, whatever was asked for
                let prefix = q.get("prefix").cloned().unwrap_or_default();
                let after = q.get("continuation-token").cloned().unwrap_or_default();
                let mut left = objects
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix) && **k > after)
                    .peekable();
                let (mut x, mut last, mut n) = (String::from("<ListBucketResult>"), String::new(), 0);
                while n < 3 {
                    let Some((k, v)) = left.next() else { break };
                    x.push_str(&format!(
                        "<Contents><Key>{}</Key><Size>{}</Size></Contents>",
                        crate::s3::encode(k, true),
                        v.len()
                    ));
                    last = k.clone();
                    n += 1;
                }
                if left.peek().is_some() {
                    x.push_str(&format!(
                        "<IsTruncated>true</IsTruncated><NextContinuationToken>{last}</NextContinuationToken>"
                    ));
                } else {
                    x.push_str("<IsTruncated>false</IsTruncated>");
                }
                x.push_str("</ListBucketResult>");
                answer("200 OK", "", x.as_bytes(), all)
            }
            ("GET" | "HEAD", false) => {
                let Some(b) = objects.get(&key) else {
                    return answer("404 Not Found", "", &error("NoSuchKey"), all);
                };
                let tag = format!("ETag: {}\r\n", etag(b));
                if headers.get("if-match").is_some_and(|m| *m != etag(b)) {
                    return answer("412 Precondition Failed", "", &error("PreconditionFailed"), all);
                }
                let range = headers
                    .get("range")
                    .and_then(|r| r.strip_prefix("bytes=")?.split_once('-'));
                let from = range.and_then(|r| r.0.parse::<usize>().ok());
                let end = range
                    .and_then(|r| r.1.parse::<usize>().ok())
                    .map_or(b.len(), |e| b.len().min(e + 1));
                let part = &b[from.unwrap_or(0)..end];
                let sent = if method == "GET" && part.len() > 1 && take(&self.cut) {
                    part.len() / 2
                } else {
                    all
                };
                let status = if from.is_some() {
                    "206 Partial Content"
                } else {
                    "200 OK"
                };
                answer(status, &tag, part, sent)
            }
            ("PUT", false) if q.contains_key("partNumber") => {
                let Some(u) = uploads.get_mut(&q["uploadId"]) else {
                    return answer("404 Not Found", "", &error("NoSuchUpload"), all);
                };
                let tag = etag(&body);
                u.1.insert(q["partNumber"].parse().unwrap(), body);
                if lost(true) {
                    return drop_connection();
                }
                answer("200 OK", &format!("ETag: {tag}\r\n"), b"", all)
            }
            ("PUT", false) => {
                if headers.get("if-none-match").is_some_and(|m| m == "*")
                    && !self.unconditional.load(Ordering::SeqCst)
                    && objects.contains_key(&key)
                {
                    return answer("412 Precondition Failed", "", &error("PreconditionFailed"), all);
                }
                let tag = etag(&body);
                objects.insert(key, body);
                if lost(true) {
                    return drop_connection();
                }
                answer("200 OK", &format!("ETag: {tag}\r\n"), b"", all)
            }
            ("POST", false) if q.contains_key("uploads") => {
                let id = util::uuid();
                uploads.insert(id.clone(), (key, BTreeMap::new()));
                let x =
                    format!("<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>");
                answer("200 OK", "", x.as_bytes(), all)
            }
            ("POST", false) => {
                if take(&self.fail_complete) {
                    return answer("200 OK", "", &error("InternalError"), all);
                }
                let Some((key, parts)) = uploads.remove(&q["uploadId"]) else {
                    return answer("404 Not Found", "", &error("NoSuchUpload"), all);
                };
                let text = String::from_utf8(body).unwrap();
                let small = parts.len() > 1 && parts.values().rev().skip(1).any(|p| p.len() < crate::s3::MIN_PART);
                if small
                    || parts
                        .iter()
                        .any(|(n, p)| !text.contains(&format!("<PartNumber>{n}</PartNumber><ETag>{}", etag(p))))
                {
                    return answer("400 Bad Request", "", &error("InvalidPart"), all);
                }
                objects.insert(key, parts.into_values().flatten().collect());
                if take(&self.lose_complete) {
                    return drop_connection();
                }
                answer(
                    "200 OK",
                    "",
                    b"<CompleteMultipartUploadResult></CompleteMultipartUploadResult>",
                    all,
                )
            }
            ("DELETE", false) => {
                match q.get("uploadId") {
                    Some(id) => drop(uploads.remove(id)),
                    None => drop(objects.remove(&key)),
                }
                answer("204 No Content", "", b"", all)
            }
            _ => answer("400 Bad Request", "", &error("InvalidRequest"), all),
        }
    }
}

/// A fake service with a client configured for it, and a store in its bucket.
pub(crate) fn s3() -> (Arc<FakeS3>, String, crate::s3::S3Store) {
    let secret = util::new_id();
    let (fake, endpoint) = FakeS3::start(&secret);
    let client = util::uuid().to_lowercase();
    crate::s3::TEST_CLIENTS.lock().unwrap().push((
        client.clone(),
        crate::s3::ClientConf {
            creds: Some(crate::s3::Creds::new("test-access", &secret, None)),
            endpoint: Some(endpoint.clone()),
            max_retries: Some(6),
            ..Default::default()
        },
    ));
    let st = crate::s3::S3Store::new(crate::s3::Target {
        origin: endpoint,
        region: "us-east-1".into(),
        bucket: BUCKET.into(),
        prefix: "some/where".into(),
        path_style: true,
        client: client.clone(),
        put_headers: vec![("x-amz-storage-class", "STANDARD_IA".into())],
        part: crate::s3::MIN_PART,
        read_timeout: Duration::from_secs(10),
        retries: 6,
    });
    (fake, client, st)
}

#[test]
fn s3_store_requests() {
    let (fake, _, st) = s3();
    snaprepo::verify(&st, "seed").unwrap();
    snaprepo::end_verify(&st, "seed").unwrap();
    assert!(st.list("").unwrap().is_empty());
    for i in 0..10 {
        st.put(&format!("blobs/b {i}+~x"), &vec![b'x'; i]).unwrap();
    }
    st.put("other", b"").unwrap();
    // four pages, names with characters that are encoded, names relative to the prefix
    let l = st.list_sized("blobs/").unwrap();
    assert_eq!((l.len(), &l[9]), (10, &("blobs/b 9+~x".to_string(), 9)));
    assert_eq!(
        (st.head("blobs/b 3+~x").unwrap(), st.head("none").unwrap()),
        (Some(3), None)
    );
    assert_eq!(
        (st.get("other").unwrap(), st.get("none").unwrap()),
        (Some(vec![]), None)
    );
    assert!(st.put_if_absent("new", b"1").unwrap() && !st.put_if_absent("new", b"2").unwrap());
    st.delete("new").unwrap();
    st.delete("new").unwrap();

    // in parts
    let big: Vec<u8> = (0..crate::s3::MIN_PART * 2 + 12345)
        .map(|i| (i * 7 % 251) as u8)
        .collect();
    st.put_stream("big", &mut &big[..], big.len() as u64).unwrap();
    assert!(st.get("big").unwrap().unwrap() == big);
    // the source ends early: no object, and the upload is aborted
    assert!(st.put_stream("short", &mut &big[..], big.len() as u64 + 1).is_err());
    assert_eq!(st.head("short").unwrap(), None);
    assert!(fake.uploads.lock().unwrap().is_empty());
    // uploads nobody finished, one of them of somebody else
    for (id, key) in [
        ("1", "some/where/blobs/x"),
        ("2", "some/where/blobs/x"),
        ("3", "some/where/kv/k-0.resp"),
        ("4", "some/else"),
    ] {
        let u = (key.to_string(), BTreeMap::new());
        fake.uploads.lock().unwrap().insert(id.into(), u);
    }
    assert_eq!(st.sweep_abandoned(Duration::from_secs(3600)).unwrap(), 3);
    assert_eq!(fake.uploads.lock().unwrap().keys().collect::<Vec<_>>(), ["4"]);
    assert_eq!(fake.refused.load(Ordering::SeqCst), 0, "a signature was wrong");
    assert!(fake
        .objects
        .lock()
        .unwrap()
        .keys()
        .all(|k| k.starts_with("some/where/")));
}

#[test]
fn s3_store_survives_a_bad_service() {
    let (fake, _, st) = s3();
    let big: Vec<u8> = (0..crate::s3::MIN_PART + 999).map(|i| (i * 31 % 253) as u8).collect();
    fake.throttle.store(3, Ordering::SeqCst);
    for i in 0..10 {
        st.put(&format!("t{i}"), b"x").unwrap();
    }
    assert_eq!(st.list("t").unwrap().len(), 10);
    st.put_stream("big", &mut &big[..], big.len() as u64).unwrap();
    fake.throttle.store(0, Ordering::SeqCst);
    // downloads that break off go on where they stopped
    fake.cut.store(4, Ordering::SeqCst);
    assert!(st.get("big").unwrap().unwrap() == big);
    assert_eq!(fake.cut.load(Ordering::SeqCst), 0);
    // an answer is lost after the write: the retry must not take the object for someone else's
    fake.lose.store(1, Ordering::SeqCst);
    assert!(st.put_if_absent("lock", b"mine").unwrap());
    assert!(!st.put_if_absent("lock", b"yours").unwrap());
    fake.fail_complete.store(1, Ordering::SeqCst);
    st.put_stream("big2", &mut &big[..], big.len() as u64).unwrap();
    // the answers to two parts are lost, then the one to the completion: it is asked for again, and is done already
    fake.lose.store(2, Ordering::SeqCst);
    fake.lose_complete.store(1, Ordering::SeqCst);
    fake.log.lock().unwrap().clear();
    st.put_stream("big3", &mut &big[..], big.len() as u64).unwrap();
    assert!(st.get("big3").unwrap().unwrap() == big);
    let log = fake.log.lock().unwrap().clone();
    let asked = |what: &str| {
        log.iter()
            .filter(|l| l.starts_with(what) && l.contains("uploadId="))
            .count()
    };
    assert_eq!((asked("PUT "), asked("POST ")), (4, 2), "{log:?}");
    assert_eq!(fake.lose_complete.load(Ordering::SeqCst), 0);
    // the pair of keys is refused once: they are read again
    fake.stale_keys.store(1, Ordering::SeqCst);
    assert_eq!(st.head("lock").unwrap(), Some(4));
    fake.stale_keys.store(2, Ordering::SeqCst);
    assert!(st.head("lock").is_err());
    assert_eq!(fake.stale_keys.load(Ordering::SeqCst), 0);
    // a service that stays down: an error after the retries, not a hang
    fake.throttle.store(1, Ordering::SeqCst);
    let e = st.get("big").unwrap_err();
    assert!(e.status == 503 && e.reason.contains("SlowDown"), "{}", e.reason);
}

#[test]
fn snapshots_in_s3() {
    let (fake, client, _) = s3();
    let d = Dir::new("s3");
    let s = server(&d.0);
    let def = json!({"type": "s3", "settings": {"bucket": BUCKET, "client": client, "base_path": "p", "max_snapshot_bytes_per_sec": "0"}});
    // a service without conditional writes is refused
    fake.unconditional.store(true, Ordering::SeqCst);
    let (status, v) = call(&s, "PUT", "/_snapshot/r", def.clone());
    assert_eq!(
        (status, v["error"]["type"].as_str()),
        (500, Some("repository_verification_exception"))
    );
    assert!(v.to_string().contains("conditional writes"), "{v}");
    fake.unconditional.store(false, Ordering::SeqCst);
    good(&s, "PUT", "/_snapshot/r", def);
    assert!(!good(&s, "GET", "/_snapshot", J::Null)
        .to_string()
        .contains("test-access"));

    bulk(&s, "a", 0..500, "one");
    fake.throttle.store(7, Ordering::SeqCst);
    good(&s, "PUT", "/_snapshot/r/s1?wait_for_completion=true", J::Null);
    let one = contents(&s, "a");
    bulk(&s, "a", 100..200, "two");
    good(&s, "PUT", "/_snapshot/r/s2?wait_for_completion=true", J::Null);
    let two = contents(&s, "a");
    fake.cut.store(5, Ordering::SeqCst);
    assert_eq!(restored(&s, "r", "s1", "a"), one);
    assert_eq!(fake.cut.load(Ordering::SeqCst), 0, "the downloads were not cut");
    assert!(
        fake.throttled.load(Ordering::SeqCst) > 0,
        "no request was told to slow down"
    );
    good(&s, "DELETE", "/_snapshot/r/s1", J::Null);
    assert_eq!(restored(&s, "r", "s2", "a"), two);
    good(&s, "DELETE", "/_snapshot/r/s2", J::Null);
    let left: Vec<String> = fake.objects.lock().unwrap().keys().cloned().collect();
    assert_eq!(left, ["p/repository.json"]);
    assert_eq!(fake.refused.load(Ordering::SeqCst), 0);
    // neither the key nor the secret goes into a URL
    assert!(fake
        .log
        .lock()
        .unwrap()
        .iter()
        .all(|l| !l.contains("test-access") && !l.contains("Signature")));
}

// ------------------------------------------------------------------ GCS

/// The calls of the JSON API of Google Cloud Storage that `GcsStore` makes, with the same kinds of trouble.
#[derive(Default)]
pub(crate) struct FakeGcs {
    pub(crate) objects: Mutex<BTreeMap<String, Vec<u8>>>,
    requests: AtomicU64,
    /// every n-th request is answered with 503 (0 — none)
    pub(crate) throttle: AtomicU64,
    throttled: AtomicU64,
    /// how often in a row, for each that was answered so last
    refused: Mutex<BTreeMap<String, u32>>,
    /// so many downloads are cut in the middle
    cut: AtomicU64,
    /// so many uploads are done, but the connection closes without an answer
    lose: AtomicU64,
    unknown: AtomicU64,
}

impl FakeGcs {
    pub(crate) fn start() -> (Arc<FakeGcs>, String) {
        let me = Arc::new(FakeGcs::default());
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let m = me.clone();
        rdb_common::thread::spawn(move || {
            for c in l.incoming().flatten() {
                let m = m.clone();
                rdb_common::thread::spawn(move || while m.serve(&c).is_some() {});
            }
        });
        (me, format!("http://{addr}"))
    }

    fn serve(&self, c: &std::net::TcpStream) -> Option<()> {
        let (method, target, headers, body) = read_request(c)?;
        let mut w = c;
        let mut answer = |status: &str, body: &[u8], sent: usize| -> Option<()> {
            let head = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n", body.len());
            w.write_all(head.as_bytes()).ok()?;
            w.write_all(&body[..sent.min(body.len())]).ok()?;
            if sent < body.len() {
                let _ = c.shutdown(std::net::Shutdown::Both);
                return None;
            }
            Some(())
        };
        let all = usize::MAX;
        let n = self.requests.fetch_add(1, Ordering::SeqCst) + 1;
        let every = self.throttle.load(Ordering::SeqCst);
        // (the requests of several threads come in any order: one that fails time after time is a service that is down)
        let again = self.refused.lock().unwrap().get(&target).copied().unwrap_or(0);
        if every > 0 && n.is_multiple_of(every) && (every == 1 || again < 3) {
            self.refused.lock().unwrap().insert(target, again + 1);
            self.throttled.fetch_add(1, Ordering::SeqCst);
            return answer("503 Service Unavailable", b"{}", all);
        }
        self.refused.lock().unwrap().remove(&target);
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let q = parse_query(query);
        let mut objects = self.objects.lock().unwrap();
        let listing = format!("/storage/v1/b/{BUCKET}/o");
        if method == "POST" && path == "/storage/v1/b" {
            return answer("409 Conflict", b"{}", all);
        }
        if method == "POST" && path == format!("/upload{listing}") {
            let (name, body) = match q.get("uploadType").map(String::as_str) {
                Some("multipart") => multipart_object(&body),
                _ => (q["name"].clone(), body),
            };
            if q.get("ifGenerationMatch").is_some_and(|g| g == "0") && objects.contains_key(&name) {
                return answer("412 Precondition Failed", b"{}", all);
            }
            objects.insert(name, body);
            if take(&self.lose) {
                let _ = c.shutdown(std::net::Shutdown::Both);
                return None;
            }
            return answer("200 OK", b"{}", all);
        }
        if method == "GET" && path == listing {
            // pages of three, whatever was asked for
            let after = q.get("pageToken").cloned().unwrap_or_default();
            let mut left = objects
                .iter()
                .filter(|(k, _)| k.starts_with(&q["prefix"]) && **k > after)
                .peekable();
            let items: Vec<J> = left
                .by_ref()
                .take(3)
                .map(|(k, v)| json!({"name": k, "size": v.len().to_string()}))
                .collect();
            let mut v = json!({});
            if left.peek().is_some() {
                v["nextPageToken"] = items[2]["name"].clone();
            }
            if !items.is_empty() {
                v["items"] = json!(items);
            }
            return answer("200 OK", v.to_string().as_bytes(), all);
        }
        let Some(name) = path.strip_prefix(&format!("{listing}/")).map(decode) else {
            self.unknown.fetch_add(1, Ordering::SeqCst);
            return answer("400 Bad Request", b"{}", all);
        };
        let Some(b) = objects.get(&name) else {
            return answer("404 Not Found", b"{}", all);
        };
        match method.as_str() {
            "DELETE" => {
                objects.remove(&name);
                answer("204 No Content", b"", all)
            }
            "GET" if q.get("alt").is_some_and(|a| a == "media") => {
                let sent = if b.len() > 1 && take(&self.cut) {
                    b.len() / 2
                } else {
                    all
                };
                let range = headers
                    .get("range")
                    .and_then(|r| r.strip_prefix("bytes=")?.split_once('-'));
                match range.and_then(|r| Some((r.0.parse::<usize>().ok()?, r.1.parse::<usize>().ok()?))) {
                    Some((from, to)) => answer("206 Partial Content", &b[from..b.len().min(to + 1)], all),
                    None => answer("200 OK", b, sent),
                }
            }
            "GET" => answer(
                "200 OK",
                json!({"size": b.len().to_string()}).to_string().as_bytes(),
                all,
            ),
            _ => {
                self.unknown.fetch_add(1, Ordering::SeqCst);
                answer("400 Bad Request", b"{}", all)
            }
        }
    }
}

#[test]
fn snapshots_in_gcs() {
    let (fake, endpoint) = FakeGcs::start();
    let d = Dir::new("gcs");
    let s = server(&d.0);
    let st: Arc<dyn ObjectStore> = Arc::new(crate::objstore::GcsStore::new(&endpoint, BUCKET, "some/where").unwrap());
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    bulk(&s, "a", 0..500, "one");
    // every fifth request fails; an upload is not repeated by the store (its source cannot be rewound) but by the
    // copy, which opens the source again
    fake.throttle.store(5, Ordering::SeqCst);
    good(&s, "PUT", "/_snapshot/r/s1?wait_for_completion=true", J::Null);
    let one = contents(&s, "a");
    bulk(&s, "a", 100..200, "two");
    // uploads whose answer is lost: the marker of the snapshot is the first of them, and still this server's
    fake.lose.store(3, Ordering::SeqCst);
    good(&s, "PUT", "/_snapshot/r/s2?wait_for_completion=true", J::Null);
    assert_eq!(fake.lose.load(Ordering::SeqCst), 0);
    let two = contents(&s, "a");
    let v: J = crate::jsonin::from_slice(&st.get("snap-s2.json").unwrap().unwrap()).unwrap();
    assert!(v["stats"]["files_reused"].as_u64().unwrap() > 0 && v["stats"]["files_copied"].as_u64().unwrap() > 0);
    // (with the failures above fewer than the attempts of one download)
    fake.cut.store(3, Ordering::SeqCst);
    assert_eq!(restored(&s, "r", "s1", "a"), one);
    assert_eq!(fake.cut.load(Ordering::SeqCst), 0);
    good(&s, "DELETE", "/_snapshot/r/s1", J::Null);
    no_garbage(&*st);
    assert_eq!(restored(&s, "r", "s2", "a"), two);
    good(&s, "DELETE", "/_snapshot/r/s2", J::Null);
    let left: Vec<String> = fake.objects.lock().unwrap().keys().cloned().collect();
    assert_eq!(left, ["some/where/repository.json"]);
    assert!(fake.throttled.load(Ordering::SeqCst) > 20);
    assert_eq!(fake.unknown.load(Ordering::SeqCst), 0, "a call the fake does not know");
    // the service stays down: an error, no snapshot, and nothing that blocks the next one
    fake.throttle.store(1, Ordering::SeqCst);
    let (status, v) = call(&s, "PUT", "/_snapshot/r/s3?wait_for_completion=true", J::Null);
    assert_eq!(status, 503, "{v}");
    fake.throttle.store(0, Ordering::SeqCst);
    good(&s, "PUT", "/_snapshot/r/s3?wait_for_completion=true", J::Null);
    no_garbage(&*st);
}

// ------------------------------------------------------------------ answers of Elasticsearch

/// The text of an answer with the members of `metadata` and `index_details` sorted, or everything in it (`all`).
fn ordered(text: &str, all: bool) -> String {
    fn walk(v: &J, sort: bool) -> J {
        match v {
            J::Object(o) => {
                let mut l: Vec<(String, J)> = o
                    .iter()
                    .map(|(k, x)| (k.clone(), walk(x, sort || k == "metadata" || k == "index_details")))
                    .collect();
                if sort {
                    l.sort_by(|a, b| a.0.cmp(&b.0));
                }
                J::Object(l.into_iter().collect())
            }
            J::Array(a) => {
                let mut l: Vec<J> = a.iter().map(|x| walk(x, sort)).collect();
                if sort {
                    l.sort_by_key(J::to_string);
                }
                J::Array(l)
            }
            x => x.clone(),
        }
    }
    crate::jsonin::from_str::<J>(text).map_or_else(|_| text.into(), |v| walk(&v, all).to_string())
}

/// Sets of synonyms are in the global state of a snapshot, and an index that uses one searches by it when both are back.
#[test]
fn sets_of_synonyms_are_in_the_global_state() {
    let (d, d2, rd) = (Dir::new("syn"), Dir::new("syn2"), Dir::new("syn-repo"));
    let reg = Reg::new(fs(&rd.0));
    let s = server(&d.0);
    good(&s, "PUT", "/_snapshot/r", reg.def());
    let set = json!({"synonyms_set": [{"id": "1", "synonyms": "hello, hi"}]});
    good(&s, "PUT", "/_synonyms/a", set.clone());
    good(
        &s,
        "PUT",
        "/w",
        json!({"settings": {"analysis": {
                   "filter": {"syn": {"type": "synonym_graph", "synonyms_set": "a", "updateable": true}},
                   "analyzer": {"a": {"type": "custom", "tokenizer": "standard", "filter": ["syn"]}}}},
               "mappings": {"properties": {"t": {"type": "text", "analyzer": "standard", "search_analyzer": "a"}}}}),
    );
    good(&s, "PUT", "/w/_doc/1?refresh=true", json!({"t": "hi"}));
    good(&s, "PUT", "/_snapshot/r/one?wait_for_completion=true", J::Null);
    let restore = "/_snapshot/r/one/_restore?wait_for_completion=true";
    // the rules are those of the set there is, not of the one there was
    good(&s, "PUT", "/_synonyms/a/1", json!({"synonyms": "moin, hi"}));
    good(
        &s,
        "POST",
        restore,
        json!({"rename_pattern": "w", "rename_replacement": "w2"}),
    );
    good(&s, "PUT", "/w/_settings", json!({"index.blocks.write": true}));
    good(&s, "PUT", "/w/_clone/w3", json!({}));
    for index in ["w", "w2", "w3"] {
        let found = |word: &str| {
            let body = json!({"query": {"match": {"t": word}}});
            good(&s, "POST", &format!("/{index}/_count"), body)["count"].clone()
        };
        assert_eq!((found("hello"), found("moin")), (json!(0), json!(1)), "{index}");
    }

    let t = server(&d2.0);
    good(&t, "PUT", "/_snapshot/r", reg.def());
    good(&t, "POST", restore, json!({"include_global_state": true}));
    assert_eq!(
        good(&t, "GET", "/_synonyms/a", J::Null)["synonyms_set"],
        set["synonyms_set"]
    );
    let found = |word: &str| {
        let r = good(&t, "POST", "/w/_count", json!({"query": {"match": {"t": word}}}));
        r["count"].clone()
    };
    assert_eq!(found("hello"), 1);
    good(&t, "PUT", "/_synonyms/a/1", json!({"synonyms": "hey, hi"}));
    assert_eq!((found("hello"), found("hey")), (json!(0), json!(1)));
}

/// The words of files go with the index into a snapshot and come back with it: the repository's reader needs no
/// files of its own.
#[test]
fn words_from_files_are_in_the_snapshot() {
    let _alone = crate::analysis_files::ALONE.lock().unwrap_or_else(|p| p.into_inner());
    let (d, d2, rd, conf) = (
        Dir::new("anf"),
        Dir::new("anf2"),
        Dir::new("anf-repo"),
        Dir::new("anf-conf"),
    );
    std::fs::write(conf.0.join("syn.txt"), "quick, very fast\n").unwrap();
    crate::analysis_files::configure(Some(&conf.0)).unwrap();
    let reg = Reg::new(fs(&rd.0));
    let s = server(&d.0);
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(
        &s,
        "PUT",
        "/w",
        json!({"settings": {"analysis": {
                   "filter": {"syn": {"type": "synonym_graph", "synonyms_path": "syn.txt"}},
                   "analyzer": {"a": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "syn"]}}}},
               "mappings": {"properties": {"t": {"type": "text", "analyzer": "standard", "search_analyzer": "a"}}}}),
    );
    good(&s, "PUT", "/w/_doc/1?refresh=true", json!({"t": "a very fast car"}));
    good(&s, "PUT", "/_snapshot/r/one?wait_for_completion=true", J::Null);
    crate::analysis_files::configure(None).unwrap();

    let t = server(&d2.0);
    good(&t, "PUT", "/_snapshot/r", reg.def());
    good(
        &t,
        "POST",
        "/_snapshot/r/one/_restore?wait_for_completion=true",
        J::Null,
    );
    let found = |s: &Server| {
        let r = good(
            s,
            "POST",
            "/w/_search",
            json!({"query": {"match_phrase": {"t": "quick car"}}}),
        );
        r["hits"]["total"]["value"].clone()
    };
    assert_eq!((found(&s), found(&t)), (json!(1), json!(1)));
    let version = |s: &Server| {
        s.cat().resolve("w", false).unwrap()[0]
            .settings
            .read()
            .unwrap()
            .analysis_version
    };
    assert_eq!(
        (version(&s), version(&t)),
        (crate::analysis::VERSION, crate::analysis::VERSION)
    );
}

/// The requests of `testdata/es_recorded_snapshots.json` get the recorded answers of Elasticsearch 9.5.7, byte for
/// byte but for what differs from run to run.
#[test]
fn es_recorded_answers() {
    let _alone = crate::analysis_files::ALONE.lock().unwrap_or_else(|p| p.into_inner());
    const ROOT: &str = "/tmp/snaprepo";
    let data: J = crate::jsonin::from_str(include_str!("testdata/es_recorded_snapshots.json")).unwrap();
    let (d, repos) = (Dir::new("rec"), Dir::new("rec-repo"));
    let root = repos.0.to_str().unwrap();
    crate::objstore::configure_repo_policy(&[root.into()], &[], &[]).unwrap();
    let s = server(&d.0);
    let blank: Vec<(regex::Regex, &str)> = [
        (
            r#""(uuid|cluster_uuid|index_uuid|version|index\.uuid|(?:index\.)?creation_date|index\.version\.created|[a-z_]*time)":"[^"]*""#,
            r#""$1":"""#,
        ),
        (
            r#""((?:[a-z_]*time_in_millis|duration_in_millis|version_id|size_in_bytes|file_count|deleted_bytes|deleted_blobs)[a-z_]*)":-?\d+"#,
            r#""$1":0"#,
        ),
        (r#""nodes":\{"[^"]*":\{"name":"[^"]*""#, r#""nodes":{"":{"name":"""#),
        (r#"/[A-Za-z0-9_-]{20,22}([\]/" ])"#, "/UUID$1"),
    ]
    .iter()
    .map(|(re, to)| (regex::Regex::new(re).unwrap(), *to))
    .collect();
    let mut wrong = Vec::new();
    for step in data["steps"].as_array().unwrap() {
        let (path, query) = crate::http::parse_target(step["path"].as_str().unwrap());
        let r = s.handle(&Request {
            method: step["method"].as_str().unwrap().into(),
            path,
            query,
            headers: vec![],
            body: match &step["body"] {
                J::Null => vec![],
                b => b.to_string().replace(ROOT, root).into_bytes(),
            },
        });
        let mut text = String::from_utf8(r.body.to_vec()).unwrap().replace(root, ROOT);
        for (re, to) in &blank {
            text = re.replace_all(&text, *to).into_owned();
        }
        // (two snapshots of one millisecond are listed by name)
        std::thread::sleep(Duration::from_millis(2));
        let Some(answer) = step["answer"].as_str() else {
            continue;
        };
        let all = step["any_order"] == true;
        if step["status"] != json!(r.status) || ordered(answer, all) != ordered(&text, all) {
            wrong.push(format!(
                "{} {} {}\n  es     {} {}\n  ryntar {} {text}",
                step["name"], step["method"], step["path"], step["status"], answer, r.status
            ));
        }
    }
    crate::objstore::forget_repo_policy();
    assert!(wrong.is_empty(), "{} differ\n{}", wrong.len(), wrong.join("\n"));
}

/// `flat_settings=true` wherever index or node settings are shown.
#[test]
fn settings_with_dotted_names() {
    let d = Dir::new("flat");
    let s = server(&d.0);
    let body = json!({"settings": {"index": {"number_of_replicas": 0, "analysis": {"filter": {"f": {"type": "length", "min": 2}}}}}});
    good(&s, "PUT", "/a", body.clone());
    for path in ["/a", "/a/_settings", "/_cluster/state"] {
        let v = good(&s, "GET", &format!("{path}?flat_settings=true"), J::Null);
        let v = if path == "/_cluster/state" {
            &v["metadata"]["indices"]["a"]
        } else {
            &v["a"]
        };
        assert_eq!(v["settings"]["index.number_of_replicas"], "0", "{path} {v}");
        assert_eq!(v["settings"]["index.analysis.filter.f.min"], "2", "{path} {v}");
        assert!(v["settings"]["index"].is_null());
    }
    let nested = good(&s, "GET", "/a/_settings", J::Null);
    assert_eq!(nested["a"]["settings"]["index"]["number_of_replicas"], "0");
    good(
        &s,
        "PUT",
        "/_index_template/t",
        json!({"index_patterns": ["t*"], "template": body}),
    );
    let v = good(&s, "GET", "/_index_template/t?flat_settings=true", J::Null);
    let t = &v["index_templates"][0]["index_template"]["template"]["settings"];
    assert_eq!(t["index.number_of_replicas"], "0", "{v}");
    let v = good(&s, "GET", "/_nodes?flat_settings=true", J::Null);
    let node = v["nodes"].as_object().unwrap().values().next().unwrap();
    assert_eq!(node["settings"]["node.name"], "n");
}

/// What happens while a snapshot starts, after it has read the repository and the names of the indices.
#[test]
fn changes_while_a_snapshot_starts() {
    let (d, repo) = (Dir::new("start"), Dir::new("start-repo"));
    let s = server(&d.0);
    for i in ["a", "b"] {
        bulk(&s, i, 0..5, "x");
    }
    type Then = Box<dyn FnOnce() + Send>;
    let then: Arc<Mutex<Option<Then>>> = Default::default();
    let t = then.clone();
    let before = Box::new(move |n: &str| {
        if n.starts_with("snap-") {
            if let Some(f) = t.lock().unwrap().take() {
                rdb_common::thread::spawn(f).join().unwrap();
            }
        }
    });
    let reg = Reg::new(Arc::new(Watched {
        inner: fs(&repo.0),
        before,
    }));
    let during = |method: &'static str, path: &'static str, body: J| {
        let s = s.clone();
        *then.lock().unwrap() = Some(Box::new(move || drop(good(&s, method, path, body))));
    };
    good(&s, "PUT", "/_snapshot/r", reg.def());
    // the repository gets other settings, or is removed: that stays so
    let mut other = reg.def();
    other["settings"]["max_snapshots"] = json!("7");
    during("PUT", "/_snapshot/r", other.clone());
    let e = bad(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    assert_eq!((e.0, e.1.as_str()), (503, "concurrent_snapshot_execution_exception"));
    let now = good(&s, "GET", "/_snapshot/r", J::Null);
    assert_eq!(now["r"]["settings"]["max_snapshots"], "7");
    during("DELETE", "/_snapshot/r", J::Null);
    let e = bad(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    assert_eq!((e.0, e.1.as_str()), (404, "repository_missing_exception"));
    assert_eq!(bad(&s, "GET", "/_snapshot/r", J::Null).0, 404);
    good(&s, "PUT", "/_snapshot/r", other);
    assert!(states(&s, "r").is_empty());
    // an index is deleted: only a `partial` snapshot goes on, without it
    during("DELETE", "/a", J::Null);
    let e = bad(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    assert_eq!(e.1, "snapshot_exception");
    bulk(&s, "a", 0..5, "x");
    during("DELETE", "/a", J::Null);
    let body = json!({"partial": true});
    let v = good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", body);
    let v = &v["snapshot"];
    assert_eq!((&v["state"], &v["indices"]), (&json!("SUCCESS"), &json!(["b"])));
    assert_eq!(v["shards"], json!({"total": 1, "failed": 0, "successful": 1}));
    assert_eq!(restored(&s, "r", "s", "b").len(), 5);
}

/// A server that stops gives up the snapshot it is making, and leaves nothing of it.
#[test]
fn a_stopping_server_gives_up_its_snapshot() {
    let (d, repo) = (Dir::new("stop"), Dir::new("stop-repo"));
    let s = server(&d.0);
    for part in 0..4 {
        bulk(&s, "a", part * 500..(part + 1) * 500, "x");
        good(&s, "POST", "/a/_refresh", J::Null);
    }
    let (st, gate) = gated(fs(&repo.0));
    let reg = Reg::new(st);
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/_snapshot/r/s", J::Null);
    assert_eq!(crate::snapshot::in_flight(&s), 1);
    s.snaps.stop.get().unwrap().store(true, Ordering::Relaxed);
    gate.store(true, Ordering::SeqCst);
    let t = Instant::now();
    while crate::snapshot::in_flight(&s) > 0 {
        assert!(t.elapsed() < Duration::from_secs(30), "the snapshot goes on");
        std::thread::sleep(Duration::from_millis(5));
    }
    let st = FsStore::new(&repo.0).unwrap();
    assert!(st.list("snap-").unwrap().is_empty() && st.list("blobs/").unwrap().is_empty());
}

#[test]
fn a_snapshot_made_again_under_a_name_is_not_deleted_for_the_old_one() {
    let (d, repo) = (Dir::new("uuid"), Dir::new("uuid-repo"));
    let s = server(&d.0);
    bulk(&s, "a", 0..5, "x");
    let st = fs(&repo.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    let old = [("s".to_string(), Some("another".to_string()))];
    snaprepo::delete_snapshots(&st, "r", &old, &Default::default(), &|_| Ok(HashSet::new())).unwrap();
    assert_eq!(restored(&s, "r", "s", "a").len(), 5);
    good(&s, "DELETE", "/_snapshot/r/s", J::Null);
    assert_eq!(bad(&s, "GET", "/_snapshot/r/s", J::Null).0, 404);
}

#[test]
fn a_snapshot_being_restored_stays() {
    let (d, repo) = (Dir::new("busy"), Dir::new("busy-repo"));
    let s = server(&d.0);
    bulk(&s, "a", 0..5, "x");
    let reg = Reg::new(fs(&repo.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    let r = crate::snaprestore::Restoring::for_test("r", "s");
    s.snaps.restores.lock().unwrap().push(r);
    let (st, typ, why) = bad(&s, "DELETE", "/_snapshot/r/s", J::Null);
    assert_eq!(
        (st, typ.as_str()),
        (503, "concurrent_snapshot_execution_exception"),
        "{why}"
    );
    assert!(why.contains("during a restore in progress"), "{why}");
    // one that begins after the first look of a deletion is seen under the lock: nothing is removed
    let st = fs(&repo.0);
    let doc = snaprepo::read_doc(&*st, "s").unwrap().unwrap().unwrap();
    let snaps = [("s".to_string(), doc.head["uuid"].as_str().map(String::from))];
    let files = st.list("").unwrap();
    let all = |l: &[&str]| Ok(l.iter().map(|s| s.to_string()).collect());
    let c = snaprepo::delete_snapshots(&st, "r", &snaps, &Default::default(), &all);
    assert!(c.is_ok());
    let c = snaprepo::delete_snapshots(&st, "r", &snaps, &Default::default(), &|_| {
        Err(crate::error::EsError::illegal("the notes cannot be read"))
    });
    assert!(c.is_err());
    assert_eq!(st.list("").unwrap(), files);
    // the same repository by another name
    let mut r = crate::snaprestore::Restoring::for_test("q", "s");
    r.repo_uuid = snaprepo::repo_uuid(&*st).unwrap();
    *s.snaps.restores.lock().unwrap() = vec![r];
    assert!(bad(&s, "DELETE", "/_snapshot/r/s", J::Null)
        .2
        .contains("during a restore"));
    s.snaps.restores.lock().unwrap().clear();
    good(&s, "DELETE", "/_snapshot/r/s", J::Null);
}

#[test]
fn what_is_told_of_several_repositories() {
    let (d, one, two) = (Dir::new("cat"), Dir::new("cat-1"), Dir::new("cat-2"));
    let s = server(&d.0);
    bulk(&s, "a", 0..5, "x");
    good(
        &s,
        "PUT",
        "/hid",
        json!({"aliases": {"secret": {"is_hidden": true}, "seen": {}}}),
    );
    let (z, a) = (Reg::new(fs(&one.0)), Reg::new(fs(&two.0)));
    good(&s, "PUT", "/_snapshot/z", z.def());
    good(&s, "PUT", "/_snapshot/a", a.def());
    // an empty value is no value
    for k in ["readonly", "compress"] {
        let mut def = a.def();
        def["settings"][k] = "".into();
        let (st, r) = call(&s, "PUT", "/_snapshot/x", def);
        let why = r["error"]["caused_by"]["reason"].as_str().unwrap_or("");
        assert_eq!((st, why.contains("only [true] or [false]")), (500, true), "{r}");
    }
    let make = |to: &str, body: J| {
        let r = good(&s, "PUT", &format!("/_snapshot/{to}?wait_for_completion=true"), body);
        std::thread::sleep(Duration::from_millis(3));
        r["snapshot"]["indices"].clone()
    };
    // a pattern finds a hidden alias only if it may
    let open = |p: &str| json!({"indices": p, "expand_wildcards": "open"});
    assert_eq!(make("z/s1", open("secre*,a")), json!(["a"]));
    assert_eq!(make("a/s2", open("see*")), json!(["hid"]));
    assert_eq!(make("z/s3", json!({"indices": "secre*"})), json!(["hid"]));
    // (by their time, not by repository)
    let rows = |q: &str| -> Vec<String> {
        let t = good(&s, "GET", &format!("/_cat/snapshots?format=json{q}"), J::Null);
        t.as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(rows(""), ["s1", "s2", "s3"]);
    drop(a);
    bad(&s, "GET", "/_cat/snapshots?format=json", J::Null);
    assert_eq!(rows("&ignore_unavailable=true"), ["s1", "s3"]);
}

/// A part of a description that is not what a server writes is an error, and not a snapshot of nothing.
#[test]
fn a_description_with_a_damaged_part_is_told() {
    let (d, rd) = (Dir::new("torn"), Dir::new("torn-repo"));
    let s = server(&d.0);
    bulk(&s, "a", 0..5, "x");
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    let whole: J = crate::jsonin::from_slice(&st.get("snap-s.json").unwrap().unwrap()).unwrap();
    let put = |v: &J| st.put("snap-s.json", v.to_string().as_bytes()).unwrap();
    let mut torn = whole.clone();
    assert!(torn["payload"]["a"]["shards"].is_array());
    torn["payload"]["a"]["shards"] = "x".into();
    put(&torn);
    for path in ["/_snapshot/r/s?index_details=true", "/_snapshot/r/s/_status"] {
        let (st, typ, why) = bad(&s, "GET", path, J::Null);
        assert_eq!((st, typ.as_str()), (500, "snapshot_exception"), "{path}: {why}");
    }
    // files of a version to come are refused before they are copied
    let mut newer = whole.clone();
    assert!(newer["segment_format"].is_u64());
    newer["segment_format"] = 1_000_000.into();
    put(&newer);
    let body = json!({"rename_pattern": "a", "rename_replacement": "b"});
    let (_, typ, why) = bad(&s, "POST", "/_snapshot/r/s/_restore", body);
    assert_eq!(
        (typ.as_str(), why.contains("newer version")),
        ("snapshot_restore_exception", true),
        "{why}"
    );
    put(&whole);
    assert_eq!(restored(&s, "r", "s", "a").len(), 5);
}

/// What cannot be captured of one index is no reason to have nothing of the others, if the request says so.
#[test]
fn a_partial_snapshot_goes_on_after_an_index_that_cannot_be_written() {
    let (d, rd) = (Dir::new("part2"), Dir::new("part2-repo"));
    let fs2: Arc<dyn rdb_format::Storage> = Arc::new(rdb_format::LocalFs::with_options(&d.0, false, false).unwrap());
    let faulty = Arc::new(rdb_format::FaultyStorage::new(fs2, i64::MAX));
    let s = server_on(faulty.clone(), 256 << 20);
    let reg = Reg::new(fs(&rd.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/a", json!({"settings": {"index.refresh_interval": "-1"}}));
    bulk(&s, "b", 0..5, "x");
    good(&s, "POST", "/b/_refresh", J::Null);
    bulk(&s, "a", 0..5, "x");
    faulty.set_disk_full_mode(true, 0);
    let (_, whole) = call(&s, "PUT", "/_snapshot/r/s1?wait_for_completion=true", J::Null);
    assert!(whole["error"].is_object(), "{whole}");
    let body = json!({"partial": true});
    // (the catalog cannot be written either, which the answer says: the snapshot is looked at later)
    call(&s, "PUT", "/_snapshot/r/s2?wait_for_completion=true", body);
    faulty.set_disk_full_mode(false, i64::MAX);
    let r = good(&s, "GET", "/_snapshot/r/s2", J::Null)["snapshots"][0].clone();
    assert_eq!(
        (&r["state"], &r["shards"]["failed"]),
        (&json!("PARTIAL"), &json!(1)),
        "{r}"
    );
    assert_eq!(r["failures"][0]["index"], "a");
    assert_eq!(restored(&s, "r", "s2", "b").len(), 5);
}

/// The id of a server that cannot be read now may be read after the next start: it is not written over.
#[test]
fn an_id_that_cannot_be_read_stays() {
    let d = Dir::new("id");
    let id = {
        let s = server(&d.0);
        crate::snapshot::identity(&s).server
    };
    let fs2: Arc<dyn rdb_format::Storage> = Arc::new(rdb_format::LocalFs::with_options(&d.0, false, false).unwrap());
    let faulty = Arc::new(rdb_format::FaultyStorage::new(fs2, i64::MAX));
    let s = server_on(faulty.clone(), 256 << 20);
    faulty.fail_reads_after(0);
    let other = crate::snapshot::identity(&s).server;
    faulty.fail_reads_after(-1);
    assert!(other != id && other == crate::snapshot::identity(&s).server);
    drop(s);
    assert_eq!(crate::snapshot::identity(&server(&d.0)).server, id);
}

/// A deletion that did not see the restore removes the snapshot while the restore waits for its lock.
#[test]
fn a_restore_waits_for_a_deletion_and_looks_again() {
    let (d, repo) = (Dir::new("late"), Dir::new("late-repo"));
    let s = server(&d.0);
    bulk(&s, "a", 0..5, "x");
    let st = fs(&repo.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/_snapshot/r/s?wait_for_completion=true", J::Null);
    let marker = json!({"state": "IN_PROGRESS", "uuid": "u", "snapshots": ["s"]});
    let lock = snaprepo::Claim::acquire(&st, snaprepo::GC_LOCK, marker, &Default::default(), false);
    let lock = lock.unwrap().unwrap();
    rdb_common::thread::scope(|sc| {
        let body = json!({"indices": "a", "rename_pattern": "a", "rename_replacement": "b"});
        let h = sc.spawn(|| bad(&s, "POST", "/_snapshot/r/s/_restore?wait_for_completion=true", body));
        while s.snaps.restores.lock().unwrap().is_empty() {
            assert!(!h.is_finished(), "the restore ended at once");
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(50));
        assert!(!h.is_finished(), "the restore does not wait");
        st.delete("snap-s.json").unwrap();
        drop(lock);
        let (_, typ, why) = h.join().unwrap();
        assert_eq!(typ, "snapshot_restore_exception", "{why}");
        assert!(why.contains("snapshot does not exist"), "{why}");
    });
    assert_eq!(bad(&s, "GET", "/b", J::Null).0, 404);
}
