//! What an analysis finds wrong with a storage, that it finds nothing with a good one, and that nothing is left of it.
use super::*;
use crate::snaptests::{bad, call, fs, good, s3, server, Dir, Reg};

const RUN: &str = "/_snapshot/r/_analyze";

#[test]
fn contents_are_the_same_from_any_place() {
    let mut whole = vec![0; 1000];
    fill(7, 0, &mut whole);
    for (at, n) in [(0, 1), (3, 5), (5, 11), (8, 8), (991, 9), (17, 640)] {
        let mut part = vec![0; n];
        fill(7, at as u64, &mut part);
        assert_eq!(part, whole[at..at + n]);
    }
    let mut other = vec![0; 1000];
    fill(8, 0, &mut other);
    assert_ne!(whole, other);
}

#[test]
fn sizes_keep_to_the_total() {
    let req = |q: &str| {
        let (path, query) = crate::http::parse_target(&format!("{RUN}?{q}"));
        let p = Params::read(&Request {
            method: "POST".into(),
            path,
            query,
            headers: vec![],
            body: vec![],
        });
        p.unwrap()
    };
    for (q, n, max, total) in [
        ("", 100, 10 << 20, 1 << 30),
        ("blob_count=1&max_blob_size=1b&max_total_data_size=1b", 1, 1, 1),
        (
            "blob_count=50&max_blob_size=1000b&max_total_data_size=1049b",
            50,
            1000,
            1049,
        ),
        (
            "blob_count=1000&max_blob_size=5mb&max_total_data_size=20mb",
            1000,
            5 << 20,
            20 << 20,
        ),
    ] {
        let sizes = req(q).sizes(&mut Random(5));
        assert_eq!((sizes.len(), *sizes.iter().max().unwrap()), (n, max), "{q}");
        assert!(
            sizes.iter().sum::<u64>() <= total && sizes.iter().all(|s| *s > 0),
            "{q}"
        );
    }
    // the same seed gives the same sizes
    assert_eq!(req("").sizes(&mut Random(9)), req("").sizes(&mut Random(9)));
}

#[test]
fn a_good_storage_passes() {
    let (d, rd) = (Dir::new("anok"), Dir::new("anok-repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    for q in [
        "blob_count=40&max_blob_size=300kb&seed=3",
        "blob_count=40&max_blob_size=300kb&rare_action_probability=1",
        "blob_count=40&max_blob_size=300kb&rare_action_probability=0.5&rarely_abort_writes=false&concurrency=1",
        "blob_count=30&max_blob_size=1b&rare_action_probability=0.5&register_operation_count=200",
    ] {
        let v = good(&s, "POST", &format!("{RUN}?detailed=true&timeout=5m&{q}"), J::Null);
        let n = v["blob_count"].as_u64().unwrap();
        let details = v["details"].as_array().unwrap();
        assert_eq!(
            (v["summary"]["write"]["count"].as_u64().unwrap(), details.len() as u64),
            (n, n),
            "{v}"
        );
        let sum = |f: &dyn Fn(&J) -> u64| details.iter().map(f).sum::<u64>();
        let size = |d: &J| d["blob"]["size_bytes"].as_u64().unwrap();
        let twice = |d: &J| {
            if d["blob"]["overwritten"] == true {
                2 * size(d)
            } else {
                size(d)
            }
        };
        assert_eq!(v["summary"]["write"]["total_size_bytes"], sum(&twice));
        let found = |d: &J| {
            d["reads"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["found"] == true)
                .count() as u64
        };
        assert_eq!(v["summary"]["read"]["count"], sum(&found));
        // nothing of it is left, not even a directory
        assert_eq!(st.list("").unwrap(), Vec::<String>::new());
        assert_eq!(std::fs::read_dir(&rd.0).unwrap().count(), 0);
    }
    let v = good(
        &s,
        "POST",
        &format!("{RUN}?blob_count=2&max_blob_size=9b&human=false"),
        J::Null,
    );
    assert!(
        v["max_blob_size"].is_null() && v["max_blob_size_bytes"] == 9 && v["listing_elapsed"].is_null(),
        "{v}"
    );
}

/// A storage that does one thing wrong.
struct Faulty {
    inner: Store,
    how: &'static str,
}

impl ObjectStore for Faulty {
    fn put(&self, n: &str, d: &[u8]) -> EsResult<()> {
        self.inner.put(n, d)
    }
    fn get(&self, n: &str) -> EsResult<Option<Vec<u8>>> {
        let mut b = self.inner.get(n)?;
        if let ("flips", Some(b)) = (self.how, &mut b) {
            if let Some(x) = b.last_mut() {
                *x ^= 1;
            }
        }
        if let ("cuts", Some(b)) = (self.how, &mut b) {
            b.truncate(b.len() / 2);
        }
        Ok(b.filter(|_| self.how != "hides"))
    }
    fn open_part(&self, n: &str, from: u64, len: u64) -> EsResult<Option<Box<dyn Read + Send>>> {
        let from = if self.how == "ranges" { 0 } else { from };
        let Some(b) = self.get(n)? else { return Ok(None) };
        let part = b
            .into_iter()
            .skip(from as usize)
            .take(len as usize)
            .collect::<Vec<u8>>();
        Ok(Some(Box::new(std::io::Cursor::new(part))))
    }
    fn list(&self, p: &str) -> EsResult<Vec<String>> {
        let mut l = self.inner.list(p)?;
        if self.how == "unlisted" && p.ends_with("test-blob-") {
            l.pop();
        }
        if self.how == "ignores the prefix" && p.contains("no-such") {
            return self.inner.list("");
        }
        Ok(l)
    }
    fn delete(&self, n: &str) -> EsResult<()> {
        if self.how == "keeps" && n.contains("test-blob-0-") {
            return Ok(());
        }
        self.inner.delete(n)
    }
    fn describe(&self) -> String {
        "faulty".into()
    }
    fn put_if_absent(&self, n: &str, d: &[u8]) -> EsResult<bool> {
        match self.how {
            "overwrites" => self.inner.put(n, d).map(|()| true),
            "never creates" => Ok(false),
            "no conditions" => Err(EsError::new(503, "storage_exception", "501: not supported")),
            _ => self.inner.put_if_absent(n, d),
        }
    }
    fn head(&self, n: &str) -> EsResult<Option<u64>> {
        self.inner.head(n)
    }
    fn put_stream(&self, n: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        let mut b = Vec::new();
        let done = r.read_to_end(&mut b);
        match (self.how, done) {
            ("loses", Ok(_)) => Ok(()),
            ("writes once", Ok(_)) => self.inner.put_if_absent(n, &b).map(drop),
            ("keeps parts", Err(e)) => {
                self.inner.put(n, &b)?;
                Err(EsError::new(503, "storage_exception", e.to_string()))
            }
            (_, Err(e)) => Err(EsError::new(503, "storage_exception", e.to_string())),
            _ => self.inner.put_stream(n, &mut &b[..], len),
        }
    }
}

#[test]
fn what_a_storage_does_wrong_is_found() {
    let (d, rd) = (Dir::new("anbad"), Dir::new("anbad-repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let q = "?blob_count=30&max_blob_size=64kb&concurrency=4&timeout=5m&seed=11";
    for (how, more, why) in [
        ("flips", "", "another byte at ["),
        ("cuts", "", "bytes, and the store told of"),
        ("hides", "", "reported blob not found after it was written"),
        ("ranges", "", "another byte at ["),
        ("loses", "", "after it was written"),
        ("writes once", "&rare_action_probability=1", "another byte at ["),
        ("keeps parts", "&rare_action_probability=0.5", "after it was written"),
        ("unlisted", "", "expected blobs [test-blob-"),
        ("ignores the prefix", "", "should be empty"),
        ("overwrites", "", "overwrite"),
        ("never creates", "", "was not exclusive"),
        ("no conditions", "", "not supported"),
        ("keeps", "", "failed to clean up blobs [temp-analysis-"),
    ] {
        let reg = Reg::new(Arc::new(Faulty { inner: st.clone(), how }));
        good(&s, "PUT", "/_snapshot/r?verify=false", reg.def());
        let (status, v) = call(&s, "POST", &format!("{RUN}{q}{more}"), J::Null);
        let text = v.to_string();
        assert_eq!(
            (status, &v["error"]["type"]),
            (500, &json!("repository_verification_exception")),
            "{how}: {v}"
        );
        assert!(text.contains("behaved incorrectly"), "{how}: {v}");
        // (several checks may see it, and the first of them tells)
        let also = match how {
            "never creates" if text.contains("checks failed") => "checks failed",
            "never creates" | "overwrites" => "succeeded",
            "hides" => "was not exclusive",
            "flips" | "cuts" => "was not",
            _ => why,
        };
        assert!(
            v["error"]["caused_by"].to_string().contains(why) || text.contains(also),
            "{how}: {v}"
        );
        let left = st.list("").unwrap();
        assert_eq!(left.len(), usize::from(how == "keeps"), "{how}: {left:?}");
        left.iter().for_each(|n| st.delete(n).unwrap());
    }
}

/// The time it may take, and a cancelled one: both leave nothing behind.
#[test]
fn an_analysis_that_is_ended() {
    let (d, rd) = (Dir::new("anend"), Dir::new("anend-repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    let mut def = reg.def();
    def["settings"]["max_snapshot_bytes_per_sec"] = json!("20kb");
    good(&s, "PUT", "/_snapshot/r", def);
    let t = Instant::now();
    let (status, v) = call(&s, "POST", &format!("{RUN}?timeout=300ms"), J::Null);
    assert!(t.elapsed() < Duration::from_secs(20));
    assert_eq!(status, 500, "{v}");
    assert_eq!(
        v["error"]["caused_by"]["reason"],
        "[r] analysis timed out after [300ms]"
    );
    assert!(st.list("").unwrap().is_empty());

    let t = {
        let s = s.clone();
        rdb_common::thread::spawn(move || call(&s, "POST", &format!("{RUN}?timeout=10m&seed=5"), J::Null))
    };
    let until = Instant::now() + Duration::from_secs(30);
    while st.list("temp-analysis-").unwrap().is_empty() {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(5));
    }
    let v = good(&s, "GET", &format!("/_tasks?actions={ACTION}&detailed=true"), J::Null);
    let (id, task) = v["nodes"].as_object().unwrap().values().next().unwrap()["tasks"]
        .as_object()
        .unwrap()
        .iter()
        .next()
        .unwrap();
    let about = task["description"].as_str().unwrap();
    assert!(
        about.starts_with("analysis [repository=r, blobCount=100, concurrency=10, ") && about.contains("timeout=10m"),
        "{about}"
    );
    good(&s, "POST", &format!("/_tasks/{id}/_cancel"), J::Null);
    let (status, v) = t.join().unwrap();
    assert_eq!(
        (status, &v["error"]["caused_by"]["reason"]),
        (500, &json!("[r] analysis cancelled")),
        "{v}"
    );
    assert!(st.list("").unwrap().is_empty());
    assert_eq!(std::fs::read_dir(&rd.0).unwrap().count(), 0);
}

/// More than there is room for is not begun.
#[test]
fn an_analysis_larger_than_the_disk() {
    let (d, rd) = (Dir::new("anbig"), Dir::new("anbig-repo"));
    let s = server(&d.0);
    let reg = Reg::new(fs(&rd.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    let (status, _, why) = bad(
        &s,
        "POST",
        &format!("{RUN}?max_blob_size=4096pb&max_total_data_size=8191pb"),
        J::Null,
    );
    assert!(status == 400 && why.contains("of free space"), "{why}");
    let (status, _, why) = bad(&s, "POST", &format!("{RUN}?register_operation_count=100001"), J::Null);
    assert!(status == 400 && why.contains("register_operation_count"), "{why}");
}

#[test]
fn a_service_like_s3() {
    let (fake, _, st) = s3();
    let d = Dir::new("ans3");
    let s = server(&d.0);
    let st: Store = Arc::new(st);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    let q = "?blob_count=30&max_blob_size=6mb&max_total_data_size=40mb&rare_action_probability=0.3&timeout=5m&seed=2";
    fake.throttle.store(50, Ordering::SeqCst);
    good(&s, "POST", &format!("{RUN}{q}"), J::Null);
    fake.throttle.store(0, Ordering::SeqCst);
    assert!(fake.is_empty());
    // one that does not know conditional writes, and says nothing
    fake.unconditional.store(true, Ordering::SeqCst);
    let (status, v) = call(&s, "POST", &format!("{RUN}{q}"), J::Null);
    assert_eq!(status, 500, "{v}");
    assert!(fake.is_empty());
}

#[test]
fn analyses_answer_as_elasticsearch() {
    let text = include_str!("testdata/es_recorded_analyze.jsonl");
    assert_eq!(super::clone::tests::as_recorded(text), 75);
}

#[test]
fn a_service_like_gcs() {
    let (fake, endpoint) = crate::snaptests::FakeGcs::start();
    let d = Dir::new("angcs");
    let s = server(&d.0);
    let st = objstore::GcsStore::new(&endpoint, crate::snaptests::BUCKET, "some/where").unwrap();
    let reg = Reg::new(Arc::new(st));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    let q = "?blob_count=30&max_blob_size=300kb&rare_action_probability=0.3&timeout=5m&seed=2";
    fake.throttle.store(50, Ordering::SeqCst);
    good(&s, "POST", &format!("{RUN}{q}"), J::Null);
    assert!(fake.objects.lock().unwrap().is_empty());
}
