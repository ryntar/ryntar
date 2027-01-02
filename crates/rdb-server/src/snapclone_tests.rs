//! Clones of snapshots: the answers of Elasticsearch, and that no file of one goes with the other.
use super::*;
use crate::snaptests::{bad, bulk, call, contents, fs, good, no_garbage, restored, server, Dir, Dying, Reg, Watched};

/// The requests of a file with the recorded answers of Elasticsearch get the same ones here, but for what differs from
/// run to run; how many were compared.
pub(crate) fn as_recorded(text: &str) -> usize {
    let (d, repos) = (Dir::new("rec"), Dir::new("rec-repo"));
    let root = repos.0.to_str().unwrap().to_string();
    let _alone = crate::analysis_files::ALONE.lock().unwrap_or_else(|p| p.into_inner());
    objstore::configure_repo_policy(std::slice::from_ref(&root), &[], &[]).unwrap();
    let s = server(&d.0);
    let blank: Vec<(regex::Regex, &str)> = [
        (r#""(uuid|version|temp_path|blob_path|id|name|timestamp|[a-z_]*time|[a-z_]*elapsed|[a-z_]*throttled|[a-z_]*wait|duration)":"[^"]*""#, r#""$1":"""#),
        (
            r#""((?:[a-z_]*time_in_millis|timestamp_in_millis|duration_in_millis|version_id|size_in_bytes|file_count|[a-z_]*_nanos)[a-z_]*)":-?\d+"#,
            r#""$1":0"#,
        ),
        // (what the files of a repository are, and how often it changed)
        (r#""(blobs":\{"verified|verified_size_in_bytes|(?:final_repository_)?generation)":\d+"#, r#""$1":0"#),
        (r#""verified_size":"[^"]*""#, r#""verified_size":"""#),
        (r#","suppressed":\[\{"type":"[^"]*","reason":"[^"]*"\}\]"#, ""),
        (r"/[A-Za-z0-9_-]{20,22}([\]/ ])", "/UUID$1"),
        (r"temp-analysis-[A-Za-z0-9_-]{20,22}", "temp-analysis-UUID"),
        (r"20\d\d\.\d\d\.\d\d", "TODAY"),
        (r#""(creat|modifi)ed_date_millis":\d+"#, r#""${1}ed_date_millis":0"#),
    ]
    .iter()
    .map(|(re, to)| (regex::Regex::new(re).unwrap(), *to))
    .collect();
    let plain = |t: &str| {
        let t = blank
            .iter()
            .fold(t.to_string(), |t, (re, to)| re.replace_all(&t, *to).into_owned());
        crate::jsonin::from_str::<J>(&t).map_or(J::String(t), |v| sorted(&v))
    };
    let (mut wrong, mut n) = (Vec::new(), 0);
    for line in text.lines() {
        let step: J = crate::jsonin::from_str(line).unwrap();
        let (method, target) = (step["method"].as_str().unwrap(), step["path"].as_str().unwrap());
        let (path, query) = crate::http::parse_target(target);
        let body = step["body"].as_str().unwrap_or("");
        let r = s.handle(&Request {
            method: method.into(),
            path,
            query,
            headers: vec![],
            body: body.replace("/ROOT", &root).into_bytes(),
        });
        let got = String::from_utf8(r.body.to_vec()).unwrap().replace(&root, "/ROOT");
        // (two snapshots of one millisecond are listed by name)
        std::thread::sleep(Duration::from_millis(2));
        let Some(want) = step["answer"].as_str() else {
            assert!(r.status < 300, "{line}: {got}");
            continue;
        };
        n += 1;
        if step["status"] != json!(r.status) || plain(want) != plain(&got) {
            wrong.push(format!(
                "{method} {target} {body}\n  es     {} {want}\n  ryntar {} {got}",
                step["status"], r.status
            ));
        }
    }
    objstore::forget_repo_policy();
    assert!(wrong.is_empty(), "{} of {n} differ\n{}", wrong.len(), wrong.join("\n"));
    n
}

/// Lists whose order says nothing are sorted.
fn sorted(v: &J) -> J {
    match v {
        J::Object(o) => J::Object(o.iter().map(|(k, x)| (k.clone(), sorted(x))).collect()),
        J::Array(a) => {
            let mut a: Vec<J> = a.iter().map(sorted).collect();
            a.sort_by_key(J::to_string);
            J::Array(a)
        }
        v => v.clone(),
    }
}

#[test]
fn clones_answer_as_elasticsearch() {
    let n = as_recorded(include_str!("testdata/es_recorded_clone.jsonl"));
    assert_eq!(n, 87);
}

/// A file of a clone stays when its source goes, and the other way round; with the last of them it goes.
#[test]
fn the_files_of_a_clone_are_its_own() {
    let (d, rd) = (Dir::new("clone"), Dir::new("clone-repo"));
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
        bulk(&s, i, 0..50, i);
    }
    good(&s, "POST", "/a/_refresh", J::Null);
    good(&s, "DELETE", "/a/_doc/7", J::Null);
    let (a, b) = (contents(&s, "a"), contents(&s, "b"));
    good(&s, "PUT", "/_snapshot/r/src?wait_for_completion=true", J::Null);
    let files = |p: &str| st.list(p).unwrap().len();
    let all = files("blobs/");
    good(&s, "PUT", "/_snapshot/r/src/_clone/c", json!({"indices": "a"}));
    assert_eq!(files("blobs/"), all);
    no_garbage(&*st);
    // the source first
    good(&s, "DELETE", "/_snapshot/r/src", J::Null);
    let rest = files("blobs/");
    assert!(rest > 0 && rest < all, "{rest} of {all}");
    no_garbage(&*st);
    assert_eq!(restored(&s, "r", "c", "a"), a);
    assert_eq!(
        bad(&s, "POST", "/_snapshot/r/c/_restore", json!({"indices": "b"})).0,
        404
    );
    // the clone first
    good(&s, "PUT", "/_snapshot/r/two?wait_for_completion=true", J::Null);
    good(&s, "PUT", "/_snapshot/r/two/_clone/d", json!({"indices": "*"}));
    good(&s, "PUT", "/_snapshot/r/d/_clone/e", json!({"indices": "b"}));
    for gone in ["c", "d"] {
        good(&s, "DELETE", &format!("/_snapshot/r/{gone}"), J::Null);
        no_garbage(&*st);
    }
    assert_eq!(
        (restored(&s, "r", "two", "a"), restored(&s, "r", "two", "b")),
        (a, b.clone())
    );
    // the indices of a clone may be gone, and the next snapshot finds its files there
    good(&s, "DELETE", "/_snapshot/r/two", J::Null);
    let of_b = files("blobs/");
    good(
        &s,
        "PUT",
        "/_snapshot/r/again?wait_for_completion=true",
        json!({"indices": "b"}),
    );
    assert_eq!(files("blobs/"), of_b);
    good(&s, "DELETE", "/b", J::Null);
    good(&s, "POST", "/_snapshot/r/e/_restore?wait_for_completion=true", J::Null);
    assert_eq!(contents(&s, "b"), b);
    for gone in ["e", "again"] {
        good(&s, "DELETE", &format!("/_snapshot/r/{gone}"), J::Null);
    }
    assert_eq!((files("blobs/"), files("snap-")), (0, 0));
}

/// The source is deleted while it is cloned: at whatever moment, there is a whole clone or none.
#[test]
fn a_source_deleted_meanwhile() {
    let (d, d2, rd) = (Dir::new("cldel"), Dir::new("cldel2"), Dir::new("cldel-repo"));
    let (s, other) = (server(&d.0), server(&d2.0));
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&other, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/a", J::Null);
    bulk(&s, "a", 0..30, "x");
    let want = contents(&s, "a");
    // at the writing of: the marker, the description
    for at in [0, 1, 2] {
        let seen = Arc::new(AtomicUsize::new(0));
        let armed = Arc::new(AtomicBool::new(false));
        let (o, n, arm) = (other.clone(), seen.clone(), armed.clone());
        let before = Box::new(move |name: &str| {
            if name == "snap-c.json" && arm.load(Ordering::SeqCst) && n.fetch_add(1, Ordering::SeqCst) == at {
                // (on a thread of its own, as another server would)
                rdb_common::thread::scope(|s| drop(s.spawn(|| good(&o, "DELETE", "/_snapshot/r/src", J::Null)).join()));
            }
        });
        let slow = Reg::new(Arc::new(Watched {
            inner: st.clone(),
            before,
        }));
        good(&s, "PUT", "/_snapshot/r", slow.def());
        good(&s, "PUT", "/_snapshot/r/src?wait_for_completion=true", J::Null);
        armed.store(true, Ordering::SeqCst);
        let (status, v) = call(&s, "PUT", "/_snapshot/r/src/_clone/c", json!({"indices": "a"}));
        armed.store(false, Ordering::SeqCst);
        assert!(st.get("snap-src.json").unwrap().is_none(), "{at}");
        match status {
            200 => assert_eq!(restored(&s, "r", "c", "a"), want, "{at}"),
            _ => {
                assert_eq!(
                    (status, &v["error"]["type"]),
                    (404, &json!("snapshot_missing_exception")),
                    "{at}: {v}"
                );
                assert!(st.get("snap-c.json").unwrap().is_none());
            }
        }
        assert_eq!(status, if at == 0 { 404 } else { 200 }, "{at}");
        let _ = call(&s, "DELETE", "/_snapshot/r/c", J::Null);
        good(&s, "POST", "/_snapshot/r/_cleanup", J::Null);
        assert_eq!(st.list("blobs/").unwrap().len(), 0, "{at}");
    }
}

/// Killed at any step, a clone takes nothing from its source, and the name is free again when its marker is old.
#[test]
fn a_crash_while_cloning() {
    let (d, rd) = (Dir::new("clcrash"), Dir::new("clcrash-repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let dying = Dying::new(st.clone());
    let (reg, plain) = (Reg::new(dying.clone()), Reg::new(st.clone()));
    good(&s, "PUT", "/_snapshot/r", plain.def());
    good(&s, "PUT", "/a", J::Null);
    bulk(&s, "a", 0..30, "x");
    let want = contents(&s, "a");
    good(&s, "PUT", "/_snapshot/r/src?wait_for_completion=true", J::Null);
    let mut whole = 0;
    for n in 0.. {
        good(&s, "PUT", "/_snapshot/r?verify=false", reg.def());
        dying.arm(n, n % 2 == 0);
        let (status, _) = call(&s, "PUT", "/_snapshot/r/src/_clone/c", json!({"indices": "a"}));
        let died = dying.dead();
        dying.arm(u64::MAX, false);
        good(&s, "PUT", "/_snapshot/r?verify=false", plain.def());
        crate::snaptests::age(&*st);
        good(&s, "POST", "/_snapshot/r/_cleanup", J::Null);
        assert_eq!(restored(&s, "r", "src", "a"), want, "{n}");
        if st.get("snap-c.json").unwrap().is_some() {
            whole += 1;
            assert_eq!(restored(&s, "r", "c", "a"), want, "{n}");
            good(&s, "DELETE", "/_snapshot/r/c", J::Null);
        } else {
            assert_ne!(status, 200, "{n}");
        }
        no_garbage(&*st);
        if !died {
            break;
        }
    }
    assert!(whole >= 1);
}

/// A clone is no snapshot of the policy that made its source, counts for `max_snapshots`, and has the keys of the kv
/// module only by name.
#[test]
fn what_a_clone_takes_over() {
    let (d, rd) = (Dir::new("clslm"), Dir::new("clslm-repo"));
    let s = server(&d.0);
    let st = fs(&rd.0);
    let reg = Reg::new(st.clone());
    good(&s, "PUT", "/_snapshot/r", reg.def());
    good(&s, "PUT", "/a", J::Null);
    bulk(&s, "a", 0..5, "x");
    good(&s, "PUT", "/_snapshot/r/src?wait_for_completion=true", J::Null);
    // as a policy makes it, with keys, and with a shard that failed
    let mut v: J = crate::jsonin::from_slice(&st.get("snap-src.json").unwrap().unwrap()).unwrap();
    v["slm"] = json!({"policy": "p", "owner": "o"});
    v["metadata"] = json!({"policy": "p"});
    v["global"]["kv"] = json!({"blob": "kv/x-0.resp", "keys": 1, "size_in_bytes": 1, "crc32": 1});
    v["version_id"] = json!(99_999_999);
    v["version"] = json!("99");
    st.put("kv/x-0.resp", b"x").unwrap();
    st.put("snap-src.json", v.to_string().as_bytes()).unwrap();
    good(&s, "PUT", "/_snapshot/r/src/_clone/c", json!({"indices": "a"}));
    let c: J = crate::jsonin::from_slice(&st.get("snap-c.json").unwrap().unwrap()).unwrap();
    assert!(c["slm"].is_null() && c["streams"].is_null(), "{c}");
    assert_eq!((&c["metadata"], &c["version"]), (&json!({}), &json!("99")));
    assert_eq!(c["global"], v["global"]);
    assert_eq!(c["payload"]["a"]["meta"], v["payload"]["a"]["meta"]);
    good(&s, "DELETE", "/_snapshot/r/src", J::Null);
    assert_eq!(st.list("kv/").unwrap(), ["kv/x-0.resp"]);
    good(&s, "DELETE", "/_snapshot/r/c", J::Null);
    assert!(st.list("kv/").unwrap().is_empty());

    v["payload"]["a"]["shards"][0]["failed"] = json!(true);
    v["payload"]["a"]["shards"][0]["segs"] = json!([]);
    st.put("snap-src.json", v.to_string().as_bytes()).unwrap();
    let (status, ty, why) = bad(&s, "PUT", "/_snapshot/r/src/_clone/c", json!({"indices": "a"}));
    assert_eq!((status, ty.as_str()), (500, "snapshot_exception"));
    assert!(
        why.starts_with("[default:r:c/") && why.contains("Can't clone index [[a/"),
        "{why}"
    );
    assert!(why.ends_with("]] because its snapshot was not successful."), "{why}");
    // what cannot be read is no source
    st.put("snap-src.json", b"{").unwrap();
    assert_eq!(
        bad(&s, "PUT", "/_snapshot/r/src/_clone/c", json!({"indices": "a"})).1,
        "snapshot_exception"
    );
    st.delete("snap-src.json").unwrap();
    assert!(st.list("snap-").unwrap().is_empty());

    let mut few = reg.def();
    few["settings"]["max_snapshots"] = json!("2");
    good(&s, "PUT", "/_snapshot/r", few);
    good(&s, "PUT", "/_snapshot/r/one?wait_for_completion=true", J::Null);
    for c in ["two", "three"] {
        std::thread::sleep(Duration::from_millis(3));
        good(
            &s,
            "PUT",
            &format!("/_snapshot/r/one/_clone/{c}"),
            json!({"indices": "a"}),
        );
    }
    assert_eq!(st.list("snap-").unwrap(), ["snap-three.json", "snap-two.json"]);
    no_garbage(&*st);
}
