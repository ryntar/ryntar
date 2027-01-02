//! Snapshot lifecycle policies: the API as Elasticsearch answers it, the times, and above all that the retention deletes
//! nothing but what it has to.
use crate::btree::BTreeSet;
use std::time::{Duration, Instant};

use rdb_common::sync::Arc;
use serde_json::{json, Value as J};

use crate::api::Server;
use crate::slmrun::{self, tick};
use crate::snaptests::{bad, bulk, call, fs, good, server, Dir, Reg};

const DAY: i64 = 86_400_000;

fn now() -> i64 {
    crate::util::now_ms() as i64
}

/// A server with the repository `r` and the index `a`.
struct Bed {
    s: Arc<Server>,
    _reg: Reg,
    at: Dir,
    dir: Dir,
}

fn bed(tag: &str) -> Bed {
    let (dir, at) = (Dir::new(tag), Dir::new(&format!("{tag}-repo")));
    let s = server(&dir.0);
    bulk(&s, "a", 0..5, "x");
    let reg = Reg::new(fs(&at.0));
    good(&s, "PUT", "/_snapshot/r", reg.def());
    Bed { s, _reg: reg, at, dir }
}

#[track_caller]
fn until(what: &str, f: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(60);
    while !f() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn policy(retention: J, config: J) -> J {
    json!({"name": "s", "schedule": "0 0 1 1 1 ? 2090", "repository": "r", "retention": retention, "config": config})
}

fn shown(s: &Server, id: &str) -> J {
    good(s, "GET", &format!("/_slm/policy/{id}"), J::Null)[id].clone()
}

/// Runs a policy now and waits for the end.
#[track_caller]
fn run(s: &Server, id: &str) -> String {
    let r = good(s, "POST", &format!("/_slm/policy/{id}/_execute"), J::Null);
    let name = r["snapshot_name"].as_str().unwrap().to_string();
    until("the run ends", || {
        let p = shown(s, id);
        p["last_success"]["snapshot_name"] == name.as_str() || p["last_failure"]["snapshot_name"] == name.as_str()
    });
    name
}

fn names(s: &Server) -> BTreeSet<String> {
    let all = good(s, "GET", "/_snapshot/r/_all", J::Null);
    let all = all["snapshots"].as_array().unwrap().iter();
    all.map(|x| x["snapshot"].as_str().unwrap().to_string()).collect()
}

fn retain(s: &Server) {
    good(s, "POST", "/_slm/_execute_retention", J::Null);
    until("the retention ends", || {
        !s.snaps.retaining.load(std::sync::atomic::Ordering::SeqCst)
    });
}

/// Moves the last change of a policy into the past: with a schedule of an hour a time has just come.
fn is_time(s: &Server, id: &str, ago: i64) {
    let mut p = (*s.meta_doc(crate::slm::POLICIES, id).unwrap()).clone();
    p["modified_date"] = json!(now() - ago);
    s.meta_put(crate::slm::POLICIES, id, p).unwrap();
}

#[test]
fn answers_as_elasticsearch() {
    let b = bed("slm-rec");
    let mut wrong = Vec::new();
    let mut n = 0;
    for line in include_str!("testdata/es_recorded_slm.jsonl").lines() {
        let (method, path, body, status, want): (String, String, Option<String>, u16, J) =
            crate::jsonin::from_str(line).unwrap();
        let (of, query) = path.split_once('?').unwrap_or((&path, ""));
        let of: String = percent(of);
        let path_q = if query.is_empty() { of } else { format!("{of}?{query}") };
        let (got_status, got) = call(&b.s, &method, &path_q, body.clone().map_or(J::Null, J::String));
        n += 1;
        let (mut want, mut got) = (want, got);
        for v in [&mut want, &mut got] {
            level(v);
        }
        // (there had been policies before the recording)
        let text = got.to_string().replace(", no policies are configured", "");
        got = crate::jsonin::from_str(&text).unwrap();
        // (the last step is done by a thread, which a test has not)
        if path == "/_slm/status" && got["operation_mode"] == "STOPPING" {
            got = json!({"operation_mode": "STOPPED"});
        }
        // (what stays as it is: this server keeps no history, and tells no more of a cron expression than that it is wrong)
        let but = path == "/_cluster/settings"
            && body.as_ref().is_some_and(|b| {
                b.contains("history_index_enabled\": true") || b.contains("foo\"") || b.contains("\"1h\"")
            });
        // (what every unknown path is answered with, and how a name with a wrong unit or a number that is too large is put)
        let other = ["/_slm/foo", "/_slm", "/_slm/policy/p/x"].contains(&path.as_str())
            || body
                .as_ref()
                .is_some_and(|b| b.contains("{now/q}") || b.contains("3000000000"));
        if other {
            assert_eq!(got_status, 400, "{path}");
            continue;
        }
        if but {
            assert!(
                got_status >= 400 || body.as_ref().is_some_and(|b| b.contains("slm.foo")),
                "{path}"
            );
            continue;
        }
        if (got_status, &got) != (status, &want) {
            wrong.push(format!(
                "{method} {path} {body:?}\n  {status} {want}\n  {got_status} {got}"
            ));
        }
    }
    assert!(n > 200);
    assert!(wrong.is_empty(), "{} of {n}:\n{}", wrong.len(), wrong.join("\n"));
}

fn percent(s: &str) -> String {
    let b = s.as_bytes();
    let (mut out, mut i) = (Vec::new(), 0);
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

/// Takes out what another server and another day say otherwise, and the texts of Java's own exceptions.
fn level(v: &mut J) {
    match v {
        J::Object(o) => {
            if o.get("type")
                .is_some_and(|t| t == "illegal_argument_exception" || t == "x_content_parse_exception")
            {
                let java = |c: &J| {
                    c["type"] == "number_format_exception"
                        || c["reason"].as_str().is_some_and(|r| r.contains("[Source:"))
                };
                if o.get("caused_by").is_some_and(java) {
                    o.remove("caused_by");
                }
            }
            for k in [
                "modified_date",
                "modified_date_millis",
                "retention_runs",
                "version",
                "line",
                "col",
            ] {
                if o.contains_key(k) {
                    o.insert(k.into(), json!("_"));
                }
            }
            // (the message of a body that is no JSON is the reader's)
            if o.get("reason")
                .and_then(J::as_str)
                .is_some_and(|r| r.contains("end of file") || r.contains("EOF") || r.contains("end-of-input"))
            {
                *v = json!("no JSON");
                return;
            }
            o.values_mut().for_each(level);
        }
        J::Array(a) => a.iter_mut().for_each(level),
        _ => {}
    }
}

#[test]
fn a_policy_makes_snapshots_and_tells_of_them() {
    let b = bed("slm-run");
    let s = &b.s;
    let p = json!({"name": "<s-{now/d}>", "schedule": "0 30 1 * * ?", "repository": "r",
        "config": {"indices": "a", "metadata": {"by": "me"}}});
    good(s, "PUT", "/_slm/policy/p", p);
    let one = run(s, "p");
    let p = shown(s, "p");
    assert_eq!(p["stats"]["snapshots_taken"], 1);
    assert_eq!(p["last_success"]["snapshot_name"], one.as_str());
    assert!(p["last_success"]["start_time"].as_i64().unwrap() <= p["last_success"]["time"].as_i64().unwrap());
    assert!(p["in_progress"].is_null() && p["last_failure"].is_null());
    let of = good(s, "GET", &format!("/_snapshot/r/{one}"), J::Null)["snapshots"][0].clone();
    assert_eq!(of["metadata"], json!({"by": "me", "policy": "p"}));
    assert_eq!(of["indices"], json!(["a"]));
    assert!(of["slm"].is_null(), "{of}");
    assert!(one.starts_with("s-2") && one.len() > 30, "{one}");
    let by = good(s, "GET", "/_snapshot/r/_all?slm_policy_filter=p", J::Null);
    assert_eq!(by["total"], 1);

    // (a run that fails is told of, and leaves the last one that did not)
    good(
        s,
        "PUT",
        "/_slm/policy/p",
        policy(json!({}), json!({"indices": "none"})),
    );
    let two = run(s, "p");
    let p = shown(s, "p");
    assert_eq!(p["version"], 2);
    assert_eq!(
        (&p["stats"]["snapshots_taken"], &p["stats"]["snapshots_failed"]),
        (&json!(1), &json!(1))
    );
    assert_eq!(p["last_success"]["snapshot_name"], one.as_str());
    let why: J = crate::jsonin::from_str(p["last_failure"]["details"].as_str().unwrap()).unwrap();
    assert_eq!(why["type"], "index_not_found_exception");
    assert_eq!(names(s), BTreeSet::from_iter([one.clone()]));
    assert_ne!(one, two);
    let all = good(s, "GET", "/_slm/stats", J::Null);
    assert_eq!(
        (&all["total_snapshots_taken"], &all["total_snapshots_failed"]),
        (&json!(1), &json!(1))
    );
    assert_eq!(all["policy_stats"][0]["policy"], "p");

    // what a policy did goes with it, its snapshots stay
    good(s, "DELETE", "/_slm/policy/p", J::Null);
    assert_eq!(good(s, "GET", "/_slm/stats", J::Null)["policy_stats"], json!([]));
    good(s, "PUT", "/_slm/policy/p", policy(json!({}), json!({})));
    assert!(shown(s, "p")["last_success"].is_null());
    assert_eq!(names(s), BTreeSet::from_iter([one]));
}

// ------------------------------------------------------------------ the times

#[test]
fn a_time_has_one_snapshot() {
    let b = bed("slm-time");
    let s = &b.s;
    let mut p = policy(json!({}), json!({"indices": "a"}));
    p["schedule"] = json!("1h");
    good(s, "PUT", "/_slm/policy/p", p);
    let taken = |s: &Server| shown(s, "p")["stats"]["snapshots_taken"].as_u64().unwrap();
    tick(s, now(), now(), true);
    assert!(s.meta_doc(slmrun::STATE, "p").is_none(), "no time has come");

    is_time(s, "p", 3_600_000 + 1000);
    // (several rounds, and two servers that both think they lead)
    rdb_common::thread::side_by_side((0..6).collect::<Vec<u32>>(), |_| tick(s, now(), now(), true));
    until("it is made", || taken(s) > 0 && shown(s, "p")["in_progress"].is_null());
    tick(s, now(), now(), true);
    assert_eq!(names(s).len(), 1);
    assert_eq!(taken(s), 1);

    // the server is started again: the time is claimed for good
    drop(b.s);
    let s = &server(&b.dir.0);
    tick(s, now(), now(), true);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!((names(s).len(), taken(s)), (1, 1));

    // one that passed a moment ago, as nobody led, is made up for; one of long ago is not
    for (ago, more) in [(3_600_000 + 11 * 60_000, 0), (3_600_000 + 5 * 60_000, 1)] {
        s.meta_replace(slmrun::STATE, "p", s.meta_doc(slmrun::STATE, "p").as_deref(), None)
            .unwrap();
        is_time(s, "p", ago);
        tick(s, now(), now(), true);
        until("the run ends", || shown(s, "p")["in_progress"].is_null());
        assert_eq!(names(s).len(), 1 + more, "{ago}");
    }
}

#[test]
fn a_stopped_management_makes_nothing_by_itself() {
    let b = bed("slm-stop");
    let s = &b.s;
    let mut p = policy(json!({}), json!({"indices": "a"}));
    p["schedule"] = json!("1h");
    good(s, "PUT", "/_slm/policy/p", p);
    let mode = || good(s, "GET", "/_slm/status", J::Null)["operation_mode"].clone();
    good(s, "POST", "/_slm/stop", J::Null);
    assert_eq!(mode(), "STOPPING");
    is_time(s, "p", 3_600_000 + 1000);
    tick(s, now(), now(), true);
    assert_eq!(mode(), "STOPPED");
    good(s, "POST", "/_slm/stop", J::Null);
    assert_eq!(mode(), "STOPPED");
    tick(s, now(), now(), true);
    assert!(names(s).is_empty());
    // (who asks for a snapshot gets it)
    run(s, "p");
    // the time that passed meanwhile is over
    good(s, "POST", "/_slm/start", J::Null);
    tick(s, now(), now(), true);
    until("the run ends", || shown(s, "p")["in_progress"].is_null());
    assert_eq!((mode(), names(s).len()), (json!("RUNNING"), 1));
}

#[test]
fn a_run_whose_server_is_gone_has_an_end_and_is_not_made_again() {
    let b = bed("slm-gone");
    let s = &b.s;
    good(s, "PUT", "/_slm/policy/p", policy(json!({}), json!({"indices": "a"})));
    let done = run(s, "p");
    let uuid = good(s, "GET", &format!("/_snapshot/r/{done}"), J::Null)["snapshots"][0]["uuid"].clone();
    // as if the server had died before it could keep the end, and another one before it wrote the description
    let mut st = (*s.meta_doc(slmrun::STATE, "p").unwrap()).clone();
    for k in ["last_success", "snapshots_taken"] {
        st.as_object_mut().unwrap().remove(k);
    }
    let run = |name: &str| json!({"name": name, "repository": "r", "start": now(), "run": "gone"});
    st["running"] = json!({uuid.as_str().unwrap(): run(&done), "another": run("s-never")});
    s.meta_put(slmrun::STATE, "p", st).unwrap();
    assert!(shown(s, "p")["in_progress"].is_null());
    assert!(tick(s, now(), now(), true));
    let p = shown(s, "p");
    assert_eq!(p["last_success"]["snapshot_name"], done.as_str(), "{p}");
    assert_eq!(p["last_failure"]["snapshot_name"], "s-never", "{p}");
    assert_eq!(
        (&p["stats"]["snapshots_taken"], &p["stats"]["snapshots_failed"]),
        (&json!(1), &json!(1))
    );
    tick(s, now(), now(), true);
    assert_eq!(shown(s, "p"), p);
    assert_eq!(names(s), BTreeSet::from_iter([done]));
}

// ------------------------------------------------------------------ the retention

/// What is there after the retention of each case, as Elasticsearch 9.5.7 left it: S is a whole snapshot, P one that is not.
#[test]
fn the_retention_gives_up_what_elasticsearch_does() {
    let cases = [
        ("SPSPS", json!({"max_count": 2}), "2 4"),
        ("PSSS", json!({"max_count": 2}), "2 3"),
        ("SSPP", json!({"max_count": 1}), "1 2 3"),
        ("PPP", json!({"max_count": 1}), "0 1 2"),
        ("SPSP", json!({"expire_after": "0s", "min_count": 1}), "2"),
        ("PPP", json!({"expire_after": "0s", "min_count": 1}), ""),
        (
            "SSSP",
            json!({"expire_after": "0s", "min_count": 2, "max_count": 3}),
            "1 2",
        ),
        ("SSS", json!({"min_count": 1}), "0 1 2"),
        ("SP", json!({"expire_after": "10d"}), "0 1"),
        ("PSP", json!({"expire_after": "10d"}), "0 1 2"),
        // (and these are none of its)
        ("SSS", json!({}), "0 1 2"),
        ("SSS", json!({"expire_after": "-1"}), "0 1 2"),
    ];
    for (made, retention, left) in cases {
        assert_eq!(slmrun::tests::left(made, &retention), left, "{made} {retention}");
    }
}

/// Everything in the repository that is not by the policy stays, whatever it looks like.
#[test]
fn the_retention_deletes_only_what_its_policy_made() {
    let b = bed("slm-ret");
    let s = &b.s;
    let only = json!({"indices": "a"});
    for id in ["p", "other"] {
        good(s, "PUT", &format!("/_slm/policy/{id}"), policy(json!({}), only.clone()));
    }
    let mut keep = BTreeSet::new();
    let by_hand = |name: &str, metadata: J| {
        let body = json!({"indices": "a", "metadata": metadata});
        good(s, "PUT", &format!("/_snapshot/r/{name}?wait_for_completion=true"), body);
        name.to_string()
    };
    keep.insert(by_hand("mine", J::Null));
    keep.insert(by_hand("s-as-the-policy", json!({"policy": "p"})));
    keep.insert(by_hand("forged", json!({"policy": "p", "slm": {"policy": "p"}})));
    keep.insert(run(s, "other"));
    let old: Vec<String> = (0..3).map(|_| run(s, "p")).collect();
    keep.insert(by_hand("later", json!({"policy": "p"})));

    // the same repository and the same policy in another cluster: what is there is not its own
    let dir2 = Dir::new("slm-ret2");
    let s2 = &server(&dir2.0);
    bulk(s2, "a", 0..2, "x");
    let reg2 = Reg::new(fs(&b.at.0));
    good(s2, "PUT", "/_snapshot/r", reg2.def());
    let all = json!({"expire_after": "0s"});
    good(s2, "PUT", "/_slm/policy/p", policy(all.clone(), only.clone()));
    let before = names(s);
    retain(s2);
    assert_eq!(names(s), before);
    let theirs = run(s2, "p");
    std::thread::sleep(Duration::from_millis(5));

    // without a retention, or with one that says only how many stay, nothing goes
    retain(s);
    good(
        s,
        "PUT",
        "/_slm/policy/p",
        policy(json!({"min_count": 1}), only.clone()),
    );
    retain(s);
    assert_eq!(good(s, "GET", "/_slm/stats", J::Null)["retention_runs"], 0);
    good(
        s,
        "PUT",
        "/_slm/policy/p",
        policy(json!({"expire_after": "1h"}), only.clone()),
    );
    retain(s);
    for name in old.iter().chain([&theirs]) {
        assert!(names(s).contains(name), "{name}");
    }

    keep.insert(theirs);
    good(
        s,
        "PUT",
        "/_slm/policy/p",
        policy(json!({"max_count": 2}), only.clone()),
    );
    retain(s);
    let with = |more: &[String]| keep.iter().chain(more).cloned().collect::<BTreeSet<String>>();
    assert_eq!(names(s), with(&old[1..]));
    good(s, "PUT", "/_slm/policy/p", policy(all, only));
    retain(s);
    assert_eq!(names(s), with(&[]));
    let stats = good(s, "GET", "/_slm/stats", J::Null);
    assert_eq!(
        (&stats["retention_runs"], &stats["total_snapshots_deleted"]),
        (&json!(3), &json!(3))
    );
    // what stays is whole
    for (i, name) in keep.iter().enumerate() {
        let to = json!({"indices": "a", "rename_pattern": "a", "rename_replacement": format!("b{i}")});
        let r = good(
            s,
            "POST",
            &format!("/_snapshot/r/{name}/_restore?wait_for_completion=true"),
            to,
        );
        assert_eq!(r["snapshot"]["shards"]["failed"], 0, "{name}: {r}");
    }
}

#[test]
fn the_retention_leaves_what_is_used_and_what_it_cannot_judge() {
    let b = bed("slm-busy");
    let s = &b.s;
    let of = |r: J| policy(r, json!({"indices": "a"}));
    good(s, "PUT", "/_slm/policy/p", of(json!({"expire_after": "0s"})));
    let (one, two) = (run(s, "p"), run(s, "p"));
    std::thread::sleep(Duration::from_millis(5));
    // one that is being restored
    let restored = crate::snaprestore::Restoring::for_test("r", &one);
    s.snaps.restores.lock().unwrap().push(restored);
    retain(s);
    assert_eq!(names(s), BTreeSet::from_iter([one.clone()]));
    s.snaps.restores.lock().unwrap().clear();
    assert_ne!(one, two);

    // a policy that has another repository now has nothing to say in the old one
    let at2 = Dir::new("slm-busy-repo2");
    let reg2 = Reg::new(fs(&at2.0));
    good(s, "PUT", "/_snapshot/r2", reg2.def());
    let mut moved = of(json!({"expire_after": "0s"}));
    moved["repository"] = json!("r2");
    good(s, "PUT", "/_slm/policy/p", moved);
    retain(s);
    assert_eq!(names(s).len(), 1);

    // a description whose numbers were lost
    good(s, "PUT", "/_slm/policy/p", of(json!({"max_count": 1})));
    run(s, "p");
    let key = crate::snaprepo::snap_key(&one);
    let (st, _) = crate::snapshot::open(s, "r").unwrap();
    let text = st.get(&key).unwrap().unwrap();
    let text = String::from_utf8(text).unwrap();
    let start = text.split("\"start_time_in_millis\":").nth(1).unwrap();
    let start: String = start.chars().take_while(char::is_ascii_digit).collect();
    st.put(
        &key,
        text.replace(
            &format!("\"start_time_in_millis\":{start}"),
            "\"start_time_in_millis\":0",
        )
        .as_bytes(),
    )
    .unwrap();
    retain(s);
    assert_eq!(names(s).len(), 2);
    st.put(&key, text.as_bytes()).unwrap();
    retain(s);
    assert_eq!(names(s).len(), 1);
}

/// Every retention of every history: what is given up is told by other rules than those it is made by.
#[test]
fn the_retention_keeps_the_last_ones() {
    let mut seed = 7u64;
    let mut next = |n: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % n
    };
    for _ in 0..20_000 {
        let made: String = (0..next(9)).map(|_| if next(3) == 0 { 'P' } else { 'S' }).collect();
        let mut r = json!({});
        // (one snapshot a day, the last one today)
        let expire = next(8);
        if expire < 6 {
            r["expire_after"] = json!(format!("{expire}d"));
        }
        let (min, max) = (next(5), next(6));
        if min > 0 {
            r["min_count"] = json!(min);
        }
        if max > 0 && max >= min {
            r["max_count"] = json!(max);
        }
        let left = slmrun::tests::left(&made, &r);
        let left: Vec<usize> = left.split_whitespace().map(|n| n.parse().unwrap()).collect();
        let whole: Vec<usize> = (0..made.len()).filter(|i| made.as_bytes()[*i] == b'S').collect();
        let last = |n: u64| whole.iter().rev().take(n as usize).copied().collect::<Vec<_>>();
        let (expires, most) = (r["expire_after"].is_string(), r["max_count"].as_u64());
        for i in 0..made.len() {
            let age = (made.len() - 1 - i) as u64;
            let stays = left.contains(&i);
            let young = !expires || age < expire;
            if whole.contains(&i) {
                let wanted = most.is_none_or(|m| last(m).contains(&i)) && (young || last(min).contains(&i));
                assert_eq!(stays, wanted, "{made} {r} {left:?}");
            } else if young && most.is_none() {
                assert!(stays, "{made} {r} {left:?}");
            }
        }
        // (the last whole one goes only if it has expired)
        if let Some(l) = whole.last() {
            let old = expires && (made.len() - 1 - l) as u64 >= expire && min == 0;
            assert!(left.contains(l) || old, "{made} {r} {left:?}");
        }
    }
}

// ------------------------------------------------------------------ with the rest of the server

#[test]
fn policies_are_in_the_global_state_of_a_snapshot() {
    let b = bed("slm-glob");
    let s = &b.s;
    good(
        s,
        "PUT",
        "/_slm/policy/p",
        policy(json!({"max_count": 1}), json!({"indices": "a"})),
    );
    let whole = json!({"indices": "a", "include_global_state": true});
    good(s, "PUT", "/_snapshot/r/all?wait_for_completion=true", whole);
    good(s, "DELETE", "/_slm/policy/p", J::Null);
    good(s, "PUT", "/_slm/policy/since", policy(json!({}), json!({})));
    good(s, "DELETE", "/a", J::Null);
    let to = json!({"indices": "a", "include_global_state": true});
    good(s, "POST", "/_snapshot/r/all/_restore?wait_for_completion=true", to);
    let all = good(s, "GET", "/_slm/policy", J::Null);
    assert_eq!(all.as_object().unwrap().keys().collect::<Vec<_>>(), ["p"]);
    assert_eq!(all["p"]["policy"]["retention"], json!({"max_count": 1}));
    run(s, "p");
    assert_eq!(shown(s, "p")["stats"]["snapshots_taken"], 1);
}

#[test]
fn an_index_waits_for_its_snapshot() {
    let b = bed("slm-ilm");
    let s = &b.s;
    crate::ilmrun::RUNNER.store(true, std::sync::atomic::Ordering::Relaxed);
    let ilm = json!({"policy": {"phases": {"delete": {"min_age": "0ms",
        "actions": {"wait_for_snapshot": {"policy": "p"}, "delete": {}}}}}});
    let (status, _, why) = bad(s, "PUT", "/_ilm/policy/w", ilm.clone());
    assert_eq!(status, 400);
    assert_eq!(why, "no such snapshot lifecycle policy [p], the snapshot lifecycle policy referenced by the [wait_for_snapshot] action in the [delete] phase must exist before it can be referenced by an ILM policy");
    let of = |indices: &str| policy(json!({}), json!({"indices": indices}));
    good(s, "PUT", "/_slm/policy/p", of("a"));
    good(s, "PUT", "/_ilm/policy/w", ilm);
    run(s, "p");
    std::thread::sleep(Duration::from_millis(5));
    good(s, "PUT", "/a/_settings", json!({"index.lifecycle.name": "w"}));
    bulk(s, "z", 0..2, "x");
    let step = || {
        for _ in 0..3 {
            let i = s.cat().indices.get("a").cloned();
            if let Some(i) = i {
                crate::ilmrun::advance(s, &i).unwrap();
            }
        }
        let (_, v) = call(s, "GET", "/a/_ilm/explain", J::Null);
        v["indices"]["a"].clone()
    };
    // one that was made before the phase began does not count
    let e = step();
    assert_eq!(e["step"], "wait-for-snapshot", "{e}");
    assert!(
        e["step_info"]["message"]
            .as_str()
            .unwrap()
            .starts_with("waiting for policy 'p' to be executed since "),
        "{e}"
    );
    std::thread::sleep(Duration::from_millis(5));
    // nor one without the index
    good(s, "PUT", "/_slm/policy/p", of("z"));
    run(s, "p");
    let e = step();
    assert!(
        e["step_info"]["message"]
            .as_str()
            .unwrap()
            .contains("does not hold this index"),
        "{e}"
    );
    // nor one that failed
    good(s, "PUT", "/_slm/policy/p", of("none"));
    run(s, "p");
    assert_eq!(step()["step"], "wait-for-snapshot");
    good(s, "PUT", "/_slm/policy/p", of("a"));
    run(s, "p");
    step();
    assert!(s.cat().indices.get("a").is_none());
}

#[test]
fn the_schedule_of_the_retention() {
    let b = bed("slm-rets");
    let s = &b.s;
    good(
        s,
        "PUT",
        "/_slm/policy/p",
        policy(json!({"max_count": 1}), json!({"indices": "a"})),
    );
    run(s, "p");
    run(s, "p");
    let set = |v: J| {
        good(
            s,
            "PUT",
            "/_cluster/settings",
            json!({"persistent": {"slm.retention_schedule": v}}),
        )
    };
    set(json!("0 0 1 1 1 ? 2090"));
    tick(s, now(), now() - 5 * DAY, true);
    assert_eq!(names(s).len(), 2);
    // (this server leads since a moment ago: a time before that was another's)
    set(json!("* * * * * ?"));
    tick(s, now(), now() + 5000, true);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(names(s).len(), 2);
    set(json!(""));
    tick(s, now(), now() - 5 * DAY, true);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(names(s).len(), 2);
    set(json!("* * * * * ?"));
    tick(s, now(), now() - 5000, true);
    until("the old one goes", || names(s).len() == 1);
}
